"""scripts/record_incident.py: a failed run is counted once, however often the script is called for it, in whatever
order two calls' statements land, and whatever point an earlier call died at. The statements are the real ledger SQL,
run in duckdb. No platform calls."""
from __future__ import annotations

import importlib.util
import itertools
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)
OOM = "Job aborted due to stage failure: java.lang.OutOfMemoryError: Java heap space"
OTHER_ERROR = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"


def _load_script():
    spec = importlib.util.spec_from_file_location("ns_record_incident", ROOT / "scripts" / "record_incident.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _run_sql(con):
    def run_sql(q):
        cur = con.execute(q)
        return cur.fetchall() if cur.description else []
    return run_sql


def _record(mod, ops, con, pipeline, run_id, now=NOW, text=OOM):
    """One call of the script against the ledger; True when the run was not in the ledger yet."""
    return mod.record_run(_run_sql(con), pipeline, run_id, text, ops, now)


def _new_run(mod, ops, pipeline, run_id, now=NOW, text=OOM):
    """The two statements of a run that is not in the ledger yet: its wake event, then its incident."""
    return list(mod.plan_record(pipeline, run_id, text, ops, now)[2])


def _occurrences(con, ops):
    return dict(con.execute(f"SELECT pipeline, occurrences FROM {ops}.incidents").fetchall())


def _events(con, ops):
    return con.execute(f"SELECT COUNT(*) FROM {ops}.wake_events").fetchone()[0]


def _incident(con, ops):
    return con.execute(f"SELECT occurrences, last_run_key, status, last_seen FROM {ops}.incidents").fetchall()


def _at(when):
    return when.replace(tzinfo=None)


# ----------------------------------------------------------------------------- one call after another
def test_the_same_run_recorded_twice_is_counted_once(ops_db):
    ops, con = ops_db
    mod = _load_script()

    first = _record(mod, ops, con, "orders_silver", "drift-1")
    second = _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))

    assert (first, second) == (True, False)
    assert _occurrences(con, ops) == {"orders_silver": 1}
    assert _events(con, ops) == 1


def test_another_run_of_the_same_pipeline_is_counted_and_is_the_incidents_last_sighting(ops_db):
    ops, con = ops_db
    mod = _load_script()

    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(hours=1))

    assert _incident(con, ops) == [(2, "drift-2", "open", _at(NOW + timedelta(hours=1)))]


def test_the_same_run_id_on_another_pipeline_is_another_run(ops_db):
    ops, con = ops_db
    mod = _load_script()

    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "returns_silver", "drift-1")

    assert _occurrences(con, ops) == {"orders_silver": 1, "returns_silver": 1}


def test_the_count_is_the_number_of_recorded_runs_of_that_incident_only(ops_db):
    ops, con = ops_db
    mod = _load_script()

    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(minutes=5))
    _record(mod, ops, con, "orders_silver", "drift-3", now=NOW + timedelta(minutes=9), text=OTHER_ERROR)

    counts = sorted(r[0] for r in con.execute(f"SELECT occurrences FROM {ops}.incidents").fetchall())
    assert counts == [1, 2]


@pytest.mark.parametrize("run_id", ["drift-1", "drift-2"])
def test_recording_a_run_that_is_already_counted_changes_nothing(ops_db, run_id):
    """Whether it is the incident's last run or an older one: the script was called for it before, the incident was
    closed since, and a second call is not a second failure."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(hours=1))
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    before = con.execute(f"SELECT * FROM {ops}.incidents").fetchall()

    again = _record(mod, ops, con, "orders_silver", run_id, now=NOW + timedelta(days=2))

    assert again is False and con.execute(f"SELECT * FROM {ops}.incidents").fetchall() == before


def test_a_new_run_is_a_new_sighting_even_when_the_count_does_not_move(ops_db):
    """A ledger from the version that counted by adding one: a run was counted twice (3 for two events) and the
    incident was closed. The third run makes three events. The count is already 3, and the row must still say that
    the incident happened again: the new run, the new time, open."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(hours=1))
    con.execute(f"UPDATE {ops}.incidents SET occurrences = 3, status = 'resolved'")

    _record(mod, ops, con, "orders_silver", "drift-3", now=NOW + timedelta(days=3))

    assert _incident(con, ops) == [(3, "drift-3", "open", _at(NOW + timedelta(days=3)))]


def test_recording_a_known_run_again_repairs_a_wrong_count_and_leaves_the_rest(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(hours=1))
    con.execute(f"UPDATE {ops}.incidents SET occurrences = 7, status = 'resolved'")
    before = _incident(con, ops)

    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(days=2))

    assert _incident(con, ops) == [(2, *before[0][1:])]


def test_a_run_id_recorded_again_with_another_error_text_touches_no_other_incident(ops_db):
    """The run's wake event exists, under the first fingerprint. The second text has another fingerprint: the run adds
    nothing to an incident of that fingerprint, neither a new one with a count no event backs, nor a sighting on one
    that other runs opened and someone closed."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")

    assert _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5), text=OTHER_ERROR) is False
    assert _incident(con, ops) == [(1, "drift-1", "open", _at(NOW))]

    _record(mod, ops, con, "orders_silver", "drift-9", now=NOW + timedelta(minutes=9), text=OTHER_ERROR)
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved' WHERE last_run_key = 'drift-9'")
    before = sorted(_incident(con, ops))

    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(hours=5), text=OTHER_ERROR)

    assert sorted(_incident(con, ops)) == before


# ----------------------------------------------------------------------------- a call that died half way
def test_a_run_interrupted_after_its_wake_event_is_counted_once_when_retried(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "drift-1")[0])   # the wake event is in; the call dies
    assert _occurrences(con, ops) == {}

    retried = _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))

    assert retried is False        # the run was in the ledger already; the retry completed it
    assert _occurrences(con, ops) == {"orders_silver": 1} and _events(con, ops) == 1


def test_a_run_whose_event_is_written_and_whose_incident_is_not_is_counted_by_the_next_run(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "drift-1")[0])

    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(minutes=5))

    assert _occurrences(con, ops) == {"orders_silver": 2}
    # and the interrupted run's own retry then finds nothing to do
    before = _incident(con, ops)
    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=10))
    assert _incident(con, ops) == before and _events(con, ops) == 2


def test_first_seen_is_the_time_of_the_first_recorded_run(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "drift-1")[0])   # its event at 12:00, no incident yet

    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(hours=6))

    assert con.execute(f"SELECT first_seen FROM {ops}.incidents").fetchall() == [(_at(NOW),)]


@pytest.mark.parametrize("resolved", ["before the run failed", "after its event was written"])
def test_a_run_whose_incident_statement_never_landed_is_a_sighting_when_the_script_is_run_again(ops_db, resolved):
    """The incident exists and was closed. A new run fails: its wake event is written, and the script dies (or the
    ledger refuses the incident statement). Running the script again finds the event there. The incident still has
    to say that it happened again: this run, this time, open."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-0")
    if resolved == "before the run failed":
        con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "drift-1", now=NOW + timedelta(hours=1))[0])
    if resolved != "before the run failed":
        con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")

    again = _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(hours=2))

    # the sighting is the run's wake event, so its time is when that was written, not when the script was run again
    assert again is False and _incident(con, ops) == [(2, "drift-1", "open", _at(NOW + timedelta(hours=1)))]


def test_an_incident_statement_refused_every_time_is_made_good_by_running_the_script_again(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-0")
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    inner = _run_sql(con)

    def busy_ledger(q):
        if q.startswith("MERGE"):
            raise RuntimeError("ConcurrentAppendException")
        return inner(q)

    with pytest.raises(RuntimeError):
        mod.record_run(busy_ledger, "orders_silver", "drift-1", OOM, ops, NOW + timedelta(hours=1))
    assert _incident(con, ops)[0][:3] == (1, "drift-0", "resolved") and _events(con, ops) == 2

    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(hours=2))

    assert _incident(con, ops) == [(2, "drift-1", "open", _at(NOW + timedelta(hours=1)))]


def test_two_calls_for_one_run_with_two_error_texts_do_not_put_the_run_on_an_incident_it_does_not_back(ops_db):
    """Both calls find the run new and write a sighting. The run has one wake event, under the first text's
    fingerprint. The other fingerprint's incident, opened by another run and closed, must not be rewritten for it."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-9", text=OTHER_ERROR)
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    before = _incident(con, ops)
    first = _new_run(mod, ops, "orders_silver", "drift-1", now=NOW + timedelta(hours=1))
    second = _new_run(mod, ops, "orders_silver", "drift-1", now=NOW + timedelta(hours=1), text=OTHER_ERROR)

    for statement in (first[0], second[0], first[1], second[1]):
        _run_sql(con)(statement)

    by_run = {r[1]: r for r in _incident(con, ops)}
    assert by_run["drift-9"] == before[0] and by_run["drift-1"][:3] == (1, "drift-1", "open") and len(by_run) == 2


def test_a_run_does_not_create_the_incident_of_a_fingerprint_it_has_no_event_under(ops_db):
    """drift-9 failed with the other error and its call died after the wake event: that incident has an event and no
    row yet. drift-1 is recorded under the OOM text, then again with the other text. Its event is the OOM one, so it
    is not the run that opens the other incident; drift-9's own retry is."""
    ops, con = ops_db
    mod = _load_script()
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "drift-9", text=OTHER_ERROR)[0])
    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))

    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=9), text=OTHER_ERROR)
    assert [r[1] for r in _incident(con, ops)] == ["drift-1"]

    _record(mod, ops, con, "orders_silver", "drift-9", now=NOW + timedelta(minutes=12), text=OTHER_ERROR)
    assert sorted(r[:2] for r in _incident(con, ops)) == [(1, "drift-1"), (1, "drift-9")]


# ----------------------------------------------------------------------------- two calls at the same moment
def _orders():
    """Every order two runs' statements can be written in, each run's own statements kept in order."""
    return sorted({"".join(pick) for pick in itertools.permutations("AABB")})


@pytest.mark.parametrize("order", _orders())
def test_two_runs_recorded_at_the_same_time_are_both_counted_whatever_the_write_order(ops_db, order):
    ops, con = ops_db
    mod = _load_script()
    plans = {"A": _new_run(mod, ops, "orders_silver", "drift-1"),
             "B": _new_run(mod, ops, "orders_silver", "drift-2", now=NOW + timedelta(seconds=1))}

    for run in order:
        _run_sql(con)(plans[run].pop(0))

    assert _occurrences(con, ops) == {"orders_silver": 2} and _events(con, ops) == 2
    # the row describes the incident's newest event, whichever statement landed last
    assert con.execute(f"SELECT last_run_key, last_seen FROM {ops}.incidents").fetchall() == [("drift-2", _at(NOW + timedelta(seconds=1)))]


def test_the_same_event_written_twice_is_one_run(ops_db):
    """Two processes that insert the same run's event at the same moment can both get it in."""
    ops, con = ops_db
    mod = _load_script()
    event, incident = _new_run(mod, ops, "orders_silver", "drift-1")
    _run_sql(con)(event)
    con.execute(f"INSERT INTO {ops}.wake_events SELECT * FROM {ops}.wake_events")

    _run_sql(con)(incident)

    assert _occurrences(con, ops) == {"orders_silver": 1}


@pytest.mark.parametrize("refused", ["INSERT", "MERGE"])
@pytest.mark.parametrize("times", [1, 3])
def test_a_statement_the_ledger_refuses_is_sent_again(ops_db, refused, times):
    """Delta refuses a write when another one commits to the same table at that moment, whatever rows it touches (an
    ingest writes one statement per incident, back to back). The one refused is sent again, a few times."""
    ops, con = ops_db
    mod = _load_script()
    inner, seen = _run_sql(con), []

    def run_sql(q):
        if q.startswith(refused) and len(seen) < times:
            seen.append(q)
            raise RuntimeError("ConcurrentAppendException")
        return inner(q)

    assert mod.record_run(run_sql, "orders_silver", "drift-1", OOM, ops, NOW) is True
    assert _occurrences(con, ops) == {"orders_silver": 1} and _events(con, ops) == 1 and len(seen) == times


def test_a_statement_the_ledger_keeps_refusing_stops_the_script_after_a_few_tries(ops_db):
    ops, con = ops_db
    mod = _load_script()
    inner = _run_sql(con)

    tries = []

    def run_sql(q):
        if q.startswith("MERGE"):
            tries.append(q)
            raise RuntimeError("ConcurrentAppendException")
        return inner(q)

    with pytest.raises(RuntimeError, match="ConcurrentAppendException"):
        mod.record_run(run_sql, "orders_silver", "drift-1", OOM, ops, NOW)
    assert _events(con, ops) == 1 and _occurrences(con, ops) == {} and len(tries) == 4


# ----------------------------------------------------------------------------- the statements themselves
def test_print_only_planning_reads_no_ledger():
    mod = _load_script()

    info, event_id, statements = mod.plan_record("orders_silver", "drift-1", OOM, "default.nightshift_ops", NOW)

    assert info["label"] == "OUT_OF_MEMORY" and len(event_id) == 16 and event_id == mod.event_id_for("orders_silver", "drift-1")
    # the run's wake event first, then the incident, whose count is read from the wake events
    assert len(statements) == 2 and statements[0].startswith("INSERT INTO default.nightshift_ops.wake_events")
    assert statements[1].startswith("MERGE INTO default.nightshift_ops.incidents")


# ----------------------------------------------------------------------------- which run a recovered sighting names
def test_a_sighting_recovered_by_another_runs_retry_names_the_run_that_was_not_recorded(ops_db):
    """Run A is recorded. Run B fails: its wake event is written and its call dies. Someone runs the script for A
    again. The incident has an event it never saw, B's, and that is the sighting to recover: the row names B. B's own
    retry then finds nothing left to do."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "run-A")
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "run-B", now=NOW + timedelta(hours=1))[0])

    _record(mod, ops, con, "orders_silver", "run-A", now=NOW + timedelta(hours=2))
    after_a = _incident(con, ops)
    _record(mod, ops, con, "orders_silver", "run-B", now=NOW + timedelta(hours=3))

    assert after_a == [(2, "run-B", "open", _at(NOW + timedelta(hours=1)))]
    assert _incident(con, ops) == after_a


def test_a_count_put_right_without_a_new_event_names_no_other_run(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "run-A")
    _record(mod, ops, con, "orders_silver", "run-B", now=NOW + timedelta(hours=1))
    con.execute(f"UPDATE {ops}.incidents SET occurrences = 1, status = 'resolved'")   # as an older version left it

    _record(mod, ops, con, "orders_silver", "run-A", now=NOW + timedelta(hours=2))

    # a count short of an event means a failure the row did not count: it is open again, and still names run-B
    assert _incident(con, ops) == [(2, "run-B", "open", _at(NOW + timedelta(hours=1)))]


def test_a_slow_call_that_lands_after_a_later_one_leaves_nothing_to_recover(ops_db):
    """Call B reads its clock, is slow, and lands after call A, which started later. Both completed. The row must not
    be left with a last sighting earlier than an event it has counted: the next call for a known run would take that
    event for one the incident never saw, and reopen an incident someone has closed since."""
    ops, con = ops_db
    mod = _load_script()
    b = _new_run(mod, ops, "orders_silver", "run-B", now=NOW + timedelta(seconds=10))
    a = _new_run(mod, ops, "orders_silver", "run-A", now=NOW + timedelta(seconds=30))
    for statement in (a[0], a[1], b[0], b[1]):
        _run_sql(con)(statement)
    assert _incident(con, ops) == [(2, "run-A", "open", _at(NOW + timedelta(seconds=30)))]
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    before = con.execute(f"SELECT * FROM {ops}.incidents").fetchall()

    for run_id in ("run-A", "run-B"):
        _record(mod, ops, con, "orders_silver", run_id, now=NOW + timedelta(hours=2))

    assert con.execute(f"SELECT * FROM {ops}.incidents").fetchall() == before


def test_a_count_that_is_short_of_an_event_reopens_the_incident_even_when_no_event_is_later(ops_db):
    """Run B's event carries a time before the incident's last sighting (its machine's clock is behind) and its call
    died. The row cannot say which run it missed, but it missed one: the count goes up and the incident is open."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "run-A")
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "run-B", now=NOW - timedelta(seconds=20))[0])

    _record(mod, ops, con, "orders_silver", "run-B", now=NOW + timedelta(hours=1))

    assert _incident(con, ops) == [(2, "run-A", "open", _at(NOW))]


def test_an_incident_with_no_last_sighting_takes_it_from_its_events(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "run-A")
    con.execute(f"UPDATE {ops}.incidents SET last_seen = NULL, last_run_key = NULL")

    _record(mod, ops, con, "orders_silver", "run-A", now=NOW + timedelta(hours=1))

    assert _incident(con, ops) == [(1, "run-A", "open", _at(NOW))]


# ----------------------------------------------------------------------------- a retry with another error text
def test_a_run_whose_call_died_is_recovered_under_the_error_it_was_first_recorded_with(ops_db):
    """The first call wrote the run's wake event (for the out-of-memory error) and died before the incident. The retry
    is given another error text. The run is in the ledger under the first error, and that is the incident to make
    good: a retry must not leave a wake event with no incident at all."""
    ops, con = ops_db
    mod = _load_script()
    _run_sql(con)(_new_run(mod, ops, "orders_silver", "drift-1")[0])
    notes: list[str] = []

    again = mod.record_run(_run_sql(con), "orders_silver", "drift-1", OTHER_ERROR, ops, NOW + timedelta(hours=1), notes)

    described = "SELECT occurrences, last_run_key, status, label, sample_error, confidence FROM {ops}.incidents".format(ops=ops)
    assert again is False and con.execute(described).fetchall() == [(1, "drift-1", "open", "OUT_OF_MEMORY", None, None)]
    assert _events(con, ops) == 1 and any("OUT_OF_MEMORY" in n and "is not recorded" in n for n in notes)

    # the error text the incident is for arrives with a later call: it fills what the recovery could not
    mod.record_run(_run_sql(con), "orders_silver", "drift-1", OOM, ops, NOW + timedelta(hours=2))
    (count, run, status, label, sample, confidence), = con.execute(described).fetchall()
    assert (count, run, status, label, sample) == (1, "drift-1", "open", "OUT_OF_MEMORY", OOM) and confidence is not None


def test_a_run_the_ingest_recorded_is_made_good_by_this_script_under_the_error_it_was_recorded_with(ops_db):
    """The other script wrote the run's wake event and died. This script is called for the run with another text."""
    ops, con = ops_db
    mod = _load_script()
    spec = importlib.util.spec_from_file_location("ns_ingest_failures", ROOT / "scripts" / "ingest_failures.py")
    ing = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ing)
    run = {"key": "run-1", "jobName": "orders_silver", "startTime": 1763640000000, "state": {"status": "FAILED", "stateMessage": OOM}}
    _run_sql(con)(ing.plan_ingest([run], ops, NOW)[0][0])

    assert mod.record_run(_run_sql(con), "orders_silver", "run-1", OTHER_ERROR, ops, NOW + timedelta(hours=1)) is False

    assert con.execute(f"SELECT occurrences, last_run_key, label FROM {ops}.incidents").fetchall() == [(1, "run-1", "OUT_OF_MEMORY")]


def test_a_known_run_given_the_same_error_again_says_nothing_about_another_error(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")
    notes: list[str] = []

    mod.record_run(_run_sql(con), "orders_silver", "drift-1", OOM, ops, NOW + timedelta(hours=1), notes)

    assert notes == []


# ----------------------------------------------------------------------------- two reports of one run that overlap
@pytest.mark.parametrize("event_written_by", ["the first report", "the second report"])
def test_two_overlapping_reports_of_one_run_do_not_reopen_an_incident_resolved_in_between(ops_db, event_written_by):
    """Two callers both find the run's event missing and each prepares the statements of a new run. The ledger keeps
    one event. The incident is resolved after the first caller's statement; the second caller's, which arrives later,
    is for a run the incident already has: it neither reopens it nor moves its last sighting."""
    ops, con = ops_db
    mod, run = _load_script(), _run_sql(con)
    first = _new_run(mod, ops, "orders_silver", "drift-1", now=NOW)
    second = _new_run(mod, ops, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))
    events = [first[0], second[0]] if event_written_by == "the first report" else [second[0], first[0]]
    seen = NOW if event_written_by == "the first report" else NOW + timedelta(minutes=5)

    for statement in (*events, first[1]):
        run(statement)
    # the last sighting is the time of the event the ledger kept, whichever caller wrote it
    assert _events(con, ops) == 1 and _incident(con, ops) == [(1, "drift-1", "open", _at(seen))]
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    run(second[1])

    assert _incident(con, ops) == [(1, "drift-1", "resolved", _at(seen))]


def test_a_report_that_arrives_late_for_a_run_the_incident_has_changes_nothing_after_a_later_run(ops_db):
    ops, con = ops_db
    mod, run = _load_script(), _run_sql(con)
    late = _new_run(mod, ops, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))
    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW)
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(minutes=2))
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")

    for statement in late:
        run(statement)

    assert _incident(con, ops) == [(2, "drift-2", "resolved", _at(NOW + timedelta(minutes=2)))]


def test_a_report_whose_event_another_caller_wrote_dates_the_sighting_by_that_event(ops_db):
    """The first caller wrote the run's event and died. The second, which also found the event missing, writes the
    incident five minutes later: the sighting is the event the ledger kept, so it carries that event's time."""
    ops, con = ops_db
    mod, run = _load_script(), _run_sql(con)
    first = _new_run(mod, ops, "orders_silver", "drift-1", now=NOW)
    second = _new_run(mod, ops, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))

    for statement in (first[0], *second):
        run(statement)

    assert _events(con, ops) == 1 and _incident(con, ops) == [(1, "drift-1", "open", _at(NOW))]


def test_a_second_run_recorded_with_the_same_time_as_the_first_is_a_sighting_of_its_own(ops_db):
    """Its event is no later than the incident's last sighting, but the incident does not have it: the count is one
    short. That makes it a sighting, so the incident names it and is open again."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")

    _record(mod, ops, con, "orders_silver", "drift-2")

    assert _incident(con, ops) == [(2, "drift-2", "open", _at(NOW))]


def test_a_new_run_is_a_sighting_also_when_the_count_is_too_high_and_its_clock_is_behind(ops_db):
    """The row's count is above its events (written by an earlier version, or by hand) and the incident is resolved.
    A new run's event carries a time before the last sighting. The row cannot tell that run from one it has, except
    that its count is not the number of events: that is enough for a run new to the ledger to count as a sighting."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")
    con.execute(f"UPDATE {ops}.incidents SET occurrences = 5, status = 'resolved'")

    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW - timedelta(minutes=1))

    assert _incident(con, ops) == [(2, "drift-1", "open", _at(NOW))]
