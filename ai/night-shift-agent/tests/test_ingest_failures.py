"""scripts/ingest_failures.py: a failed run is counted once, however often the script runs. The statements are the
real ledger SQL, run in duckdb; the run rows have the shape the job-runs listing returns. No platform calls."""
from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from nightshift.config import Env

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
OOM = "Job aborted due to stage failure: java.lang.OutOfMemoryError: Java heap space"


def _load_script():
    spec = importlib.util.spec_from_file_location("ns_ingest_failures", ROOT / "scripts" / "ingest_failures.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _failed_run(key: str, started: datetime, job: str = "orders_silver", message: str = OOM) -> dict:
    return {"key": key, "jobName": job, "startTime": int(started.timestamp() * 1000),
            "state": {"status": "FAILED", "stateMessage": message}}


def _ingest(mod, ops, con, failures, now=NOW):
    """One run of the script against the ledger: read what is already there, plan, write. Returns the statements."""
    read = lambda q: con.execute(q).fetchall()  # noqa: E731
    statements, _, _ = mod.plan_ingest(failures, ops, now, mod.ingested_event_ids(read, ops), mod.incidents_settled(read, ops))
    for statement in statements:
        con.execute(statement)
    return statements


def _occurrences(con, ops):
    return [r[0] for r in con.execute(f"SELECT occurrences FROM {ops}.incidents").fetchall()]


def test_a_second_ingest_of_the_same_failed_runs_does_not_count_them_again(ops_db):
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run(f"run-{n}", NOW - timedelta(hours=n)) for n in (1, 2, 3)]

    _ingest(mod, ops, con, failures)
    _ingest(mod, ops, con, failures)

    assert _occurrences(con, ops) == [3]
    assert con.execute(f"SELECT COUNT(*) FROM {ops}.wake_events").fetchone()[0] == 3


def test_a_later_ingest_counts_only_the_runs_it_has_not_seen(ops_db):
    ops, con = ops_db
    mod = _load_script()
    old = [_failed_run("run-1", NOW - timedelta(hours=5)), _failed_run("run-2", NOW - timedelta(hours=4))]

    _ingest(mod, ops, con, old)
    _ingest(mod, ops, con, [*old, _failed_run("run-3", NOW - timedelta(hours=1))], now=NOW + timedelta(hours=1))

    assert _occurrences(con, ops) == [3]


def test_the_same_run_listed_twice_in_one_ingest_is_counted_once(ops_db):
    ops, con = ops_db
    mod = _load_script()
    run = _failed_run("run-1", NOW - timedelta(hours=1))

    _ingest(mod, ops, con, [run, dict(run)])

    assert _occurrences(con, ops) == [1]


def test_an_ingest_that_died_before_its_incident_statement_is_made_good_by_the_next_one(ops_db):
    """The events of both runs are in, the incident is not. The next run of the script finds no new run, and still
    writes the incident, with both runs counted."""
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]
    statements, _, _ = mod.plan_ingest(failures, ops, NOW)
    for statement in statements[:2]:
        con.execute(statement)
    assert _occurrences(con, ops) == []

    _ingest(mod, ops, con, failures, now=NOW + timedelta(minutes=5))

    assert _occurrences(con, ops) == [2]
    assert con.execute(f"SELECT COUNT(*) FROM {ops}.wake_events").fetchone()[0] == 2


def test_an_ingest_with_nothing_new_writes_nothing_when_the_ledger_is_right(ops_db):
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]
    _ingest(mod, ops, con, failures)
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    before = con.execute(f"SELECT * FROM {ops}.incidents").fetchall()

    assert _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=3)) == []
    assert _ingest(mod, ops, con, list(reversed(failures)), now=NOW + timedelta(hours=4)) == []
    assert _ingest(mod, ops, con, failures[:1], now=NOW + timedelta(hours=5)) == []      # run-2 no longer listed
    assert con.execute(f"SELECT * FROM {ops}.incidents").fetchall() == before


def _row(con, ops):
    return con.execute(f"SELECT occurrences, last_run_key, status, last_seen FROM {ops}.incidents").fetchall()


def test_an_ingest_with_no_new_run_repairs_a_count_and_nothing_else(ops_db):
    """A ledger whose count came from adding one per call (7 for two runs) and whose incident someone closed. An
    ingest that finds no new run puts the count right. It does not reopen the incident or move its last sighting."""
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]
    _ingest(mod, ops, con, failures)
    con.execute(f"UPDATE {ops}.incidents SET occurrences = 7, status = 'resolved'")
    before = _row(con, ops)

    written = _ingest(mod, ops, con, failures, now=NOW + timedelta(days=2))

    assert len(written) == 1 and _row(con, ops) == [(2, *before[0][1:])]


def test_a_count_is_never_repaired_down_to_zero(ops_db):
    """An incident whose wake events do not carry its fingerprint (or were pruned): there is nothing to count it from,
    so it is left as it is."""
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]
    _ingest(mod, ops, con, failures)
    con.execute(f"UPDATE {ops}.wake_events SET payload = '{{}}'")

    _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=3))

    assert _occurrences(con, ops) == [2]


@pytest.mark.parametrize("newest_listed", ["first", "last"])
def test_a_new_sighting_is_described_by_the_newest_of_the_new_runs(ops_db, newest_listed):
    ops, con = ops_db
    mod = _load_script()
    old = [_failed_run("run-1", NOW - timedelta(hours=5))]
    _ingest(mod, ops, con, old)
    new = [_failed_run("run-2", NOW - timedelta(hours=3)), _failed_run("run-3", NOW - timedelta(hours=1))]
    listing = [*reversed(new), *old] if newest_listed == "first" else [*old, *new]

    _ingest(mod, ops, con, listing, now=NOW + timedelta(hours=1))

    assert _row(con, ops) == [(3, "run-3", "open", (NOW + timedelta(hours=1)).replace(tzinfo=None))]


def test_a_run_that_started_before_a_recorded_one_and_failed_later_is_a_new_sighting(ops_db):
    """run-B (started 10:00) is in the ledger and its incident was closed. run-A started at 07:00, failed after that
    ingest, and is listed now. It is a failure nobody has seen yet: the incident is open again and names it."""
    ops, con = ops_db
    mod = _load_script()
    run_b = _failed_run("run-B", NOW - timedelta(hours=2))
    _ingest(mod, ops, con, [run_b])
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")

    _ingest(mod, ops, con, [_failed_run("run-A", NOW - timedelta(hours=5)), run_b], now=NOW + timedelta(hours=1))

    assert _row(con, ops) == [(2, "run-A", "open", (NOW + timedelta(hours=1)).replace(tzinfo=None))]


def test_start_times_are_read_from_whichever_field_the_listing_carries(ops_db):
    ops, con = ops_db
    mod = _load_script()
    older = {"key": "run-1", "jobName": "orders_silver", "timeStarted": "2026-11-20T08:00:00Z", "state": {"status": "FAILED", "stateMessage": OOM}}
    newer = {"key": "run-2", "jobName": "orders_silver", "timeStarted": "2026-11-20T11:00:00Z", "state": {"status": "FAILED", "stateMessage": OOM}}

    _ingest(mod, ops, con, [newer, older])

    assert _row(con, ops)[0][:2] == (2, "run-2")


def test_each_incident_is_written_right_after_its_own_runs(ops_db):
    """An ingest that dies part way leaves as few runs as possible with an event and no incident: the statement of an
    incident follows the events of that incident, before the next incident's events."""
    mod = _load_script()
    other = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"
    failures = [_failed_run("run-1", NOW - timedelta(hours=3)), _failed_run("run-2", NOW - timedelta(hours=2), message=other),
                _failed_run("run-3", NOW - timedelta(hours=1))]

    statements, _, _ = mod.plan_ingest(failures, "default.nightshift_ops", NOW)

    assert [s.split(" ", 3)[0] for s in statements] == ["INSERT", "INSERT", "MERGE", "INSERT", "MERGE"]


def test_an_ingest_that_died_before_an_existing_incidents_statement_reopens_it_on_the_next_run(ops_db):
    """The incident exists and was closed. Two new runs are listed; their wake events are written and the script dies
    before the incident's statement. The next run of the script finds no new run. The incident still has to say that
    it happened again."""
    ops, con = ops_db
    mod = _load_script()
    _ingest(mod, ops, con, [_failed_run("run-0", NOW - timedelta(hours=9))])
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    failures = [_failed_run("run-0", NOW - timedelta(hours=9)), _failed_run("run-1", NOW - timedelta(hours=2)),
                _failed_run("run-2", NOW - timedelta(hours=1))]
    statements, _, _ = mod.plan_ingest(failures, ops, NOW + timedelta(hours=1), mod.ingested_event_ids(lambda q: con.execute(q).fetchall(), ops))
    for statement in statements[:2]:
        con.execute(statement)

    _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=2))

    # the sighting is recovered from the wake events: one of the two written together, at the time they were written
    # the sighting is recovered from the wake events: of the two written together, the run that started last
    assert _row(con, ops) == [(3, "run-2", "open", (NOW + timedelta(hours=1)).replace(tzinfo=None))]


def test_a_run_the_other_script_recorded_is_not_a_new_sighting_for_the_ingest(ops_db):
    """record_incident.py and this script give the same run the same wake event. A run recorded by hand, whose
    incident was then closed, is listed by the next ingest: it is known, and nothing changes."""
    ops, con = ops_db
    mod = _load_script()
    spec = importlib.util.spec_from_file_location("ns_record_incident", ROOT / "scripts" / "record_incident.py")
    rec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rec)
    run_sql = lambda q: (lambda cur: cur.fetchall() if cur.description else [])(con.execute(q))  # noqa: E731
    assert rec.record_run(run_sql, "orders_silver", "run-1", OOM, ops, NOW) is True
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    before = con.execute(f"SELECT * FROM {ops}.incidents").fetchall()

    written = _ingest(mod, ops, con, [_failed_run("run-1", NOW - timedelta(hours=1))], now=NOW + timedelta(hours=1))

    assert written == [] and con.execute(f"SELECT * FROM {ops}.incidents").fetchall() == before
    # and the other way round: a run this script ingested is known to the other one
    assert rec.record_run(run_sql, "orders_silver", "run-1", OOM, ops, NOW + timedelta(hours=2)) is False


def test_an_incident_with_an_event_written_twice_is_counted_right(ops_db):
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]
    _ingest(mod, ops, con, failures)
    con.execute(f"INSERT INTO {ops}.wake_events SELECT * FROM {ops}.wake_events")

    assert mod.incidents_settled(lambda q: con.execute(q).fetchall(), ops) == {r[0] for r in con.execute(f"SELECT incident_key FROM {ops}.incidents").fetchall()}
    con.execute(f"UPDATE {ops}.incidents SET occurrences = 4")
    assert mod.incidents_settled(lambda q: con.execute(q).fetchall(), ops) == set()


class _Ledger:
    """What main() talks to: the run listing, and the ledger in duckdb. ``refuse`` statements are refused once."""

    def __init__(self, con, failures, refuse=()):
        self.con, self.failures, self.refuse, self.written, self.closed = con, failures, list(refuse), [], False

    def recent_failures(self, hours):
        return list(self.failures)

    def run_sql(self, q):
        for word in self.refuse:
            if q.startswith(word):
                self.refuse.remove(word)
                raise RuntimeError("ConcurrentAppendException")
        if not q.startswith("SELECT"):
            self.written.append(q)
        cur = self.con.execute(q)
        return cur.fetchall() if cur.description else []

    def close(self):
        self.closed = True


def _main(mod, monkeypatch, ops, ledger_io):
    import dataclasses

    real = mod.AidpIO
    fake = type("FakeAidpIO", (), {"run_message": staticmethod(real.run_message), "__new__": lambda cls, env, dry_run=True: ledger_io})
    monkeypatch.setattr(mod, "AidpIO", fake)
    monkeypatch.setattr(mod, "Env", lambda: dataclasses.replace(Env(), ops=ops))
    monkeypatch.setattr("sys.argv", ["ingest_failures.py"])
    return mod.main()


def test_the_script_itself_sends_a_refused_statement_again_and_writes_nothing_when_nothing_is_new(ops_db, monkeypatch, capsys):
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]

    first = _Ledger(con, failures, refuse=["INSERT", "MERGE"])
    assert _main(mod, monkeypatch, ops, first) == 0 and first.closed
    assert _occurrences(con, ops) == [2] and len(first.written) == 3

    second = _Ledger(con, failures)
    assert _main(mod, monkeypatch, ops, second) == 0 and second.written == []
    assert '"new_runs": 0' in capsys.readouterr().out


def test_an_incident_with_the_right_count_and_an_event_it_never_saw_is_not_skipped(ops_db):
    """An ingest died after the events of run-1 and run-2; then record_incident.py was run again for run-0, which put
    the count right. The count is right and the incident still names run-0: the ingest does not take it for settled."""
    ops, con = ops_db
    mod = _load_script()
    _ingest(mod, ops, con, [_failed_run("run-0", NOW - timedelta(hours=9))])
    con.execute(f"UPDATE {ops}.incidents SET status = 'resolved'")
    failures = [_failed_run("run-0", NOW - timedelta(hours=9)), _failed_run("run-1", NOW - timedelta(hours=2)),
                _failed_run("run-2", NOW - timedelta(hours=1))]
    read = lambda q: con.execute(q).fetchall()  # noqa: E731
    statements, _, _ = mod.plan_ingest(failures, ops, NOW + timedelta(hours=1), mod.ingested_event_ids(read, ops))
    for statement in statements[:2]:
        con.execute(statement)
    con.execute(f"UPDATE {ops}.incidents SET occurrences = 3")       # the count alone was put right in between

    written = _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=2))

    assert len(written) == 1 and _row(con, ops)[0][:3] == (3, "run-2", "open")
    assert _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=3)) == []


def test_a_sighting_recovered_from_events_written_together_names_the_run_that_started_last(ops_db):
    """An ingest writes the events of two runs with one time and dies. Which of the two the recovered sighting names
    is decided by their start times, not by anything else about the events (their ids, the order they were listed)."""
    from nightshift import ledger as L

    ops, con = ops_db
    mod = _load_script()
    by_id = sorted(["run-x", "run-y"], key=lambda k: L._sha16("failure", "orders_silver", k))
    started_last, started_first = by_id[0], by_id[1]          # the run with the smaller event id is the newer one
    _ingest(mod, ops, con, [_failed_run("run-0", NOW - timedelta(hours=9))])
    failures = [_failed_run("run-0", NOW - timedelta(hours=9)), _failed_run(started_last, NOW - timedelta(hours=1)),
                _failed_run(started_first, NOW - timedelta(hours=2))]
    read = lambda q: con.execute(q).fetchall()  # noqa: E731
    statements, _, _ = mod.plan_ingest(failures, ops, NOW + timedelta(hours=1), mod.ingested_event_ids(read, ops))
    for statement in statements[:2]:
        con.execute(statement)

    _ingest(mod, ops, con, [failures[0]], now=NOW + timedelta(hours=2))      # only run-0 is still listed

    assert _row(con, ops)[0][:3] == (3, started_last, "open")


def test_a_sighting_is_recovered_from_an_ingest_event_by_the_other_script(ops_db):
    """The two scripts name the run differently in the event's payload. run-A was recorded by record_incident.py; an
    ingest wrote run-B's event and died; record_incident.py is run again for run-A. The incident names run-B."""
    ops, con = ops_db
    mod = _load_script()
    spec = importlib.util.spec_from_file_location("ns_record_incident", ROOT / "scripts" / "record_incident.py")
    rec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rec)
    run_sql = lambda q: (lambda cur: cur.fetchall() if cur.description else [])(con.execute(q))  # noqa: E731
    rec.record_run(run_sql, "orders_silver", "run-A", OOM, ops, NOW)
    statements, _, _ = mod.plan_ingest([_failed_run("run-B", NOW + timedelta(minutes=30))], ops, NOW + timedelta(hours=1),
                                       mod.ingested_event_ids(run_sql, ops))
    con.execute(statements[0])

    rec.record_run(run_sql, "orders_silver", "run-A", OOM, ops, NOW + timedelta(hours=2))

    assert _row(con, ops) == [(2, "run-B", "open", (NOW + timedelta(hours=1)).replace(tzinfo=None))]


def test_a_known_run_listed_with_another_message_is_made_good_under_the_error_it_was_recorded_with(ops_db):
    """An ingest wrote run-1's wake event (out of memory) and died. The next listing gives run-1 another message. The
    run is in the ledger under the first error: that incident is the one to make good."""
    ops, con = ops_db
    mod = _load_script()
    other = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"
    statements, _, _ = mod.plan_ingest([_failed_run("run-1", NOW - timedelta(hours=1))], ops, NOW)
    con.execute(statements[0])

    _ingest(mod, ops, con, [_failed_run("run-1", NOW - timedelta(hours=1), message=other)], now=NOW + timedelta(hours=1))

    described = f"SELECT occurrences, last_run_key, label, sample_error, confidence FROM {ops}.incidents"
    assert con.execute(described).fetchall() == [(1, "run-1", "OUT_OF_MEMORY", None, None)]


def test_a_run_record_incident_wrote_the_event_of_is_made_good_by_the_ingest_under_that_error(ops_db):
    ops, con = ops_db
    mod = _load_script()
    spec = importlib.util.spec_from_file_location("ns_record_incident", ROOT / "scripts" / "record_incident.py")
    rec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rec)
    other = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"
    con.execute(rec.plan_record("orders_silver", "run-1", OOM, ops, NOW)[2][0])        # its event; the call died

    written = _ingest(mod, ops, con, [_failed_run("run-1", NOW - timedelta(hours=1), message=other)], now=NOW + timedelta(hours=1))

    assert len(written) == 1
    assert con.execute(f"SELECT occurrences, last_run_key, label FROM {ops}.incidents").fetchall() == [(1, "run-1", "OUT_OF_MEMORY")]


def test_the_summary_says_when_a_listed_run_is_in_the_ledger_under_another_error():
    mod = _load_script()
    other = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"
    first = mod.plan_ingest([_failed_run("run-1", NOW - timedelta(hours=1))], "default.nightshift_ops", NOW)
    event_id = mod.ledger._sha16("failure", "orders_silver", "run-1")
    known = {event_id: {"fingerprint_key": "the-oom-fingerprint", "label": "OUT_OF_MEMORY"}}
    assert first[1][0].get("recorded_as") is None

    _, summary, labels = mod.plan_ingest([_failed_run("run-1", NOW - timedelta(hours=1), message=other)], "default.nightshift_ops", NOW, known)

    assert summary[0]["recorded_as"] == "OUT_OF_MEMORY" and summary[0]["label"] != "OUT_OF_MEMORY"
    assert dict(labels) == {summary[0]["label"]: 1}          # the label count is of what the listing says


def _listed(key, started, field, as_text):
    value = started.isoformat().replace("+00:00", "Z") if as_text else int(started.timestamp() * 1000)
    return {"key": key, "jobName": "orders_silver", field: value, "state": {"status": "FAILED", "stateMessage": OOM}}


@pytest.mark.parametrize("field, as_text", [("startTime", False), ("startTime", True), ("timeStarted", False), ("timeStarted", True),
                                            ("timeCreated", True), ("endTime", False)])
def test_a_recovered_sighting_names_the_newer_run_whatever_form_the_start_time_came_in(ops_db, field, as_text):
    """The listing may carry a run's start as a number or as text, in more than one field. An ingest that wrote two
    events and died is recovered by the same rule the ingest itself uses: the run that started last."""
    from nightshift import ledger as L

    ops, con = ops_db
    mod = _load_script()
    by_id = sorted(["run-x", "run-y"], key=lambda k: L._sha16("failure", "orders_silver", k))
    newer, older = by_id[0], by_id[1]                 # the newer run has the smaller event id
    failures = [_listed(older, NOW - timedelta(hours=2), field, as_text), _listed(newer, NOW - timedelta(hours=1), field, as_text)]
    statements, _, _ = mod.plan_ingest(failures, ops, NOW)
    for statement in statements[:2]:
        con.execute(statement)

    _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=1))

    assert _row(con, ops)[0][:3] == (2, newer, "open")


def _recovered_run(mod, ops, con, failures):
    """The run the incident names after an ingest that wrote the events and died, and the next ingest."""
    statements, _, _ = mod.plan_ingest(failures, ops, NOW)
    for statement in statements[:len(failures)]:
        con.execute(statement)
    _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=1))
    return _row(con, ops)[0][1]


def _completed_run(mod, failures):
    """The run a completed ingest of the same listing names (its one incident statement)."""
    import re

    (incident,) = [s for s in mod.plan_ingest(failures, "default.nightshift_ops", NOW)[0] if s.startswith("MERGE")]
    return re.search(r"THEN '(run-[a-z])' ELSE", incident).group(1)


@pytest.mark.parametrize("starts, later_start_wins", [
    (("1764500000000", "1764503600000"), True),                # a number given as text
    ((0, 1764503600000), True),                                # no usable start on one run
    (("2026-11-30T10:00:00.000100Z", "2026-11-30T10:00:00.000900Z"), False),   # less than a millisecond apart: by event id
    ((1764500000, 1764503600000), True),                       # seconds on one run, milliseconds on the other
])
def test_the_ingest_and_a_recovery_name_the_same_run_for_awkward_start_times(ops_db, starts, later_start_wins):
    from nightshift import ledger as L

    ops, con = ops_db
    mod = _load_script()
    keys = sorted(["run-x", "run-y"], key=lambda k: L._sha16("failure", "orders_silver", k))
    failures = [{"key": keys[1], "jobName": "orders_silver", "startTime": starts[0], "state": {"status": "FAILED", "stateMessage": OOM}},
                {"key": keys[0], "jobName": "orders_silver", "startTime": starts[1], "state": {"status": "FAILED", "stateMessage": OOM}}]

    recovered = _recovered_run(mod, ops, con, failures)
    assert recovered == _completed_run(mod, failures)
    assert recovered == (keys[0] if later_start_wins else keys[1])      # keys[0] is the run with the later start


def test_events_written_before_the_start_time_was_kept_are_ordered_by_the_listings_number(ops_db):
    """An event of an earlier version has the listing's raw ``startTime`` and no ``started_ms``. A recovery orders
    such events by that number, as a number: 1000 is later than 999."""
    from nightshift import ledger as L

    ops, con = ops_db
    mod = _load_script()
    keys = sorted(["run-x", "run-y"], key=lambda k: L._sha16("failure", "orders_silver", k))
    failures = [{"key": keys[0], "jobName": "orders_silver", "startTime": 1000, "state": {"status": "FAILED", "stateMessage": OOM}},
                {"key": keys[1], "jobName": "orders_silver", "startTime": 999, "state": {"status": "FAILED", "stateMessage": OOM}}]
    statements, _, _ = mod.plan_ingest(failures, ops, NOW)
    for statement in statements[:2]:
        con.execute(statement)
    con.execute(f"UPDATE {ops}.wake_events SET payload = replace(payload, '\"started_ms\"', '\"was_started_ms\"')")

    _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=1))

    assert _row(con, ops)[0][:2] == (2, keys[0])


def test_a_start_time_that_is_no_time_does_not_stop_a_recovery(ops_db):
    """An event of an earlier version whose raw ``startTime`` cannot be a time (far too large) still recovers."""
    ops, con = ops_db
    mod = _load_script()
    failures = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]
    statements, _, _ = mod.plan_ingest(failures, ops, NOW)
    for statement in statements[:2]:
        con.execute(statement)
    con.execute(f"UPDATE {ops}.wake_events SET payload = '{{\"run_key\": \"run-1\", \"fingerprint_key\": \"' || "
                f"json_extract_string(payload, '$.fingerprint_key') || '\", \"startTime\": 1e30}}' WHERE payload LIKE '%run-1%'")

    _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=1))

    assert _row(con, ops)[0][0] == 2


def test_runs_that_started_together_are_told_apart_the_same_way_by_the_ingest_and_by_a_recovery(ops_db):
    """Equal start times: both the ingest that completes and the recovery of one that died name the same run."""
    from nightshift import ledger as L

    ops, con = ops_db
    mod = _load_script()
    started = NOW - timedelta(hours=1)
    failures = [_failed_run("run-x", started), _failed_run("run-y", started)]
    greater = max(["run-x", "run-y"], key=lambda k: L._sha16("failure", "orders_silver", k))

    for listing in (failures, list(reversed(failures))):
        _ingest(mod, ops, con, listing)
        assert _row(con, ops)[0][:2] == (2, greater)
        con.execute(f"DELETE FROM {ops}.incidents")
        con.execute(f"DELETE FROM {ops}.wake_events")
    statements, _, _ = mod.plan_ingest(failures, ops, NOW)
    for statement in statements[:2]:
        con.execute(statement)
    _ingest(mod, ops, con, failures, now=NOW + timedelta(hours=1))
    assert _row(con, ops)[0][:2] == (2, greater)


def test_an_incident_recovered_without_its_error_text_gets_it_from_a_later_ingest(ops_db):
    """An ingest writes run-1's wake event (out of memory) and dies. The next one lists run-1 with another message and
    recovers the incident, without a sample. A third lists run-1 with the out-of-memory message again: the incident
    is counted right, and still incomplete, so the ingest does not skip it."""
    ops, con = ops_db
    mod = _load_script()
    other = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"
    run = _failed_run("run-1", NOW - timedelta(hours=1))
    con.execute(mod.plan_ingest([run], ops, NOW)[0][0])
    described = f"SELECT occurrences, last_run_key, label, sample_error, confidence FROM {ops}.incidents"

    _ingest(mod, ops, con, [_failed_run("run-1", NOW - timedelta(hours=1), message=other)], now=NOW + timedelta(hours=1))
    assert con.execute(described).fetchall() == [(1, "run-1", "OUT_OF_MEMORY", None, None)]

    written = _ingest(mod, ops, con, [run], now=NOW + timedelta(hours=2))

    (count, name, label, sample, confidence), = con.execute(described).fetchall()
    assert len(written) == 1 and (count, name, label, sample) == (1, "run-1", "OUT_OF_MEMORY", OOM) and confidence is not None
    assert _ingest(mod, ops, con, [run], now=NOW + timedelta(hours=3)) == []          # complete now: nothing to write


def test_a_known_run_with_the_incidents_own_message_is_the_one_whose_text_fills_it(ops_db):
    """Two known runs of one incident are listed, the newer one with another message. The incident has no sample.
    The run that carries the incident's own message is the one the statement is written for."""
    ops, con = ops_db
    mod = _load_script()
    other = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"
    runs = [_failed_run("run-1", NOW - timedelta(hours=2)), _failed_run("run-2", NOW - timedelta(hours=1))]
    _ingest(mod, ops, con, runs)
    con.execute(f"UPDATE {ops}.incidents SET sample_error = NULL, confidence = NULL")

    _ingest(mod, ops, con, [runs[0], _failed_run("run-2", NOW - timedelta(hours=1), message=other)], now=NOW + timedelta(hours=1))

    assert con.execute(f"SELECT occurrences, sample_error FROM {ops}.incidents").fetchall() == [(2, OOM)]


def test_print_only_planning_reads_no_ledger_and_lists_every_run_as_new():
    mod = _load_script()
    failures = [_failed_run(f"run-{n}", NOW - timedelta(hours=n)) for n in (1, 2)]

    statements, summary, labels = mod.plan_ingest(failures, "default.nightshift_ops", NOW)

    # two wake events, then one statement for the one incident both runs belong to
    assert len(statements) == 3 and [row["new"] for row in summary] == [True, True]
    assert [s.split(" (")[0] for s in statements[:2]] == ["INSERT INTO default.nightshift_ops.wake_events"] * 2
    assert statements[2].startswith("MERGE INTO default.nightshift_ops.incidents")
    assert dict(labels) == {"OUT_OF_MEMORY": 2}
