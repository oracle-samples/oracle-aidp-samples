"""scripts/record_incident.py: a failed run is counted once, however often the script is called for it. The statements
are the real ledger SQL, run in duckdb. No platform calls."""
from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)
OOM = "Job aborted due to stage failure: java.lang.OutOfMemoryError: Java heap space"


def _load_script():
    spec = importlib.util.spec_from_file_location("ns_record_incident", ROOT / "scripts" / "record_incident.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _record(mod, ops, con, pipeline, run_id, now=NOW):
    """One call of the script against the ledger; True when it wrote the run."""
    def run_sql(q):
        cur = con.execute(q)
        return cur.fetchall() if cur.description else []

    _, event_id, statements = mod.plan_record(pipeline, run_id, OOM, ops, now)
    return mod.record_run(run_sql, statements, ops, event_id)


def _occurrences(con, ops):
    return dict(con.execute(f"SELECT pipeline, occurrences FROM {ops}.incidents").fetchall())


def test_the_same_run_recorded_twice_is_counted_once(ops_db):
    ops, con = ops_db
    mod = _load_script()

    first = _record(mod, ops, con, "orders_silver", "drift-1")
    second = _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))

    assert (first, second) == (True, False)
    assert _occurrences(con, ops) == {"orders_silver": 1}
    assert con.execute(f"SELECT COUNT(*) FROM {ops}.wake_events").fetchone()[0] == 1


def test_another_run_of_the_same_pipeline_is_counted(ops_db):
    ops, con = ops_db
    mod = _load_script()

    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(hours=1))

    assert _occurrences(con, ops) == {"orders_silver": 2}


def test_the_same_run_id_on_another_pipeline_is_another_run(ops_db):
    ops, con = ops_db
    mod = _load_script()

    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "returns_silver", "drift-1")

    assert _occurrences(con, ops) == {"orders_silver": 1, "returns_silver": 1}


def _run_sql(con):
    def run_sql(q):
        cur = con.execute(q)
        return cur.fetchall() if cur.description else []
    return run_sql


def _events(con, ops):
    return con.execute(f"SELECT COUNT(*) FROM {ops}.wake_events").fetchone()[0]


def test_a_run_interrupted_after_its_incident_is_counted_once_when_retried(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _, _, statements = mod.plan_record("orders_silver", "drift-1", OOM, ops, NOW)
    _run_sql(con)(statements[0])   # the incident is written; the call dies before the run's wake event

    retried = _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=5))

    assert retried is True
    assert _occurrences(con, ops) == {"orders_silver": 1}
    assert _events(con, ops) == 1


def test_an_interrupted_run_retried_after_another_run_is_still_counted_once(ops_db):
    ops, con = ops_db
    mod = _load_script()
    _, _, statements = mod.plan_record("orders_silver", "drift-1", OOM, ops, NOW)
    _run_sql(con)(statements[0])   # drift-1: incident written, no wake event

    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(minutes=5))
    _record(mod, ops, con, "orders_silver", "drift-1", now=NOW + timedelta(minutes=10))

    assert _occurrences(con, ops) == {"orders_silver": 2}
    assert _events(con, ops) == 2


def test_the_count_is_the_number_of_recorded_runs_of_that_incident_only(ops_db):
    ops, con = ops_db
    mod = _load_script()
    other_error = "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found"

    _record(mod, ops, con, "orders_silver", "drift-1")
    _record(mod, ops, con, "orders_silver", "drift-2", now=NOW + timedelta(minutes=5))
    _, event_id, statements = mod.plan_record("orders_silver", "drift-3", other_error, ops, NOW + timedelta(minutes=9))
    mod.record_run(_run_sql(con), statements, ops, event_id)

    counts = sorted(r[0] for r in con.execute(f"SELECT occurrences FROM {ops}.incidents").fetchall())
    assert counts == [1, 2]


def test_writing_the_incident_again_for_a_run_that_is_already_recorded_does_not_count_it_twice(ops_db):
    """The run's own wake event is not one of the "other runs" the count starts from."""
    ops, con = ops_db
    mod = _load_script()
    _record(mod, ops, con, "orders_silver", "drift-1")
    _, _, statements = mod.plan_record("orders_silver", "drift-1", OOM, ops, NOW + timedelta(minutes=5))

    _run_sql(con)(statements[0])

    assert _occurrences(con, ops) == {"orders_silver": 1}


def test_print_only_planning_reads_no_ledger():
    mod = _load_script()

    info, event_id, statements = mod.plan_record("orders_silver", "drift-1", OOM, "default.nightshift_ops", NOW)

    assert info["label"] == "OUT_OF_MEMORY" and len(event_id) == 16
    assert len(statements) == 2 and "default.nightshift_ops.incidents" in statements[0]
    assert "default.nightshift_ops.wake_events" in statements[1]
