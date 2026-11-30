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


def test_print_only_planning_reads_no_ledger():
    mod = _load_script()

    info, event_id, statements = mod.plan_record("orders_silver", "drift-1", OOM, "default.nightshift_ops", NOW)

    assert info["label"] == "OUT_OF_MEMORY" and len(event_id) == 16
    assert len(statements) == 2 and "default.nightshift_ops.incidents" in statements[0]
    assert "default.nightshift_ops.wake_events" in statements[1]
