"""Fingerprint an error text and record it live: ops.incidents (MERGE) + ops.wake_events (INSERT).

Usage: python scripts/record_incident.py --pipeline orders_silver --run-id drift-1 --error-file err.txt [--print-only]
A run is counted once: calling the script again with the same --pipeline and --run-id writes nothing, and a call that
died half way is completed by calling it again.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import sys
from collections.abc import Callable

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nightshift import fingerprint as fp  # noqa: E402
from nightshift import ledger  # noqa: E402
from nightshift.aidp_io import AidpIO  # noqa: E402
from nightshift.config import Env  # noqa: E402


def plan_record(pipeline: str, run_id: str, text: str, ops: str, now: dt.datetime) -> tuple[dict, str, list[str]]:
    """The fingerprint of the error text, the id of the run's wake event, and the ledger statements that record the
    run: the incident first, then its event."""
    label, conf, key = fp.incident_fingerprint(text)
    inc_cols = {c for c, _ in ledger.COLUMNS["incidents"]}
    incident = {k: v for k, v in {
        "incident_key": ledger.incident_key(key, pipeline),
        "fingerprint_key": key, "pipeline": pipeline, "label": label, "confidence": conf,
        "sample_error": text[:2000], "last_run_key": run_id, "first_seen": now, "last_seen": now,
        "status": "open", "occurrences": 1,
    }.items() if k in inc_cols}
    ev_cols = {c for c, _ in ledger.COLUMNS["wake_events"]}
    event_id = ledger._sha16("failure", pipeline, run_id)
    event = {k: v for k, v in {
        "event_id": event_id,
        "pipeline": pipeline, "source": "synthetic_failing_job", "reason": f"job_failed:{label}",
        "payload": {"run_id": run_id, "label": label, "fingerprint_key": key},
        "created_at": now,
    }.items() if k in ev_cols}
    info = {"label": label, "confidence": conf, "fingerprint_key": key, "incident_key": incident["incident_key"]}
    return info, event_id, [ledger.upsert_incident(ops, incident, now, run_event_id=event_id),
                            ledger.insert_wake_event(ops, event, now)]


def record_run(run_sql: Callable[[str], list], statements: list[str], ops: str, event_id: str) -> bool:
    """Write the statements of one run, unless the run's wake event is already in the ledger; True when written.

    The event id is derived from the pipeline and the run id, so a second call for the same run finds it and writes
    nothing. The incident is written before its event, so a run is never left with an event and no incident. A call
    that died between the two is run again whole: the incident's count is the number of recorded runs (the wake events
    of the incident, ``ledger.upsert_incident``), so writing it a second time for the same run does not raise it."""
    if run_sql(f"SELECT event_id FROM {ops}.wake_events WHERE event_id = {ledger.lit(event_id)}"):
        return False
    for s in statements:
        run_sql(s)
    return True


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pipeline", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--error-file", required=True)
    ap.add_argument("--print-only", action="store_true")
    args = ap.parse_args()
    env = Env()
    text = pathlib.Path(args.error_file).read_text(encoding="utf-8")
    now = dt.datetime.now(dt.timezone.utc)
    info, event_id, sqls = plan_record(args.pipeline, args.run_id, text, env.ops, now)
    print(json.dumps(info, indent=1))
    if args.print_only:
        print("\n\n".join(sqls))
        return 0
    io = AidpIO(env, dry_run=True)  # dry_run governs control-plane mutations; ledger writes are SQL
    try:
        if not record_run(io.run_sql, sqls, env.ops, event_id):
            print(f"run {args.run_id} of {args.pipeline} is already recorded; it is not counted again")
        rows = io.run_sql(f"SELECT label, occurrences, status, last_run_key FROM {env.ops}.incidents WHERE pipeline = '{args.pipeline}'")
        print("incidents:", rows)
        rows = io.run_sql(f"SELECT event_id, pipeline, reason, consumed_by_tick FROM {env.ops}.wake_events ORDER BY created_at DESC LIMIT 5")
        print("wake_events:", rows)
    finally:
        io.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
