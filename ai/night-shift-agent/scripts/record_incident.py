"""Fingerprint an error text and record it live: ops.wake_events (INSERT) + ops.incidents (MERGE).

Usage: python scripts/record_incident.py --pipeline orders_silver --run-id drift-1 --error-file err.txt [--print-only]
A run is counted once: calling the script again with the same --pipeline and --run-id changes nothing, and a call that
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


def event_id_for(pipeline: str, run_id: str) -> str:
    """The id of a run's wake event: one per pipeline and run id, however often the run is recorded."""
    return ledger._sha16("failure", pipeline, run_id)


def recorded_event(run_sql: Callable[[str], list], ops: str, event_id: str) -> dict | None:
    """What the ledger holds for a run: its wake event's payload (the fingerprint and label the run was recorded
    under), or None when the run is not in the ledger."""
    rows = run_sql(f"SELECT payload FROM {ops}.wake_events WHERE event_id = {ledger.lit(event_id)}")
    if not rows:
        return None
    try:
        payload = json.loads(rows[0][0] or "{}")
    except (TypeError, ValueError):
        payload = {}
    return payload if isinstance(payload, dict) else {}


def plan_record(pipeline: str, run_id: str, text: str, ops: str, now: dt.datetime,
                known: bool = False, recorded: dict | None = None) -> tuple[dict, str, list[str]]:
    """The fingerprint of the error text, the id of the run's wake event, and the ledger statements that record the
    run. For a run not in the ledger yet: its wake event, then the incident as a new sighting, whose count is the
    number of the incident's wake events. For a run whose wake event is already there (``known``): one statement for
    the incident, which changes nothing when the run is counted, and otherwise finishes what an earlier call left
    undone (``ledger.upsert_incident``).

    A known run belongs to the incident of the error it was first recorded with: ``recorded`` is its wake event's
    payload, and its fingerprint and label are used, whatever text this call is given. The text itself is kept as the
    sample only when it has that fingerprint."""
    label, conf, key = fp.incident_fingerprint(text)
    sample: str | None = text[:2000]
    stored = (recorded or {}).get("fingerprint_key") if known else None
    if stored and stored != key:
        label, conf, key, sample = str((recorded or {}).get("label") or label), None, str(stored), None
    inc_cols = {c for c, _ in ledger.COLUMNS["incidents"]}
    incident = {k: v for k, v in {
        "incident_key": ledger.incident_key(key, pipeline),
        "fingerprint_key": key, "pipeline": pipeline, "label": label, "confidence": conf,
        "sample_error": sample, "last_run_key": run_id, "first_seen": now, "last_seen": now,
        "status": "open", "occurrences": 1,
    }.items() if k in inc_cols}
    ev_cols = {c for c, _ in ledger.COLUMNS["wake_events"]}
    event_id = event_id_for(pipeline, run_id)
    event = {k: v for k, v in {
        "event_id": event_id,
        "pipeline": pipeline, "source": "synthetic_failing_job", "reason": f"job_failed:{label}",
        "payload": {"run_id": run_id, "label": label, "fingerprint_key": key},
        "created_at": now,
    }.items() if k in ev_cols}
    info = {"label": label, "confidence": conf, "fingerprint_key": key, "incident_key": incident["incident_key"]}
    if known:
        return info, event_id, [ledger.upsert_incident(ops, incident, now, run_event_id=event_id, run_is_new=False)]
    return info, event_id, [ledger.insert_wake_event(ops, event, now),
                            ledger.upsert_incident(ops, incident, now, run_event_id=event_id)]


def record_run(run_sql: Callable[[str], list], pipeline: str, run_id: str, text: str, ops: str, now: dt.datetime,
               notes: list[str] | None = None) -> bool:
    """Record one failed run; True when the run was not in the ledger yet.

    A run is in the ledger when its wake event is. A new run gets its event and then its incident, as a new sighting.
    A run already there gets no second event; its call changes nothing when the run is counted, and when an earlier
    call died (or was refused) between the event and the incident, it is the sighting that call did not get to write.
    That incident is the one of the error the run was first recorded with: when this call's text has another
    fingerprint, the text is not recorded and ``notes`` says so. The count is the number of wake events of the
    incident (``ledger.upsert_incident``), so two calls for two runs at the same moment are both counted whatever
    order their statements land in."""
    event_id = event_id_for(pipeline, run_id)
    recorded = recorded_event(run_sql, ops, event_id)
    known = recorded is not None
    info, _, statements = plan_record(pipeline, run_id, text, ops, now, known=known, recorded=recorded)
    if known and notes is not None and info["fingerprint_key"] != fp.incident_fingerprint(text)[2]:
        notes.append(f"run {run_id} of {pipeline} is in the ledger under another error ({info['label']}); the text given now "
                     "is not recorded, and that incident is the one this call checks")
    ledger.run_statements(run_sql, statements)
    return not known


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
    info, _, sqls = plan_record(args.pipeline, args.run_id, text, env.ops, now)
    print(json.dumps(info, indent=1))
    if args.print_only:
        print("\n\n".join(sqls))   # the statements of a run that is not in the ledger yet
        return 0
    io = AidpIO(env, dry_run=True)  # dry_run governs control-plane mutations; ledger writes are SQL
    try:
        notes: list[str] = []
        if not record_run(io.run_sql, args.pipeline, args.run_id, text, env.ops, now, notes):
            print(f"run {args.run_id} of {args.pipeline} is already recorded; it is not counted again")
        for note in notes:
            print(note)
        rows = io.run_sql(f"SELECT label, occurrences, status, last_run_key FROM {env.ops}.incidents WHERE pipeline = '{args.pipeline}'")
        print("incidents:", rows)
        rows = io.run_sql(f"SELECT event_id, pipeline, reason, consumed_by_tick FROM {env.ops}.wake_events ORDER BY created_at DESC LIMIT 5")
        print("wake_events:", rows)
    finally:
        io.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
