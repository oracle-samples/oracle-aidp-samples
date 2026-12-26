"""Ingest REAL failed job runs from the workspace into incident memory (fingerprint -> incidents MERGE + wake_events).

Usage: python scripts/ingest_failures.py [--hours 720] [--print-only]
Reads list_job_runs (the workspace jobRuns listing), keeps FAILED runs, fingerprints
state.stateMessage, and upserts one incident per (fingerprint, job) with occurrence counting.
A failed run is counted once: the script can be run again over the same window.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import sys
from collections import Counter
from collections.abc import Callable, Collection

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nightshift import fingerprint as fp  # noqa: E402
from nightshift import ledger  # noqa: E402
from nightshift.aidp_io import AidpIO  # noqa: E402
from nightshift.config import Env  # noqa: E402


SOURCE = "list_job_runs"   # wake_events.source of the events this script writes


def ingested_event_ids(run_sql: Callable[[str], list], ops: str) -> dict[str, dict]:
    """The failed runs already in the ledger, whichever script recorded them (record_incident.py gives the same run
    the same event id): event id -> the event's payload, which holds the fingerprint and label the run was recorded
    under."""
    known: dict[str, dict] = {}
    for r in run_sql(f"SELECT event_id, payload FROM {ops}.wake_events WHERE reason LIKE 'job_failed:%'"):
        try:
            payload = json.loads(r[1] or "{}")
        except (TypeError, ValueError):
            payload = {}
        known[str(r[0])] = payload if isinstance(payload, dict) else {}
    return known


def incidents_settled(run_sql: Callable[[str], list], ops: str) -> set[str]:
    """Keys of the incidents with nothing to put right: the count is the number of their wake events and they have
    seen every one of them."""
    return {str(r[0]) for r in run_sql(ledger.incidents_settled_sql(ops))}


def plan_ingest(failures: list[dict], ops: str, now: dt.datetime, already_ingested: Collection[str] = (),
                settled: Collection[str] = ()) -> tuple[list[str], list[dict], Counter]:
    """The ledger statements for the failed runs in the window, a printable row per failed run, and the label counts.

    A run's wake event id is derived from its job and run key, and a run whose event is already in the ledger gets no
    second one. An incident's count is the number of its wake events (``ledger.upsert_incident``). For each incident
    seen in the window, in turn:

    * with new runs: their wake events, then the incident as a new sighting, described by the newest of those runs
      by start time (of runs that started together, or whose start is not known, the one with the greater event id:
      the same order a recovery from the events uses);
    * with no new run: nothing when the ledger has the incident with nothing to put right (``settled``); else one
      statement, written for a run that carries the incident's own message when there is one (the newest such run),
      since that message is what fills an incident recovered without its sample. When the incident has an event it never saw (an earlier run of the script died between a run's event
      and its incident) the statement recovers that sighting, from the event; when only the count is wrong it is put
      right and nothing else changes.

    ``already_ingested`` maps the event ids in the ledger to their payloads (a plain collection of ids works too). A
    known run belongs to the incident of the error it was recorded with, whatever message the listing gives it now:
    the fingerprint and label in its event are used."""
    inc_cols = {c for c, _ in ledger.COLUMNS["incidents"]}
    ev_cols = {c for c, _ in ledger.COLUMNS["wake_events"]}
    counted = set(already_ingested)
    recorded = already_ingested if isinstance(already_ingested, dict) else {}
    labels: Counter = Counter()
    seen: dict[str, dict] = {}          # incident key -> its new events, and the newest new / newest known run
    summary: list[dict] = []
    for r in failures:
        msg = AidpIO.run_message(r)
        label, conf, key = fp.incident_fingerprint(msg)
        job = str(r.get("jobName") or r.get("name") or "unknown")
        run_key = str(r.get("key"))
        event_id = ledger._sha16("failure", job, run_key)
        is_new = event_id not in counted
        labels[label] += 1
        row = {"job": job, "run": run_key[:8], "label": label, "conf": conf, "new": is_new, "msg": msg[:160].replace("\n", " ")}
        summary.append(row)
        sample: str | None = msg[:2000]
        stored = (recorded.get(event_id) or {}).get("fingerprint_key") if not is_new else None
        if stored and stored != key:
            # in the ledger under another error: that incident is the run's, and this message is not its sample
            label, conf, key, sample = str(recorded[event_id].get("label") or label), None, str(stored), None
            row["recorded_as"] = label
        incident = {k: v for k, v in {
            "incident_key": ledger.incident_key(key, job), "fingerprint_key": key, "pipeline": job,
            "label": label, "confidence": conf, "sample_error": sample, "last_run_key": run_key,
            "first_seen": now, "last_seen": now, "status": "open", "occurrences": 1,
        }.items() if k in inc_cols}
        group = seen.setdefault(incident["incident_key"], {"events": [], "new": None, "known": None})
        # order of the runs of one incident: among known runs, one whose message is the incident's own comes first
        kind, started = ("new" if is_new else "known"), (sample is not None and not is_new, _started_ms(r))
        if group[kind] is None or (started, event_id) >= (group[kind][0], group[kind][2]):
            group[kind] = (started, incident, event_id)
        if not is_new:
            continue
        counted.add(event_id)
        event = {k: v for k, v in {
            "event_id": event_id, "pipeline": job, "source": SOURCE,
            "reason": f"job_failed:{label}",
            "payload": {"run_key": run_key, "label": label, "fingerprint_key": key, "startTime": r.get("startTime"),
                        "started_ms": _started_ms(r)},
            "created_at": now,
        }.items() if k in ev_cols}
        group["events"].append(ledger.insert_wake_event(ops, event, now))
    statements: list[str] = []
    done = set(settled)
    for incident_key, group in seen.items():
        if group["new"]:
            _, incident, event_id = group["new"]
            statements += group["events"]
            statements.append(ledger.upsert_incident(ops, incident, now, run_event_id=event_id))
        elif incident_key not in done:
            _, incident, event_id = group["known"]
            statements.append(ledger.upsert_incident(ops, incident, now, run_event_id=event_id, run_is_new=False))
    return statements, summary, labels


def _started_ms(run: dict) -> int:
    """A run's start as whole epoch milliseconds, whatever form and field the listing gave it in; 0 when it has none
    that can be read, or one that is no time. Kept in the run's wake event and used to order the runs of one incident
    here, so a recovery from the events (``ledger.upsert_incident``) orders them exactly as this script does: by this
    number, then by event id."""
    from nightshift.aidp_io import _parse_ts

    raw = run.get("startTime") or run.get("timeStarted") or run.get("timeCreated") or run.get("endTime")
    if isinstance(raw, str):
        try:
            raw = float(raw)                    # a number given as text
        except ValueError:
            pass
    try:
        ts = _parse_ts(raw)
        ms = int(ts.timestamp() * 1000) if ts else 0
    except (OverflowError, OSError, ValueError, TypeError):
        ms = 0
    return ms if 0 < ms < 10 ** 15 else 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=24 * 30)
    ap.add_argument("--print-only", action="store_true")
    args = ap.parse_args()
    env = Env()
    io = AidpIO(env, dry_run=True)
    now = dt.datetime.now(dt.timezone.utc)
    try:
        failures = io.recent_failures(args.hours)
        # --print-only reads no ledger, so it lists every failed run in the window as new
        already = set() if args.print_only else ingested_event_ids(io.run_sql, env.ops)
        settled = set() if args.print_only else incidents_settled(io.run_sql, env.ops)
        sqls, summary, labels = plan_ingest(failures, env.ops, now, already, settled)
        print(json.dumps({"failed_runs": len(failures), "new_runs": sum(1 for row in summary if row["new"]),
                          "labels": dict(labels)}, indent=1))
        for s_ in summary:
            print(" ", s_)
        if args.print_only:
            return 0
        ledger.run_statements(io.run_sql, sqls)
        print("incidents:", io.run_sql(f"SELECT pipeline, label, occurrences, status FROM {env.ops}.incidents ORDER BY occurrences DESC"))
        print("unconsumed wake events:", io.run_sql(f"SELECT COUNT(*) FROM {env.ops}.wake_events WHERE consumed_by_tick IS NULL"))
    finally:
        io.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
