"""Run one actuator tick. Default is dry-run (no mutating control-plane calls; ledger rows are still
written through the kernel and carry dry_run=true). --apply disables dry-run. A dry run and a run with --apply are
separate ticks, each recorded at most once per half-hour window: --apply can follow a dry run at once, and a dry run
does not count toward the loop guard. Two runs in one clock half hour are one budget check for the tier: the first
counts the reading and the second takes the tier the first decided, so --apply acts at the tier a dry run in the same
half hour showed (a run that reads the budget ledger after one that could not replaces that run's reading; the two
are still one check).

  python scripts/run_tick.py                 # dry-run, prints the TickReport as JSON
  python scripts/run_tick.py --apply         # live actions
  python scripts/run_tick.py --no-store      # dry-run; reads clusters/jobs live but writes no ledger rows
  python scripts/run_tick.py --offline       # no platform calls at all (stub io + memory store); plan shape only
  python scripts/run_tick.py --draft         # also run the drafting pass: grade ungraded watched statements and draft
                                             # the silently wrong ones from this session's kernel (useful on instances where
                                             # the scheduled run's principal lacks Generative AI permissions; see README,
                                             # 'Identity of a scheduled run'); watch list = jobs/watched_merges.json
  python scripts/run_tick.py --resume        # let a paused actuator leave `paused`: a recovered budget alone does not.
                                             # The tier changes on the first tick where the budget has given the same
                                             # reading, other than spent, on two checks in a row (one check per half
                                             # hour); until then the approval is kept in the state file
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path
import json
from datetime import datetime, timezone


# --- env plumbing (shared shape across scripts; no secrets, auth via the OCI profile) ---------------
ROOT = Path(__file__).resolve().parents[1]
NOT_RUN = 75   # exit status when another run holds the state file (EX_TEMPFAIL): nothing was read or written
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from nightshift.config import Env  # noqa: E402

_ENV_FLAGS = {
    "region": "NS_REGION", "data_lake_id": "NS_DATA_LAKE_ID", "workspace_id": "NS_WORKSPACE_ID",
    "cluster_id": "NS_CLUSTER_ID", "config_profile": "NS_OCI_PROFILE", "ops": "NS_OPS",
    "probe_notebook": "NS_NOTEBOOK",
}


def add_env_args(parser: argparse.ArgumentParser) -> None:
    g = parser.add_argument_group("environment overrides (default: NS_* env vars, then config.py)")
    for field, var in _ENV_FLAGS.items():
        g.add_argument(f"--{field.replace('_', '-')}", dest=f"env_{field}", default=None, help=f"overrides {var}")
    parser.add_argument("--env", action="append", default=[], metavar="KEY=VALUE",
                        help="generic override, e.g. --env cluster_id=abc (repeatable)")
    parser.add_argument("-v", "--verbose", action="store_true")


def env_from_args(args: argparse.Namespace) -> Env:
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    values = {f: os.environ.get(var, getattr(Env(), f)) for f, var in _ENV_FLAGS.items()}
    for field in _ENV_FLAGS:
        if getattr(args, f"env_{field}", None):
            values[field] = getattr(args, f"env_{field}")
    for kv in args.env:
        k, _, v = kv.partition("=")
        if k not in _ENV_FLAGS:
            raise SystemExit(f"unknown --env key {k!r}; valid: {', '.join(_ENV_FLAGS)}")
        values[k] = v
    return Env(**values)
# ---------------------------------------------------------------------------------------------------


class _MemoryStore:
    """Records SQL and returns no rows; for offline dry-runs."""

    simulated_time = True       # not the ledger: it holds nothing, and lives in the time the tick is told

    def __init__(self) -> None:
        self.sql: list[str] = []

    def run_sql(self, sql: str, timeout: int = 300) -> list[tuple]:
        self.sql.append(sql)
        return []


class _OfflineIO:
    """No platform calls: one stub cluster with the normal-tier profile, no jobs, no runs."""

    def __init__(self, env: Env, dry_run: bool = True) -> None:
        self.env, self.dry_run, self.calls = env, dry_run, []

    def get_cluster(self, key):
        return {"key": key, "displayName": "offline", "state": "ACTIVE", "minWorkers": 1, "maxWorkers": 6,
                "autoStopInMinutes": 30, "workerShape": "amd.generic"}

    def list_jobs(self):
        return []

    def list_recent_runs(self, hours=24):
        return []

    def __getattr__(self, name):  # any mutating call is recorded, never sent
        def _rec(*a, **k):
            self.calls.append((name, a, k))
            return {"dry_run": True, "op": name, "offline": True}
        return _rec

    def close(self):
        pass


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--apply", action="store_true", help="disable dry-run: actually stop/update clusters and jobs")
    p.add_argument("--no-store", action="store_true", help="do not open a kernel session; record SQL in memory")
    p.add_argument("--offline", action="store_true", help="no platform calls at all (implies --no-store, dry-run)")
    p.add_argument("--now", default=None, help="ISO timestamp to use as the tick clock (testing)")
    p.add_argument("--draft", action="store_true", help="run the drafting pass through this session's kernel (see module docstring)")
    p.add_argument("--watch-file", default=str(ROOT / "jobs" / "watched_merges.json"), help="watch list for --draft")
    p.add_argument("--resume", action="store_true",
                   help="approve leaving the paused tier (kept in the state file until the budget allows the change)")
    p.add_argument("--state-file", default=None,
                   help="kv state JSON (default: $NS_STATE_DIR or ~/.nightshift/kv_<ws>.json; --no-store uses memory)")
    add_env_args(p)
    args = p.parse_args(argv)
    env = env_from_args(args)

    from nightshift.actuator import FileKV, MemoryKV, StateBusy, StateLockUnavailable, default_kv_store, tick
    from nightshift.aidp_io import AidpIO

    # without --now the tick reads the clock itself, once it holds the state: a run that waited for another one
    # ticks the half hour it starts in, not the one it was launched in
    now = None
    if args.now:
        now = datetime.fromisoformat(args.now)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        now = now.astimezone(timezone.utc)   # one key per half hour, whatever UTC offset --now was written in
    if args.offline and args.apply:
        raise SystemExit("--offline and --apply are mutually exclusive")
    if args.offline:
        args.no_store = True
    if args.resume and args.no_store and not args.state_file:
        raise SystemExit("--resume acts on the actuator's state file: not with --offline or --no-store unless --state-file names it")
    io = _OfflineIO(env) if args.offline else AidpIO(env, dry_run=not args.apply)
    store = _MemoryStore() if args.no_store else io
    kv_store = FileKV(args.state_file) if args.state_file else (MemoryKV() if args.no_store else default_kv_store(env))
    watched = None
    if args.draft:
        if args.offline or args.no_store:
            raise SystemExit("--draft needs the kernel: not with --offline or --no-store")
        watched = json.loads(Path(args.watch_file).read_text(encoding="utf-8"))
    try:
        report = tick(io, store, now=now, dry_run=not args.apply, kv_store=kv_store, draft=args.draft, watched=watched,
                      resume=args.resume)
    except StateBusy as e:
        # two runs on one state file do not overlap: nothing was read or written by this one. Its own exit status
        # (EX_TEMPFAIL), so a scheduler can tell "try again" from a failed tick
        print(f"not run: {e}", file=sys.stderr)
        return NOT_RUN
    except StateLockUnavailable as e:
        # not a matter of trying again: the state file has to move, or the lock has to be taken out on purpose
        raise SystemExit(f"not run: {e}") from None
    finally:
        io.close()
    out = report.to_dict()
    if args.no_store:
        out["recorded_sql"] = store.sql
    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
