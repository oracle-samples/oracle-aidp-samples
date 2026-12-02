"""The actuator tick: context -> tier -> drain approvals -> plan -> gate -> act -> persist.

Approval loop: a quarantined action sits in ``{ops}.approvals`` as ``pending``; a human
approves it (scripts/approve.py); the next tick expires stale rows, checks each approved row before the gate
(``drain.approval_problem``: the kind must be one a quarantine rule holds, the row must be the one the gate
opened for a quarantine of that exact action, the approver must be a person, and a control-plane kind needs the
``NS_APPROVERS`` allowlist), re-evaluates the action through the same PolicyEngine (deny rules still deny; the
quarantine effect is lifted and recorded as an ``allow`` decision with reason ``APPROVED_BY:<name>``), claims
the row (``approved`` -> ``executing``), executes it through ``_act`` (dry-run aware), inserts the action row
and marks the approval ``executed`` / ``failed`` (or returns it to ``approved`` with a note when denied or
still planned-only). A dry-run tick reports what it would execute and leaves a control-plane approval untouched. Planning skips signatures that were executed this tick or that
already have an open (pending / approved) row, so the same action is never quarantined twice.

Runs OUTSIDE the cluster. ``io`` is an ``AidpIO`` (or a fake); ``store`` is anything with
``run_sql(sql) -> list[tuple]`` (an ``AidpIO`` in production, an in-memory fake in tests).

Sibling modules (tiers, gate, ledger) are imported lazily inside functions.

kv persistence: the ledger has no kv table, so the small per-workspace state the tier ladder and the
loop guard need (pending_tier, exhausted_ticks, sig_streak, last_known_budget, prev_tier, resume_approved, tier_window)
lives in a ``KVStore`` (default: a JSON file under ``NS_STATE_DIR`` or ``~/.nightshift``). A run holds that state from
start to end, so two runs never overlap on it (``FileKV.hold``). The tick row in the
ledger stays the idempotent replay key, one per half hour and per mode (``compute_tick_id``): a dry run does not take
the window from a run that applies, and it does not count toward the loop guard either. The two ticks of one half hour
are one budget check for the tier ladder: the first counts the reading and the second takes the tier it decided
(``tier_window`` names the half hour last counted, ``tier_window_source`` where that reading came from), so a run that
applies acts at the tier its preview showed. A run that reads the ledger after one that could not is still the half
hour's one check: its reading replaces the earlier one, counted from the state the half hour started with
(``tier_window_base``).
"""
from __future__ import annotations

import calendar
import contextlib
import errno
import hashlib
import json
import logging
import math
import os
import re
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from collections.abc import Iterator
from typing import Any, Callable, Protocol

from .config import Env
from .fingerprint import _http_status
from .types import Action, Decision, Rule, TickContext

logger = logging.getLogger(__name__)

LOOP_GUARD_TICKS = 3
TICK_WINDOW_MINUTES = 30
KV_TIER_WINDOW = "tier_window"                  # the half hour whose budget reading the tier ladder last counted
KV_TIER_WINDOW_SOURCE = "tier_window_source"    # where that reading came from (TickContext.budget_source)
KV_TIER_WINDOW_BASE = "tier_window_base"        # the tier state that half hour started with, before its reading
_SOURCE_RANK = {"unknown": 0, "cached": 1, "ledger": 2}   # a reading from a better source is counted after a worse one
_SOURCE_WORDS = {"unknown": "a budget with no value", "cached": "a cached budget", "ledger": "a ledger reading"}
KV_DRAFTING_PASSES = "drafting_passes"          # drafting passes that may be running: the cluster and until when
DRAFT_PASS_GRACE_S = 900                        # how long past its deadline a pass's mark still counts (a replay
                                                # the heartbeat began just inside its budget is still running)
KV_UNRECORDED_OUTCOMES = "unrecorded_outcomes"  # outcomes of deferred stops the ledger could not take (see tick step 9)
DEFERRED_STOP = ("the stop is asked for after this tick's records are written, because the ledger is reached through "
                 "this cluster; its outcome is a second row for the same tick")
STATE_WAIT_S = 600                              # how long a run waits for another run to let go of the state file
POST_STOP_SQL_TIMEOUT_S = 30                    # deadline of a ledger statement sent right after a stop was asked for
PIPELINE_CLASSES = ("bronze", "silver", "gold", "optimize")
_FAILED_STATES = {"FAILED", "ERROR", "TIMED_OUT", "TIMEOUT", "CANCELED", "CANCELLED", "INTERNAL_ERROR"}
_RUNNING_STATES = {"RUNNING", "ACTIVE", "IN_PROGRESS", "PENDING", "QUEUED", "STARTING"}
# A run counts as finished only in a state known to be terminal. Anything else (a running state, an empty state, a
# value this list has not seen) counts as active, so a cluster is never read as idle on a state nobody recognised.
_DONE_STATES = _FAILED_STATES | {"SUCCEEDED", "SUCCESS", "SUCCESSFUL", "COMPLETED", "DONE", "FINISHED", "SKIPPED", "TERMINATED",
                                 "UPSTREAM_FAILED", "UPSTREAM_CANCELED", "KILLED", "ABORTED", "STOPPED"}

# Monthly envelopes (cost units of budget_ledger.est_cost / llm_ledger.est_cost). Overridable per
# workspace through kv['monthly_compute_budget'] / kv['monthly_llm_budget'] or the NS_* env vars.
DEFAULT_COMPUTE_BUDGET = float(os.environ.get("NS_MONTHLY_COMPUTE_BUDGET", "1000"))
DEFAULT_LLM_BUDGET = float(os.environ.get("NS_MONTHLY_LLM_BUDGET", "200"))
# Settings the drafting pass copies into the kernel that runs the heartbeat: the approver allowlist, the sandbox base
# and the drafting models. The kernel's environment is the cluster's, not this process's.
KERNEL_FORWARDED_ENV = ("NS_APPROVERS", "NS_SBX", "NS_DRAFT_MODEL", "NS_DRAFT_MODEL_LOW")


@dataclass
class TickReport:
    tick_id: str
    tier: str
    prev_tier: str | None
    actions: list[Action] = field(default_factory=list)
    decisions: list[Decision] = field(default_factory=list)
    approvals_opened: int = 0
    wake_consumed: int = 0
    dry_run: bool = True
    notes: list[str] = field(default_factory=list)
    outcomes: dict[str, Any] = field(default_factory=dict)  # action signature -> io result / skip reason
    approvals_executed: int = 0  # approved rows drained and executed this tick
    draft: dict[str, Any] | None = None  # the drafting pass (run_tick --draft): entries handed to the heartbeat and its summary

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["actions"] = [{**asdict(a), "signature": a.signature} for a in self.actions]
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, default=str)


# --------------------------------------------------------------------------- kv persistence
class StateBusy(RuntimeError):
    """Another actuator run holds the state this run would use."""


class StateLockUnavailable(RuntimeError):
    """The state file cannot be locked here, so nothing would keep two runs from overwriting each other's state."""


def _state_lock_off() -> bool:
    """NS_STATE_LOCK=off: the operator runs one actuator at a time and takes the lock out."""
    return os.environ.get("NS_STATE_LOCK", "").strip().lower() == "off"


class KVStore(Protocol):
    def load(self) -> dict[str, Any]: ...
    def save(self, kv: dict[str, Any]) -> None: ...


class MemoryKV:
    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self.data: dict[str, Any] = dict(initial or {})
        self._held = False

    def load(self) -> dict[str, Any]:
        return dict(self.data)

    def save(self, kv: dict[str, Any]) -> None:
        self.data = json.loads(json.dumps(kv, default=str))

    @contextlib.contextmanager
    def hold(self) -> Iterator[None]:
        """One run at a time (see ``FileKV.hold``); a second one is refused at once."""
        if self._held:
            raise StateBusy("another actuator run holds this state; run again when it has finished")
        self._held = True
        try:
            yield
        finally:
            self._held = False


class FileKV:
    """The state as one JSON file. ``wait_s`` is how long ``hold`` waits for another run to finish (default: the
    seconds in ``NS_STATE_WAIT_S``, else ``STATE_WAIT_S``)."""

    def __init__(self, path: str | Path, wait_s: float | None = None) -> None:
        self.path = Path(path)
        if wait_s is None:
            raw = os.environ.get("NS_STATE_WAIT_S") or STATE_WAIT_S
            try:
                wait_s = float(raw)
            except ValueError:
                wait_s = float("nan")
            if not (math.isfinite(wait_s) and wait_s >= 0):
                raise ValueError(f"NS_STATE_WAIT_S must be a number of seconds, got {raw!r}")
        self.wait_s = wait_s

    def load(self) -> dict[str, Any]:
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def save(self, kv: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(kv, indent=2, sort_keys=True, default=str), encoding="utf-8")
        tmp.replace(self.path)

    @contextlib.contextmanager
    def hold(self) -> Iterator[None]:
        """Hold the state for one run: a lock on ``<state file>.lock``, released when the run ends or its process
        dies. Two runs that both load the state and each save their own copy would lose what the other wrote (a
        preview saving after the run that applies wipes out the stop outcome that run kept), so the second run waits
        up to ``wait_s`` for the first and is then refused (``StateBusy``). Where the file cannot be locked at all (no
        ``fcntl``, or a filesystem without locks) the run is refused too (``StateLockUnavailable``): going ahead
        would let two runs overlap unnoticed. ``NS_STATE_LOCK=off`` takes the lock out, for an operator who runs one
        actuator at a time on such a platform."""
        if _state_lock_off():
            yield
            return
        how = (f"Put the state file (NS_STATE_DIR, or --state-file) where files can be locked, or set NS_STATE_LOCK=off "
               f"and run one actuator at a time.")
        try:
            import fcntl
        except ImportError:
            raise StateLockUnavailable(f"this platform has no file locks (fcntl), so two runs on {self.path} could "
                                       f"overwrite each other's state. {how}") from None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # a file of its own, so the lock never touches the state file. Opened for writing where it can be: some
        # filesystems give an exclusive lock only on a descriptor opened for writing
        lock_path = self.path.with_name(self.path.name + ".lock")
        try:
            fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        except PermissionError:
            fd = os.open(lock_path, os.O_RDONLY)
        locked = False
        try:
            deadline = time.monotonic() + self.wait_s
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    locked = True
                    break
                except OSError as e:
                    if e.errno not in (errno.EWOULDBLOCK, errno.EAGAIN, errno.EACCES):
                        raise StateLockUnavailable(f"the state file {self.path} cannot be locked ({e}), so two runs could "
                                                   f"overwrite each other's state. {how}") from None
                    if time.monotonic() >= deadline:
                        raise StateBusy(f"another actuator run holds the state file {self.path} (waited {self.wait_s:g} s); "
                                        "run again when it has finished") from None
                    time.sleep(0.5)
            yield
        finally:
            try:
                if locked:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)        # closing lets go of the lock too, should the unlock itself fail


def default_kv_store(env: Env) -> FileKV:
    root = Path(os.environ.get("NS_STATE_DIR") or (Path.home() / ".nightshift"))
    return FileKV(root / f"kv_{env.workspace_id[:8]}.json")


# --------------------------------------------------------------------------- helpers
def compute_tick_id(now: datetime, workspace: str, *, dry_run: bool) -> str:
    """The idempotent window key: one tick per half hour, per workspace and per mode. A dry run and a run that applies
    are two ticks, so a preview does not take the window from the run that applies what it showed; a second run in the
    same mode finds its own tick recorded and does nothing."""
    mode = "dry_run" if dry_run else "apply"
    return hashlib.sha256(f"{_window_start(now).isoformat()}|{workspace}|{mode}".encode("utf-8")).hexdigest()


# what tiers.compute_tier counts from one budget reading to the next
_TIER_COUNTERS = ("pending_tier", "pending_ticks", "exhausted_ticks", "exhausted_since")


def legacy_tick_id(now: datetime, workspace: str) -> str:
    """The window key of the actuator before a dry run and an applying run had separate keys: one per half hour and
    workspace, the mode kept in the tick row's ``dry_run`` column. Read only, for a half hour that version ticked in."""
    return hashlib.sha256(f"{_window_start(now).isoformat()}|{workspace}".encode("utf-8")).hexdigest()


def _already_ticked(store: Any, ops: str, tick_id: str, legacy_id: str, dry_run: bool) -> bool:
    """Whether this half hour already ran in this mode: a tick row under this run's key, or one the earlier version
    wrote under its key for the same mode (a row with no mode recorded counts for both)."""
    rows = store.run_sql(f"SELECT tick_id, dry_run FROM {ops}.ticks WHERE tick_id IN ('{tick_id}', '{legacy_id}')")
    for r in rows:
        if str(_row_get(r, 0, "tick_id")) == tick_id:
            return True
        mode = _row_get(r, 1, "dry_run")
        if mode is None or bool(mode) == dry_run:
            return True
    return False


def _window_start(now: datetime) -> datetime:
    """The start of the half hour ``now`` falls in."""
    return now.replace(minute=(now.minute // TICK_WINDOW_MINUTES) * TICK_WINDOW_MINUTES, second=0, microsecond=0)


def _env_of(io: Any) -> Env:
    return getattr(io, "env", None) or Env()


def _row_get(row: Any, idx: int, key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        return row[idx]
    except (IndexError, TypeError):
        return default


def _f(v: Any) -> float | None:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def _sha16(*parts: Any) -> str:
    return hashlib.sha256("|".join(str(p) for p in parts).encode("utf-8")).hexdigest()[:16]


def derive_budget(row: Any, now: datetime, compute_budget: float, llm_budget: float) -> dict[str, Any]:
    """Turn a ``budget_summary_sql`` row (used_ocpu_hours, used_cost, llm_calls, llm_cost,
    last_budget_entry_at, last_llm_entry_at) into remaining / projected-overrun percentages.

    A ledger with no entry at all is reported as ``known=False`` (unknown, never "100 % remaining")."""
    used_cost = _f(_row_get(row, 1, "used_cost")) or 0.0
    llm_cost = _f(_row_get(row, 3, "llm_cost")) or 0.0
    last_entry = _row_get(row, 4, "last_budget_entry_at")
    if last_entry in (None, ""):
        return {"known": False, "remaining_pct": None, "projected_overrun_pct": None, "llm_remaining_pct": None}
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    days_in_month = calendar.monthrange(now.year, now.month)[1]
    days_elapsed = max((now - month_start).total_seconds() / 86400.0, 0.5)
    projected = used_cost / days_elapsed * days_in_month
    remaining = max(0.0, (1.0 - used_cost / compute_budget) * 100.0) if compute_budget > 0 else None
    overrun = max(0.0, (projected / compute_budget - 1.0) * 100.0) if compute_budget > 0 else None
    llm_remaining = max(0.0, (1.0 - llm_cost / llm_budget) * 100.0) if llm_budget > 0 else None
    r6 = lambda v: None if v is None else round(v, 6)  # noqa: E731
    return {"known": True, "remaining_pct": r6(remaining), "projected_overrun_pct": r6(overrun),
            "llm_remaining_pct": r6(llm_remaining), "used_cost": used_cost, "llm_cost": llm_cost}


def _pipeline_class(name: str) -> str | None:
    head = name.lower()
    for sep in ("_", ".", "-", " "):
        if sep in head:
            head = head.split(sep, 1)[0]
            break
    return head if head in PIPELINE_CLASSES else None


def _cluster_actual(c: dict) -> dict:
    """Read the cluster body as the Workbench REST API returns it: workerConfig.{minWorkerCount,maxWorkerCount,workerShape},
    autoTerminationMinutes, state. Legacy/guessed keys kept as fallbacks."""
    wc = c.get("workerConfig") or {}
    scale = c.get("autoScale") or c.get("autoscale") or {}
    return {
        "min_workers": wc.get("minWorkerCount", c.get("minWorkers", scale.get("minWorkers", c.get("numWorkers")))),
        "max_workers": wc.get("maxWorkerCount", c.get("maxWorkers", scale.get("maxWorkers", c.get("numWorkers")))),
        "auto_terminate_min": c.get("autoTerminationMinutes", c.get("autoStopInMinutes", c.get("autoTerminateMinutes"))),
        "shape": wc.get("workerShape") or c.get("workerShape") or c.get("workerNodeShape"),
        "state": c.get("state") or c.get("lifecycleState"),
    }


def action_from_json(action_json: Any) -> Action:
    """Rebuild an Action from approvals.action_json (a JSON string, or an already-parsed dict)."""
    body = json.loads(action_json) if isinstance(action_json, (str, bytes)) else action_json
    if not isinstance(body, dict) or not body.get("kind") or body.get("target") in (None, ""):
        raise ValueError("action_json needs kind and target")
    params = body.get("params") or {}
    if not isinstance(params, dict):
        raise ValueError("action_json.params must be an object")
    return Action(str(body["kind"]), str(body["target"]), params,
                  previous_value=body.get("previous_value"), reversible=bool(body.get("reversible", True)))


def run_status(run: dict) -> str:
    """The run's state, upper-cased. Job runs carry ``state`` as an object (``{"status": "RUNNING", ...}``) on the
    Workbench REST API and as a plain string in older or scripted rows; both are read (same rule as AidpIO.run_status)."""
    st = run.get("state")
    if isinstance(st, dict):
        return str(st.get("status") or st.get("lifecycleState") or "").upper()
    return str(st or run.get("lifecycleState") or run.get("status") or "").upper()


def _run_cluster_key(run: dict) -> str | None:
    for k in ("clusterKey", "clusterId", "cluster_id", "cluster_key"):
        if run.get(k):
            return str(run[k])
    cl = run.get("cluster")
    if isinstance(cl, dict) and (cl.get("key") or cl.get("id")):
        return str(cl.get("key") or cl.get("id"))
    return None


# --------------------------------------------------------------------------- 5.6 step 2: context
def build_context(io: Any, store: Any, now: datetime, kv: dict | None = None, notes: list[str] | None = None) -> TickContext:
    """One budget read (cached fallback, explicit unknown), cluster states, 24 h failures, active runs,
    unconsumed wake events."""
    from . import ledger

    env = _env_of(io)
    ops = env.ops
    notes = notes if notes is not None else []
    kv = dict(kv or {})
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    compute_budget = float(kv.get("monthly_compute_budget") or DEFAULT_COMPUTE_BUDGET)
    llm_budget = float(kv.get("monthly_llm_budget") or DEFAULT_LLM_BUDGET)

    remaining = overrun = llm = None
    source = "unknown"
    try:
        rows = store.run_sql(ledger.budget_summary_sql(ops, month_start.isoformat()))
        b = derive_budget(rows[0], now, compute_budget, llm_budget) if rows else {"known": False}
        if b["known"]:
            remaining, overrun, llm = b["remaining_pct"], b["projected_overrun_pct"], b["llm_remaining_pct"]
            source = "ledger"
            kv["last_known_budget"] = {"remaining_pct": remaining, "projected_overrun_pct": overrun,
                                       "llm_remaining_pct": llm, "as_of": now.isoformat()}
        else:
            notes.append("budget: ledger has no entries yet (not read as zero spend)")
    except Exception as e:  # noqa: BLE001
        notes.append(f"budget: ledger read failed ({type(e).__name__}: {e})")
    if source != "ledger":
        cached = kv.get("last_known_budget")
        if isinstance(cached, dict) and cached.get("remaining_pct") is not None:
            remaining, overrun, llm = (_f(cached.get("remaining_pct")), _f(cached.get("projected_overrun_pct")),
                                       _f(cached.get("llm_remaining_pct")))
            source = "cached"
            notes.append(f"budget: using cached value from {cached.get('as_of')}")
        else:
            source = "unknown"
            notes.append("budget: unknown (no ledger value, no cache) -> at most low_compute, never paused")

    cluster_states: dict[str, str] = {}
    managed = [str(k) for k in (kv.get("managed_clusters") or [env.cluster_id])]
    for key in managed:
        try:
            c = io.get_cluster(key)
            cluster_states[key] = str(c.get("state") or c.get("lifecycleState") or "UNKNOWN")
        except Exception as e:  # noqa: BLE001
            cluster_states[key] = "UNKNOWN"
            notes.append(f"cluster {key}: get_cluster failed ({type(e).__name__})")

    # active runs per managed cluster. A cluster has an entry only when the run list was read: the planner and the
    # gate (safety.active_runs) both treat a missing entry as unknown, and unknown is never idle.
    failures: list[dict] = []
    active_runs: dict[str, int] = {}
    try:
        runs = list(io.list_recent_runs(hours=24))
        # the recent list is one page of history; active runs are also asked for by status, so a run that started
        # before that page still counts (an io without the status query, such as a test fake, has only the page)
        ask_active = getattr(io, "list_active_runs", None)
        still_active = list(ask_active()) if callable(ask_active) else []
        counts = {k: 0 for k in managed}
        unrecognised: set[str] = set()
        seen: set[str] = set()
        for r in [*still_active, *runs]:
            state = run_status(r)
            if state in _FAILED_STATES:
                failures.append(r)
            elif state not in _DONE_STATES:
                rk = str(r.get("key") or r.get("id") or id(r))
                if rk in seen:
                    continue   # the same run from both lists
                seen.add(rk)
                if state not in _RUNNING_STATES:
                    unrecognised.add(state or "(empty)")
                ck = _run_cluster_key(r)
                for k in ([ck] if ck else managed):  # unknown cluster -> count against every managed one
                    counts[k] = counts.get(k, 0) + 1
        if unrecognised:
            notes.append(f"runs: state(s) {sorted(unrecognised)} not recognised; counted as active")
        # a drafting pass runs in a kernel session, which is not a job run: the run that launched it left a mark in
        # the state, and while that mark is live the pass counts as a run on its cluster
        for p in _live_draft_passes(kv):
            if str(p.get("cluster")) in counts:
                counts[str(p["cluster"])] += 1
                notes.append(f"runs: a drafting pass is running on cluster {p['cluster']} (its mark counts until "
                             f"{str(p.get('until'))[:16]}); it counts as an active run, so the cluster is not stopped or "
                             "resized under it")
        active_runs = counts
    except Exception as e:  # noqa: BLE001
        active_runs = {}
        notes.append(f"runs: run list read failed ({type(e).__name__}); active runs unknown, "
                     "no cluster is treated as idle this tick")
    kv["active_runs"] = active_runs
    if kv.get(KV_DRAFTING_PASSES) is not None:
        kv[KV_DRAFTING_PASSES] = _live_draft_passes(kv)          # marks whose time is up go

    wake: list[dict] = []
    try:
        rows = store.run_sql(f"SELECT event_id, source, reason, pipeline, payload FROM {ops}.wake_events "
                             f"WHERE consumed_by_tick IS NULL ORDER BY created_at")
        for r in rows:
            wake.append({"event_id": _row_get(r, 0, "event_id"), "source": _row_get(r, 1, "source"),
                         "reason": _row_get(r, 2, "reason"), "pipeline": _row_get(r, 3, "pipeline"),
                         "payload": _row_get(r, 4, "payload")})
    except Exception as e:  # noqa: BLE001
        notes.append(f"wake_events: read failed ({type(e).__name__})")

    return TickContext(now_utc=now, budget_remaining_pct=remaining, projected_overrun_pct=overrun,
                       llm_remaining_pct=llm, budget_source=source, cluster_states=cluster_states,
                       recent_failures=failures, wake_events=wake, kv=kv)


# --------------------------------------------------------------------------- 5.6 step 4: plan
def plan_actions(ctx: TickContext, tier: str, policy_rows: list[dict], io: Any) -> list[Action]:
    """Desired (policy row for the tier) vs actual (cluster bodies, job bodies) -> diff list.

    Cluster worker bounds / auto-terminate are planned as ``cluster_update``; idle ACTIVE clusters at
    tiers whose policy allows only one worker are planned as ``cluster_stop``. Cadence and disable
    changes are planned with ``params.requires_schedule_body=True`` because the live job schedule body
    is unknown: they are gated and recorded but not executed until the body is confirmed."""
    from . import tiers

    actions: list[Action] = []
    budget_unknown = ctx.budget_source == "unknown"
    protected = set(ctx.kv.get("sla_protected_jobs") or [])
    cluster_policy = next((tiers.policy_for(tier, pc, policy_rows) for pc in PIPELINE_CLASSES
                           if tiers.policy_for(tier, pc, policy_rows)), None)

    for key, state in ctx.cluster_states.items():
        if not cluster_policy:
            break
        try:
            c = io.get_cluster(key)
        except Exception:  # noqa: BLE001
            continue
        actual = _cluster_actual(c)
        want = {k: cluster_policy.get(k) for k in ("min_workers", "max_workers", "auto_terminate_min")}
        want = {k: v for k, v in want.items() if v is not None}
        if want and any(actual.get(k) != v for k, v in want.items()):
            params = dict(want)
            if actual.get("shape"):
                params["shape"] = actual["shape"]
            actions.append(Action("cluster_update", key, params,
                                  previous_value={k: actual.get(k) for k in ("min_workers", "max_workers", "auto_terminate_min")},
                                  reversible=True))
        stop_idle = cluster_policy.get("stop_idle", cluster_policy.get("max_workers", 99) <= 1)
        idle = (ctx.kv.get("active_runs") or {}).get(key) == 0   # no entry = unknown, which is not idle
        if stop_idle and str(state).upper() == "ACTIVE" and idle:
            actions.append(Action("cluster_stop", key, {"reason": f"idle at tier {tier}"},
                                  previous_value={"state": state}, reversible=True))

    try:
        jobs = io.list_jobs()
    except Exception:  # noqa: BLE001
        jobs = []
    for j in jobs:
        name = str(j.get("name") or j.get("displayName") or "")
        key = str(j.get("key") or j.get("id") or name)
        pclass = _pipeline_class(name)
        pol = tiers.policy_for(tier, pclass, policy_rows) if pclass else None
        if not pol:
            continue
        sla = name in protected or key in protected or bool(j.get("sla_protected"))
        schedule = j.get("schedule") if isinstance(j.get("schedule"), dict) else {}
        current_cron = schedule.get("cron") or schedule.get("quartzCronExpression")
        enabled = pol.get("enabled", True)
        if enabled and pol.get("cron") and pol["cron"] != current_cron:
            actions.append(Action("job_update_schedule", key,
                                  {"cron": pol["cron"], "enabled": True, "sla_protected": sla, "requires_schedule_body": True,
                                   "job_name": name},
                                  previous_value={"schedule": j.get("schedule")}, reversible=True))
        if not enabled and tier == "paused" and not budget_unknown:
            actions.append(Action("job_disable", key,
                                  {"enabled": False, "sla_protected": sla, "reason": "tier paused",
                                   "requires_schedule_body": True, "job_name": name},
                                  previous_value={"schedule": j.get("schedule")}, reversible=True))
    return actions


# --------------------------------------------------------------------------- 5.6: the tick
HEARTBEAT_FILE = "/Workspace/Shared/nightshift/nightshift_heartbeat.py"   # what the scheduled job runs; the pass does not read it
DRAFT_PASS_TIMEOUT_S = 3600
REPO_ROOT = Path(__file__).resolve().parents[1]


def bundle_sources(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """The heartbeat and every package module as text, from the repo copy. The kernel cell writes them to a private
    temp dir and executes only from there, so nothing on the actuator path is imported or exec'd from the shared
    workspace folder (which anyone with write access to Shared/ could change between deploy and run)."""
    src: dict[str, str] = {}
    hb = repo_root / "jobs" / "nightshift_heartbeat.py"
    if hb.exists():
        src["nightshift_heartbeat.py"] = hb.read_text(encoding="utf-8")
    for f in sorted((repo_root / "nightshift").glob("*.py")):
        src[f"pkg/nightshift/{f.name}"] = f.read_text(encoding="utf-8")
    return src


def statement_sha(statement: Any) -> str:
    return hashlib.sha256(str(statement).strip().encode("utf-8")).hexdigest()


def select_draft_work(store: Any, ops: str, watched: list[dict], now: datetime, hours: int = 24,
                      cap: int = 3) -> tuple[list[dict], list[str]]:
    """Which watched entries the drafting pass hands to the heartbeat: those with no settled verdict in the window
    (to be graded) and those whose latest verdict is silent_wrong with no live replay_safe draft and room under the
    daily cap (to be drafted). The heartbeat re-applies every check before a model call; this only avoids starting
    a kernel run that would do nothing."""
    notes: list[str] = []
    entries = [w for w in watched if isinstance(w, dict) and w.get("statement") and w.get("table")]
    if not entries:
        return [], ["draft pass: no watched statements"]
    graded = {str(_row_get(r, 0, "statement_sha256")) for r in store.run_sql(ledger_mod().graded_statements_sql(ops, hours, now))}
    needing = {str(_row_get(r, 0, "statement_sha256")) for r in store.run_sql(ledger_mod().statements_needing_draft_sql(
        ops, hours, now, cap, at_execution=ledger_mod().ledger_is_live(store)))}
    work: list[dict] = []
    for w in entries:
        sha = statement_sha(w["statement"])
        if sha not in graded:
            work.append(w)
            notes.append(f"draft pass: {w['table']} has no verdict in {hours} h; grading first")
        elif sha in needing:
            work.append(w)
            notes.append(f"draft pass: {w['table']} silently wrong with no live draft; drafting")
    if not work:
        notes.append("draft pass: nothing to draft (every silently wrong statement already has a live draft or is at its daily cap)")
    return work, notes


def ledger_mod():
    from . import ledger
    return ledger


def heartbeat_kernel_code(work: list[dict], sources: dict[str, str] | None = None, job_name: str = "nightshift_actuator",
                          reuse_hours: int = 24, attempts: int = 1, budget_s: int = DRAFT_PASS_TIMEOUT_S,
                          ops: str | None = None, tier: str | None = None) -> str:
    """The cell the actuator runs in the kernel: the heartbeat, in draft-only mode on the pass's watch list, reusing a
    verdict the scheduled job produced inside `reuse_hours`. Same code path as the job, same gate. The heartbeat
    source, the package modules and the watch list all travel inside the cell; the kernel writes them to a private
    temp dir on the driver, imports the package from there (NS_PKG) and execs the heartbeat text it was given.

    The kernel has its own environment, so the settings that decide where the heartbeat writes and whose approvals it
    drains travel with the cell too: `ops` (the ledger this tick used) and the actuator's KERNEL_FORWARDED_ENV. A
    setting the actuator does not have is left as the kernel has it.

    `tier` is the actuator's own tier. The heartbeat keeps no state and would otherwise take its tier from one budget
    reading, so a pass launched while the actuator is `critical` or `paused` would draft. NS_TIER is always set,
    because the kernel keeps its environment from one cell to the next: empty means the heartbeat reads the budget."""
    sources = bundle_sources() if sources is None else sources
    if "nightshift_heartbeat.py" not in sources:
        raise ValueError("the source bundle has no heartbeat")
    knobs = {"NS_FORCE_TICK": "1", "NS_DRAFT_ONLY": "1", "NS_REUSE_VERDICT_H": str(reuse_hours),
             "NS_DRAFT_ATTEMPTS": str(attempts), "NS_JOB_NAME": job_name, "NS_TASK_BUDGET_S": str(budget_s),
             "NS_TIER": tier or "",
             **({"NS_OPS": ops} if ops else {}),
             **{name: os.environ[name] for name in KERNEL_FORWARDED_ENV if os.environ.get(name)}}
    return (
        "import json, os, shutil, sys, tempfile\n"
        "sys.dont_write_bytecode = True\n"
        f"_src = json.loads({json.dumps(json.dumps(sources, sort_keys=True))})\n"
        "_dir = tempfile.mkdtemp(prefix='nightshift_actuator_')\n"
        "for _rel, _text in _src.items():\n"
        "    _path = os.path.join(_dir, *_rel.split('/'))\n"
        "    os.makedirs(os.path.dirname(_path), exist_ok=True)\n"
        "    open(_path, 'w', encoding='utf-8').write(_text)\n"
        "_watch = os.path.join(_dir, 'watch.json')\n"
        f"open(_watch, 'w', encoding='utf-8').write({json.dumps(json.dumps(work))})\n"
        f"os.environ.update({json.dumps(knobs)})\n"
        "os.environ['NS_PKG'] = os.path.join(_dir, 'pkg')\n"
        "os.environ['NS_WATCHED'] = _watch\n"
        "for _m in [k for k in sys.modules if k.split('.')[0] == 'nightshift']:\n"
        "    del sys.modules[_m]\n"
        "try:\n"
        "    exec(compile(_src['nightshift_heartbeat.py'], os.path.join(_dir, 'nightshift_heartbeat.py'), 'exec'))\n"
        "finally:\n"
        "    shutil.rmtree(_dir, ignore_errors=True)\n"
    )


def parse_heartbeat_output(result: Any) -> tuple[dict | None, list[dict]]:
    """The printed tick summary (the last line holding "tick_id") and the event lines, from a kernel result."""
    texts: list[str] = []
    if isinstance(result, dict):
        for o in result.get("outputs") or []:
            if isinstance(o, dict) and isinstance(o.get("text"), str):
                texts.append(o["text"])
        if isinstance(result.get("text"), str):
            texts.append(result["text"])
    summary, events = None, []
    for line in "\n".join(texts).splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except Exception:  # noqa: BLE001
            continue
        if "event" in obj:
            events.append(obj)
        elif "tick_id" in obj:
            summary = obj
    return summary, events


def run_draft_pass(io: Any, store: Any, ops: str, watched: list[dict], now: datetime, notes: list[str],
                   timeout_s: int = DRAFT_PASS_TIMEOUT_S, tier: str | None = None) -> dict[str, Any]:
    """Grade what is ungraded and draft what is silently wrong, by running the heartbeat in the actuator's kernel
    session (the session that can call ai_generate). Returns a small report; details go to notes. The heartbeat gets
    a budget 300 s below the client deadline so it stops starting replays and writes its own tick row in time, and it
    runs at `tier`, the actuator's (None: it reads the budget itself)."""
    work, sel_notes = select_draft_work(store, ops, watched, now)
    notes.extend(sel_notes)
    report: dict[str, Any] = {"entries": len(work), "tables": [w["table"] for w in work]}
    if not work:
        return report
    sources = bundle_sources()
    report["sources"] = len(sources)
    t0 = time.time()
    try:
        io.draft_kernel_entered = True      # from here on something may be running on the cluster
    except Exception:  # noqa: BLE001
        pass
    result = io.run_code(heartbeat_kernel_code(work, sources, budget_s=max(600, timeout_s - 300), ops=ops, tier=tier),
                         timeout=timeout_s)
    summary, events = parse_heartbeat_output(result)
    report["seconds"] = round(time.time() - t0, 1)
    report["events"] = [e.get("event") for e in events]
    status = str(result.get("status") or "").lower() if isinstance(result, dict) else ""
    err = result.get("error") if isinstance(result, dict) else None
    report["kernel_status"] = status or None
    if status in ("pending", "timeout", "timed_out"):
        report["error"] = f"client deadline ({timeout_s} s) reached before the heartbeat finished; the kernel session is left open so it can finish and write its own tick row"
        notes.append("draft pass: " + report["error"])
        io.keep_session = True   # closing the session would kill the heartbeat mid-replay (AidpIO.close honours this)
    if err:
        msg = f"{err.get('ename')}: {str(err.get('evalue'))[:300]}" if isinstance(err, dict) else str(err)[:300]
        report["error"] = msg
        notes.append(f"draft pass: the heartbeat run raised {msg}")
    if summary is None:
        if "error" not in report:
            report["error"] = "the heartbeat run printed no summary line"
            notes.append("draft pass: the heartbeat run printed no summary line (status " + (status or "unknown") + ")")
        report["summary"] = None
        return report
    report["summary"] = {k: summary.get(k) for k in ("tick_id", "job", "sandbox", "sandbox_dropped", "result", "elapsed_s")}
    report["verdicts"] = summary.get("replay_verdicts")
    for v in summary.get("replay_verdicts") or []:
        if not isinstance(v, dict):
            continue
        d = v.get("drafting") or {}
        made = [a for a in d.get("attempts", []) if isinstance(a, dict)]
        opened = d.get("approval_opened")
        notes.append(f"draft pass: {v.get('table')} {v.get('verdict')}"
                     + (f"; {len(made)} draft(s), " + ", ".join(str(a.get('verdict') or a.get('validation') or a.get('error', ''))[:40] for a in made) if made else "")
                     + (f"; approval opened {d.get('attempts', [{}])[-1].get('approval_id')}" if opened else "")
                     + (f"; skipped: {d.get('skipped')}" if d.get("skipped") else ""))
    return report


def tick(io: Any, store: Any, now: datetime | None = None, dry_run: bool = True,
         rules: list[Rule] | None = None, policy_rows: list[dict] | None = None,
         kv_store: KVStore | None = None, draft: bool = False, watched: list[dict] | None = None,
         resume: bool = False) -> TickReport:
    """One actuator tick. The run holds its state store from start to end (``hold``, when the store has one), so two
    runs on one state never overlap; ``StateBusy`` when another run has it. The hold ends before the drafting pass,
    which can run for most of an hour and touches no state."""
    kv_store = kv_store or default_kv_store(_env_of(io))
    held = contextlib.ExitStack()
    hold = getattr(kv_store, "hold", None)
    if hold is not None:
        held.enter_context(hold())
    try:
        return _tick(io, store, now, dry_run, rules, policy_rows, kv_store, draft, watched, resume, held.close)
    finally:
        held.close()


def _tick(io: Any, store: Any, now: datetime | None, dry_run: bool, rules: list[Rule] | None,
          policy_rows: list[dict] | None, kv_store: KVStore, draft: bool, watched: list[dict] | None,
          resume: bool, release: Callable[[], None]) -> TickReport:
    from . import gate, ledger, tiers

    now = now or datetime.now(timezone.utc)
    started = time.monotonic()      # with ``now``, the time it is when an approval is claimed further down
    env = _env_of(io)
    ops = env.ops
    if hasattr(io, "dry_run"):
        io.dry_run = dry_run
    tick_id = compute_tick_id(now, env.workspace_id, dry_run=dry_run)
    notes: list[str] = []
    if _state_lock_off() and hasattr(kv_store, "hold"):
        notes.append("state: NS_STATE_LOCK=off, this run does not hold the state file; run one actuator at a time")
    if resume:
        # before the replay check: an approval given in a window that already ticked is kept for the next tick
        _approve_resume(kv_store, store, ops, notes)

    # idempotent replay: a recorded tick_id means this 30-minute window already ran in this mode (a dry run and an
    # applying run each have their own key; a tick the earlier version recorded under its one key counts for its mode)
    recorded = f"replay: {'dry-run' if dry_run else 'applying'} tick already recorded for this window"
    legacy_id = legacy_tick_id(now, env.workspace_id)
    already = False
    try:
        already = _already_ticked(store, ops, tick_id, legacy_id, dry_run)
    except Exception as e:  # noqa: BLE001
        notes.append(f"replay check failed ({type(e).__name__}); continuing")
    state: dict[str, Any] = {}
    kept_written = False
    if already:
        # this run does not tick, but an outcome an earlier run left in the state (its ledger went away with the
        # cluster it stopped) is written all the same: the run holds the state, the ledger is in reach, and the next
        # window may be a long way off. Nothing is asked of the platform here
        state = kv_store.load()
        if state.get(KV_UNRECORDED_OUTCOMES):
            said = len(notes)
            _write_unrecorded_outcomes(store, ops, env.ops_qualified, env.workspace_id, state, notes)
            kept_written = any("is now written to the ledger" in n for n in notes[said:])
            kv_store.save(state)
    if already and draft:
        # the pass does not depend on the window key (the heartbeat it launches salts its own tick id); it runs at
        # the tier the actuator's last tick ended with. Outside the check above: a failure here must not be taken
        # for a failed check and let the half hour tick a second time
        notes.append(f"{recorded}; drafting pass only")
        last_tier = _previous_tier(state, store, ops)
        return TickReport(tick_id, "unchanged", None, dry_run=dry_run, notes=notes,
                          draft=_marked_draft_pass(io, store, ops, watched or [], now, notes, last_tier,
                                                   kv_store, state, env.cluster_id, release))
    if already:
        done = "nothing else done" if kept_written else "nothing done"
        return TickReport(tick_id, "unchanged", None, dry_run=dry_run, notes=[*notes, f"{recorded}; {done}"])

    # 2. context (one budget read) + 3. tier with kv persistence
    kv = kv_store.load()
    prev_tier = _previous_tier(kv, store, ops)
    ctx = build_context(io, store, now, kv=kv, notes=notes)
    _write_unrecorded_outcomes(store, ops, env.ops_qualified, env.workspace_id, ctx.kv, notes)
    window = _window_start(now).isoformat()
    counted = kv.get(KV_TIER_WINDOW) == window and bool(kv.get("prev_tier"))
    counted_source = kv.get(KV_TIER_WINDOW_SOURCE, "ledger")
    base = kv.get(KV_TIER_WINDOW_BASE)
    if not counted and kv.get("last_tick_id") == legacy_id and kv.get("prev_tier"):
        # the state is as the earlier version's tick of this half hour left it (it names that tick): that tick counted
        # this half hour's reading, though it kept no ``tier_window`` to say so and no starting state to recount from
        counted, counted_source = True, "ledger"    # a ledger reading: nothing read later in the half hour replaces it
        ctx.kv[KV_TIER_WINDOW], ctx.kv[KV_TIER_WINDOW_SOURCE] = window, counted_source
    # a better reading can take the place of the counted one only when the state says what the half hour started with
    replaces = (counted and isinstance(base, dict)
                and _SOURCE_RANK.get(ctx.budget_source, 0) > _SOURCE_RANK.get(counted_source, 0))
    if counted and not replaces:
        # one budget check per half hour: an earlier run (the other mode, or one that records no tick) counted this
        # half hour's reading, so this run takes the tier that run decided and moves no counter. The two-check rules
        # then span two half hours whatever the modes, and a run that applies acts at the tier its preview showed.
        tier = prev_tier
        took = f"tier: this half hour's budget check is already counted; this run takes the tier it decided ({tier})"
        if tier == "paused":
            # an approval is not a budget reading: when the counted check had the budget recovered for long enough
            # and only the approval was missing, it is used now
            released, lock_updates = tiers.release_resume_lock(ctx.kv)
            if released:
                tier = released
                ctx.kv.update(lock_updates)
                took = ("tier: this half hour's budget check is already counted and it allowed leaving paused; "
                        "the approved resume is used")
            else:
                took = f"{took}; {_resume_lock_note(ctx.kv)}"
        notes.append(took)
    else:
        # the tier this reading is counted from: the last tick's, or, when a better reading replaces the one an earlier
        # run of this half hour counted, the one the half hour started with
        start_tier = prev_tier
        if replaces:
            # one budget check per half hour here too: the earlier run's reading is taken back (the counters and the
            # tier return to what the half hour started with) and this one is counted in its place
            notes.append(f"tier: an earlier run this half hour counted {_SOURCE_WORDS.get(counted_source, counted_source)}; "
                         "this run's reading replaces it as the half hour's budget check")
            start_tier = base.get("prev_tier")
            ctx.kv.update({k: base.get(k) for k in _TIER_COUNTERS})
            # an approval the earlier run used up is back with the counters; one given since then is kept
            ctx.kv[tiers.KV_RESUME_APPROVED] = bool(base.get(tiers.KV_RESUME_APPROVED) or kv.get(tiers.KV_RESUME_APPROVED))
        else:
            ctx.kv[KV_TIER_WINDOW_BASE] = {"prev_tier": prev_tier, tiers.KV_RESUME_APPROVED: kv.get(tiers.KV_RESUME_APPROVED),
                                           **{k: kv.get(k) for k in _TIER_COUNTERS}}
        approval_kept = ctx.kv.get(tiers.KV_RESUME_APPROVED)
        tier, kv_updates = tiers.compute_tier(ctx, start_tier, ctx.kv)
        ctx.kv.update(kv_updates or {})
        ctx.kv[KV_TIER_WINDOW], ctx.kv[KV_TIER_WINDOW_SOURCE] = window, ctx.budget_source
        if start_tier != "paused" and approval_kept:
            notes.append("resume: an approval kept from an earlier pause is dropped (the actuator was not paused before this run)")
        if start_tier == "paused" and tier == "paused":
            notes.append(_still_paused_note(ctx.kv, ctx.budget_source))
    if ctx.budget_source == "unknown" and tier == "paused":
        notes.append("tier: budget unknown while paused; no disable actions are planned")
    llm_tier = tiers.raw_tier(ctx.llm_remaining_pct, None, ctx.budget_source)
    ctx.kv["tier"] = tier
    if prev_tier and prev_tier != tier:
        notes.append(f"tier edge: {prev_tier} -> {tier}")

    # gate plumbing (shared by the approval drain and the planned actions): decision row first, the
    # engine fails closed if the write fails
    decisions: list[Decision] = []
    decision_ids: dict[str, str] = {}
    approvals = denied = quarantined = 0

    def write_decision(decision: Decision, action: Action, provenance: str = "actuator",
                       principal: str | None = None) -> str:
        did = _sha16(tick_id, decision.action_signature, decision.decision, decision.rule_id)
        store.run_sql(ledger.insert_decision(ops, {
            "decision_id": did, "tick_id": tick_id, "action_signature": decision.action_signature,
            "action_kind": action.kind, "target": action.target,
            "args_sha256": hashlib.sha256(json.dumps(action.params, sort_keys=True, default=str).encode()).hexdigest(),
            "decision": decision.decision, "rule_id": decision.rule_id,
            "rules_evaluated": decision.evaluated_rules,
            "rules_triggered": [decision.rule_id] if decision.rule_id else [],
            "reason": decision.reason, "provenance": provenance, "principal": principal or env.config_profile,
            "latency_ms": decision.latency_ms,
        }, now=now, at_execution=ledger.ledger_is_live(store)))
        decision_ids[decision.action_signature] = did
        return did

    def audit_sink(decision: Decision, action: Action) -> None:
        # a decision written while re-checking a row a person approved is marked as such: only a decision from the
        # planning path can stand behind an approval (ledger.quarantine_trace_sql)
        rechecking = decision.action_signature in (ctx.kv.get("approved_signatures") or {})
        write_decision(decision, action, provenance=ledger.DRAIN_PROVENANCE if rechecking else "actuator")

    def decision_counter(rule_id: str, target: str, window_hours: int = 24) -> int:
        rows = store.run_sql(ledger.rate_count_sql(ops, rule_id, target, window_hours, now=now))
        return int(_row_get(rows[0], 0, "n", 0) or 0) if rows else 0

    engine = gate.PolicyEngine(rules if rules is not None else gate.default_rules(), audit_sink,
                               decision_counter=decision_counter)
    actions: list[Action] = []
    executed: list[Action] = []
    outcomes: dict[str, Any] = {}

    deferred: list[dict[str, Any]] = []     # stops of the ledger's own cluster, carried out in step 9

    def act_and_record(a: Action, did: str | None, approval: dict[str, str] | None = None) -> str:
        """6. act (dry-run aware through io) + the action row. Returns the recorded status.

        A stop of the cluster the ledger is reached through is not carried out here: once that cluster stops, nothing
        more can be written. Its row is written as ``deferred`` and the stop is asked for in step 9, after the tick
        row. ``approval`` (id and approver) is the approval the action is drained from; it is claimed and marked there
        too. A deferred stop is not in ``executed``: the tick row is written before anyone knows how the stop went."""
        if not dry_run and _is_own_cluster_stop(a, env.cluster_id):
            outcomes[a.signature] = {"deferred": DEFERRED_STOP}
            store.run_sql(ledger.insert_action(ops, {
                "tick_id": tick_id, "action_signature": a.signature, "kind": a.kind, "target": a.target,
                "params": a.params, "previous_value": a.previous_value, "reversible": a.reversible,
                "decision_id": did, "status": "deferred", "result": outcomes[a.signature], "applied_at": None,
            }, now=now))
            deferred.append({"action": a, "decision_id": did, "approval": approval})
            return "deferred"
        try:
            if a.kind == "statement_repair":
                # applying a repair means recording it as an approved runbook for the statement's owner; this is a
                # ledger write, so it is real even in dry-run, and the agent never touches anyone's job code
                outcome = _apply_statement_repair(store, ops, a, ctx.kv.get("approved_signatures", {}).get(a.signature), now)
                status = "applied"
            else:
                try:
                    outcome = _act(io, a, notes)
                    status = "planned_only" if isinstance(outcome, dict) and outcome.get("skipped") else (
                        "dry_run" if dry_run else "applied")
                except Exception as e:  # noqa: BLE001
                    # a call to the platform: ``failed`` only when it is known that it was not carried out
                    outcome, status, said = _outcome_of_error(io, a, e)
                    notes.append(said)
        except Exception as e:  # noqa: BLE001
            outcome, status = {"error": f"{type(e).__name__}: {e}"}, "failed"
            notes.append(f"act failed: {a.kind} {a.target}: {outcome['error']}")
        outcomes[a.signature] = outcome
        store.run_sql(ledger.insert_action(ops, {
            "tick_id": tick_id, "action_signature": a.signature, "kind": a.kind, "target": a.target,
            "params": a.params, "previous_value": a.previous_value, "reversible": a.reversible,
            "decision_id": did, "status": status, "result": outcome,
            "applied_at": now if status == "applied" else None,
        }, now=now))
        if status in ("applied", "dry_run"):
            executed.append(a)
        return status

    # 3b. drain approvals: expire stale rows, then execute what a human approved
    #     through the same gate. open_sigs = signatures that already have a pending/approved row;
    #     executed_sigs = signatures executed from an approval this tick; claimed_sigs = signatures behind an
    #     approval a drainer claimed and has not marked (``executing``). Planning skips all three.
    approvals_executed = 0
    open_sigs: set[str] = set()
    executed_sigs: set[str] = set()
    claimed_sigs: set[str] = set()
    try:
        store.run_sql(ledger.expire_approvals_sql(ops, now, ledger.ledger_is_live(store)))
    except Exception as e:  # noqa: BLE001
        notes.append(f"approvals: expire failed ({type(e).__name__}: {e})")
    try:
        open_sigs = {str(_row_get(r, 1, "action_signature")) for r in store.run_sql(ledger.pending_approvals_sql(ops))}
    except Exception as e:  # noqa: BLE001
        notes.append(f"approvals: pending read failed ({type(e).__name__}: {e}); duplicates possible this tick")
    try:
        claimed_sigs = {str(_row_get(r, 0, "action_signature"))
                        for r in store.run_sql(ledger.claimed_approval_signatures_sql(ops))}
    except Exception as e:  # noqa: BLE001
        notes.append(f"approvals: claimed read failed ({type(e).__name__}: {e}); duplicates possible this tick")
    try:
        approved_rows = list(store.run_sql(ledger.approved_unexecuted_sql(ops, now, ledger.ledger_is_live(store))))
    except Exception as e:  # noqa: BLE001
        approved_rows = []
        notes.append(f"approvals: approved read failed ({type(e).__name__}: {e}); nothing drained")
    # the latest replay verdict per statement hash, for verify.replay_required (fails closed when this read fails)
    try:
        ctx.kv["replay_verdicts"] = {str(_row_get(r, 0, "statement_sha256")): {"verdict": _row_get(r, 1, "verdict"),
                                                                                 "age_hours": float(_row_get(r, 2, "age_hours") or 0.0)}
                                     for r in store.run_sql(ledger.latest_replay_verdicts_sql(ops, 24, now))}
    except Exception as e:  # noqa: BLE001
        ctx.kv["replay_verdicts"] = {}
        notes.append(f"replay verdicts: read failed ({type(e).__name__}: {e}); repairs will be denied this tick")
    approved_sigs: dict[str, str] = {}
    for r in approved_rows:
        aid = str(_row_get(r, 0, "approval_id"))
        sig = str(_row_get(r, 1, "action_signature"))
        by = str(_row_get(r, 3, "approved_by") or "unknown")
        try:
            a = action_from_json(_row_get(r, 2, "action_json"))
        except Exception as e:  # noqa: BLE001
            notes.append(f"approval {aid}: action_json unreadable ({type(e).__name__}: {e}); marked failed")
            store.run_sql(ledger.mark_approval_sql(ops, aid, "failed", note=f"BAD_ACTION_JSON: {e}", now=now))
            continue
        if a.signature != sig:
            notes.append(f"approval {aid}: action_json does not match action_signature; marked failed")
            store.run_sql(ledger.mark_approval_sql(ops, aid, "failed", note="SIGNATURE_MISMATCH", now=now))
            continue
        if sig in claimed_sigs:
            # a second approval for an action whose first approval is still claimed (a ledger can hold such a pair:
            # an earlier version opened one each tick). Executing it would send the request again while nobody knows
            # how the first went; it waits until the first is marked or expires
            open_sigs.add(sig)
            notes.append(f"approval {aid}: another approval for the same {a.kind} on {a.target} was claimed and is still "
                         "executing (it is being carried out, or its outcome is not known); left approved, not executed")
            continue
        # the same checks the in-cluster drain applies before the gate: an approvable kind, a quarantine this gate
        # recorded for this exact action, a person as approver, and the NS_APPROVERS allowlist for control-plane kinds
        from .drain import approval_problem, claim_approval, new_claim  # local import: drain imports this module
        _allow = [x for x in os.environ.get("NS_APPROVERS", "").split(",") if x.strip()]
        blocked = approval_problem(store, ops, engine, a, aid, by, _allow or None, now=now)
        if blocked:
            rule, problem, terminal = blocked
            if terminal:
                # not the gate's own row: it never counts as an open approval, so it cannot hold up planning
                notes.append(f"approval {aid}: {rule}: {problem}; marked failed")
                store.run_sql(ledger.mark_approval_sql(ops, aid, "failed", note=f"{rule}: {problem}", now=now))
            else:
                open_sigs.add(sig)
                notes.append(f"approval {aid}: {rule}: {problem}; left approved, not executed")
                store.run_sql(ledger.mark_approval_sql(ops, aid, "approved", note=f"DENIED_ON_EXECUTE {rule}: {problem}", now=now))
            continue
        open_sigs.add(sig)
        approved_sigs[sig] = by
        ctx.kv["approved_signatures"] = dict(approved_sigs)
        d = engine.evaluate(a, ctx)
        if dry_run and a.kind != "statement_repair" and d.decision in ("quarantine", "allow"):
            # a dry-run tick shows what it would do and leaves the approval for a tick that applies: it writes no
            # allow-by-approval decision, takes no claim and does not mark the row (a repair is a ledger write and
            # is real in either mode)
            actions.append(a)
            decisions.append(d)
            notes.append(f"approval {aid}: dry run; {a.kind} on {a.target} would be executed (approved by {by}); left approved")
            continue
        if d.decision == "allow":
            # the gate no longer quarantines this action (the state it was held for has changed); the approval is
            # still what authorises it, so the decision row says so
            notes.append(f"approval {aid}: the gate allows {a.kind} on {a.target} without a quarantine now; executed under the approval by {by}")
        if d.decision == "quarantine":
            # the quarantine rule still fires; the human approval is what lifts it (deny rules still deny)
            d = Decision(sig, "allow", d.rule_id, f"APPROVED_BY:{by}", evaluated_rules=d.evaluated_rules,
                         latency_ms=d.latency_ms)
            try:
                write_decision(d, a, provenance="approval", principal=by)
            except Exception as e:  # noqa: BLE001
                d = Decision(sig, "deny", d.rule_id, "AUDIT_WRITE_FAILED", evaluated_rules=d.evaluated_rules)
                notes.append(f"approval {aid}: allow-by-approval row could not be written ({type(e).__name__})")
        actions.append(a)
        decisions.append(d)
        if d.decision != "allow":
            notes.append(f"approval {aid}: re-evaluation denied ({d.rule_id} {d.reason}); left approved, not executed")
            store.run_sql(ledger.mark_approval_sql(ops, aid, "approved", note=f"DENIED_ON_EXECUTE {d.rule_id}: {d.reason}", now=now))
            continue
        if not dry_run and _is_own_cluster_stop(a, env.cluster_id):
            # carried out in step 9, and claimed there, right before the stop is asked for: a tick that fails on the
            # way leaves the approval as the person left it, for the next tick
            act_and_record(a, decision_ids.get(sig), approval={"id": aid, "by": by})
            executed_sigs.add(sig)
            notes.append(f"approval {aid}: {a.kind} on {a.target} is carried out after this tick's records are written "
                         f"(approved by {by})")
            continue
        claim = new_claim(tick_id, aid)
        claimed, why = claim_approval(store, ops, aid, claim, now, started)
        if not claimed:
            notes.append(f"approval {aid}: {why}; not executed here")
            continue
        # from here on this drainer holds the row: every write names its claim, so it can only touch its own
        status = act_and_record(a, decision_ids.get(sig))
        if status == "failed":
            store.run_sql(ledger.mark_approval_sql(ops, aid, "failed", note=str(outcomes[sig].get("error")), now=now, claim=claim))
        elif status == "unconfirmed":
            # nobody knows whether the action ran, so the approval is neither executed nor failed: it stays claimed
            # and expires, as after a run that died with the claim
            notes.append(f"approval {aid}: whether the {a.kind} on {a.target} was carried out is not known; the approval "
                         "is left claimed and expires")
        elif status == "planned_only":
            notes.append(f"approval {aid}: {a.kind} on {a.target} still planned only; left approved")
            store.run_sql(ledger.mark_approval_sql(ops, aid, "approved", note=f"PLANNED_ONLY: {outcomes[sig].get('skipped')}", now=now, claim=claim))
        else:
            store.run_sql(ledger.mark_approval_sql(ops, aid, "executed", note=f"{status} by tick {tick_id[:12]}", now=now, claim=claim))
            approvals_executed += 1
            executed_sigs.add(sig)
            notes.append(f"approval {aid}: executed {a.kind} on {a.target} ({status}, approved by {by})")
    ctx.kv.pop("approved_signatures", None)

    # 4. plan
    policy_rows = policy_rows if policy_rows is not None else tiers.default_policy_rows()
    planned = plan_actions(ctx, tier, policy_rows, io)

    # skip what an approval already covers (executed this tick, or still pending/approved)
    candidates: list[Action] = []
    for a in planned:
        if a.signature in executed_sigs:
            notes.append(f"plan: {a.kind} on {a.target} executed from an approval this tick; not re-planned")
        elif a.signature in open_sigs:
            notes.append(f"plan: {a.kind} on {a.target} awaiting approval; not re-planned (sig {a.signature[:12]})")
        elif a.signature in claimed_sigs:
            # a second approval would let a person authorise a second request while the first one's outcome is open
            notes.append(f"plan: {a.kind} on {a.target} has an approval that was claimed and is still executing (it is being "
                         f"carried out, or its outcome is not known); not re-planned until that approval is marked or "
                         f"expires (sig {a.signature[:12]})")
        else:
            candidates.append(a)

    # loop guard: the same signature planned by three applying ticks in a row -> stop re-applying. The count is of
    # applying ticks that planned it, whatever the gate then decided, except a refusal because the cluster is busy
    # (safety.active_runs, step 5): that tick waited, it did not try. A dry run reads the count, so it shows what a
    # run with --apply would do, and leaves it as it is, because a preview is not an attempt
    streak: dict[str, int] = {k: int(v) for k, v in (ctx.kv.get("sig_streak") or {}).items()}
    gated: list[Action] = []
    for a in candidates:
        if streak.get(a.signature, 0) >= LOOP_GUARD_TICKS - 1:
            notes.append(f"loop guard: {a.kind} on {a.target} was planned by the last {LOOP_GUARD_TICKS - 1} applying "
                         f"ticks and is still planned; not re-applied, incident recommended (sig {a.signature[:12]})")
            continue
        gated.append(a)
    if not dry_run:
        ctx.kv["sig_streak"] = {a.signature: streak.get(a.signature, 0) + 1 for a in candidates}
    actions.extend(gated)

    # 5. gate the planned actions: execute only allow; approvals for quarantine
    for a in gated:
        d = engine.evaluate(a, ctx)
        decisions.append(d)
        did = decision_ids.get(a.signature)
        if d.decision == "quarantine":
            quarantined += 1
            if a.signature in open_sigs:
                notes.append(f"quarantine: {a.kind} on {a.target} already has an open approval; not re-opened")
                continue
            store.run_sql(ledger.insert_approval(ops, {
                "tick_id": tick_id, "action_signature": a.signature, "decision_id": did,
                "action_json": {"kind": a.kind, "target": a.target, "params": a.params,
                                "previous_value": a.previous_value, "reversible": a.reversible},
                "note": f"{d.rule_id}: {d.reason}", "expires_at": now + timedelta(hours=24),
                "status": "pending",
            }, now=now, at_execution=ledger.ledger_is_live(store)))
            approvals += 1
            open_sigs.add(a.signature)
            continue
        if d.decision != "allow":
            denied += 1
            notes.append(f"denied: {a.kind} {a.target}: {d.rule_id} {d.reason}")
            if d.rule_id == "safety.active_runs" and not dry_run:
                # runs (or a drafting pass) on the cluster: the action waits for them. Waiting is not one of the
                # attempts the loop guard counts, or the guard would refuse the action once the cluster is free
                waited = dict(ctx.kv.get("sig_streak") or {})
                if streak.get(a.signature, 0):
                    waited[a.signature] = streak[a.signature]
                else:
                    waited.pop(a.signature, None)
                ctx.kv["sig_streak"] = waited
            continue
        act_and_record(a, did)

    # 7. persist: consume wake events, save kv, then the tick row LAST (idempotent replay key)
    wake_consumed = 0
    if ctx.wake_events:
        store.run_sql(ledger.consume_wake_events_sql(ops, tick_id, now=now))
        wake_consumed = len(ctx.wake_events)
    if not planned:
        empty = int(ctx.kv.get("empty_diffs", 0)) + 1
        ctx.kv["empty_diffs"] = empty
        if empty >= 3:
            ctx.kv["sleep_until"] = (now + timedelta(hours=min(2 * (empty - 2), 6))).isoformat()
    else:
        ctx.kv["empty_diffs"] = 0
        ctx.kv["sleep_until"] = None
    ctx.kv["prev_tier"] = tier
    ctx.kv["last_tick_id"] = tick_id
    kv_store.save(ctx.kv)
    store.run_sql(ledger.insert_tick(ops, {
        "tick_id": tick_id, "started_at": now, "finished_at": datetime.now(timezone.utc),
        "compute_tier": tier, "llm_tier": llm_tier,
        "remaining_pct": ctx.budget_remaining_pct, "projected_overrun_pct": ctx.projected_overrun_pct,
        "llm_remaining_pct": ctx.llm_remaining_pct, "budget_source": ctx.budget_source,
        "actions_proposed": len(planned), "actions_applied": len(executed),
        "actions_quarantined": quarantined, "actions_denied": denied, "dry_run": dry_run,
    }, now=now))
    # 8. drafting pass (run_tick --draft), after the tick row: grade ungraded watched statements and draft the silently
    #    wrong ones from this session's kernel, which can call ai_generate; the approvals drained above count as live
    #    drafts, and nothing in this tick waits on the pass (it can run for most of an hour)
    #    A run that stops its own cluster (step 9) leaves the pass out: the stop was the tier's call (the budget is
    #    spent), and the pass would start on a cluster that is about to stop
    draft_report = None
    if draft and deferred:
        why = f"this run stops cluster {env.cluster_id}, which the pass runs on, as its last step"
        notes.append(f"draft pass skipped: {why}")
        draft_report = {"entries": 0, "tables": [], "skipped": why}
    elif draft:
        draft_report = _marked_draft_pass(io, store, ops, watched or [], now, notes, tier, kv_store, ctx.kv,
                                          env.cluster_id, release)
    # 9. the stops deferred in step 6, last: everything this tick records is in the ledger. The outcome is one more
    #    action row; when the ledger is already out of reach (the stop took effect) it stays in the state file, which
    #    is not on the cluster, and the next tick that reaches the ledger writes it
    for item in deferred:
        approvals_executed += _finish_deferred_stop(io, store, env, kv_store, ctx.kv, item, tick_id, now, notes, outcomes,
                                                    started)
    return TickReport(tick_id, tier, prev_tier, actions, decisions, approvals, wake_consumed, dry_run, notes, outcomes,
                      approvals_executed=approvals_executed, draft=draft_report)


# An HTTP status written as one in an error's text ("HTTP 409", "status code 404", "409 Client Error"), not a bare
# number, which is as likely a count or an id.
_STATUS_IN_TEXT = re.compile(_http_status(r"[1-5]\d\d"), re.IGNORECASE)


def _http_status_of(e: BaseException) -> int | None:
    """The HTTP status an error carries: on it or on the response it holds (``status_code`` or ``status``, as a
    number or as digits), else the first status written as one in its text."""
    for holder in (e, getattr(e, "response", None)):
        for name in ("status_code", "status"):
            value = getattr(holder, name, None)
            if isinstance(value, str) and value.strip().isdigit():
                value = int(value)
            if isinstance(value, int) and not isinstance(value, bool) and 100 <= value <= 599:
                return value
    said = _STATUS_IN_TEXT.search(str(e))
    return int(re.findall(r"(?<!\d)[1-5]\d\d(?!\d)", said.group(0))[-1]) if said else None


def _platform_refused(e: BaseException) -> bool:
    """Whether an error from a platform call is the platform's own answer that it will not do what was asked: a 4xx
    status. The status is looked for on the error, then on the errors it was raised from, and the first one found
    is the answer (a 502 raised from a 409 is a 502). Nothing else says what the platform did with the request: a
    timeout, a connection that dropped, a 5xx from something on the way, an error with no status at all. The request
    may have been carried out and only its answer lost."""
    seen: set[int] = set()
    err: BaseException | None = e
    while err is not None and id(err) not in seen:
        seen.add(id(err))
        status = _http_status_of(err)
        if status is not None:
            return 400 <= status <= 499
        err = err.__cause__
    return False


def _outcome_of_error(io: Any, a: Action, e: BaseException) -> tuple[dict[str, Any], str, str]:
    """What to record for an action whose platform call raised: the outcome, its status, and a note.

    ``failed`` says the action was not carried out, so it is kept for when that is known: the platform refused the
    request (``_platform_refused``), and, for a stop, the cluster is seen ``ACTIVE`` right after. A refused stop
    whose cluster is stopping or stopped all the same was carried out by an earlier request (a client that sends the
    request again after a lost answer is refused the second time). Everything else is ``unconfirmed``."""
    said = f"{type(e).__name__}: {e}"
    why = "the request ended without the platform's answer, and may have been carried out all the same"
    if _platform_refused(e):
        if a.kind != "cluster_stop":
            return {"error": said}, "failed", f"act failed: {a.kind} {a.target}: {said}"
        try:
            c = io.get_cluster(a.target)
            state = str(c.get("state") or c.get("lifecycleState") or "UNKNOWN").upper()
        except Exception:  # noqa: BLE001  (no answer about the state either)
            state = "UNKNOWN"
        if state == "ACTIVE":
            return {"error": said}, "failed", f"act failed: {a.kind} {a.target}: {said}"
        why = (f"the platform refused the stop, and the cluster's state right after is {state}, not ACTIVE: an earlier "
               "request may have stopped it")
    return ({"unconfirmed": why, "error": said}, "unconfirmed",
            f"{a.kind} on {a.target}: {why} ({said}). Whether it was carried out is not known: the outcome is recorded "
            "as unconfirmed, not as failed")


def _is_own_cluster_stop(a: Action, cluster_id: str) -> bool:
    """A stop of the cluster the actuator's ledger connection runs on (``NS_CLUSTER_ID``)."""
    return a.kind == "cluster_stop" and a.target == cluster_id and not a.params.get("requires_schedule_body")


def _finish_deferred_stop(io: Any, store: Any, env: Env, kv_store: KVStore, kv: dict[str, Any], item: dict[str, Any],
                          tick_id: str, now: datetime, notes: list[str], outcomes: dict[str, Any],
                          started: float | None = None) -> int:
    """Step 9 for one deferred stop: claim its approval (if it has one), ask for the stop, record the outcome.
    Returns 1 when an approval was executed, else 0.

    The outcome is a record in the state file from before the stop is asked for until the ledger shows its row, so a
    run that is killed, or whose ledger goes away with the cluster, loses nothing: the next tick writes the record.
    Until the platform has answered, the record says ``unconfirmed``, and it stays that when the request ends
    without the platform's answer (a timeout, a lost connection): the cluster may have stopped all the same, so the
    stop is not called ``failed`` and its approval is not marked failed. ``failed`` is for a stop the platform
    refused while the cluster stays up (``_outcome_of_error``). The record names the ledger it belongs to (the workspace and the qualified
    schema), because the state file is per workspace and the schema is a setting."""
    from .drain import claim_approval, new_claim  # local import: drain imports this module

    a: Action = item["action"]
    approval = item.get("approval")
    ops = env.ops
    record: dict[str, Any] = json.loads(json.dumps({
        "workspace": env.workspace_id, "ops": env.ops_qualified, "tick_id": tick_id, "decision_id": item.get("decision_id"), "at": now.isoformat(), "approval": None,
        "status": "unconfirmed",
        "result": {"unconfirmed": "the run ended before it recorded what the platform answered to the stop request"},
        "action": {"signature": a.signature, "kind": a.kind, "target": a.target, "params": a.params,
                   "previous_value": a.previous_value, "reversible": a.reversible},
    }, default=str))

    def settle() -> None:
        """Write the record to the ledger; it leaves the state only when the ledger shows it."""
        try:
            # a short deadline: a statement sent to a cluster that has accepted a stop is not run, and the call
            # would otherwise wait its full time for nothing
            said = _write_stop_outcome(store, ops, record, timeout=POST_STOP_SQL_TIMEOUT_S)
            if said:
                notes.append(said)
        except Exception as e:  # noqa: BLE001
            if not any(r is record for r in kv.get(KV_UNRECORDED_OUTCOMES) or []):
                kv[KV_UNRECORDED_OUTCOMES] = [*(kv.get(KV_UNRECORDED_OUTCOMES) or []), record]
            kv_store.save(kv)
            notes.append(f"{a.kind} on {a.target}: {record['status']}; its outcome could not be written to the ledger "
                         f"({type(e).__name__}), which is reached through that cluster. It is kept in the actuator's "
                         "state and written by the next tick that reaches the ledger")
            return
        kv[KV_UNRECORDED_OUTCOMES] = [r for r in kv.get(KV_UNRECORDED_OUTCOMES) or [] if r is not record]
        kv_store.save(kv)

    if approval:
        claim = new_claim(tick_id, approval["id"])
        claimed, why = claim_approval(store, ops, approval["id"], claim, now, started)
        if not claimed:
            notes.append(f"approval {approval['id']}: {why}; not executed here")
            record.update(status="failed", result={"error": f"the approval was not this tick's to execute: {why}"})
            outcomes[a.signature] = record["result"]
            settle()
            return 0
        record["approval"] = {"id": approval["id"], "claim": claim}
    kv[KV_UNRECORDED_OUTCOMES] = [*(kv.get(KV_UNRECORDED_OUTCOMES) or []), record]
    kv_store.save(kv)
    try:
        outcome, status = _act(io, a, notes), "applied"
    except Exception as e:  # noqa: BLE001
        outcome, status, said = _outcome_of_error(io, a, e)
        notes.append(said + (f"; approval {approval['id']} is left claimed" if approval and status == "unconfirmed" else ""))
    outcomes[a.signature] = outcome
    record.update(status=status, result=json.loads(json.dumps(outcome, default=str)))
    kv_store.save(kv)
    settle()
    if status == "applied" and approval:
        notes.append(f"approval {approval['id']}: executed {a.kind} on {a.target} (applied, approved by {approval['by']})")
        return 1
    return 0


def _write_stop_outcome(store: Any, ops: str, record: dict[str, Any], timeout: int = 300) -> str | None:
    """The outcome row of a deferred stop, beside the ``deferred`` row of the same tick, and the mark on the approval
    it was drained from. Raises unless the ledger then shows what it wrote, so the caller keeps the record until it
    does. Returns a note when the approval was left as it is, else None.

    The row's id includes the status. ``actions`` is append-only, so an ``unconfirmed`` row written before the
    platform's answer was known cannot be rewritten: the confirmed outcome is a row of its own, and it is that row,
    with that status, the read-back asks for. A store that takes a statement and holds nothing
    (``run_tick.py --no-store``) shows no row either. The statements can be run again: the insert is keyed, and the
    mark matches only the approval row that carries this record's claim."""
    from . import ledger

    a, at = record["action"], datetime.fromisoformat(record["at"])
    status = record["status"]
    action_id = ledger._sha16(record["tick_id"], a["signature"], "outcome", status)
    store.run_sql(ledger.insert_action(ops, {
        "action_id": action_id,
        "tick_id": record["tick_id"], "action_signature": a["signature"], "kind": a["kind"], "target": a["target"],
        "params": a["params"], "previous_value": a["previous_value"], "reversible": a["reversible"],
        "decision_id": record["decision_id"], "status": status, "result": record["result"],
        "applied_at": at if status == "applied" else None,
    }, now=at), timeout=timeout)
    shown = store.run_sql(f"SELECT status FROM {ops}.actions WHERE action_id = {ledger.lit(action_id)}", timeout=timeout)
    if not any(str(_row_get(r, 0, "status")) == status for r in shown):
        raise RuntimeError("the ledger does not show the outcome row")
    approval = record.get("approval")
    if not approval or status not in ("applied", "failed"):   # an unconfirmed stop leaves the claimed row to expire
        return None
    mark = "executed" if status == "applied" else "failed"
    note = f"applied by tick {record['tick_id'][:12]}" if status == "applied" else str((record["result"] or {}).get("error"))
    # the row is this record's while its note carries the claim, also when a sweep has turned it ``expired`` in the
    # meantime (the ledger was out of reach for longer than the approval had left)
    store.run_sql(ledger.mark_approval_sql(ops, approval["id"], mark, note=note, now=at, claim=approval["claim"],
                                           or_expired=True), timeout=timeout)
    tag = ledger.APPROVAL_CLAIM_TAG + approval["claim"]
    rows = [(str(_row_get(r, 0, "status")), str(_row_get(r, 1, "note") or ""))
            for r in store.run_sql(ledger.approval_claim_sql(ops, approval["id"]), timeout=timeout)]
    if any(state == mark and tag in text for state, text in rows):
        return None
    # what the mark statement can still match: the claimed row, its note ending with the claim (mark_approval_sql)
    if not any(state in ("executing", "expired") and text.endswith(tag) for state, text in rows):
        # the row is gone, or someone rewrote it: nothing is left for this record to mark, and waiting would keep it
        # in the state for ever
        return (f"approval {approval['id']} no longer carries this run's claim (removed or rewritten); it is left as it is, "
                f"the outcome of the {a['kind']} is in the ledger")
    raise RuntimeError(f"the ledger does not show approval {approval['id']} as {mark}")


def _write_unrecorded_outcomes(store: Any, ops: str, ops_qualified: str, workspace: str, kv: dict[str, Any],
                               notes: list[str]) -> None:
    """Write the outcomes an earlier tick could not (its ledger went away with the cluster it stopped, or the run was
    killed). One the ledger still does not show stays in the state for the next tick, and so does one that belongs to
    another ledger: the state file is per workspace and the schema is a setting, so a run on another schema (or a
    state file copied to another workspace) must not take it. Names are compared the way Spark compares them, without
    case. A record that does not say where it belongs is written nowhere and dropped, with a note."""
    left: list[dict[str, Any]] = []
    here = (workspace, ops_qualified.casefold())
    for record in kv.get(KV_UNRECORDED_OUTCOMES) or []:
        what = f"{record['action']['kind']} on {record['action']['target']}: the outcome of tick {record['tick_id'][:12]}"
        if not record.get("workspace") or not record.get("ops"):
            notes.append(f"{what} ({record['status']}) does not say which ledger it belongs to (it was kept by an earlier "
                         "version); it is written nowhere and dropped")
            continue
        if (record["workspace"], str(record["ops"]).casefold()) != here:
            left.append(record)
            notes.append(f"{what} belongs to another ledger ({record['ops']} in workspace {record['workspace']}); "
                         "kept for a run on that one")
            continue
        try:
            said = _write_stop_outcome(store, ops, record)
            notes.append(f"{what} ({record['status']}) is now written to the ledger")
            if said:
                notes.append(said)
        except Exception as e:  # noqa: BLE001
            left.append(record)
            notes.append(f"{what} is still not written ({type(e).__name__}: {str(e)[:120]}); kept for the next tick")
    if kv.get(KV_UNRECORDED_OUTCOMES) is not None:
        kv[KV_UNRECORDED_OUTCOMES] = left


def _previous_tier(kv: dict[str, Any], store: Any, ops: str) -> str | None:
    """The tier the last tick ended with: the actuator's state when it has one, else the newest tick row (which may
    be the scheduled job's). None when there is neither, or the row cannot be read."""
    prev_tier = kv.get("prev_tier")
    if prev_tier is None:
        try:
            rows = store.run_sql(f"SELECT compute_tier FROM {ops}.ticks ORDER BY started_at DESC LIMIT 1")
            prev_tier = _row_get(rows[0], 0, "compute_tier") if rows else None
        except Exception:  # noqa: BLE001
            prev_tier = None
    return prev_tier


def _approve_resume(kv_store: KVStore, store: Any, ops: str, notes: list[str]) -> None:
    """``run_tick.py --resume``: the person running the actuator lets it leave ``paused``. The approval goes into the
    actuator's state, where ``tiers.compute_tier`` reads it and clears it on the tick the tier leaves ``paused``; until
    then it is kept. Nothing is stored for an actuator that is not paused: an approval kept from then would let it
    leave a later pause with nobody asked."""
    from . import tiers

    kv = kv_store.load()
    prev_tier = _previous_tier(kv, store, ops)
    if prev_tier is None:
        notes.append("resume: no tier is recorded for this actuator (no state and no readable tick row); nothing to resume")
        return
    if prev_tier != "paused":
        notes.append(f"resume: the actuator was not paused before this run (last tier: {prev_tier}); nothing to resume")
        return
    kv_store.save({**kv, tiers.KV_RESUME_APPROVED: True})
    notes.append("resume: approved; kept in the state until the tier can leave paused")


def _resume_lock_note(kv: dict[str, Any]) -> str:
    """What a paused actuator still needs from a person: nothing when a resume is approved, else ``--resume``."""
    from . import tiers

    if kv.get(tiers.KV_RESUME_APPROVED):
        return "resume is approved and is used on the first tick where the tier can change"
    return "the resume lock holds until a person runs `python scripts/run_tick.py --resume`"


def _still_paused_note(kv: dict[str, Any], budget_source: str) -> str:
    """Why a tick that counted this half hour's check started ``paused`` and ends ``paused``, and what ends it, read
    from the state ``tiers.compute_tier`` left: no pending tier means the budget still reads spent; otherwise the
    pending tier is what the budget reads and the count is the checks in a row it has read so. The note says when the
    reading is the cached one, and when there is none (an unknown budget counts as ``low_compute``, which is a reading
    the tier can change on)."""
    from . import tiers

    pending, ticks = kv.get(tiers.KV_PENDING_TIER), int(kv.get(tiers.KV_PENDING_TICKS) or 0)
    needed = int(tiers.DEFAULT_THRESHOLDS["hysteresis_ticks"])
    which = "the cached budget" if budget_source == "cached" else "the budget"
    run_of = f"for {ticks} check{'' if ticks == 1 else 's'} in a row ({needed} needed for a tier change)"
    if pending is None:
        budget = f"{which} still reads spent"
    elif budget_source == "unknown":
        budget = f"the budget is unknown, which counts as {pending}, {run_of}"
    else:
        budget = f"{which} has read {pending} {run_of}"
    return f"tier: still paused; {budget}; {_resume_lock_note(kv)}"


def _wall_clock() -> datetime:
    """The time it is, whatever ``--now`` a run was given. What a drafting pass's mark is stamped and read with: the
    pass runs in real time, and a run replaying another half hour must neither expire a live mark nor leave one that
    is dead, or one that lives for days."""
    return datetime.now(timezone.utc)


def _live_draft_passes(kv: dict[str, Any]) -> list[dict[str, Any]]:
    """The drafting-pass marks in the state whose time is not up yet."""
    live, at = [], _wall_clock()
    for p in kv.get(KV_DRAFTING_PASSES) or []:
        try:
            if datetime.fromisoformat(str(p["until"])) > at:
                live.append(p)
        except (KeyError, TypeError, ValueError):
            continue
    return live


def _marked_draft_pass(io: Any, store: Any, ops: str, watched: list[dict], now: datetime, notes: list[str],
                       tier: str | None, kv_store: KVStore, kv: dict[str, Any], cluster_id: str,
                       release: Callable[[], None]) -> dict[str, Any]:
    """The drafting pass, with the state let go of while it runs (it can run for most of an hour and touches no
    state) and a mark left in the state instead: the cluster and until when the pass can be running on it. A run
    that starts meanwhile counts the pass as an active run, so it does not stop or resize the cluster under it
    (``build_context``). The mark is taken out when the pass has ended; when the pass may still be running (the
    client gave up waiting on a kernel run it started, or this run dies) it stays until its time is up, which is
    counted from the start of the pass by the wall clock."""
    pass_id = hashlib.sha256(f"{cluster_id}|{now.isoformat()}|{os.getpid()}|{time.time_ns()}".encode()).hexdigest()[:16]
    until = _wall_clock() + timedelta(seconds=DRAFT_PASS_TIMEOUT_S + DRAFT_PASS_GRACE_S)
    kv[KV_DRAFTING_PASSES] = [*_live_draft_passes(kv), {"id": pass_id, "cluster": cluster_id, "until": until.isoformat()}]
    kv_store.save(kv)
    release()
    report = _safe_draft_pass(io, store, ops, watched, now, notes, tier=tier)
    if getattr(io, "keep_session", False) and getattr(io, "draft_kernel_entered", False):
        return report               # the heartbeat may still be running in the session that was left open
    hold = getattr(kv_store, "hold", None)
    try:
        with hold() if hold is not None else contextlib.nullcontext():
            state = kv_store.load()
            state[KV_DRAFTING_PASSES] = [p for p in state.get(KV_DRAFTING_PASSES) or [] if p.get("id") != pass_id]
            kv_store.save(state)
    except Exception as e:  # noqa: BLE001
        notes.append(f"draft pass: its mark in the state could not be taken out ({type(e).__name__}); it stops counting "
                     f"at {until.isoformat()[:16]}")
    return report


def _safe_draft_pass(io: Any, store: Any, ops: str, watched: list[dict], now: datetime, notes: list[str],
                     tier: str | None = None) -> dict[str, Any]:
    try:
        return run_draft_pass(io, store, ops, watched, now, notes, tier=tier)
    except Exception as e:  # noqa: BLE001  (drafting is best effort; the tick is already recorded)
        notes.append(f"draft pass failed: {type(e).__name__}: {e}; the kernel session is left open in case the heartbeat is still running")
        try:
            io.keep_session = True
        except Exception:  # noqa: BLE001
            pass
        return {"error": f"{type(e).__name__}: {e}"}


def _apply_statement_repair(store: Any, ops: str, a: Action, approved_by: str | None, now: datetime | None) -> dict:
    from . import ledger  # the tick imports lazily too; keep the module import-light for the kernel
    """An approved draft becomes a runbook row keyed on the original statement's hash, so the next incident on that
    statement proposes it first; the draft row is marked approved. The runbook procedure is the drafted MERGE itself."""
    p = a.params
    draft_rows = list(store.run_sql(
        f"SELECT draft_sql, table_name, incident_key, statement_sha256, validation FROM {ops}.repair_drafts "
        f"WHERE draft_id = {ledger.lit(p.get('draft_id'))}"))
    if not draft_rows:
        raise ValueError(f"draft {p.get('draft_id')} not found in repair_drafts")
    r = draft_rows[0]
    draft_sql, table_name, incident_key = _row_get(r, 0, "draft_sql"), _row_get(r, 1, "table_name"), _row_get(r, 2, "incident_key")
    stmt_sha, validation = _row_get(r, 3, "statement_sha256"), _row_get(r, 4, "validation")
    # the approval binds to the draft TEXT (hash) and the draft row binds to the STATEMENT it was drafted for;
    # both must agree with the approved params before anything is written
    if hashlib.sha256(str(draft_sql).encode("utf-8")).hexdigest() != str(p.get("draft_sha256")):
        raise ValueError("draft text changed since approval (hash mismatch); not applied")
    if str(stmt_sha) != str(p.get("statement_sha256")) or str(table_name).lower() != str(p.get("table")).lower():
        raise ValueError("draft was graded for a different statement or table than the approval names; not applied")
    if str(validation) != "accepted":
        raise ValueError(f"draft validation is {validation!r}, not accepted; not applied")
    runbook_id = _sha16("repair", str(p.get("statement_sha256")), str(p.get("draft_sha256")))
    store.run_sql(ledger.upsert_runbook(ops, {
        "runbook_id": runbook_id, "fingerprint_key": str(p.get("statement_sha256")), "label": "STATEMENT_REPAIR",
        "title": f"Replay-safe replacement for the MERGE on {table_name}",
        "procedure": str(draft_sql), "source_incident_key": incident_key, "approved_by": approved_by,
        "approved_at": now, "successes": 1, "provenance": f"draft:{p.get('model')}",
    }, now=now))
    store.run_sql(ledger.update_draft_status_sql(ops, str(p.get("draft_id")), "approved", runbook_id=runbook_id, now=now,
                                                 only_from=("proposed", "graded")))
    return {"op": "runbook_upsert", "runbook_id": runbook_id, "table": table_name, "approved_by": approved_by}


def _act(io: Any, a: Action, notes: list[str]) -> Any:
    if a.params.get("requires_schedule_body"):
        notes.append(f"{a.kind} on {a.target} planned only: job schedule body unknown")
        return {"skipped": "requires_schedule_body"}
    if a.kind == "cluster_stop":
        return io.stop_cluster(a.target)
    if a.kind == "cluster_update":
        return io.update_cluster_workers(a.target, a.params.get("min_workers", 1), a.params.get("max_workers", 1),
                                         a.params.get("auto_terminate_min"))
    if a.kind in ("job_update_schedule", "job_disable"):
        body = dict(io.get_job(a.target))
        if a.kind == "job_update_schedule":
            body["schedule"] = {**(body.get("schedule") or {}), "cron": a.params["cron"]}
        else:
            body["schedule"] = {**(body.get("schedule") or {}), "pauseStatus": "PAUSED"}
        return io.update_job(a.target, body)
    if a.kind in ("notify", "noop"):
        return {"noted": True}
    raise ValueError(f"unknown action kind {a.kind}")
