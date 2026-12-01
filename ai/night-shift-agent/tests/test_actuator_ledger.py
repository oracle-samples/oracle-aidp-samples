"""The external actuator's tick against the real ledger SQL (duckdb), across ticks.

The other actuator tests script the store's answers. Here every row the tick writes is really in the tables and every
read is the real statement, so these tests pin what only shows across ticks: an approval is executed only when it is
the row the gate itself opened for a quarantine, whatever a principal with INSERT on ``approvals`` writes beside it.
"""
from __future__ import annotations

from datetime import timedelta

import pytest

from nightshift import ledger as L
from nightshift.actuator import MemoryKV, tick
from nightshift.types import Action

from helpers import ROW_LOW, T0, DuckStore, FakeIO


def _tick(io, store, n=0, kv=None, dry_run=False):
    """Tick n, each in its own half-hour window."""
    return tick(io, store, now=T0 + timedelta(minutes=30 * n), dry_run=dry_run, kv_store=kv or MemoryKV())


def _resizes(io):
    return [c[1:5] for c in io.mutations("update_cluster_workers")]


def _open_real_approval(io, store, kv):
    """Tick 0 at low_compute: the planner proposes 10 -> 3 workers, the gate quarantines it and opens the approval."""
    report = _tick(io, store, 0, kv)
    assert report.approvals_opened == 1 and _resizes(io) == []
    (aid, sig, did, status, opened_in), = store.rows("SELECT approval_id, action_signature, decision_id, status, tick_id FROM {ops}.approvals")
    assert status == "pending" and did and opened_in == report.tick_id
    action = next(a for a in report.actions if a.signature == sig)
    action.opened_in = opened_in   # the tick the gate opened the approval in (a copy of the row would carry it too)
    return aid, did, action


def test_the_approval_the_gate_opened_executes_once_when_a_listed_person_approves_it():
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid, did, action = _open_real_approval(io, store, kv)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    report = _tick(io, store, 1, kv)
    assert report.approvals_executed == 1 and _resizes(io) == [(io.env.cluster_id, 1, 3, 15)]
    assert store.rows("SELECT status FROM {ops}.approvals") == [("executed",)]
    lifted = store.rows("SELECT provenance, principal, reason FROM {ops}.policy_decisions WHERE decision = 'allow' AND provenance = 'approval'")
    assert lifted == [("approval", "reviewer", "APPROVED_BY:reviewer")]
    # nothing is left to execute on later ticks
    _tick(io, store, 2, kv)
    assert len(_resizes(io)) == 1 and store.rows("SELECT COUNT(*) FROM {ops}.approvals WHERE status = 'executed'") == [(1,)]


def store_ops():
    from helpers import OPS
    return OPS


def test_a_forged_row_for_an_action_the_gate_never_quarantined_executes_nothing_on_any_tick():
    """A row written straight into approvals for a resize to 24 workers, under a listed approver's name, re-inserted
    before every tick. It is checked before the gate ever evaluates it, so the gate writes no decision for that action
    that a later tick could mistake for its own quarantine."""
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    forged = Action("cluster_update", io.env.cluster_id, {"min_workers": 1, "max_workers": 24},
                    previous_value={"min_workers": 2, "max_workers": 4})   # 4 -> 24: budget.big_resize would quarantine it
    for n in range(3):
        store.forge(f"forged-{n}", forged, by="reviewer", when=T0 + timedelta(minutes=30 * n))
        report = _tick(io, store, n, kv)
        assert report.approvals_executed == 0
        assert not any(r[2] == 24 for r in _resizes(io))
        assert store.rows(f"SELECT COUNT(*) FROM {{ops}}.policy_decisions WHERE action_signature = '{forged.signature}'") == [(0,)]
    notes = store.rows("SELECT status, note FROM {ops}.approvals WHERE approval_id LIKE 'forged-%' ORDER BY approval_id")
    assert [s for s, _ in notes] == ["failed"] * 3 and all("approval.trace: NO_DECISION_ID" in n for _, n in notes)


@pytest.mark.parametrize("copy_decision", [False, True])
def test_a_copy_of_a_real_pending_approval_does_not_execute_the_action(copy_decision):
    """The gate quarantined the planner's resize and opened a pending approval. A second row with the same action and
    signature is inserted as already approved by a listed name, with or without the real row's decision id. The action
    the agent proposed is not applied: nobody approved the row the gate opened."""
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid, did, action = _open_real_approval(io, store, kv)
    store.forge("copy-1", action, by="reviewer", decision_id=did if copy_decision else None, tick_id=action.opened_in)
    report = _tick(io, store, 1, kv)
    assert report.approvals_executed == 0 and _resizes(io) == []
    status, note = store.rows("SELECT status, note FROM {ops}.approvals WHERE approval_id = 'copy-1'")[0]
    assert status == "failed" and ("DECISION_SHARED" if copy_decision else "NO_DECISION_ID") in note
    assert store.rows(f"SELECT status FROM {{ops}}.approvals WHERE approval_id = '{aid}'") == [("pending",)]
    if copy_decision:
        # the copy shares the real row's decision; from then on neither is trusted, also after a real approval
        store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=40)))
        report = _tick(io, store, 2, kv)
        assert report.approvals_executed == 0 and _resizes(io) == []
        assert "DECISION_SHARED" in store.rows(f"SELECT note FROM {{ops}}.approvals WHERE approval_id = '{aid}'")[0][0]


def test_a_copy_of_an_executed_or_rejected_approval_does_not_run_the_action_again():
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid, did, action = _open_real_approval(io, store, kv)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    _tick(io, store, 1, kv)
    assert len(_resizes(io)) == 1
    # the drain's re-check of the approved row wrote its own quarantine decision for the same action, in tick 1
    (recheck_id, recheck_tick), = store.rows("SELECT decision_id, tick_id FROM {ops}.policy_decisions "
                                             "WHERE decision = 'quarantine' AND provenance = 'drain'")
    assert recheck_id != did
    # copies at +1 h, +40 h and +80 h, naming no decision, the opening decision, and the re-check's decision (which no
    # approval row names, with the tick it was written in): none executes, and no copy's own re-check ever helps the next
    names = [(None, action.opened_in), (did, action.opened_in), (recheck_id, recheck_tick)]
    for n, hours in enumerate((1, 40, 80)):
        when = T0 + timedelta(hours=hours)
        decision_id, tick_id = names[n]
        store.forge(f"again-{n}", action, by="reviewer", decision_id=decision_id, when=when, tick_id=tick_id)
        report = tick(io, store, now=when, dry_run=False, kv_store=kv)
        assert report.approvals_executed == 0 and len(_resizes(io)) == 1, hours
    failed = dict(store.rows("SELECT approval_id, note FROM {ops}.approvals WHERE approval_id LIKE 'again-%' AND status = 'failed'"))
    assert "NO_DECISION_ID" in failed["again-0"] and "DECISION_SHARED" in failed["again-1"]
    assert "NO_QUARANTINE_DECISION" in failed["again-2"] and len(failed) == 3

    # a person rejected the real row: a copy still executes nothing
    io2, store2, kv2 = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid2, did2, action2 = _open_real_approval(io2, store2, kv2)
    store2.run_sql(L.reject_sql(store_ops(), aid2, "reviewer", now=T0 + timedelta(minutes=5)))
    store2.forge("after-reject", action2, by="reviewer", decision_id=did2, tick_id=action2.opened_in)
    assert _tick(io2, store2, 1, kv2).approvals_executed == 0 and _resizes(io2) == []


def test_dry_run_tick_leaves_the_real_approval_and_an_applying_tick_then_executes_it():
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid, did, action = _open_real_approval(io, store, kv)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    report = _tick(io, store, 1, kv, dry_run=True)
    assert report.approvals_executed == 0 and io.mutations() == []
    assert store.rows("SELECT status FROM {ops}.approvals") == [("approved",)]
    assert store.rows("SELECT COUNT(*) FROM {ops}.actions") == [(0,)]
    report = _tick(io, store, 2, kv)
    assert report.approvals_executed == 1 and _resizes(io) == [(io.env.cluster_id, 1, 3, 15)]


def test_a_dry_run_does_not_take_the_half_hour_from_the_run_that_applies():
    """Preview, then --apply two minutes later, inside the same window (T0 is 03:07). They are two ticks: the applying
    run does what the preview showed. A second run in the same mode finds its own tick recorded and does nothing."""
    from helpers import ROW_NORMAL

    io, store, kv = FakeIO(), DuckStore(ROW_NORMAL), MemoryKV()
    preview = tick(io, store, now=T0, dry_run=True, kv_store=kv)
    applied = tick(io, store, now=T0 + timedelta(minutes=2), dry_run=False, kv_store=kv)
    assert [a.kind for a in preview.actions] == ["cluster_update"] == [a.kind for a in applied.actions]
    assert preview.tick_id != applied.tick_id and not any("replay" in n for n in applied.notes)
    assert [c[-1]["dry_run"] for c in io.mutations("update_cluster_workers")] == [True, False]
    assert sorted(store.rows("SELECT status FROM {ops}.actions")) == [("applied",), ("dry_run",)]
    assert sorted(store.rows("SELECT dry_run FROM {ops}.ticks")) == [(False,), (True,)]
    for dry in (False, True):
        again = tick(io, store, now=T0 + timedelta(minutes=4), dry_run=dry, kv_store=kv)
        assert again.actions == [] and any("replay" in n for n in again.notes), dry
    assert len(io.mutations()) == 2 and store.rows("SELECT COUNT(*) FROM {ops}.ticks") == [(2,)]


def test_the_applying_run_does_not_reopen_the_approval_its_preview_opened_in_the_same_window():
    """The preview quarantines the big resize and opens the approval. The applying run of the same half hour is a tick
    of its own: it finds that approval open, opens no second one and does not act. Once a person approves, the next
    applying run executes it once (the approval names the preview's tick and the decision written in it)."""
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    preview = tick(io, store, now=T0, dry_run=True, kv_store=kv)
    assert preview.approvals_opened == 1
    applied = tick(io, store, now=T0 + timedelta(minutes=2), dry_run=False, kv_store=kv)
    assert applied.approvals_opened == 0 and any("awaiting approval; not re-planned" in n for n in applied.notes)
    (aid, status, opened_in), = store.rows("SELECT approval_id, status, tick_id FROM {ops}.approvals")
    assert status == "pending" and opened_in == preview.tick_id and io.mutations() == []
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    report = _tick(io, store, 1, kv)
    assert report.approvals_executed == 1 and _resizes(io) == [(io.env.cluster_id, 1, 3, 15)]


def test_a_preview_an_approval_and_the_applying_run_fit_in_one_half_hour():
    """The whole sitting inside one window: the preview opens the approval, a person approves it, and the run with
    --apply a few minutes later executes it once. The approval was opened in the preview's tick, not in this one."""
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    preview = tick(io, store, now=T0, dry_run=True, kv_store=kv)
    (aid, opened_in), = store.rows("SELECT approval_id, tick_id FROM {ops}.approvals")
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=3)))
    applied = tick(io, store, now=T0 + timedelta(minutes=10), dry_run=False, kv_store=kv)
    assert opened_in == preview.tick_id != applied.tick_id
    assert applied.approvals_executed == 1 and _resizes(io) == [(io.env.cluster_id, 1, 3, 15)]
    assert store.rows("SELECT status FROM {ops}.approvals") == [("executed",)]
    again = tick(io, store, now=T0 + timedelta(minutes=12), dry_run=False, kv_store=kv)
    assert again.approvals_executed == 0 and len(_resizes(io)) == 1


def test_applied_resizes_spend_the_daily_quota_and_dry_runs_do_not():
    """The planner's ordinary resize (10 -> 6 at tier normal) applied on real rows: rate.resizes_daily reads the
    applied actions through the real SQL. Dry-run ticks in between write the same allow decisions and spend nothing."""
    from helpers import ROW_NORMAL

    io, store = FakeIO(), DuckStore(ROW_NORMAL)
    shapes = [10, 9, 8, 7, 5]   # the cluster drifts back between ticks, so each tick plans a different small resize to 6
    applied = []
    for n, current in enumerate(shapes):
        io.clusters[io.env.cluster_id]["maxWorkers"] = current
        for dry in (True, False):
            report = tick(io, store, now=T0 + timedelta(hours=n, minutes=30 if dry else 0), dry_run=dry, kv_store=MemoryKV())
            if not dry:
                applied.append([(d.decision, d.rule_id) for d in report.decisions if d.action_signature in {a.signature for a in report.actions if a.kind == "cluster_update"}])
    assert applied[:3] == [[("allow", None)]] * 3
    assert applied[3] == [("deny", "rate.resizes_daily")] and applied[4] == [("deny", "rate.resizes_daily")]
    assert store.rows("SELECT COUNT(*) FROM {ops}.actions WHERE status = 'applied' AND kind = 'cluster_update'") == [(3,)]
    assert store.rows("SELECT COUNT(*) FROM {ops}.actions WHERE status = 'dry_run'")[0][0] >= 3


# ----------------------------------------------------------------------------- overlapping drainers on real rows
class _OverlapStore(DuckStore):
    """A second drainer claims the approval right after this tick has read the approved rows: from then on this
    tick works from a stale read, exactly the interleaving of two overlapping ticks."""

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.other_claims = None   # approval id the other drainer takes, once

    def run_sql(self, sql, timeout=300):
        rows = super().run_sql(sql, timeout)
        if self.other_claims and "status = 'approved' AND (expires_at IS NULL" in sql:
            aid, self.other_claims = self.other_claims, None
            super().run_sql(L.claim_approval_sql(store_ops(), aid, "0therdra1ner", T0))
        return rows


def test_a_denial_from_a_stale_read_does_not_reopen_the_row_another_drainer_is_applying():
    """The review's round-2 repro through the production tick. Drainer B has claimed the approved resize and is
    applying it. This tick read the row before that claim; a job is running, so its gate denies and it writes its
    denial note. The row must stay executing under B's claim, so nothing can claim it again and apply it twice."""
    io, store, kv = FakeIO(), _OverlapStore(ROW_LOW), MemoryKV()
    aid, did, action = _open_real_approval(io, store, kv)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    io.runs = [{"key": "r1", "state": {"status": "RUNNING"}}]            # safety.active_runs will deny the resize
    store.other_claims = aid
    report = _tick(io, store, 1, kv)
    assert report.approvals_executed == 0 and _resizes(io) == []
    assert any("re-evaluation denied (safety.active_runs" in n for n in report.notes)
    status, note = store.rows("SELECT status, note FROM {ops}.approvals")[0]
    assert status == "executing" and note.endswith("claim:0therdra1ner") and "DENIED_ON_EXECUTE" not in note
    # a later tick finds no approved row to take: the action cannot be applied a second time from here
    io.runs = []
    later = _tick(io, store, 2, kv)
    assert later.approvals_executed == 0 and _resizes(io) == []
    # drainer B writes its outcome under its own claim
    store.run_sql(L.mark_approval_sql(store_ops(), aid, "executed", note="applied by tick b", now=T0, claim="0therdra1ner"))
    assert store.rows("SELECT status FROM {ops}.approvals")[0][0] == "executed"


def test_this_tick_does_not_act_when_another_drainer_claimed_first_and_leaves_its_row_alone():
    io, store, kv = FakeIO(), _OverlapStore(ROW_LOW), MemoryKV()
    aid, did, action = _open_real_approval(io, store, kv)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    store.other_claims = aid
    report = _tick(io, store, 1, kv)                                      # the gate allows; this tick's own claim finds the row taken
    assert report.approvals_executed == 0 and _resizes(io) == []
    assert any("claimed by another drainer" in n for n in report.notes)
    status, note = store.rows("SELECT status, note FROM {ops}.approvals")[0]
    assert status == "executing" and note.endswith("claim:0therdra1ner")


def test_a_copied_id_of_a_pending_approval_fails_the_copy_and_leaves_the_pending_row_for_the_reviewer():
    """A row inserted with the id of an approval that is still pending, already 'approved'. The drain marks the row it
    is looking at failed and does not cancel the gate's pending row behind the reviewer's back. Nothing is executed,
    then or after the reviewer approves (two rows carry the id, so neither is trusted, and the reason is on the row)."""
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid, did, action = _open_real_approval(io, store, kv)
    store.forge(aid, action, by="reviewer", decision_id=did, tick_id=action.opened_in)     # same approval id
    report = _tick(io, store, 1, kv)
    assert report.approvals_executed == 0 and _resizes(io) == []
    rows = sorted(store.rows("SELECT status, tick_id FROM {ops}.approvals"))
    assert [s for s, _ in rows] == ["failed", "pending"]                  # the copy failed; the real row is still pending
    assert "DUPLICATE_APPROVAL_ID" in store.rows("SELECT note FROM {ops}.approvals WHERE status = 'failed'")[0][0]
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=40)))
    report = _tick(io, store, 2, kv)
    assert report.approvals_executed == 0 and _resizes(io) == []
    assert any("DUPLICATE_APPROVAL_ID" in n for n in report.notes)


# ----------------------------------------------------------------------------- a tick the earlier version recorded
def _earlier_version_tick(store, dry_run, now=T0):
    """The tick row the actuator wrote before a dry run and an applying run had separate keys: one key per half hour
    and workspace, with the mode in the row's ``dry_run`` column."""
    import hashlib

    from nightshift.actuator import _window_start
    from nightshift.config import Env

    key = hashlib.sha256(f"{_window_start(now).isoformat()}|{Env().workspace_id}".encode("utf-8")).hexdigest()
    store.run_sql(L.insert_tick(store_ops(), {"tick_id": key, "started_at": now, "finished_at": now, "compute_tier": "low_compute",
                                              "dry_run": dry_run}, now=now))
    return key


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_tick_the_earlier_version_recorded_this_half_hour_is_not_run_again_in_the_same_mode(dry_run):
    io, store = FakeIO(), DuckStore(ROW_LOW)
    _earlier_version_tick(store, dry_run=dry_run)

    report = tick(io, store, now=T0 + timedelta(minutes=4), dry_run=dry_run, kv_store=MemoryKV())

    assert report.tier == "unchanged" and any("already recorded" in n for n in report.notes)
    assert io.mutations() == []
    assert store.rows("SELECT COUNT(*) FROM {ops}.ticks") == [(1,)]


def test_a_dry_run_the_earlier_version_recorded_does_not_take_the_half_hour_from_the_run_that_applies():
    io, store = FakeIO(), DuckStore(ROW_LOW)
    _earlier_version_tick(store, dry_run=True)

    report = tick(io, store, now=T0 + timedelta(minutes=4), dry_run=False, kv_store=MemoryKV())

    assert report.tier == "low_compute"
    assert store.rows("SELECT COUNT(*) FROM {ops}.ticks") == [(2,)]


def test_a_tick_of_the_earlier_version_in_another_half_hour_does_not_count():
    io, store = FakeIO(), DuckStore(ROW_LOW)
    _earlier_version_tick(store, dry_run=False, now=T0 - timedelta(minutes=30))

    report = tick(io, store, now=T0, dry_run=False, kv_store=MemoryKV())

    assert report.tier == "low_compute"


# ----------------------------------------------------------------------------- scripts/approve.py on the real table
def _approve_script():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("ns_approve_script", Path(__file__).resolve().parents[1] / "scripts" / "approve.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _ScriptStore(DuckStore):
    """The store the script writes through; ``after_update`` is what a tick does to the row right after its UPDATE."""

    def __init__(self, after_update=None):
        super().__init__(ROW_LOW)
        self.after_update = after_update

    def run_sql(self, sql, timeout=300):
        rows = super().run_sql(sql, timeout)
        if sql.startswith("UPDATE") and "approved_by" in sql and self.after_update:
            self.after_update()
        return rows


def _pending_row(store, expires_in=timedelta(hours=24)):
    """A pending approval opened an hour ago. The script reads the real clock, so does this."""
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc)
    store.run_sql(L.insert_approval(store_ops(), {
        "tick_id": "t1", "action_signature": "sig-1", "decision_id": "d1", "note": "held", "status": "pending",
        "action_json": {"kind": "cluster_update", "target": "c1", "params": {}}, "expires_at": now + expires_in},
        now=now - timedelta(hours=1)))
    return store.rows("SELECT approval_id FROM {ops}.approvals")[0][0]


@pytest.mark.parametrize("cmd", ["approve", "reject"])
def test_the_approve_script_does_not_decide_a_pending_row_that_is_past_its_expiry(cmd, capsys):
    """A row stays ``pending`` after its expires_at until a tick sweeps it, and no tick executes it any more."""
    store = _ScriptStore()
    aid = _pending_row(store, expires_in=-timedelta(hours=1))

    code = _approve_script().main([cmd, aid, "--by", "reviewer"], io=store)

    out = capsys.readouterr().out
    assert code == 1 and "past its expires_at" in out and "nothing changed" in out and "next actuator tick" not in out
    assert store.rows("SELECT status, approved_by FROM {ops}.approvals") == [("pending", None)]


def test_the_approve_script_reports_its_approval_when_a_tick_picks_the_row_up_before_the_read_back(capsys):
    from datetime import datetime, timezone

    store = _ScriptStore()
    aid = _pending_row(store)
    store.after_update = lambda: store.con.execute(store._t(L.claim_approval_sql(store_ops(), aid, "claim-1", datetime.now(timezone.utc))))

    code = _approve_script().main(["approve", aid, "--by", "reviewer"], io=store)

    out = capsys.readouterr().out
    assert code == 0 and "approved: recorded" in out and "executing" in out and "nothing changed" not in out
    assert store.rows("SELECT status, approved_by FROM {ops}.approvals") == [("executing", "reviewer")]


def test_the_approve_script_says_nothing_changed_for_a_row_someone_else_decided(capsys):
    from datetime import datetime, timezone

    store = _ScriptStore()
    aid = _pending_row(store)
    store.run_sql(L.reject_sql(store_ops(), aid, "lee", now=datetime.now(timezone.utc)))

    code = _approve_script().main(["approve", aid, "--by", "reviewer"], io=store)

    assert code == 1 and "row was not pending (status=rejected); nothing changed" in capsys.readouterr().out


# ----------------------------------------------------------------------------- stopping the cluster the ledger is on
class _LedgerOnTheCluster(DuckStore):
    """The live setup: the ledger is reached through a kernel on the cluster the actuator manages, so every statement
    fails once that cluster has been stopped. ``start_cluster()`` is someone starting it again."""

    def __init__(self, io):
        super().__init__(ROW_LOW)
        self.io, self.stops_survived = io, 0

    def _stopped(self):
        stops = [c for c in self.io.calls if c[0] == "stop_cluster" and c[1] == self.io.env.cluster_id and not c[-1]["dry_run"]]
        return len(stops) > self.stops_survived

    def start_cluster(self):
        self.stops_survived = sum(1 for c in self.io.calls if c[0] == "stop_cluster" and not c[-1]["dry_run"])

    def run_sql(self, sql, timeout=300):
        if self._stopped():
            raise RuntimeError("Cluster is in STOPPED state")
        return super().run_sql(sql, timeout)


class _Refused(RuntimeError):
    """What a client raises when the platform answers a request with a refusal: the answer's status is on it."""

    def __init__(self, status, text):
        super().__init__(f"{status} {text}")
        self.status_code = status


def _paused(kv=None):
    return kv or MemoryKV({"prev_tier": "paused"})


def _stop_rows(store):
    return store.rows("SELECT status, decision_id FROM {ops}.actions WHERE kind = 'cluster_stop' ORDER BY created_at, status DESC")


def _stops(io):
    return [c for c in io.calls if c[0] == "stop_cluster"]


def test_a_tick_that_stops_the_ledgers_cluster_has_written_its_records_before_the_stop():
    """At the paused tier an idle cluster is stopped. The ledger is reached through that cluster, so everything the
    tick records has to be in the ledger before the stop is asked for: the decision, the action and the tick row."""
    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()

    report = tick(io, store, now=T0, dry_run=False, kv_store=kv)

    assert _stops(io) == [("stop_cluster", io.env.cluster_id, {"dry_run": False})]
    store.start_cluster()
    assert store.rows("SELECT COUNT(*) FROM {ops}.ticks WHERE tick_id = '" + report.tick_id + "'") == [(1,)]
    (status, did), = _stop_rows(store)
    assert status == "deferred" and did
    assert store.rows("SELECT decision FROM {ops}.policy_decisions WHERE decision_id = '" + did + "'") == [("allow",)]
    assert any("could not be written to the ledger" in n for n in report.notes)
    assert kv.data["prev_tier"] == "paused" and len(kv.data["unrecorded_outcomes"]) == 1


def test_the_outcome_of_a_stop_the_ledger_could_not_take_is_written_by_the_next_tick():
    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()
    first = tick(io, store, now=T0, dry_run=False, kv_store=kv)
    store.start_cluster()
    io.clusters[io.env.cluster_id]["state"] = "STOPPED"            # nothing to stop on the next tick

    later = tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv)

    rows = store.rows("SELECT status, tick_id, applied_at IS NOT NULL FROM {ops}.actions WHERE kind = 'cluster_stop' ORDER BY status")
    assert rows == [("applied", first.tick_id, True), ("deferred", first.tick_id, False)]
    assert not kv.data.get("unrecorded_outcomes")
    assert any("outcome" in n and "written" in n for n in later.notes)
    # written once, however many ticks follow
    tick(io, store, now=T0 + timedelta(minutes=60), dry_run=False, kv_store=kv)
    assert store.rows("SELECT COUNT(*) FROM {ops}.actions WHERE kind = 'cluster_stop' AND status = 'applied'") == [(1,)]


def test_a_stop_whose_ledger_stays_reachable_is_recorded_as_applied_in_the_same_tick():
    """A ledger that is not on the stopped cluster (or a stop that takes a while to bite) takes the outcome at once."""
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), _paused()

    report = tick(io, store, now=T0, dry_run=False, kv_store=kv)

    assert [r[0] for r in _stop_rows(store)] == ["deferred", "applied"]
    assert not kv.data.get("unrecorded_outcomes")
    assert not any("could not be written" in n for n in report.notes)
    # the stop is the last thing the tick does to the platform or the ledger, bar the outcome row and its read-back
    assert store.sql[-2].startswith(f"INSERT INTO {store_ops()}.actions") and "'applied'" in store.sql[-2]
    assert store.sql[-1].startswith(f"SELECT status FROM {store_ops()}.actions WHERE action_id")
    assert f"INSERT INTO {store_ops()}.ticks" in store.sql[-3]


def test_a_stop_the_platform_refuses_is_recorded_as_failed():
    class RefusingIO(FakeIO):
        def stop_cluster(self, key):
            self.calls.append(("stop_cluster", key, {"dry_run": self.dry_run}))
            raise _Refused(409, "cluster is busy")

    io, store, kv = RefusingIO(), DuckStore(ROW_LOW), _paused()

    report = tick(io, store, now=T0, dry_run=False, kv_store=kv)

    assert [r[0] for r in _stop_rows(store)] == ["failed", "deferred"]
    assert store.rows("SELECT COUNT(*) FROM {ops}.ticks") == [(1,)]
    assert any("act failed: cluster_stop" in n and "409" in n for n in report.notes)
    assert not kv.data.get("unrecorded_outcomes")


def test_a_dry_run_defers_nothing():
    io, store = FakeIO(), DuckStore(ROW_LOW)

    tick(io, store, now=T0, dry_run=True, kv_store=_paused())

    assert [r[0] for r in _stop_rows(store)] == ["dry_run"]


def test_a_stop_of_another_cluster_is_carried_out_in_place():
    other = {"key": "c-other", "displayName": "Other", "state": "ACTIVE", "minWorkers": 1, "maxWorkers": 1, "autoStopInMinutes": 5}
    io = FakeIO()
    io.clusters = {"c-other": other}
    store = DuckStore(ROW_LOW)

    tick(io, store, now=T0, dry_run=False, kv_store=MemoryKV({"prev_tier": "paused", "managed_clusters": ["c-other"]}))

    assert store.rows("SELECT status, target FROM {ops}.actions WHERE kind = 'cluster_stop'") == [("applied", "c-other")]


def _rules_holding_a_stop_for_approval():
    from nightshift import gate
    from nightshift.types import Rule

    return [*gate.default_rules(), Rule("ops.stop_needs_approval", 500, {"kind": "cluster_stop"}, "quarantine")]


def _approved_stop(io, store, kv, rules):
    """Tick 0 opens the approval for the stop; a listed person approves it."""
    tick(io, store, now=T0, dry_run=False, kv_store=kv, rules=rules)
    assert _stops(io) == []
    (aid,), = store.rows("SELECT approval_id FROM {ops}.approvals WHERE action_json LIKE '%cluster_stop%'")
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    return aid


def _approval_status(store, aid):
    return store.rows("SELECT status FROM {ops}.approvals WHERE approval_id = '" + aid + "'")[0][0]


def test_an_approved_stop_of_the_ledgers_cluster_is_marked_executed_once_the_stop_is_asked_for():
    io, store, kv, rules = FakeIO(), DuckStore(ROW_LOW), _paused(), _rules_holding_a_stop_for_approval()
    aid = _approved_stop(io, store, kv, rules)

    report = tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)

    assert len(_stops(io)) == 1 and report.approvals_executed == 1
    assert _approval_status(store, aid) == "executed"
    assert [r[0] for r in _stop_rows(store)] == ["deferred", "applied"]


def test_an_approved_stop_whose_outcome_the_ledger_could_not_take_is_marked_by_the_next_tick():
    io = FakeIO()
    store, kv, rules = _LedgerOnTheCluster(io), _paused(), _rules_holding_a_stop_for_approval()
    aid = _approved_stop(io, store, kv, rules)

    tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)
    store.start_cluster()
    assert _approval_status(store, aid) == "executing"             # claimed; the stop took the ledger away
    io.clusters[io.env.cluster_id]["state"] = "STOPPED"

    tick(io, store, now=T0 + timedelta(minutes=60), dry_run=False, kv_store=kv, rules=rules)

    assert _approval_status(store, aid) == "executed" and len(_stops(io)) == 1
    assert [r[0] for r in _stop_rows(store)] == ["deferred", "applied"]
    assert not kv.data.get("unrecorded_outcomes")


# ----------------------------------------------------------------------------- the deferred stop, when things go wrong
def _tick_row(store):
    return store.rows("SELECT actions_proposed, actions_applied FROM {ops}.ticks ORDER BY created_at DESC LIMIT 1")[0]


def test_the_tick_row_does_not_count_a_stop_that_is_only_asked_for_after_it():
    """The tick row is written before the stop is asked for, so it cannot know how the stop went: the stop's own
    outcome row says that. A stop the platform refuses must not be in the row as an applied action."""
    class RefusingIO(FakeIO):
        def stop_cluster(self, key):
            self.calls.append(("stop_cluster", key, {"dry_run": self.dry_run}))
            raise _Refused(409, "cluster is busy")

    store = DuckStore(ROW_LOW)
    tick(RefusingIO(), store, now=T0, dry_run=False, kv_store=_paused())
    assert _tick_row(store)[1] == 0

    store = DuckStore(ROW_LOW)
    tick(FakeIO(), store, now=T0, dry_run=False, kv_store=_paused())
    assert _tick_row(store)[1] == 0 and [r[0] for r in _stop_rows(store)] == ["deferred", "applied"]


def test_a_run_killed_while_it_writes_the_outcome_has_already_put_it_in_its_state():
    """The outcome insert goes through a kernel on a cluster that is stopping and can hang; the run is interrupted.
    What the platform answered is in the state file by then, so the next tick writes it."""
    class Hanging(DuckStore):
        def run_sql(self, sql, timeout=300):
            if "'applied'" in sql and sql.startswith("INSERT") and ".actions" in sql and not getattr(self, "up", False):
                raise KeyboardInterrupt
            return super().run_sql(sql, timeout)

    io, store, kv = FakeIO(), Hanging(ROW_LOW), _paused()
    with pytest.raises(KeyboardInterrupt):
        tick(io, store, now=T0, dry_run=False, kv_store=kv)
    (kept,) = kv.data["unrecorded_outcomes"]
    assert kept["status"] == "applied" and len(_stops(io)) == 1

    store.up = True
    io.clusters[io.env.cluster_id]["state"] = "STOPPED"
    tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv)
    assert [r[0] for r in _stop_rows(store)] == ["deferred", "applied"] and not kv.data["unrecorded_outcomes"]


def test_a_run_killed_as_it_asks_for_the_stop_leaves_a_record_that_says_the_outcome_is_not_known():
    class KilledIO(FakeIO):
        def stop_cluster(self, key):
            raise KeyboardInterrupt

    io, store, kv = KilledIO(), DuckStore(ROW_LOW), _paused()
    with pytest.raises(KeyboardInterrupt):
        tick(io, store, now=T0, dry_run=False, kv_store=kv)
    assert [k["status"] for k in kv.data["unrecorded_outcomes"]] == ["unconfirmed"]

    healthy = FakeIO()
    healthy.clusters[healthy.env.cluster_id]["state"] = "STOPPED"
    tick(healthy, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv)
    assert [r[0] for r in _stop_rows(store)] == ["unconfirmed", "deferred"]
    assert store.rows("SELECT COUNT(*) FROM {ops}.actions WHERE status = 'applied'") == [(0,)]


def test_an_outcome_is_kept_until_the_ledger_shows_it():
    """A store that takes every statement and holds nothing (run_tick.py --no-store / --offline, which --resume can
    use on the real state file) has not written the outcome: it stays in the state for a tick that reaches the ledger."""
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("ns_run_tick", Path(__file__).resolve().parents[1] / "scripts" / "run_tick.py")
    run_tick = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(run_tick)

    io = FakeIO()
    real, kv = _LedgerOnTheCluster(io), _paused()
    tick(io, real, now=T0, dry_run=False, kv_store=kv)
    assert len(kv.data["unrecorded_outcomes"]) == 1
    io.clusters[io.env.cluster_id]["state"] = "STOPPED"

    offline = tick(io, run_tick._MemoryStore(), now=T0 + timedelta(minutes=30), dry_run=True, kv_store=kv)

    assert len(kv.data["unrecorded_outcomes"]) == 1
    assert not any("now written" in n for n in offline.notes)
    real.start_cluster()
    tick(io, real, now=T0 + timedelta(minutes=60), dry_run=False, kv_store=kv)
    assert not kv.data["unrecorded_outcomes"] and [r[0] for r in _stop_rows(real)] == ["deferred", "applied"]


def test_an_approved_stop_is_not_claimed_before_the_tick_has_recorded_itself():
    """The claim is what makes the approval this tick's to execute. A tick that fails on the way to its end (here its
    own tick row) must leave the approval as the person left it, for the next tick."""
    class FailsOnce(DuckStore):
        arm = False

        def run_sql(self, sql, timeout=300):
            if self.arm and sql.startswith(f"INSERT INTO {store_ops()}.ticks"):
                self.arm = False
                raise RuntimeError("write failed")
            return super().run_sql(sql, timeout)

    io, store, kv, rules = FakeIO(), FailsOnce(ROW_LOW), _paused(), _rules_holding_a_stop_for_approval()
    aid = _approved_stop(io, store, kv, rules)
    store.arm = True

    with pytest.raises(RuntimeError, match="write failed"):
        tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)
    assert _stops(io) == [] and _approval_status(store, aid) == "approved"

    report = tick(io, store, now=T0 + timedelta(minutes=60), dry_run=False, kv_store=kv, rules=rules)
    assert len(_stops(io)) == 1 and _approval_status(store, aid) == "executed" and report.approvals_executed == 1


def test_an_approved_stop_the_platform_refuses_marks_the_approval_failed():
    class RefusingIO(FakeIO):
        def stop_cluster(self, key):
            self.calls.append(("stop_cluster", key, {"dry_run": self.dry_run}))
            if not self.dry_run:
                raise _Refused(409, "cluster is busy")
            return {"dry_run": True}

    io, store, kv, rules = RefusingIO(), DuckStore(ROW_LOW), _paused(), _rules_holding_a_stop_for_approval()
    aid = _approved_stop(io, store, kv, rules)

    report = tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)

    assert _approval_status(store, aid) == "failed" and report.approvals_executed == 0
    assert [r[0] for r in _stop_rows(store)] == ["failed", "deferred"]


def test_an_approved_stop_another_drainer_claims_first_is_not_carried_out_here():
    io, kv, rules = FakeIO(), _paused(), _rules_holding_a_stop_for_approval()

    class Raced(DuckStore):
        """Another drainer takes the approval just before this tick writes its tick row."""
        aid = None

        def run_sql(self, sql, timeout=300):
            if self.aid and sql.startswith(f"INSERT INTO {store_ops()}.ticks"):
                self.con.execute(self._t(L.claim_approval_sql(store_ops(), self.aid, "other-drainer", T0 + timedelta(minutes=31))))
                self.aid = None
            return super().run_sql(sql, timeout)

    store = Raced(ROW_LOW)
    aid = _approved_stop(io, store, kv, rules)
    store.aid = aid

    report = tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)

    assert _stops(io) == [] and report.approvals_executed == 0
    assert _approval_status(store, aid) == "executing"              # the other drainer's
    assert [r[0] for r in _stop_rows(store)] == ["failed", "deferred"]
    assert any("not executed here" in n for n in report.notes)


def test_a_tick_the_earlier_version_recorded_without_a_mode_counts_for_both_modes():
    io, store = FakeIO(), DuckStore(ROW_LOW)
    key = _earlier_version_tick(store, dry_run=False)
    store.con.execute(f"UPDATE nightshift_ops.ticks SET dry_run = NULL WHERE tick_id = '{key}'")

    for dry_run in (True, False):
        report = tick(io, store, now=T0 + timedelta(minutes=4), dry_run=dry_run, kv_store=MemoryKV())
        assert report.tier == "unchanged"


def test_the_approve_script_does_not_take_an_earlier_decision_by_the_same_name_for_its_own(capsys):
    from datetime import datetime, timezone

    store = _ScriptStore()
    aid = _pending_row(store)
    store.run_sql(L.reject_sql(store_ops(), aid, "reviewer", now=datetime.now(timezone.utc) - timedelta(minutes=10)))

    code = _approve_script().main(["approve", aid, "--by", "reviewer"], io=store)

    assert code == 1 and "row was not pending (status=rejected); nothing changed" in capsys.readouterr().out


def test_the_outcome_write_right_after_the_stop_does_not_wait_long_for_a_ledger_that_is_going_away():
    """On the platform a statement sent after the stop is accepted is not run: the call waits out its deadline. The
    writes made right after the stop therefore get a short one; the next tick writes the outcome with the usual one."""
    class Timed(DuckStore):
        def __init__(self):
            super().__init__(ROW_LOW)
            self.deadlines = []

        def run_sql(self, sql, timeout=300):
            self.deadlines.append((sql.split(" ", 3)[0] + " " + ("ticks" if ".ticks" in sql else "actions" if ".actions" in sql else "other"), timeout))
            return super().run_sql(sql, timeout)

    io, store = FakeIO(), Timed()
    tick(io, store, now=T0, dry_run=False, kv_store=_paused())

    after_tick_row = store.deadlines[store.deadlines.index(("INSERT ticks", 300)) + 1:]
    assert after_tick_row == [("INSERT actions", 30), ("SELECT actions", 30)]


# ----------------------------------------------------------------------------- second review of the deferred stop
def test_a_preview_cannot_run_while_the_applying_tick_is_asking_for_the_stop():
    """The state is one file, and the applying tick keeps its stop's outcome in it. A second run that loaded that
    state and saved its own copy later would wipe the outcome out, so the second run is refused while the first holds
    the state. The applying tick then records the stop as usual."""
    from nightshift.actuator import StateBusy

    store, kv, refused = DuckStore(ROW_LOW), _paused(), []

    class PreviewDuringStop(FakeIO):
        def stop_cluster(self, key):
            if not self.dry_run:
                try:
                    tick(FakeIO(), store, now=T0 + timedelta(minutes=1), dry_run=True, kv_store=kv)
                except StateBusy as e:
                    refused.append(str(e))
            return super().stop_cluster(key)

    tick(PreviewDuringStop(), store, now=T0, dry_run=False, kv_store=kv)

    assert len(refused) == 1 and "another actuator run" in refused[0]
    assert [r[0] for r in _stop_rows(store)] == ["deferred", "applied"] and not kv.data.get("unrecorded_outcomes")
    # and the state is free again afterwards
    assert tick(FakeIO(), store, now=T0 + timedelta(minutes=2), dry_run=True, kv_store=kv).tier == "paused"


def test_two_runs_on_one_state_file_do_not_overlap(tmp_path):
    from nightshift.actuator import FileKV, StateBusy

    first, second = FileKV(tmp_path / "kv.json", wait_s=0), FileKV(tmp_path / "kv.json", wait_s=0)
    store = DuckStore(ROW_LOW)
    with first.hold():
        with pytest.raises(StateBusy, match="another actuator run"):
            tick(FakeIO(), store, now=T0, dry_run=True, kv_store=second)
        assert store.rows("SELECT COUNT(*) FROM {ops}.ticks") == [(0,)] and not (tmp_path / "kv.json").exists()
    assert tick(FakeIO(), store, now=T0, dry_run=True, kv_store=second).tier == "low_compute"
    assert first.load()["prev_tier"] == "low_compute"


def test_a_confirmed_outcome_is_a_row_of_its_own_beside_an_unconfirmed_one():
    """``actions`` is append-only. A run on another copy of the state (another machine) may have written the stop as
    ``unconfirmed`` before the answer was known; the confirmed outcome must still reach the ledger."""
    from nightshift import actuator as A

    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()
    tick(io, store, now=T0, dry_run=False, kv_store=kv)
    store.start_cluster()
    (kept,) = kv.data["unrecorded_outcomes"]

    A._write_stop_outcome(store, store_ops(), {**kept, "status": "unconfirmed", "result": {"unconfirmed": "x"}})
    A._write_stop_outcome(store, store_ops(), kept)

    assert sorted(r[0] for r in _stop_rows(store)) == ["applied", "deferred", "unconfirmed"]


def test_a_kept_outcome_is_written_only_to_the_ledger_it_came_from():
    """The state file is per workspace, the ledger schema is a setting (NS_OPS). An outcome kept by a run on one
    schema must not be written into another one by a later run with another setting."""
    from nightshift import actuator as A

    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()
    tick(io, store, now=T0, dry_run=False, kv_store=kv)
    (kept,) = kv.data["unrecorded_outcomes"]
    assert kept["ops"] == io.env.ops_qualified and kept["workspace"] == io.env.workspace_id

    class Recording:
        sql = []

        def run_sql(self, sql, timeout=300):
            self.sql.append(sql)
            return [("x",)]

    state, notes = {"unrecorded_outcomes": [dict(kept)]}, []
    A._write_unrecorded_outcomes(Recording(), "default.another_ops", "default.another_ops", io.env.workspace_id, state, notes)
    assert Recording.sql == [] and state["unrecorded_outcomes"] == [kept]
    assert any("another ledger" in n for n in notes)

    A._write_unrecorded_outcomes(Recording(), io.env.ops, io.env.ops_qualified, "another-workspace", state, notes)
    assert Recording.sql == [] and state["unrecorded_outcomes"] == [kept]


def _stopped_under_approval(io, store, kv, rules):
    """An approved stop carried out by a tick whose ledger went away with the cluster: the approval is left claimed."""
    aid = _approved_stop(io, store, kv, rules)
    tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)
    store.start_cluster()
    assert _approval_status(store, aid) == "executing" and len(kv.data["unrecorded_outcomes"]) == 1
    io.clusters[io.env.cluster_id]["state"] = "STOPPED"
    return aid


def test_an_applied_stop_whose_approval_was_swept_as_expired_is_still_marked_executed():
    """The cluster stays down for more than a day. When it is back, another drainer's sweep runs before the actuator
    does and turns the claimed row ``expired``. The stop was applied under this actuator's claim: the row says so."""
    io = FakeIO()
    store, kv, rules = _LedgerOnTheCluster(io), _paused(), _rules_holding_a_stop_for_approval()
    aid = _stopped_under_approval(io, store, kv, rules)
    store.run_sql(L.expire_approvals_sql(store_ops(), T0 + timedelta(hours=30)))
    assert _approval_status(store, aid) == "expired"

    tick(io, store, now=T0 + timedelta(hours=31), dry_run=False, kv_store=kv, rules=rules)

    assert _approval_status(store, aid) == "executed"
    assert [r[0] for r in _stop_rows(store)] == ["deferred", "applied"] and not kv.data["unrecorded_outcomes"]


def test_a_kept_outcome_stays_while_its_approval_cannot_be_marked():
    """The outcome row is written, the mark on the approval fails once: the record is not thrown away as if everything
    had been recorded. The next tick marks it."""
    io = FakeIO()
    store, kv, rules = _LedgerOnTheCluster(io), _paused(), _rules_holding_a_stop_for_approval()
    aid = _stopped_under_approval(io, store, kv, rules)
    inner, failed = store.run_sql, []

    def flaky(sql, timeout=300):
        if sql.startswith(f"UPDATE {store_ops()}.approvals SET status = 'executed'") and not failed:
            failed.append(sql)
            raise RuntimeError("write failed")
        return inner(sql, timeout)

    store.run_sql = flaky
    report = tick(io, store, now=T0 + timedelta(minutes=60), dry_run=True, kv_store=kv, rules=rules)
    assert len(kv.data["unrecorded_outcomes"]) == 1 and any("still not written" in n for n in report.notes)
    assert _approval_status(store, aid) == "executing"

    tick(io, store, now=T0 + timedelta(minutes=90), dry_run=True, kv_store=kv, rules=rules)
    assert _approval_status(store, aid) == "executed" and not kv.data["unrecorded_outcomes"]
    assert [r[0] for r in _stop_rows(store)] == ["deferred", "applied"]


@pytest.mark.parametrize("what", ["rewritten", "deleted"])
def test_a_kept_outcome_does_not_wait_for_an_approval_that_no_longer_carries_its_claim(what):
    """Someone rewrote the approval row by hand, or it is gone. There is nothing left for this record to mark: the
    outcome row is written, the approval is left as it is, and the record does not stay in the state for ever."""
    io = FakeIO()
    store, kv, rules = _LedgerOnTheCluster(io), _paused(), _rules_holding_a_stop_for_approval()
    aid = _stopped_under_approval(io, store, kv, rules)
    if what == "rewritten":
        store.con.execute(f"UPDATE nightshift_ops.approvals SET status = 'rejected', note = 'rewritten' WHERE approval_id = '{aid}'")
    else:
        store.con.execute(f"DELETE FROM nightshift_ops.approvals WHERE approval_id = '{aid}'")

    report = tick(io, store, now=T0 + timedelta(minutes=60), dry_run=True, kv_store=kv, rules=rules)

    assert not kv.data["unrecorded_outcomes"] and [r[0] for r in _stop_rows(store)] == ["deferred", "applied"]
    assert any("no longer carries this run's claim" in n for n in report.notes)
    if what == "rewritten":
        assert _approval_status(store, aid) == "rejected"


def test_a_stop_whose_answer_is_not_known_leaves_its_approval_claimed():
    """The run is killed as it asks for the stop. Nobody knows whether the action ran, so the approval is neither
    ``executed`` nor ``failed``: it stays claimed and expires."""
    class KilledIO(FakeIO):
        def stop_cluster(self, key):
            if not self.dry_run:
                raise KeyboardInterrupt
            return super().stop_cluster(key)

    io, store, kv, rules = KilledIO(), DuckStore(ROW_LOW), _paused(), _rules_holding_a_stop_for_approval()
    aid = _approved_stop(io, store, kv, rules)
    with pytest.raises(KeyboardInterrupt):
        tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)
    healthy = FakeIO()
    healthy.clusters[healthy.env.cluster_id]["state"] = "STOPPED"

    tick(healthy, store, now=T0 + timedelta(minutes=60), dry_run=False, kv_store=kv, rules=rules)

    assert _approval_status(store, aid) == "executing" and not kv.data["unrecorded_outcomes"]
    assert [r[0] for r in _stop_rows(store)] == ["unconfirmed", "deferred"]


def test_the_ledger_a_kept_outcome_names_is_compared_the_way_spark_compares_names():
    from nightshift import actuator as A

    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()
    tick(io, store, now=T0, dry_run=False, kv_store=kv)
    store.start_cluster()
    state, notes = {"unrecorded_outcomes": [dict(kv.data["unrecorded_outcomes"][0])]}, []

    A._write_unrecorded_outcomes(store, store_ops(), io.env.ops_qualified.upper(), io.env.workspace_id, state, notes)

    assert state["unrecorded_outcomes"] == [] and [r[0] for r in _stop_rows(store)] == ["deferred", "applied"]


def test_a_kept_outcome_that_does_not_name_its_ledger_is_not_written_anywhere():
    """A record kept by the version before records named their ledger: it cannot be told which ledger it belongs to,
    so it is not written to the one this run happens to use. It is dropped, and the tick says so."""
    from nightshift import actuator as A

    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()
    tick(io, store, now=T0, dry_run=False, kv_store=kv)
    store.start_cluster()
    homeless = {k: v for k, v in kv.data["unrecorded_outcomes"][0].items() if k not in ("ops", "workspace")}
    state, notes = {"unrecorded_outcomes": [homeless]}, []

    A._write_unrecorded_outcomes(store, store_ops(), io.env.ops_qualified, io.env.workspace_id, state, notes)

    assert state["unrecorded_outcomes"] == [] and [r[0] for r in _stop_rows(store)] == ["deferred"]
    assert any("does not say which ledger" in n and "applied" in n for n in notes)


def test_a_run_on_another_ledger_schema_leaves_a_kept_outcome_where_it_is():
    import dataclasses

    from helpers import FakeStore

    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()
    tick(io, store, now=T0, dry_run=False, kv_store=kv)
    elsewhere = FakeIO()
    elsewhere.env = dataclasses.replace(elsewhere.env, ops="default.another_ops")
    other_ledger = FakeStore()

    report = tick(elsewhere, other_ledger, now=T0 + timedelta(minutes=30), dry_run=True, kv_store=kv)

    assert len(kv.data["unrecorded_outcomes"]) == 1 and any("another ledger" in n for n in report.notes)
    assert not any(q.startswith("INSERT") and ".actions" in q and "cluster_stop" in q and "'applied'" in q for q in other_ledger.sql)


def test_an_expired_row_under_another_claim_is_not_marked_by_this_one():
    store = DuckStore(ROW_LOW)
    aid = _pending_row(store)
    store.con.execute(f"UPDATE nightshift_ops.approvals SET status = 'expired', note = 'executing 2026 claim:theirs' WHERE approval_id = '{aid}'")

    store.run_sql(L.mark_approval_sql(store_ops(), aid, "executed", note="x", now=T0, claim="mine", or_expired=True))
    assert _approval_status(store, aid) == "expired"
    store.run_sql(L.mark_approval_sql(store_ops(), aid, "executed", note="x", now=T0, claim="theirs", or_expired=True))
    assert _approval_status(store, aid) == "executed"


def test_a_preview_by_the_earlier_version_is_this_half_hours_budget_check_for_the_upgraded_run():
    """The earlier version previewed at 03:07 and counted the first low reading (its state has no ``tier_window``).
    The upgraded --apply two minutes later reads the same budget: that is the same half hour, not a second check."""
    io, store = FakeIO(), DuckStore(ROW_LOW)
    key = _earlier_version_tick(store, dry_run=True)
    kv = MemoryKV({"prev_tier": "normal", "pending_tier": "low_compute", "pending_ticks": 1, "last_tick_id": key})

    applied = tick(io, store, now=T0 + timedelta(minutes=2), dry_run=False, kv_store=kv)

    assert applied.tier == "normal" and (kv.data["pending_tier"], kv.data["pending_ticks"]) == ("low_compute", 1)
    assert any("already counted" in n for n in applied.notes)
    # nor is a third run of that half hour
    again = tick(io, store, now=T0 + timedelta(minutes=4), dry_run=True, kv_store=kv)
    assert again.tier == "unchanged"
    # the next half hour is the second check
    assert tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv).tier == "low_compute"


def test_a_state_the_earlier_version_left_in_another_half_hour_is_not_this_half_hours_check():
    io, store = FakeIO(), DuckStore(ROW_LOW)
    key = _earlier_version_tick(store, dry_run=True, now=T0 - timedelta(minutes=30))
    kv = MemoryKV({"prev_tier": "normal", "pending_tier": "low_compute", "pending_ticks": 1, "last_tick_id": key})

    assert tick(io, store, now=T0 + timedelta(minutes=2), dry_run=False, kv_store=kv).tier == "low_compute"


def test_the_earlier_versions_state_alone_shows_it_counted_this_half_hour():
    """The earlier version saved its state and then failed to write its tick row (or the read of ``ticks`` fails now).
    The state still names that half hour's tick, which is enough: the reading is not counted again."""
    from nightshift.actuator import legacy_tick_id

    io, store = FakeIO(), DuckStore(ROW_LOW)
    kv = MemoryKV({"prev_tier": "normal", "pending_tier": "low_compute", "pending_ticks": 1,
                   "last_tick_id": legacy_tick_id(T0, io.env.workspace_id)})

    applied = tick(io, store, now=T0 + timedelta(minutes=2), dry_run=False, kv_store=kv)

    assert applied.tier == "normal" and kv.data["pending_ticks"] == 1


def test_a_starting_state_kept_from_an_older_half_hour_is_not_used_for_the_earlier_versions_tick():
    from nightshift.actuator import legacy_tick_id

    io, store = FakeIO(), DuckStore(ROW_LOW)
    kv = MemoryKV({"prev_tier": "normal", "pending_tier": "low_compute", "pending_ticks": 1,
                   "last_tick_id": legacy_tick_id(T0, io.env.workspace_id), "tier_window_source": "cached",
                   "tier_window_base": {"prev_tier": "critical", "pending_tier": None, "pending_ticks": 0}})

    applied = tick(io, store, now=T0 + timedelta(minutes=2), dry_run=False, kv_store=kv)

    assert applied.tier == "normal" and (kv.data["pending_tier"], kv.data["pending_ticks"]) == ("low_compute", 1)


# ----------------------------------------------------------------------------- holding the state file
def test_a_run_that_waits_gets_the_state_when_the_other_run_lets_go(tmp_path):
    import threading
    import time

    from nightshift.actuator import FileKV

    first, second = FileKV(tmp_path / "kv.json", wait_s=0), FileKV(tmp_path / "kv.json", wait_s=10)
    got = []

    def waiter():
        with second.hold():
            got.append(time.monotonic())

    with first.hold():
        t = threading.Thread(target=waiter)
        t.start()
        time.sleep(0.3)
        assert got == []                 # still waiting while the first run holds the state
        released = time.monotonic()
    t.join(timeout=10)
    assert len(got) == 1 and got[0] >= released


def test_the_lock_is_a_file_of_its_own_beside_the_state_file(tmp_path):
    from nightshift.actuator import FileKV

    state = tmp_path / "kv_ws.lock"      # even a state file with this name is not the lock, and is not emptied
    kv = FileKV(state, wait_s=0)
    kv.save({"prev_tier": "normal"})
    with kv.hold():
        assert (tmp_path / "kv_ws.lock.lock").exists()
    assert kv.load() == {"prev_tier": "normal"}


def test_a_state_file_that_cannot_be_locked_stops_the_run_before_it_does_anything(tmp_path, monkeypatch):
    """Where the file cannot be locked (a filesystem without locks), two runs would both go ahead and overwrite each
    other's state. The run is refused with an error that says so, before it reads the ledger or plans anything."""
    import errno
    import fcntl

    from nightshift.actuator import FileKV, StateLockUnavailable

    def no_locks(fh, op):
        raise OSError(errno.ENOLCK, "No locks available")

    monkeypatch.setattr(fcntl, "flock", no_locks)
    io, store = FakeIO(), DuckStore(ROW_LOW)

    with pytest.raises(StateLockUnavailable, match="cannot be locked"):
        tick(io, store, now=T0, dry_run=True, kv_store=FileKV(tmp_path / "kv.json", wait_s=0))
    assert store.sql == [] and io.calls == [] and not (tmp_path / "kv.json").exists()


def test_a_platform_without_file_locks_stops_the_run_too(tmp_path, monkeypatch):
    import builtins

    from nightshift.actuator import FileKV, StateLockUnavailable

    real = builtins.__import__
    monkeypatch.setattr(builtins, "__import__", lambda name, *a, **k: (_ for _ in ()).throw(ImportError(name)) if name == "fcntl" else real(name, *a, **k))
    io, store = FakeIO(), DuckStore(ROW_LOW)

    with pytest.raises(StateLockUnavailable, match="no file locks"):
        tick(io, store, now=T0, dry_run=True, kv_store=FileKV(tmp_path / "kv.json", wait_s=0))
    assert store.sql == [] and io.calls == []


def test_running_without_the_lock_is_a_setting_the_operator_chooses(tmp_path, monkeypatch):
    import errno
    import fcntl

    from nightshift.actuator import FileKV

    monkeypatch.setattr(fcntl, "flock", lambda fh, op: (_ for _ in ()).throw(OSError(errno.ENOLCK, "No locks available")))
    monkeypatch.setenv("NS_STATE_LOCK", "off")

    report = tick(FakeIO(), DuckStore(ROW_LOW), now=T0, dry_run=True, kv_store=FileKV(tmp_path / "kv.json", wait_s=0))

    assert report.tier == "low_compute" and any("NS_STATE_LOCK=off" in n for n in report.notes)


def test_the_wait_for_the_state_file_is_a_number_of_seconds(tmp_path, monkeypatch):
    from nightshift.actuator import FileKV

    monkeypatch.setenv("NS_STATE_WAIT_S", "2m")
    with pytest.raises(ValueError, match="NS_STATE_WAIT_S must be a number of seconds"):
        FileKV(tmp_path / "kv.json")
    monkeypatch.setenv("NS_STATE_WAIT_S", "45")
    assert FileKV(tmp_path / "kv.json").wait_s == 45.0


def test_a_tick_that_waited_for_the_state_reads_the_clock_after_the_wait():
    """A run that waits for another one must not tick the half hour that ended while it waited."""
    import contextlib
    from datetime import datetime, timezone

    class SlowKV(MemoryKV):
        @contextlib.contextmanager
        def hold(self):
            self.granted_at = datetime.now(timezone.utc)
            yield

    kv, store = SlowKV(), DuckStore(ROW_LOW)
    tick(FakeIO(), store, dry_run=True, kv_store=kv)
    (started_at,) = store.rows("SELECT started_at FROM {ops}.ticks")[0]
    assert started_at >= kv.granted_at.replace(tzinfo=None)


def test_a_kept_outcome_stays_while_the_approval_is_still_claimed_and_not_marked():
    """The mark statement goes through and changes nothing (the ledger took it and lost it). The row is still this
    record's, claimed: the record stays for the next tick."""
    io = FakeIO()
    store, kv, rules = _LedgerOnTheCluster(io), _paused(), _rules_holding_a_stop_for_approval()
    aid = _stopped_under_approval(io, store, kv, rules)
    inner = store.run_sql
    store.run_sql = lambda sql, timeout=300: [] if sql.startswith(f"UPDATE {store_ops()}.approvals SET status = 'executed'") else inner(sql, timeout)

    report = tick(io, store, now=T0 + timedelta(minutes=60), dry_run=True, kv_store=kv, rules=rules)

    assert len(kv.data["unrecorded_outcomes"]) == 1 and _approval_status(store, aid) == "executing"
    assert any("still not written" in n and "does not show approval" in n for n in report.notes)


def test_a_kept_outcome_does_not_wait_for_an_approval_whose_note_someone_appended_to():
    """The mark needs the note to end with the claim. A row someone appended to by hand can never be marked, so the
    record is not kept waiting for it."""
    io = FakeIO()
    store, kv, rules = _LedgerOnTheCluster(io), _paused(), _rules_holding_a_stop_for_approval()
    aid = _stopped_under_approval(io, store, kv, rules)
    store.con.execute(f"UPDATE nightshift_ops.approvals SET note = note || ' | looked at by ops' WHERE approval_id = '{aid}'")

    report = tick(io, store, now=T0 + timedelta(minutes=60), dry_run=True, kv_store=kv, rules=rules)

    assert not kv.data["unrecorded_outcomes"] and any("no longer carries this run's claim" in n for n in report.notes)


def test_a_lock_another_run_holds_is_busy_under_either_error_the_platform_reports(tmp_path, monkeypatch):
    import errno
    import fcntl

    from nightshift.actuator import FileKV, StateBusy

    for code in (errno.EWOULDBLOCK, errno.EACCES):
        monkeypatch.setattr(fcntl, "flock", lambda fd, op, code=code: (_ for _ in ()).throw(OSError(code, "held")) if op & fcntl.LOCK_NB else None)
        with pytest.raises(StateBusy):
            with FileKV(tmp_path / "kv.json", wait_s=0).hold():
                pass


def test_the_lock_file_is_closed_even_when_letting_go_of_the_lock_fails(tmp_path, monkeypatch):
    import fcntl
    import os

    from nightshift.actuator import FileKV

    closed, real_close, real_flock = [], os.close, fcntl.flock

    def flock(fd, op):
        if op == fcntl.LOCK_UN:
            raise OSError("unlock failed")
        return real_flock(fd, op)

    monkeypatch.setattr(fcntl, "flock", flock)
    monkeypatch.setattr(os, "close", lambda fd: (closed.append(fd), real_close(fd))[1])
    with pytest.raises(OSError, match="unlock failed"):
        with FileKV(tmp_path / "kv.json", wait_s=0).hold():
            pass
    assert len(closed) == 1
    monkeypatch.undo()
    with FileKV(tmp_path / "kv.json", wait_s=0).hold():      # closing let go of the lock
        pass


@pytest.mark.parametrize("raw", ["nan", "inf", "-1"])
def test_a_wait_that_is_not_a_length_of_time_is_refused(tmp_path, monkeypatch, raw):
    from nightshift.actuator import FileKV

    monkeypatch.setenv("NS_STATE_WAIT_S", raw)
    with pytest.raises(ValueError, match="NS_STATE_WAIT_S must be a number of seconds"):
        FileKV(tmp_path / "kv.json")


def test_the_approve_script_does_not_promise_execution_for_an_approval_that_expired_as_it_was_written(capsys):
    """Opening the kernel session takes a while. The write lands, and by the time the script reads the row back the
    approval is past its expires_at: it says so, and not that the next tick executes it."""
    from datetime import datetime, timezone

    store = _ScriptStore()
    aid = _pending_row(store)
    store.after_update = lambda: store.con.execute(store._t(
        f"UPDATE {store_ops()}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc) - timedelta(seconds=1))}"))

    code = _approve_script().main(["approve", aid, "--by", "reviewer"], io=store)

    out = capsys.readouterr().out
    assert code == 0 and "expired at" in out and "no tick will execute it" in out and "next actuator tick executes it" not in out


def test_the_approve_script_says_until_when_the_approval_can_be_executed(capsys):
    store = _ScriptStore()
    aid = _pending_row(store)
    (expires_at,) = store.rows("SELECT expires_at FROM {ops}.approvals")[0]

    assert _approve_script().main(["approve", aid, "--by", "reviewer"], io=store) == 0
    assert f"it expires at {str(expires_at)[:19]} UTC" in capsys.readouterr().out


def test_the_approve_script_does_not_call_an_approval_a_sweep_expired_picked_up(capsys):
    from datetime import datetime, timezone

    store = _ScriptStore()
    aid = _pending_row(store)

    def swept():
        now = datetime.now(timezone.utc)
        store.con.execute(store._t(f"UPDATE {store_ops()}.approvals SET expires_at = {L.lit(now - timedelta(seconds=1))}"))
        store.con.execute(store._t(L.expire_approvals_sql(store_ops(), now)))

    store.after_update = swept
    code = _approve_script().main(["approve", aid, "--by", "reviewer"], io=store)

    out = capsys.readouterr().out
    assert code == 0 and "no tick will execute it" in out and "picked the approval up" not in out


def test_the_approve_script_holds_the_expiry_to_the_clock_after_the_session_has_opened(capsys):
    """Opening the kernel session takes a while. An approval that ran out meanwhile is not approved."""
    from datetime import datetime, timezone

    class SlowToOpen(_ScriptStore):
        opened = False

        def run_sql(self, sql, timeout=300):
            if not self.opened:
                self.opened = True      # the first statement opens the session: the row's time runs out meanwhile
                self.con.execute(self._t(f"UPDATE {store_ops()}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc))}"))
            return super().run_sql(sql, timeout)

    store = SlowToOpen()
    aid = _pending_row(store)
    store.opened = False

    code = _approve_script().main(["approve", aid, "--by", "reviewer"], io=store)

    assert code == 1 and "past its expires_at" in capsys.readouterr().out
    assert store.rows("SELECT status FROM {ops}.approvals") == [("pending",)]


@pytest.mark.parametrize("code", ["EBADF", "EINVAL", "ENOTSUP"])
def test_any_lock_error_other_than_held_refuses_the_run(tmp_path, monkeypatch, code):
    import errno
    import fcntl

    from nightshift.actuator import FileKV, StateLockUnavailable

    monkeypatch.setattr(fcntl, "flock", lambda fd, op: (_ for _ in ()).throw(OSError(getattr(errno, code), code)))
    with pytest.raises(StateLockUnavailable):
        with FileKV(tmp_path / "kv.json", wait_s=0).hold():
            pass


def test_the_lock_file_is_opened_for_writing_where_it_can_be(tmp_path, monkeypatch):
    """Some filesystems give an exclusive lock only on a descriptor opened for writing."""
    import fcntl
    import os

    from nightshift.actuator import FileKV

    modes = []
    real = fcntl.flock
    monkeypatch.setattr(fcntl, "flock", lambda fd, op: (modes.append(fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE), real(fd, op))[1])
    with FileKV(tmp_path / "kv.json", wait_s=0).hold():
        pass
    assert modes[0] == os.O_RDWR


@pytest.mark.parametrize("value", ["on", "1", "true", ""])
def test_only_off_takes_the_lock_out(tmp_path, monkeypatch, value):
    from nightshift.actuator import FileKV, StateBusy

    monkeypatch.setenv("NS_STATE_LOCK", value)
    with FileKV(tmp_path / "kv.json", wait_s=0).hold():
        with pytest.raises(StateBusy):
            with FileKV(tmp_path / "kv.json", wait_s=0).hold():
                pass


def test_an_approved_stop_waits_for_a_drafting_pass_and_is_executed_after_it():
    """A stop a person approved is not carried out under a running drafting pass either: the gate refuses it while the
    pass counts as a run, the approval stays approved, and the tick after the pass executes it."""
    from datetime import datetime, timezone

    io, store, kv, rules = FakeIO(), DuckStore(ROW_LOW), _paused(), _rules_holding_a_stop_for_approval()
    aid = _approved_stop(io, store, kv, rules)
    live = {"id": "p1", "cluster": io.env.cluster_id, "until": (datetime.now(timezone.utc) + timedelta(minutes=40)).isoformat()}
    state = kv.load()
    kv.save({**state, "drafting_passes": [live]})

    during = tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)
    assert _stops(io) == [] and _approval_status(store, aid) == "approved"
    assert any("safety.active_runs" in n and "left approved" in n for n in during.notes)

    state = kv.load()
    kv.save({**state, "drafting_passes": []})
    after = tick(io, store, now=T0 + timedelta(minutes=60), dry_run=False, kv_store=kv, rules=rules)
    assert len(_stops(io)) == 1 and _approval_status(store, aid) == "executed" and after.approvals_executed == 1


def test_the_approve_script_does_not_say_never_for_an_approval_a_tick_then_executes(capsys):
    """The write lands. A tick claims and executes the action, and then the approval's time is up. The script says
    what it says from one read of the row: never "no tick will execute it" about an action a tick has executed."""
    from datetime import datetime, timezone

    class DrainedBetweenReads(_ScriptStore):
        reads = None

        def run_sql(self, sql, timeout=300):
            if sql.startswith("UPDATE") and "approved_by" in sql:
                self.reads = 0
            elif sql.startswith("SELECT") and self.reads is not None:
                self.reads += 1
                if self.reads == 2:
                    now = datetime.now(timezone.utc)
                    self.con.execute(self._t(L.claim_approval_sql(store_ops(), self.aid, "claim-1", now)))
                    self.con.execute(self._t(L.mark_approval_sql(store_ops(), self.aid, "executed", note="by tick", now=now, claim="claim-1")))
                    self.con.execute(self._t(f"UPDATE {store_ops()}.approvals SET expires_at = {L.lit(now - timedelta(seconds=1))}"))
            return super().run_sql(sql, timeout)

    store = DrainedBetweenReads()
    store.aid = _pending_row(store)

    code = _approve_script().main(["approve", store.aid, "--by", "reviewer"], io=store)

    assert code == 0 and "no tick will execute it" not in capsys.readouterr().out
    assert store.reads == 1                           # one read of the row after the write


def test_one_read_tells_the_status_the_expiry_and_whose_decision_it_is():
    from datetime import datetime, timezone

    store = DuckStore(ROW_LOW)
    aid = _pending_row(store)
    at = datetime.now(timezone.utc)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=at))

    (row,) = store.run_sql(L.approval_decision_sql(store_ops(), aid, "reviewer", at, at + timedelta(minutes=1)))
    (other,) = store.run_sql(L.approval_decision_sql(store_ops(), aid, "lee", at, at + timedelta(days=2)))

    assert (row[0], row[1], row[2], row[6], row[7]) == (aid, "approved", "reviewer", True, True)
    assert (other[1], other[6], other[7]) == ("approved", False, False)


@pytest.mark.parametrize("outcome", ["executing", "executed", "failed"])
def test_the_approve_script_reports_an_executed_approval_as_picked_up_even_when_its_time_is_up_by_then(outcome, capsys):
    from datetime import datetime, timezone

    store = _ScriptStore()
    aid = _pending_row(store)

    def drained_and_out_of_time():
        now = datetime.now(timezone.utc)
        store.con.execute(store._t(L.claim_approval_sql(store_ops(), aid, "claim-1", now)))
        if outcome != "executing":
            store.con.execute(store._t(L.mark_approval_sql(store_ops(), aid, outcome, note="by tick", now=now, claim="claim-1")))
        store.con.execute(store._t(f"UPDATE {store_ops()}.approvals SET expires_at = {L.lit(now - timedelta(seconds=1))}"))

    store.after_update = drained_and_out_of_time
    code = _approve_script().main(["approve", aid, "--by", "reviewer"], io=store)

    out = capsys.readouterr().out
    assert code == 0 and f"picked the approval up (status={outcome})" in out and "no tick will execute it" not in out


# ----------------------------------------------------------------------------- an approval that runs out during a tick
def test_a_tick_does_not_execute_an_approval_that_ran_out_between_its_start_and_its_claim(monkeypatch):
    """The tick starts with the approval still good and lists it. Its time is up before the tick gets to claim it.
    The approver, looking at the row then, is told no tick will execute it: so the tick must not."""
    from nightshift import actuator as A

    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid, _did, _action = _open_real_approval(io, store, kv)
    start = T0 + timedelta(minutes=30)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    store.con.execute(f"UPDATE nightshift_ops.approvals SET expires_at = {L.lit(start + timedelta(seconds=5))}")
    ticking = iter(range(0, 100000, 10))                      # every look at the clock is ten seconds later
    monkeypatch.setattr(A.time, "monotonic", lambda: float(next(ticking)))

    report = tick(io, store, now=start, dry_run=False, kv_store=kv)

    assert _resizes(io) == [] and report.approvals_executed == 0
    assert store.rows("SELECT status FROM {ops}.approvals") == [("approved",)]
    assert any("ran out before it could be claimed" in n for n in report.notes)


def test_a_claim_is_refused_for_an_approval_past_its_expiry():
    store = DuckStore(ROW_LOW)
    aid = _pending_row(store)
    (expires_at,) = store.rows("SELECT expires_at FROM {ops}.approvals")[0]
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=expires_at - timedelta(hours=1)))

    store.run_sql(L.claim_approval_sql(store_ops(), aid, "late", expires_at + timedelta(seconds=1)))
    assert _approval_status(store, aid) == "approved"
    store.run_sql(L.claim_approval_sql(store_ops(), aid, "in-time", expires_at - timedelta(seconds=1)))
    assert _approval_status(store, aid) == "executing"


@pytest.mark.parametrize("cmd, said", [("approve", "no tick will execute it"), ("reject", "")])
def test_the_approve_script_judges_time_left_at_the_read_not_at_the_decision(cmd, said, capsys):
    """The write lands in time and the approval runs out right after, before the script reads the row."""
    from datetime import datetime, timezone

    store = _ScriptStore()
    aid = _pending_row(store)
    store.after_update = lambda: store.con.execute(store._t(
        f"UPDATE {store_ops()}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc))}"))

    assert _approve_script().main([cmd, aid, "--by", "reviewer"], io=store) == 0
    out = capsys.readouterr().out
    assert said in out and "next actuator tick executes it" not in out


class _LiveLedger(DuckStore):
    """The ledger itself, as opposed to a stand-in used offline: it does not say ``simulated_time``, so what is done
    to it is held to the time it is, by its own clock."""
    simulated_time = False


def test_a_claim_in_flight_when_the_approval_runs_out_does_not_take_it():
    """A tick builds its claim while the approval is still good; the statement reaches the ledger after the approval's
    time is up (a kernel round trip). The ledger holds the claim to the time it executes it."""
    import time
    from datetime import datetime, timezone

    io, store, kv = FakeIO(), _LiveLedger(ROW_LOW), MemoryKV()
    tick(io, store, dry_run=True, kv_store=kv)                                # a preview opens the approval
    (aid,) = store.rows("SELECT approval_id FROM {ops}.approvals")[0]
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=datetime.now(timezone.utc)))
    inner, runs_out = store.run_sql, []

    def slow_to_arrive(sql, timeout=300):
        if sql.startswith(f"UPDATE {store_ops()}.approvals SET status = 'executing'") and not runs_out:
            runs_out.append(datetime.now(timezone.utc) + timedelta(seconds=0.3))
            store.con.execute(f"UPDATE nightshift_ops.approvals SET expires_at = {L.lit(runs_out[0])}")
            time.sleep(0.6)                                                   # the statement is on its way
        return inner(sql, timeout)

    store.run_sql = slow_to_arrive
    report = tick(io, store, dry_run=False, kv_store=kv)

    assert runs_out and _resizes(io) == [] and report.approvals_executed == 0
    assert store.rows("SELECT status FROM {ops}.approvals") == [("approved",)]
    assert any("ran out before it could be claimed" in n for n in report.notes)


def test_an_offline_stand_in_for_the_ledger_is_judged_by_the_time_the_tick_is_told():
    """A store that stands in for the ledger offline (a test, run_tick.py --offline) lives in the time the tick is
    given: an approval of that time is executed by a tick of that time."""
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    assert store.simulated_time is True
    aid, _did, _action = _open_real_approval(io, store, kv)                   # all of this is days ago
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))

    report = _tick(io, store, 1, kv)

    assert report.approvals_executed == 1 and len(_resizes(io)) == 1


def test_a_tick_told_another_time_does_not_execute_on_the_live_ledger_an_approval_that_has_expired():
    """run_tick.py --now with --apply acts on the real platform. Whatever time the tick is told, an approval whose
    expires_at has passed by the ledger's own clock is not claimed, so its action is not carried out."""
    from datetime import datetime, timezone

    io, store, kv = FakeIO(), _LiveLedger(ROW_LOW), MemoryKV()
    aid, _did, _action = _open_real_approval(io, store, kv)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    # its time is up by the ledger's own clock, though not by the time the tick is told (T0 + 30 minutes, days ago)
    store.con.execute(f"UPDATE nightshift_ops.approvals SET expires_at = {L.lit(datetime.now(timezone.utc) - timedelta(minutes=1))}")

    report = _tick(io, store, 1, kv)

    # the ledger's own clock decides: the approval is past its expires_at, so the sweep marks it and nothing lists it
    # (the tick then proposes the resize afresh, which opens a new approval for a person to look at)
    assert _resizes(io) == [] and report.approvals_executed == 0
    assert _approval_status(store, aid) == "expired"


def test_a_tick_told_a_later_time_does_not_expire_a_good_approval_on_the_live_ledger():
    """run_tick.py --now three days ahead, on the real ledger. A pending approval with a day left by the ledger's own
    clock is not swept as expired, and stays there for its approver."""
    from datetime import datetime, timezone

    io, store, kv = FakeIO(), _LiveLedger(ROW_LOW), MemoryKV()
    aid = _pending_row(store)                                               # opened an hour ago, a day left

    tick(io, store, now=datetime.now(timezone.utc) + timedelta(days=3), dry_run=True, kv_store=kv)

    assert _approval_status(store, aid) == "pending"


def test_an_offline_stand_in_sweeps_by_the_time_the_tick_is_told():
    from datetime import datetime, timezone

    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    aid = _pending_row(store)

    tick(io, store, now=datetime.now(timezone.utc) + timedelta(days=3), dry_run=True, kv_store=kv)

    assert _approval_status(store, aid) == "expired"


def test_a_tick_told_a_later_time_still_executes_a_good_approval_on_the_live_ledger():
    """run_tick.py --now thirty hours ahead with --apply, on the real ledger. An approval a person gave, with a day
    left by the ledger's own clock, is listed and executed: the time the tick is told, which is past the approval's
    expires_at, does not take it off the list."""
    from datetime import datetime, timezone

    io, store, kv = FakeIO(), _LiveLedger(ROW_LOW), MemoryKV()
    tick(io, store, dry_run=True, kv_store=kv)                                # a preview opens the approval, now
    (aid,) = store.rows("SELECT approval_id FROM {ops}.approvals")[0]
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=datetime.now(timezone.utc)))

    report = tick(io, store, now=datetime.now(timezone.utc) + timedelta(hours=30), dry_run=False, kv_store=kv)

    assert report.approvals_executed == 1 and _approval_status(store, aid) == "executed" and len(_resizes(io)) >= 1


# ----------------------------------------------------------------------------- a new approval's 24 hours
def _hours_left(store):
    """For each approval, how long it has left by the real clock, and how long ago it was requested, in hours."""
    from datetime import datetime, timezone

    real = datetime.now(timezone.utc).replace(tzinfo=None)
    return [((expires - real).total_seconds() / 3600, (real - requested).total_seconds() / 3600)
            for expires, requested in store.rows("SELECT expires_at, requested_at FROM {ops}.approvals")]


@pytest.mark.parametrize("days_off", [3, -3])
def test_an_approval_opened_on_the_live_ledger_has_its_24_hours_by_the_ledgers_clock(days_off):
    """run_tick.py --now, three days ahead or three days back, on the real ledger. The ledger judges an approval's
    expiry by its own clock, so the approval a tick opens must get its 24 hours from that clock too: not 96 hours
    because the tick was told a later time, nor an approval that is two days expired the moment it is opened."""
    from datetime import datetime, timezone

    io, store = FakeIO(), _LiveLedger(ROW_LOW)

    report = tick(io, store, now=datetime.now(timezone.utc) + timedelta(days=days_off), dry_run=True, kv_store=MemoryKV())

    assert report.approvals_opened >= 1
    for left, requested_ago in _hours_left(store):
        assert 23.9 < left < 24.1 and -0.1 < requested_ago < 0.1


def test_an_approval_opened_on_an_offline_stand_in_has_its_24_hours_from_the_time_the_tick_is_told():
    io, store = FakeIO(), DuckStore(ROW_LOW)

    tick(io, store, now=T0, dry_run=True, kv_store=MemoryKV())

    assert store.rows("SELECT DISTINCT expires_at, requested_at FROM {ops}.approvals") == [
        ((T0 + timedelta(hours=24)).replace(tzinfo=None), T0.replace(tzinfo=None))]


# ----------------------------------------------------------------------------- a decision that arrives too late
class _LiveScriptStore(_ScriptStore):
    """The ledger itself (not a stand-in), whose UPDATE takes a while to arrive."""
    simulated_time = False
    delay = 0.0

    def run_sql(self, sql, timeout=300):
        if sql.startswith("UPDATE") and "approved_by" in sql and self.delay:
            import time

            time.sleep(self.delay)
        return super().run_sql(sql, timeout)


@pytest.mark.parametrize("cmd", ["approve", "reject"])
def test_the_approve_script_does_not_record_a_decision_that_reaches_the_ledger_after_the_expiry(cmd, capsys):
    """The row has a moment left when the script builds its UPDATE, and none when the statement reaches the ledger.
    The ledger holds the decision to the time it runs the statement: nothing is recorded under the reviewer's name."""
    store = _LiveScriptStore()
    aid = _pending_row(store, expires_in=timedelta(seconds=0.4))
    store.delay = 0.8

    code = _approve_script().main([cmd, aid, "--by", "reviewer"], io=store)

    assert code == 1 and "nothing changed" in capsys.readouterr().out
    assert store.rows("SELECT status, approved_by FROM {ops}.approvals") == [("pending", None)]


def test_a_decision_is_identified_by_the_callers_time_and_judged_by_the_ledgers():
    at = T0 + timedelta(minutes=5)

    live = L.approve_sql("o.s", "ap1", "reviewer", now=at, at_execution=True)
    offline = L.approve_sql("o.s", "ap1", "reviewer", now=at)

    stamp = L.lit(at)
    assert f"approved_at = {stamp}" in live and f"expires_at > {L.LEDGER_NOW})" in live
    assert f"approved_at = {stamp}" in offline and f"expires_at > {stamp})" in offline
    assert L.LEDGER_NOW in L.reject_sql("o.s", "ap1", "reviewer", now=at, at_execution=True)


# ----------------------------------------------------------------------------- a preview, an approval and an apply told different times
@pytest.mark.parametrize("opened_days_off, applied_days_off", [(-3, 0), (0, 3), (3, 0), (0, -3)])
def test_an_approval_opened_and_executed_by_ticks_told_different_times_is_executed(opened_days_off, applied_days_off):
    """On the real ledger: a preview told one time opens the approval, a person approves it, and a run with --apply
    told another time executes it. The approval has its 24 hours by the ledger's clock; the decision that opened it
    is timed and aged by that clock too, so it is not found "too old" (or not yet written) by the second run."""
    from datetime import datetime, timezone

    real = datetime.now(timezone.utc)
    io, store, kv = FakeIO(), _LiveLedger(ROW_LOW), MemoryKV()
    tick(io, store, now=real + timedelta(days=opened_days_off), dry_run=True, kv_store=kv)
    (aid,) = store.rows("SELECT approval_id FROM {ops}.approvals WHERE action_json LIKE '%cluster_update%'")[0]
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=real, at_execution=True))

    report = tick(io, store, now=real + timedelta(days=applied_days_off, minutes=31), dry_run=False, kv_store=kv)

    assert _approval_status(store, aid) == "executed" and report.approvals_executed == 1, [n for n in report.notes if aid in n]


# ----------------------------------------------------------------------------- a stop whose answer never arrived
class _Answer:
    def __init__(self, status):
        self.status_code = status


def _with(error, **attrs):
    for name, value in attrs.items():
        setattr(error, name, value)
    return error


LOST_ANSWERS = {
    "timeout": lambda: TimeoutError("timed out"),
    "connection reset": lambda: ConnectionResetError("connection reset by peer"),
    "an error that says nothing": lambda: RuntimeError("no response"),
    "gateway timeout": lambda: _with(RuntimeError("upstream timed out"), status_code=504),
    "server error in the text": lambda: RuntimeError("HTTP 502 Bad Gateway"),
}
REFUSALS = {
    "status_code on the error": lambda: _with(RuntimeError("conflict"), status_code=409),
    "status on the error": lambda: _with(RuntimeError("conflict"), status=409),
    "status on its response": lambda: _with(RuntimeError("conflict"), response=_Answer(409)),
    "status in the text": lambda: RuntimeError("HTTP 409: cluster is busy"),
    "client error in the text": lambda: RuntimeError("404 Client Error: Not Found for url: https://example.invalid/x"),
}


def _stop_raises(make, stops_anyway):
    class Lossy(FakeIO):
        def stop_cluster(self, key):
            self.calls.append(("stop_cluster", key, {"dry_run": self.dry_run}))
            if self.dry_run:
                return {"dry_run": True}
            if stops_anyway:
                self.clusters[key]["state"] = "STOPPED"
            raise make()
    return Lossy()


@pytest.mark.parametrize("lost", sorted(LOST_ANSWERS))
def test_a_stop_whose_answer_is_lost_is_recorded_as_unconfirmed_not_failed(lost):
    """The platform stops the cluster and the client never gets the answer (a timeout, a dropped connection). Nobody
    was told the stop was refused, so the outcome is not ``failed``: it is not known."""
    io, store, kv = _stop_raises(LOST_ANSWERS[lost], stops_anyway=True), DuckStore(ROW_LOW), _paused()

    report = tick(io, store, now=T0, dry_run=False, kv_store=kv)

    assert io.clusters[io.env.cluster_id]["state"] == "STOPPED"
    assert [r[0] for r in _stop_rows(store)] == ["unconfirmed", "deferred"] and not kv.data.get("unrecorded_outcomes")
    assert any("cluster_stop" in n and "not known" in n for n in report.notes), report.notes


@pytest.mark.parametrize("lost", sorted(LOST_ANSWERS))
def test_an_approved_stop_whose_answer_is_lost_leaves_its_approval_claimed(lost):
    io, store, kv, rules = (_stop_raises(LOST_ANSWERS[lost], stops_anyway=True), DuckStore(ROW_LOW), _paused(),
                            _rules_holding_a_stop_for_approval())
    aid = _approved_stop(io, store, kv, rules)

    report = tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)

    assert _approval_status(store, aid) == "executing" and report.approvals_executed == 0
    assert [r[0] for r in _stop_rows(store)] == ["unconfirmed", "deferred"]


@pytest.mark.parametrize("refusal", sorted(REFUSALS))
def test_a_stop_the_platform_answers_with_a_refusal_is_recorded_as_failed(refusal):
    io, store, kv, rules = (_stop_raises(REFUSALS[refusal], stops_anyway=False), DuckStore(ROW_LOW), _paused(),
                            _rules_holding_a_stop_for_approval())
    aid = _approved_stop(io, store, kv, rules)

    tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)

    assert _approval_status(store, aid) == "failed" and [r[0] for r in _stop_rows(store)] == ["failed", "deferred"]


def test_the_approve_script_names_the_time_zone_its_expiry_is_shown_in(capsys):
    """A timestamp is shown in the zone of the session that reads it; the script says which, and does not call it UTC."""
    class Elsewhere(_ScriptStore):
        def run_sql(self, sql, timeout=300):
            rows = super().run_sql(sql, timeout)
            if sql.startswith("SELECT approval_id, status, approved_by, approved_at"):
                return [(*rows[0][:5], "2026-12-02 20:47:09.123456", *rows[0][6:8], "Asia/Tokyo")]
            return rows

    store = Elsewhere()
    aid = _pending_row(store)

    assert _approve_script().main(["approve", aid, "--by", "reviewer"], io=store) == 0
    out = capsys.readouterr().out
    assert "it expires at 2026-12-02 20:47:09 Asia/Tokyo" in out and "UTC" not in out.split("it expires at")[1]


# ----------------------------------------------------------------------------- what counts as the platform's refusal
def _raised_from(inner, outer):
    try:
        try:
            raise inner
        except Exception as e:
            raise outer from e
    except Exception as wrapped:
        return wrapped


def _http_error(status):
    import urllib.error

    return urllib.error.HTTPError("https://example.invalid/x", status, "said", {}, None)


@pytest.mark.parametrize("error, refused", [
    (_http_error(409), True), (_http_error(404), True), (_http_error(503), False),
    (_with(RuntimeError("conflict"), status_code="409"), True),                       # a status kept as text
    (_raised_from(_with(RuntimeError("conflict"), status_code=409), RuntimeError("stop failed")), True),
    (_raised_from(TimeoutError("timed out"), RuntimeError("stop failed")), False),
    (_raised_from(_with(RuntimeError("conflict"), status_code=409), _with(RuntimeError("gateway"), status_code=502)), False),
    (RuntimeError("HTTP 502 Bad Gateway: upstream answered with status 404"), False),  # the first status is the answer
    (RuntimeError("HTTP 409 Conflict (after HTTP 502)"), True),
    (RuntimeError("409 cluster is busy"), False),                                      # a bare number is not a status
    (_with(RuntimeError("x"), status=7), False), (_with(RuntimeError("x"), status_code=True), False),
])
def test_an_error_is_a_refusal_only_when_it_carries_the_platforms_4xx_answer(error, refused):
    from nightshift import actuator as A

    assert A._platform_refused(error) is refused


def test_a_refusal_for_a_cluster_that_is_stopping_all_the_same_is_not_recorded_as_failed():
    """A client that sends the stop again after a lost answer gets a refusal the second time (409: the cluster is
    already stopping). The stop took effect, so it is not ``failed``; whose request did it is not known."""
    class Retried(FakeIO):
        def stop_cluster(self, key):
            self.calls.append(("stop_cluster", key, {"dry_run": self.dry_run}))
            if self.dry_run:
                return {"dry_run": True}
            self.clusters[key]["state"] = "STOPPING"
            raise _Refused(409, "Conflict")

    io, store, kv, rules = Retried(), DuckStore(ROW_LOW), _paused(), _rules_holding_a_stop_for_approval()
    aid = _approved_stop(io, store, kv, rules)

    report = tick(io, store, now=T0 + timedelta(minutes=30), dry_run=False, kv_store=kv, rules=rules)

    assert _approval_status(store, aid) == "executing" and [r[0] for r in _stop_rows(store)] == ["unconfirmed", "deferred"]
    assert any("STOPPING" in n for n in report.notes), report.notes


def test_a_refusal_whose_cluster_state_cannot_be_read_is_not_recorded_as_failed():
    class Unreadable(FakeIO):
        refused = False

        def stop_cluster(self, key):
            self.calls.append(("stop_cluster", key, {"dry_run": self.dry_run}))
            if self.dry_run:
                return {"dry_run": True}
            self.refused = True
            raise _Refused(409, "Conflict")

        def get_cluster(self, key):
            if self.refused:
                raise TimeoutError("timed out")
            return super().get_cluster(key)

    io, store, kv = Unreadable(), DuckStore(ROW_LOW), _paused()

    tick(io, store, now=T0, dry_run=False, kv_store=kv)

    assert [r[0] for r in _stop_rows(store)] == ["unconfirmed", "deferred"]


# ----------------------------------------------------------------------------- any other action whose answer is lost
def _resize_raises(make):
    class Lossy(FakeIO):
        def update_cluster_workers(self, key, min_w, max_w, auto=None):
            if self.dry_run:
                return super().update_cluster_workers(key, min_w, max_w, auto)
            self.calls.append(("update_cluster_workers", key, min_w, max_w, auto, {"dry_run": self.dry_run}))
            raise make()
    return Lossy()


def _approved_resize(io, store, kv):
    aid, _did, _action = _open_real_approval(io, store, kv)
    store.run_sql(L.approve_sql(store_ops(), aid, "reviewer", now=T0 + timedelta(minutes=5)))
    return aid


def _resize_rows(store):
    return [r[0] for r in store.rows("SELECT status FROM {ops}.actions WHERE kind = 'cluster_update' ORDER BY created_at")]


def test_an_approved_resize_whose_answer_is_lost_is_unconfirmed_and_leaves_its_approval_claimed():
    io, store, kv = _resize_raises(lambda: TimeoutError("timed out")), DuckStore(ROW_LOW), MemoryKV()
    aid = _approved_resize(io, store, kv)

    report = _tick(io, store, 1, kv)

    assert _approval_status(store, aid) == "executing" and report.approvals_executed == 0
    assert _resize_rows(store)[-1] == "unconfirmed" and any("not known" in n for n in report.notes), report.notes


@pytest.mark.parametrize("state", ["ACTIVE", "STOPPING"])
def test_an_approved_resize_the_platform_refuses_marks_the_approval_failed(state):
    """Whatever state the cluster is in: a resize the platform refused was not carried out. (Only a refused stop is
    held against the cluster's state, since a cluster that is stopping all the same was stopped by someone.)"""
    io, store, kv = _resize_raises(lambda: _Refused(409, "cluster is busy")), DuckStore(ROW_LOW), MemoryKV()
    aid = _approved_resize(io, store, kv)
    real_get = io.get_cluster
    io.get_cluster = lambda key: {**real_get(key), "state": state} if any(c[0] == "update_cluster_workers" for c in io.calls) else real_get(key)

    _tick(io, store, 1, kv)

    assert _approval_status(store, aid) == "failed" and _resize_rows(store)[-1] == "failed"


# ----------------------------------------------------------------------------- an action behind a claimed approval
def _resize_approvals(store):
    return store.rows("SELECT approval_id, status FROM {ops}.approvals WHERE action_json LIKE '%cluster_update%' ORDER BY requested_at")


def test_an_action_behind_a_claimed_approval_is_not_proposed_again_while_its_outcome_is_not_known():
    """A resize a person approved was sent and its answer lost: the approval stays claimed (``executing``). The
    planner still sees the cluster as it was, but a second approval for the same action would let a person
    authorise a second request while nobody knows how the first went."""
    io, store, kv = _resize_raises(lambda: TimeoutError("timed out")), DuckStore(ROW_LOW), MemoryKV()
    aid = _approved_resize(io, store, kv)
    _tick(io, store, 1, kv)

    report = _tick(io, store, 2, kv)

    assert _resize_approvals(store) == [(aid, "executing")] and report.approvals_opened == 0
    assert any("not re-planned" in n and "executing" in n for n in report.notes), report.notes


def test_the_action_is_proposed_again_once_the_claimed_approval_has_expired():
    io, store, kv = _resize_raises(lambda: TimeoutError("timed out")), DuckStore(ROW_LOW), MemoryKV()
    aid = _approved_resize(io, store, kv)
    _tick(io, store, 1, kv)

    # half an hour past its expires_at the claimed row is still there (it is given an hour more), and still holds
    held = tick(io, store, now=T0 + timedelta(hours=24, minutes=30), dry_run=False, kv_store=kv)
    assert _resize_approvals(store) == [(aid, "executing")] and held.approvals_opened == 0

    report = tick(io, store, now=T0 + timedelta(hours=26), dry_run=False, kv_store=kv)

    assert [status for _id, status in _resize_approvals(store)] == ["expired", "pending"] and report.approvals_opened == 1


def test_an_approved_duplicate_of_a_claimed_approval_is_not_executed_while_the_first_is_executing():
    """A ledger can already hold the pair: a second approval for an action whose first approval is still claimed
    (an earlier version opened one each tick; a tick whose read of the claimed rows fails still can). A person
    approves the second. Executing it would send the request a second time while nobody knows how the first went."""
    class ClaimedReadFails(DuckStore):
        fail = False

        def run_sql(self, sql, timeout=300):
            if self.fail and sql == L.claimed_approval_signatures_sql(store_ops()):
                raise RuntimeError("read failed")
            return super().run_sql(sql, timeout)

    io, store, kv = _resize_raises(lambda: TimeoutError("timed out")), ClaimedReadFails(ROW_LOW), MemoryKV()
    first = _approved_resize(io, store, kv)
    _tick(io, store, 1, kv)                               # sent, answer lost: the first approval stays executing
    store.fail = True
    _tick(io, store, 2, kv)                               # the duplicate is opened
    store.fail = False
    (second,) = [aid for aid, status in _resize_approvals(store) if status == "pending"]
    store.run_sql(L.approve_sql(store_ops(), second, "reviewer", now=T0 + timedelta(minutes=65)))
    sent = len([c for c in io.calls if c[0] == "update_cluster_workers"])

    report = _tick(io, store, 3, kv)

    assert len([c for c in io.calls if c[0] == "update_cluster_workers"]) == sent and report.approvals_executed == 0
    assert _resize_approvals(store) == [(first, "executing"), (second, "approved")]
    assert any(second in n and "still executing" in n and "not executed" in n for n in report.notes), report.notes


# ----------------------------------------------------------------------------- a rerun inside a window already ticked
@pytest.mark.parametrize("draft", [False, True])
def test_a_rerun_in_a_window_already_ticked_writes_the_outcome_a_stop_left_in_the_state(draft):
    """The stop took the ledger down, so its outcome stayed in the state file. Someone starts the cluster and runs
    the actuator again three minutes later, in the half hour that is already ticked: that run does not tick again
    and asks for no second stop, but it does finish the record."""
    io = FakeIO()
    store, kv = _LedgerOnTheCluster(io), _paused()
    first = tick(io, store, now=T0, dry_run=False, kv_store=kv)
    assert len(kv.data["unrecorded_outcomes"]) == 1
    store.start_cluster()
    io.clusters[io.env.cluster_id]["state"] = "STOPPED"

    again = tick(io, store, now=T0 + timedelta(minutes=3), dry_run=False, kv_store=kv, draft=draft, watched=[])

    assert again.tick_id == first.tick_id and len(_stops(io)) == 1 and store.rows("SELECT COUNT(*) FROM {ops}.ticks") == [(1,)]
    assert sorted(r[0] for r in _stop_rows(store)) == ["applied", "deferred"] and not kv.data.get("unrecorded_outcomes")
    assert any("is now written to the ledger" in n for n in again.notes), again.notes
    assert draft or again.notes[-1].endswith("nothing else done")


def test_a_rerun_with_nothing_kept_still_does_nothing():
    io, store, kv = FakeIO(), DuckStore(ROW_LOW), MemoryKV()
    tick(io, store, now=T0, dry_run=False, kv_store=kv)
    writes = len(store.sql)

    again = tick(io, store, now=T0 + timedelta(minutes=3), dry_run=False, kv_store=kv)

    assert again.notes[-1].endswith("nothing done") and not [q for q in store.sql[writes:] if not q.lstrip().upper().startswith("SELECT")]


def test_a_rerun_that_only_drops_a_kept_outcome_does_not_say_it_wrote_one():
    """A record kept by an earlier version does not say which ledger it belongs to: it is dropped, not written."""
    io, store = FakeIO(), DuckStore(ROW_LOW)
    kv = MemoryKV()
    tick(io, store, now=T0, dry_run=False, kv_store=kv)
    kv.data["unrecorded_outcomes"] = [{"tick_id": "t" * 16, "status": "applied", "result": {}, "at": T0.isoformat(),
                                       "action": {"kind": "cluster_stop", "target": "c1", "signature": "s", "params": {},
                                                  "previous_value": None, "reversible": True}}]

    again = tick(io, store, now=T0 + timedelta(minutes=3), dry_run=False, kv_store=kv)

    assert not kv.data["unrecorded_outcomes"] and again.notes[-1].endswith("nothing done")
