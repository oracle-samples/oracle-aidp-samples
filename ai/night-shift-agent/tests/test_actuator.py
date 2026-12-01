"""Actuator tick with FakeIO + in-memory FakeStore (real tiers/gate/ledger modules), plus AidpIO unit
tests with a fake client. No live platform calls."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from nightshift import actuator, tiers
from nightshift import ledger as L
from nightshift.actuator import MemoryKV, TickReport, action_from_json, build_context, compute_tick_id, derive_budget, plan_actions
from nightshift.aidp_io import AidpIO, parse_sql_result
from nightshift.config import Env
from nightshift.types import Action, Rule

from helpers import (LAST_ENTRY, OPS, ROW_EMPTY_LEDGER, ROW_LOW, ROW_NORMAL, T0, ApprovalStore, FakeIO, FakeStore, _action_json, _approved_row, _ctx,
                     _quarantined_action, run)


# ----------------------------------------------------------------------------- tick behaviour
def test_dry_run_decisions_before_actions_and_tick_row_last():
    io, store = FakeIO(), FakeStore()
    report = run(io, store)
    assert isinstance(report, TickReport) and report.dry_run is True
    assert report.tier == "normal"
    assert [a.kind for a in report.actions] == ["cluster_update"]
    assert report.decisions[0].decision == "allow"
    assert store.idx(f"INSERT INTO {OPS}.policy_decisions") < store.idx(f"INSERT INTO {OPS}.actions")
    assert store.sql[-1].startswith(f"INSERT INTO {OPS}.ticks")
    assert store.count(f"INSERT INTO {OPS}.ticks") == 1
    assert io.mutations() == [("update_cluster_workers", io.env.cluster_id, 1, 6, 30, {"dry_run": True})]
    assert report.outcomes[report.actions[0].signature]["dry_run"] is True
    assert report.actions[0].previous_value == {"min_workers": 2, "max_workers": 10, "auto_terminate_min": 60}
    assert "'dry_run'" not in store.sql[-1] and "TRUE" in store.sql[-1]  # ticks.dry_run = TRUE


def test_apply_mode_disables_dry_run_on_io():
    io = FakeIO()
    report = run(io, FakeStore(), dry_run=False)
    assert report.dry_run is False and io.dry_run is False
    assert io.mutations() == [("update_cluster_workers", io.env.cluster_id, 1, 6, 30, {"dry_run": False})]


def test_quarantine_opens_approval_and_skips_action():
    io, store = FakeIO(), FakeStore(budget_rows=[ROW_LOW])  # low_compute: 10 -> 3 max workers = x0.3
    report = run(io, store)
    assert report.tier == "low_compute"
    assert report.approvals_opened == 1
    d = report.decisions[0]
    assert d.decision == "quarantine" and d.rule_id == "budget.big_resize"
    assert store.count(f"INSERT INTO {OPS}.approvals") == 1
    assert store.count(f"INSERT INTO {OPS}.actions") == 0
    assert io.mutations() == []
    assert store.idx(f"INSERT INTO {OPS}.policy_decisions") < store.idx(f"INSERT INTO {OPS}.approvals")
    assert store.idx(f"INSERT INTO {OPS}.approvals") < store.idx(f"INSERT INTO {OPS}.ticks")


def test_first_deny_wins_over_quarantine():
    io, store = FakeIO(), FakeStore(budget_rows=[ROW_LOW])
    rules = [Rule("budget.big_resize", 500, {"kind": "cluster_update"}, "quarantine"),
             Rule("protect.cluster", 5, {"kind": "cluster_update", "target": io.env.cluster_id}, "deny")]
    report = run(io, store, rules=rules)
    assert report.decisions[0].decision == "deny" and report.decisions[0].rule_id == "protect.cluster"
    assert report.approvals_opened == 0 and store.count(f"INSERT INTO {OPS}.actions") == 0
    assert any(n.startswith("denied:") for n in report.notes)


def test_loop_guard_stops_third_identical_tick():
    """The guard counts applying ticks that planned the change. Here it went out twice and is still planned, so a
    third try is refused."""
    io, kv = FakeIO(), MemoryKV()
    r1 = run(io, FakeStore(), kv, dry_run=False)
    r2 = run(io, FakeStore(), kv, now=T0 + timedelta(minutes=30), dry_run=False)
    r3 = run(io, FakeStore(), kv, now=T0 + timedelta(minutes=60), dry_run=False)
    assert len(r1.actions) == 1 and len(r2.actions) == 1
    assert r1.actions[0].signature == r2.actions[0].signature
    assert r3.actions == []
    assert any("loop guard" in n for n in r3.notes)
    assert len({r1.tick_id, r2.tick_id, r3.tick_id}) == 3
    assert kv.data["sig_streak"][r1.actions[0].signature] == 3
    assert len(io.mutations()) == 2


def test_dry_runs_do_not_count_toward_the_loop_guard():
    """A dry run is a preview, not an attempt: two of them in a row must not make the guard refuse the run that
    applies what they showed."""
    io, kv = FakeIO(), MemoryKV()
    p1 = run(io, FakeStore(), kv)
    p2 = run(io, FakeStore(), kv, now=T0 + timedelta(minutes=30))
    assert len(p1.actions) == 1 and len(p2.actions) == 1
    assert not kv.data.get("sig_streak")
    applied = run(io, FakeStore(), kv, now=T0 + timedelta(minutes=60), dry_run=False)
    assert not any("loop guard" in n for n in applied.notes)
    assert io.mutations()[-1] == ("update_cluster_workers", io.env.cluster_id, 1, 6, 30, {"dry_run": False})
    assert kv.data["sig_streak"] == {applied.actions[0].signature: 1}


def test_a_dry_run_shows_the_loop_guard_and_leaves_the_count_as_it_is():
    """After two ticks applied the same change, a dry run reports what a run with --apply would do (the guard
    refuses) and neither raises nor clears the count."""
    io, kv = FakeIO(), MemoryKV()
    r1 = run(io, FakeStore(), kv, dry_run=False)
    run(io, FakeStore(), kv, now=T0 + timedelta(minutes=30), dry_run=False)
    sig = r1.actions[0].signature
    preview = run(io, FakeStore(), kv, now=T0 + timedelta(minutes=60))
    assert preview.actions == [] and any("loop guard" in n for n in preview.notes)
    assert kv.data["sig_streak"] == {sig: 2}
    refused = run(io, FakeStore(), kv, now=T0 + timedelta(minutes=90), dry_run=False)
    assert refused.actions == [] and any("loop guard" in n for n in refused.notes)
    assert len(io.mutations()) == 2


def test_unknown_budget_never_plans_paused_action():
    io = FakeIO(jobs=[{"key": "j1", "name": "bronze_orders", "schedule": None}])
    kv = MemoryKV({"prev_tier": "paused"})  # resume lock keeps us paused while budget is unknown
    store = FakeStore(budget_rows=[ROW_EMPTY_LEDGER])
    report = run(io, store, kv)
    assert report.tier == "paused"
    assert not [a for a in report.actions if a.kind == "job_disable"]
    assert any("budget: unknown" in n for n in report.notes)
    assert any("resume lock holds" in n for n in report.notes)
    assert "'unknown'" in store.sql[-1]


def test_paused_tier_plans_disable_and_stop():
    io = FakeIO(jobs=[{"key": "j1", "name": "bronze_orders", "schedule": None}])
    report = run(io, FakeStore(), MemoryKV({"prev_tier": "paused"}))
    assert report.tier == "paused"
    kinds = {a.kind for a in report.actions}
    assert {"cluster_update", "cluster_stop", "job_disable"} <= kinds
    by_kind = {d.action_signature: d for d in report.decisions}
    disable = next(a for a in report.actions if a.kind == "job_disable")
    assert by_kind[disable.signature].decision == "allow"           # budget.disable_pipeline allows at paused
    assert report.outcomes[disable.signature] == {"skipped": "requires_schedule_body"}
    assert io.mutations("stop_cluster") == [("stop_cluster", io.env.cluster_id, {"dry_run": True})]
    assert report.approvals_opened == 1                              # 10 -> 1 workers is a big resize


# ----------------------------------------------------------------------------- the agent's own job and cluster
def test_the_planner_puts_the_job_name_on_a_job_action_so_the_gate_can_know_the_agents_own_job():
    io = FakeIO(jobs=[{"key": "job-1", "name": "bronze_orders", "schedule": None}])
    acts = plan_actions(_ctx(io), "paused", tiers.default_policy_rows(), io)
    job_actions = [a for a in acts if a.kind in ("job_disable", "job_update_schedule")]
    assert job_actions and all(a.target == "job-1" and a.params["job_name"] == "bronze_orders" for a in job_actions)


def test_a_job_action_on_the_agents_own_job_is_denied_whatever_the_job_is_called(monkeypatch):
    """The planner acts on jobs named bronze, silver, gold or optimize. An agent job with such a name used to be
    planned for like any pipeline; the gate now knows it by name."""
    monkeypatch.setenv("NS_JOB_NAME", "gold_night_agent")
    io = FakeIO(jobs=[{"key": "job-9", "name": "gold_night_agent", "schedule": None},
                      {"key": "job-1", "name": "bronze_orders", "schedule": None}])
    report = run(io, FakeStore(), MemoryKV({"prev_tier": "paused"}))
    by_target = {a.target: d for a, d in zip(report.actions, report.decisions) if a.kind in ("job_disable", "job_update_schedule")}
    assert (by_target["job-9"].decision, by_target["job-9"].rule_id) == ("deny", "protect.self")
    assert by_target["job-1"].rule_id != "protect.self"
    assert any(n.startswith("denied:") and "job-9" in n and "protect.self" in n for n in report.notes)


# ----------------------------------------------------------------------------- leaving paused (run_tick --resume)
ROW_SPENT = (10.0, 5000.0, 0, 0.0, LAST_ENTRY, LAST_ENTRY)       # five times the monthly envelope: 0 % left
ROW_RECOVERED = (10.0, 10.0, 0, 0.0, LAST_ENTRY, LAST_ENTRY)     # 99 % left, no projected overrun -> high


def _tick_at(n: int, kv: MemoryKV, row: tuple, **kw) -> TickReport:
    """Tick number ``n`` (one per half hour) on one state, with the budget row the ledger shows at that time."""
    return run(FakeIO(), FakeStore(budget_rows=[row]), kv, now=T0 + timedelta(minutes=30 * n), **kw)


def _paused_actuator() -> MemoryKV:
    """The state of an actuator the budget paused: three spent readings from a fresh start (ticks 0 to 2)."""
    kv = MemoryKV()
    assert [_tick_at(n, kv, ROW_SPENT).tier for n in range(3)] == ["critical", "critical", "paused"]
    return kv


def test_a_paused_actuator_on_a_recovered_budget_stays_paused_and_says_how_to_resume():
    kv = _paused_actuator()
    reports = [_tick_at(n, kv, ROW_RECOVERED) for n in (3, 4, 5)]
    assert [r.tier for r in reports] == ["paused"] * 3
    for r in reports:
        assert any("resume lock holds" in n and "run_tick.py --resume" in n for n in r.notes)
    assert any("has read high for 3 checks in a row" in n for n in reports[-1].notes)


@pytest.mark.parametrize("dry_run", [True, False])
def test_resume_lets_a_paused_actuator_leave_once_the_budget_has_read_recovered_for_two_ticks(dry_run):
    """A dry run moves the tier the same way a run with --apply does, into ``paused`` and out of it."""
    kv = _paused_actuator()
    for n in (3, 4):
        _tick_at(n, kv, ROW_RECOVERED, dry_run=dry_run)
    report = _tick_at(5, kv, ROW_RECOVERED, dry_run=dry_run, resume=True)
    assert report.tier == "high" and report.prev_tier == "paused"
    assert "tier edge: paused -> high" in report.notes
    assert not any("still paused" in n for n in report.notes)
    assert kv.data["prev_tier"] == "high" and kv.data["resume_approved"] is False


def test_a_resume_is_used_once_so_the_next_pause_locks_again():
    kv = _paused_actuator()
    for n in (3, 4):
        _tick_at(n, kv, ROW_RECOVERED)
    assert _tick_at(5, kv, ROW_RECOVERED, resume=True).tier == "high"
    assert [_tick_at(n, kv, ROW_SPENT).tier for n in (6, 7)] == ["high", "paused"]
    assert [_tick_at(n, kv, ROW_RECOVERED).tier for n in (8, 9, 10)] == ["paused"] * 3


def test_a_resume_given_while_the_budget_still_reads_spent_is_kept_and_used_when_it_recovers():
    kv = _paused_actuator()
    early = _tick_at(3, kv, ROW_SPENT, resume=True)
    assert early.tier == "paused" and kv.data["resume_approved"] is True
    assert any("still paused" in n and "still reads spent" in n and "resume is approved" in n for n in early.notes)
    assert not any("resume lock holds" in n for n in early.notes)
    first, second = [_tick_at(n, kv, ROW_RECOVERED) for n in (4, 5)]
    assert first.tier == "paused"                                    # one recovered reading; a tier change needs two
    assert any("has read high for 1 check in a row (2 needed" in n and "resume is approved" in n for n in first.notes)
    assert second.tier == "high" and kv.data["resume_approved"] is False


@pytest.mark.parametrize("prev_tier, said", [
    ("normal", "resume: the actuator was not paused before this run (last tier: normal); nothing to resume"),
    ("critical", "resume: the actuator was not paused before this run (last tier: critical); nothing to resume"),
    (None, "resume: no tier is recorded for this actuator (no state and no readable tick row); nothing to resume"),
])
def test_resume_on_an_actuator_that_is_not_paused_stores_no_approval(prev_tier, said):
    """An approval kept from a time the actuator was not paused would let it leave a later pause with nobody asked."""
    kv = MemoryKV({"prev_tier": prev_tier} if prev_tier else {})
    report = run(FakeIO(), FakeStore(), kv, resume=True)
    assert report.tier != "paused"
    assert not kv.data.get("resume_approved")
    assert said in report.notes


def test_resume_on_the_tick_that_enters_paused_is_not_an_approval_for_that_pause():
    kv = MemoryKV()
    for n in range(2):
        _tick_at(n, kv, ROW_SPENT)
    entering = _tick_at(2, kv, ROW_SPENT, resume=True)
    assert entering.tier == "paused" and not kv.data.get("resume_approved")
    assert any("was not paused before this run (last tier: critical)" in n for n in entering.notes)
    assert [_tick_at(n, kv, ROW_RECOVERED).tier for n in (3, 4, 5)] == ["paused"] * 3


def test_the_tick_that_enters_paused_reports_the_edge_and_not_a_pause_that_continues():
    kv = MemoryKV()
    reports = [_tick_at(n, kv, ROW_SPENT) for n in range(3)]
    assert "tier edge: critical -> paused" in reports[-1].notes
    assert not any("still paused" in n for r in reports for n in r.notes)


def test_resume_in_a_window_that_already_ticked_is_stored_for_the_next_tick():
    kv = _paused_actuator()
    for n in (3, 4):
        _tick_at(n, kv, ROW_RECOVERED)
    store = FakeStore(budget_rows=[ROW_RECOVERED], replayed=True)
    again = run(FakeIO(), store, kv, now=T0 + timedelta(minutes=30 * 4), resume=True)
    assert again.tier == "unchanged" and store.count("INSERT") == 0
    assert kv.data["prev_tier"] == "paused" and kv.data["resume_approved"] is True
    assert any(n.startswith("resume: approved") for n in again.notes) and any("nothing done" in n for n in again.notes)
    assert _tick_at(5, kv, ROW_RECOVERED).tier == "high"


def test_resume_in_a_window_that_already_ticked_stores_nothing_when_the_actuator_is_not_paused():
    kv = MemoryKV({"prev_tier": "normal"})
    again = run(FakeIO(), FakeStore(replayed=True), kv, resume=True)
    assert again.tier == "unchanged" and kv.data == {"prev_tier": "normal"}
    assert any("was not paused before this run (last tier: normal)" in n for n in again.notes)


class _LastRowStore(FakeStore):
    """A ledger whose newest tick row carries a given tier."""

    def __init__(self, last_tier: str, **kw: Any) -> None:
        super().__init__(**kw)
        self.last_tier = last_tier

    def run_sql(self, sql: str, timeout: int = 300) -> list[tuple]:
        if sql.startswith("SELECT compute_tier FROM"):
            self.sql.append(sql)
            return [(self.last_tier,)]
        return super().run_sql(sql, timeout)


def test_resume_with_no_state_takes_paused_from_the_newest_tick_row():
    """The state file is gone, so the actuator is paused because its last tick row says so. --resume works there too."""
    kv = MemoryKV()
    first = run(FakeIO(), _LastRowStore("paused", budget_rows=[ROW_RECOVERED]), kv, resume=True)
    assert first.tier == "paused" and kv.data["resume_approved"] is True
    second = run(FakeIO(), _LastRowStore("paused", budget_rows=[ROW_RECOVERED]), kv, now=T0 + timedelta(minutes=30))
    assert second.tier == "high"


def test_an_approval_does_not_outlive_the_pause_it_was_given_for():
    """The state is lost, the newest tick row says paused and this window already ticked, so the approval is stored
    with no tier beside it. By the next tick the scheduled job has written a newer row and the actuator does not start
    from paused. The approval is dropped there: the next pause is not left with it."""
    kv = MemoryKV()
    run(FakeIO(), _LastRowStore("paused", budget_rows=[ROW_RECOVERED], replayed=True), kv, resume=True)
    assert kv.data == {"resume_approved": True}
    after = run(FakeIO(), _LastRowStore("high", budget_rows=[ROW_RECOVERED]), kv, now=T0 + timedelta(minutes=30))
    assert after.tier == "high" and kv.data["resume_approved"] is False
    assert any(n.startswith("resume: an approval kept from an earlier pause is dropped") for n in after.notes)
    assert [_tick_at(n, kv, ROW_SPENT).tier for n in (2, 3)] == ["high", "paused"]
    assert [_tick_at(n, kv, ROW_RECOVERED).tier for n in (4, 5, 6)] == ["paused"] * 3


def test_an_unknown_budget_while_paused_names_the_lock_once_and_says_the_budget_is_unknown():
    report = run(FakeIO(), FakeStore(budget_rows=[ROW_EMPTY_LEDGER]), MemoryKV({"prev_tier": "paused"}))
    assert report.tier == "paused"
    assert sum("resume lock holds" in n for n in report.notes) == 1
    assert any("the budget is unknown, which counts as low_compute, for 1 check in a row" in n for n in report.notes)
    assert not any("has read low_compute" in n for n in report.notes)
    assert "tier: budget unknown while paused; no disable actions are planned" in report.notes


def test_an_approved_resume_on_a_budget_that_cannot_be_read_leaves_paused_for_low_compute():
    """An unknown budget counts as low_compute everywhere on the ladder, and here too: with an approval the tier
    leaves paused for the careful tier after two such ticks. The note says the budget is unknown, not recovered."""
    kv = MemoryKV({"prev_tier": "paused"})
    first = run(FakeIO(), FakeStore(budget_rows=[ROW_EMPTY_LEDGER]), kv, resume=True)
    assert first.tier == "paused"
    assert any("the budget is unknown, which counts as low_compute, for 1 check in a row" in n and "resume is approved" in n
               for n in first.notes)
    second = run(FakeIO(), FakeStore(budget_rows=[ROW_EMPTY_LEDGER]), kv, now=T0 + timedelta(minutes=30))
    assert second.tier == "low_compute" and kv.data["resume_approved"] is False


def test_a_paused_tick_on_a_cached_budget_says_the_reading_is_the_cached_one():
    kv = _paused_actuator()
    report = run(FakeIO(), FakeStore(budget_error=RuntimeError("kernel down")), kv, now=T0 + timedelta(minutes=90))
    assert report.tier == "paused"
    assert any("the cached budget still reads spent" in n for n in report.notes)


# ----------------------------------------------------------------------------- one budget check per half hour
TIER_STATE = ("prev_tier", "pending_tier", "pending_ticks", "exhausted_ticks", "exhausted_since", "resume_approved",
              "tier_window", "tier_window_source")


def _at(minute: int, kv: MemoryKV, row: tuple, **kw) -> TickReport:
    """A run ``minute`` minutes after T0 (03:07) on one state. Minutes 0 to 22 are one half hour, 30 to 52 the next."""
    return run(FakeIO(), FakeStore(budget_rows=[row]), kv, now=T0 + timedelta(minutes=minute), **kw)


def _tier_state(kv: MemoryKV) -> dict:
    return {k: kv.data.get(k) for k in TIER_STATE}


@pytest.mark.parametrize("first_is_dry_run", [True, False])
def test_two_runs_in_one_half_hour_count_as_one_budget_check(first_is_dry_run):
    """A tier change needs the same reading on two ticks in a row, which means two half hours. A dry run and a run
    with --apply are two ticks of one half hour: they read the same number minutes apart, and it counts once."""
    kv = MemoryKV()
    assert _at(-30, kv, ROW_NORMAL, dry_run=False).tier == "normal"
    first = _at(0, kv, ROW_LOW, dry_run=first_is_dry_run)
    counted = _tier_state(kv)
    second = _at(2, kv, ROW_LOW, dry_run=not first_is_dry_run)
    assert (first.tier, second.tier) == ("normal", "normal")
    assert _tier_state(kv) == counted and counted["pending_ticks"] == 1
    assert any("this half hour's budget check is already counted" in n for n in second.notes)
    assert not any("already counted" in n for n in first.notes)
    assert _at(30, kv, ROW_LOW, dry_run=False).tier == "low_compute"


def test_the_run_that_applies_plans_what_the_preview_of_the_same_half_hour_showed():
    """The cluster has the normal profile and the budget drops. The preview counts the first low reading: the tier is
    still normal and nothing is planned. The run with --apply that follows must not finish the tier change and resize
    the cluster, which the preview never showed."""
    io, kv = FakeIO(), MemoryKV()
    run(io, FakeStore(budget_rows=[ROW_NORMAL]), kv, now=T0 - timedelta(minutes=30), dry_run=False)
    io.clusters[io.env.cluster_id].update(minWorkers=1, maxWorkers=6, autoStopInMinutes=30)
    resized = len(io.mutations())
    preview = run(io, FakeStore(budget_rows=[ROW_LOW]), kv, now=T0)
    applied = run(io, FakeStore(budget_rows=[ROW_LOW]), kv, now=T0 + timedelta(minutes=2), dry_run=False)
    assert preview.tier == applied.tier == "normal"
    assert preview.actions == [] and applied.actions == [] and len(io.mutations()) == resized


def test_the_same_clock_time_on_the_next_day_is_a_new_budget_check():
    kv = MemoryKV()
    _at(-30, kv, ROW_NORMAL, dry_run=False)
    assert _at(0, kv, ROW_LOW, dry_run=False).tier == "normal"
    assert _at(24 * 60, kv, ROW_LOW, dry_run=False).tier == "low_compute"


def test_a_run_that_could_not_read_the_budget_does_not_take_the_half_hours_check_from_one_that_can():
    """The first run of the half hour finds the kernel down and counts the cached budget. A run that reads the ledger
    later in the same half hour is the better check and is counted: otherwise a failed read would delay the tier by a
    half hour."""
    kv = MemoryKV()
    _at(-30, kv, ROW_NORMAL, dry_run=False)                          # the cached budget reads normal from here on
    blind = run(FakeIO(), FakeStore(budget_error=RuntimeError("kernel down")), kv, now=T0)
    seen = _at(3, kv, ROW_SPENT, dry_run=False)
    assert (blind.tier, seen.tier) == ("normal", "normal")
    assert (kv.data["pending_tier"], kv.data["pending_ticks"], kv.data["exhausted_ticks"]) == ("paused", 1, 1)
    assert any("an earlier run this half hour counted a cached budget" in n for n in seen.notes)
    assert not any("already counted" in n for n in seen.notes)
    assert _at(30, kv, ROW_SPENT, dry_run=False).tier == "paused"


def test_a_budget_with_no_value_counted_first_gives_way_to_a_reading_in_the_same_half_hour():
    kv = MemoryKV({"prev_tier": "critical"})
    _at(0, kv, ROW_EMPTY_LEDGER)                                     # unknown counts as low_compute
    assert (kv.data["pending_tier"], kv.data["tier_window_source"]) == ("low_compute", "unknown")
    _at(2, kv, ROW_NORMAL, dry_run=False)
    assert (kv.data["pending_tier"], kv.data["pending_ticks"], kv.data["tier_window_source"]) == ("normal", 1, "ledger")


def test_a_better_reading_of_the_same_half_hour_replaces_the_first_one_and_is_not_a_second_check():
    """The preview finds no budget at all, which counts as low_compute: one check toward leaving critical. Two minutes
    later the run with --apply reads the ledger, and it reads low_compute too. That is the same half hour read better,
    not a second half hour: the tier must not change yet."""
    kv = MemoryKV({"prev_tier": "critical"})
    preview = _at(0, kv, ROW_EMPTY_LEDGER)
    applied = _at(2, kv, ROW_LOW, dry_run=False)
    assert (preview.tier, applied.tier) == ("critical", "critical")
    assert (kv.data["pending_tier"], kv.data["pending_ticks"], kv.data["tier_window_source"]) == ("low_compute", 1, "ledger")
    assert _at(30, kv, ROW_LOW, dry_run=False).tier == "low_compute"


def test_a_better_reading_of_the_same_half_hour_does_not_skip_the_grace_before_paused():
    """The budget is spent. The first run of the half hour cannot reach the kernel and counts the cached budget; the
    second reads the ledger. Both say spent, and together they are one check: paused needs a second half hour."""
    kv = MemoryKV()
    _at(-60, kv, ROW_NORMAL, dry_run=False)
    assert _at(-30, kv, ROW_SPENT, dry_run=False).tier == "normal"   # first spent check; the cache now reads spent
    blind = run(FakeIO(), FakeStore(budget_error=RuntimeError("kernel down")), kv, now=T0)
    assert blind.tier == "paused" and kv.data["exhausted_ticks"] == 2
    seen = _at(3, kv, ROW_SPENT, dry_run=False)
    assert seen.tier == "paused" and kv.data["exhausted_ticks"] == 2


def test_a_better_reading_that_disagrees_undoes_what_the_first_one_of_the_half_hour_decided():
    """One low check is pending. The next half hour starts with a run that finds no budget (counted as low_compute),
    which completes the change. The run that then reads the ledger finds the budget normal: the half hour's check is
    that reading, so the tier is the one the half hour started with and nothing is pending."""
    kv = MemoryKV()
    _at(-60, kv, ROW_NORMAL, dry_run=False)
    assert _at(-30, kv, ROW_LOW, dry_run=False).tier == "normal"
    assert _at(0, kv, ROW_EMPTY_LEDGER).tier == "low_compute"
    corrected = _at(2, kv, ROW_NORMAL, dry_run=False)
    assert corrected.tier == "normal"
    assert (kv.data["pending_tier"], kv.data["pending_ticks"]) == (None, 0)


def test_a_resume_approval_used_on_a_reading_that_is_then_replaced_is_given_back():
    """Paused, with a resume approved and one recovered check counted. The next half hour starts with a run that cannot
    reach the kernel: the cached budget reads recovered, which completes the two checks, and the approval is used.
    Then a run reads the ledger and finds the budget spent. That reading is the half hour's check, so the actuator is
    still paused, and the approval was not used: it ends the pause once the budget really has recovered."""
    kv = _paused_actuator()
    assert _at(90, kv, ROW_RECOVERED).tier == "paused"
    assert _at(92, kv, ROW_RECOVERED, dry_run=False, resume=True).tier == "paused"
    blind = run(FakeIO(), FakeStore(budget_error=RuntimeError("kernel down")), kv, now=T0 + timedelta(minutes=120))
    assert blind.tier == "high" and not kv.data["resume_approved"]
    seen = _at(123, kv, ROW_SPENT, dry_run=False)
    assert seen.tier == "paused" and kv.data["resume_approved"] is True
    assert [_at(m, kv, ROW_RECOVERED, dry_run=False).tier for m in (150, 180)] == ["paused", "high"]


def test_a_state_that_does_not_say_what_the_half_hour_started_with_takes_the_tier_already_decided():
    """A state file written by the version that counted a half hour without keeping its starting state: a better
    reading cannot be counted in place of the first one, so it is not counted at all."""
    kv = MemoryKV({"prev_tier": "critical"})
    _at(0, kv, ROW_EMPTY_LEDGER)
    del kv.data["tier_window_base"]
    applied = _at(2, kv, ROW_LOW, dry_run=False)
    assert applied.tier == "critical" and (kv.data["pending_tier"], kv.data["pending_ticks"]) == ("low_compute", 1)
    assert any("already counted" in n for n in applied.notes)


def test_a_run_that_cannot_read_the_budget_after_one_that_did_is_not_a_second_check():
    kv = MemoryKV()
    _at(-30, kv, ROW_NORMAL, dry_run=False)
    _at(0, kv, ROW_LOW)                                              # counted: one low reading from the ledger
    blind = run(FakeIO(), FakeStore(budget_error=RuntimeError("kernel down")), kv, now=T0 + timedelta(minutes=2), dry_run=False)
    assert blind.tier == "normal" and kv.data["pending_ticks"] == 1 and kv.data["tier_window_source"] == "ledger"


def test_a_preview_and_an_applying_run_in_one_half_hour_do_not_skip_the_grace_before_paused():
    kv = MemoryKV()
    _at(-30, kv, ROW_NORMAL, dry_run=False)
    assert [_at(0, kv, ROW_SPENT).tier, _at(2, kv, ROW_SPENT, dry_run=False).tier] == ["normal", "normal"]
    assert kv.data["exhausted_ticks"] == 1
    assert _at(30, kv, ROW_SPENT, dry_run=False).tier == "paused"


def _recovered_for_two_checks() -> MemoryKV:
    """A paused actuator (ticks at 0, 30 and 60 minutes) whose budget then read recovered at 90 and 120 minutes."""
    kv = _paused_actuator()
    for minute in (90, 120):
        assert _at(minute, kv, ROW_RECOVERED).tier == "paused"
    return kv


def test_a_resume_after_a_preview_in_the_same_half_hour_is_used_at_once_when_the_budget_already_allows_it():
    """The approval is not a budget reading. The half hour's check already found the budget recovered for long enough;
    only the approval was missing. So the run leaves paused and counts nothing, and it does not stop the cluster the
    way a paused tick would."""
    kv, io = _recovered_for_two_checks(), FakeIO()
    preview = run(io, FakeStore(budget_rows=[ROW_RECOVERED]), kv, now=T0 + timedelta(minutes=150))
    counted = _tier_state(kv)
    resumed = run(io, FakeStore(budget_rows=[ROW_RECOVERED]), kv, now=T0 + timedelta(minutes=152), dry_run=False, resume=True)
    assert (preview.tier, resumed.tier, resumed.prev_tier) == ("paused", "high", "paused")
    assert "tier edge: paused -> high" in resumed.notes
    assert not [c for c in io.mutations("stop_cluster") if c[-1] == {"dry_run": False}]
    assert _tier_state(kv) == {**counted, "prev_tier": "high", "pending_tier": None, "pending_ticks": 0, "resume_approved": False}
    assert _at(154, kv, ROW_RECOVERED).tier == "high" and _at(180, kv, ROW_RECOVERED).tier == "high"


def test_an_approval_stored_by_a_replayed_run_is_used_by_the_next_run_of_the_same_half_hour():
    kv = _recovered_for_two_checks()
    _at(150, kv, ROW_RECOVERED)                                      # the preview: paused, says how to resume
    stored = run(FakeIO(), FakeStore(budget_rows=[ROW_RECOVERED], replayed=True), kv, now=T0 + timedelta(minutes=151), resume=True)
    assert stored.tier == "unchanged" and kv.data["resume_approved"] is True
    assert _at(153, kv, ROW_RECOVERED, dry_run=False).tier == "high"


def test_a_resume_in_a_counted_half_hour_waits_when_the_budget_has_not_read_recovered_long_enough():
    kv = _paused_actuator()
    assert _at(90, kv, ROW_RECOVERED).tier == "paused"               # the first recovered check
    same_half_hour = _at(92, kv, ROW_RECOVERED, dry_run=False, resume=True)
    assert same_half_hour.tier == "paused" and kv.data["resume_approved"] is True and kv.data["pending_ticks"] == 1
    assert any("already counted; this run takes the tier it decided (paused); resume is approved" in n for n in same_half_hour.notes)
    assert _at(120, kv, ROW_RECOVERED, dry_run=False).tier == "high"


def test_the_second_run_of_a_half_hour_says_nothing_about_a_budget_reading_it_did_not_count():
    """The counted check read spent. The budget recovers before the second run, whose own reading is not counted: its
    notes must not say the budget still reads spent, nor describe the pause as this run's finding."""
    kv = _paused_actuator()
    _at(90, kv, ROW_SPENT)
    second = _at(92, kv, ROW_RECOVERED, dry_run=False, resume=True)
    assert second.tier == "paused"
    assert not any("still reads spent" in n or "still paused" in n for n in second.notes)
    assert any("this run takes the tier it decided (paused); resume is approved" in n for n in second.notes)


def test_a_paused_second_run_without_an_approval_says_how_to_resume():
    kv = _recovered_for_two_checks()
    _at(150, kv, ROW_RECOVERED)
    second = _at(152, kv, ROW_RECOVERED, dry_run=False)
    assert second.tier == "paused"
    assert any("this run takes the tier it decided (paused); the resume lock holds until a person runs" in n for n in second.notes)


def test_a_run_whose_half_hour_is_counted_neither_drops_an_approval_nor_says_it_did():
    kv = MemoryKV()
    _at(0, kv, ROW_NORMAL)
    kv.data["resume_approved"] = True                        # left in the state by hand, the actuator is not paused
    second = _at(2, kv, ROW_NORMAL, dry_run=False)
    assert kv.data["resume_approved"] is True and not any("is dropped" in n for n in second.notes)
    third = _at(30, kv, ROW_NORMAL, dry_run=False)
    assert kv.data["resume_approved"] is False and any("is dropped" in n for n in third.notes)


def test_a_state_with_a_counted_half_hour_and_no_tier_counts_the_check_again():
    """Only a tier decided in this half hour is reused. A state that names the half hour but holds no tier (edited by
    hand, or written by another version) is not a decision."""
    kv = MemoryKV({"tier_window": T0.replace(minute=0, second=0, microsecond=0).isoformat()})
    report = run(FakeIO(), FakeStore(budget_rows=[ROW_LOW]), kv)
    assert report.tier == "low_compute" and not any("already counted" in n for n in report.notes)


def test_build_context_unknown_then_cached_budget():
    io = FakeIO()
    ctx = build_context(io, FakeStore(budget_rows=[ROW_EMPTY_LEDGER]), T0)
    assert ctx.budget_source == "unknown" and ctx.budget_remaining_pct is None
    kv = {"last_known_budget": {"remaining_pct": 22.0, "projected_overrun_pct": 5.0, "llm_remaining_pct": 50.0,
                                "as_of": "2026-11-28T02:30:00+00:00"}}
    ctx2 = build_context(io, FakeStore(budget_error=RuntimeError("kernel down")), T0, kv=kv)
    assert ctx2.budget_source == "cached" and ctx2.budget_remaining_pct == 22.0
    assert ctx2.cluster_states == {io.env.cluster_id: "ACTIVE"}
    assert ctx2.kv["active_runs"] == {io.env.cluster_id: 0}


def test_cached_budget_survives_across_ticks_via_kv():
    io, kv = FakeIO(), MemoryKV()
    run(io, FakeStore(), kv)
    store2 = FakeStore(budget_error=RuntimeError("down"))
    report = run(io, store2, kv, now=T0 + timedelta(minutes=30))
    assert "'cached'" in store2.sql[-1]
    assert report.tier == "normal"


def test_replay_same_window_is_idempotent():
    io, store = FakeIO(), FakeStore(replayed=True)
    report = run(io, store)
    assert report.actions == [] and any("replay" in n for n in report.notes)
    assert len(store.sql) == 1 and store.count("INSERT") == 0
    assert io.calls == []


def test_tick_id_floors_to_30_minutes():
    ws = "ws-1"
    a = compute_tick_id(datetime(2026, 11, 2, 3, 7, tzinfo=timezone.utc), ws, dry_run=True)
    b = compute_tick_id(datetime(2026, 11, 2, 3, 29, 59, tzinfo=timezone.utc), ws, dry_run=True)
    c = compute_tick_id(datetime(2026, 11, 2, 3, 30, tzinfo=timezone.utc), ws, dry_run=True)
    assert a == b != c and len(a) == 64
    assert compute_tick_id(T0, "ws-2", dry_run=True) != a
    # the mode is part of the key: a dry run and an applying run of the same window are two ticks
    assert compute_tick_id(datetime(2026, 11, 2, 3, 7, tzinfo=timezone.utc), ws, dry_run=False) != a


def test_wake_events_consumed_before_tick_row():
    store = FakeStore(wake_rows=[("w1", "monitor", "job failed", "bronze", "{}"), ("w2", "monitor", "drift", None, "{}")])
    report = run(FakeIO(), store)
    assert report.wake_consumed == 2
    assert store.idx(f"UPDATE {OPS}.wake_events SET consumed_by_tick") < store.idx(f"INSERT INTO {OPS}.ticks")


def test_active_runs_block_cluster_stop():
    io = FakeIO(runs=[{"key": "r1", "state": "RUNNING"}, {"key": "r0", "state": "FAILED"}])
    ctx = build_context(io, FakeStore(), T0)
    assert ctx.kv["active_runs"] == {io.env.cluster_id: 1}
    assert [r["key"] for r in ctx.recent_failures] == ["r0"]
    # planner never proposes a stop while runs are active...
    report = run(io, FakeStore(), MemoryKV({"prev_tier": "paused"}))
    assert "cluster_stop" not in [a.kind for a in report.actions]
    assert io.mutations("stop_cluster") == []
    # ...and the gate's safety.active_runs rule denies one anyway (defence in depth)
    from nightshift import gate
    from nightshift.types import Action
    ctx.kv["tier"] = "paused"
    engine = gate.PolicyEngine(gate.default_rules(), lambda d, a: None)
    d = engine.evaluate(Action("cluster_stop", io.env.cluster_id, {"reason": "idle"}), ctx)
    assert d.decision == "deny" and d.rule_id == "safety.active_runs"


def test_fail_closed_when_decision_row_cannot_be_written():
    io, store = FakeIO(), FakeStore(fail_on=f"INSERT INTO {OPS}.policy_decisions")
    report = run(io, store)
    assert report.decisions[0].decision == "deny" and report.decisions[0].reason == "AUDIT_WRITE_FAILED"
    assert io.mutations() == []
    assert store.count(f"INSERT INTO {OPS}.actions") == 0
    assert store.sql[-1].startswith(f"INSERT INTO {OPS}.ticks")


# ----------------------------------------------------------------------------- planning
def test_plan_actions_cluster_diff_and_no_diff():
    io = FakeIO()
    rows = tiers.default_policy_rows()
    acts = plan_actions(_ctx(io), "normal", rows, io)
    assert [a.kind for a in acts] == ["cluster_update"]
    assert acts[0].params == {"min_workers": 1, "max_workers": 6, "auto_terminate_min": 30, "shape": "amd.generic"}
    io.clusters[io.env.cluster_id].update({"minWorkers": 1, "maxWorkers": 6, "autoStopInMinutes": 30})
    assert plan_actions(_ctx(io), "normal", rows, io) == []


def test_plan_actions_stops_idle_cluster_at_critical_only():
    io = FakeIO()
    rows = tiers.default_policy_rows()
    assert "cluster_stop" not in [a.kind for a in plan_actions(_ctx(io, ROW_LOW), "low_compute", rows, io)]
    acts = plan_actions(_ctx(io, ROW_LOW), "critical", rows, io)
    stop = next(a for a in acts if a.kind == "cluster_stop")
    assert stop.previous_value == {"state": "ACTIVE"} and stop.reversible is True


def test_cadence_change_marked_requires_schedule_body_and_not_executed():
    io = FakeIO(jobs=[{"key": "j1", "name": "bronze_orders", "schedule": None},
                      {"key": "j2", "name": "adhoc_thing", "schedule": None}])  # no pipeline class -> ignored
    acts = plan_actions(_ctx(io), "normal", tiers.default_policy_rows(), io)
    sched = [a for a in acts if a.kind == "job_update_schedule"]
    assert len(sched) == 1 and sched[0].target == "j1"
    assert sched[0].params == {"cron": "0 * * * *", "enabled": True, "sla_protected": False, "requires_schedule_body": True, "job_name": "bronze_orders"}
    report = run(io, FakeStore())
    assert any("schedule body unknown" in n for n in report.notes)
    assert io.mutations("update_job") == []
    assert "'planned_only'" in next(s for s in report_sql(report, io) if "job_update_schedule" in s)


def report_sql(report: TickReport, io: FakeIO) -> list[str]:
    store = FakeStore()
    run(io, store)
    return [s for s in store.sql if s.startswith(f"INSERT INTO {OPS}.actions")]


def test_sla_protected_job_schedule_change_is_denied():
    io = FakeIO(jobs=[{"key": "j1", "name": "gold_kpis", "schedule": None}])
    report = run(io, FakeStore(), MemoryKV({"sla_protected_jobs": ["gold_kpis"]}))
    d = next(d for d, a in zip(report.decisions, report.actions) if a.kind == "job_update_schedule")
    assert d.decision == "deny" and d.rule_id == "protect.sla"


def test_derive_budget():
    b = derive_budget(ROW_NORMAL, T0, 1000.0, 200.0)
    assert b["known"] and b["remaining_pct"] == 45.0 and b["llm_remaining_pct"] == 80.0
    assert b["projected_overrun_pct"] == 0.0
    early = derive_budget(ROW_NORMAL, datetime(2026, 11, 2, 12, tzinfo=timezone.utc), 1000.0, 200.0)
    assert early["projected_overrun_pct"] > 100.0  # 550 spent in 1.5 days projects far past 1000
    assert derive_budget(ROW_EMPTY_LEDGER, T0, 1000.0, 200.0)["known"] is False
    assert derive_budget({"used_cost": 1200.0, "llm_cost": 0.0, "last_budget_entry_at": LAST_ENTRY}, T0, 1000.0, 200.0)["remaining_pct"] == 0.0


def test_report_to_json_roundtrip():
    report = run(FakeIO(), FakeStore())
    d = json.loads(report.to_json())
    assert d["tick_id"] == report.tick_id and d["actions"][0]["signature"] == report.actions[0].signature


def test_file_kv_roundtrip(tmp_path):
    kv = actuator.FileKV(tmp_path / "state" / "kv.json")
    assert kv.load() == {}
    kv.save({"prev_tier": "normal", "sig_streak": {"abc": 2}})
    assert kv.load() == {"prev_tier": "normal", "sig_streak": {"abc": 2}}


# ----------------------------------------------------------------------------- AidpIO with a fake client

def _echo_mark(code: str) -> str:
    """Return the per-call marker the real run_sql embedded in the submitted code (nonce included)."""
    import re as _re
    m = _re.search(r"__NS_ROWS__[0-9a-f]{8}", code)
    return m.group(0) if m else "__NS_ROWS__"


class FakeClient:
    def __init__(self, metrics: Any = None, sql_rows: Any = None) -> None:
        self.calls: list[tuple] = []
        self.metrics = metrics if metrics is not None else {"results": []}
        self.sql_rows = sql_rows if sql_rows is not None else [["a", 1], ["b", 2]]
        self.sessions_created = 0

    def summarize_metrics(self, key, **body):
        self.calls.append(("summarize_metrics", key, body))
        return self.metrics

    def update_job(self, key, **body):
        self.calls.append(("update_job", key, body))
        return {"key": key}

    def update_cluster(self, key, **body):
        self.calls.append(("update_cluster", key, body))
        return {"key": key}

    def stop_cluster(self, key):
        self.calls.append(("stop_cluster", key))
        return {}

    def nb_create_session(self, path, name, cluster_id):
        self.sessions_created += 1
        self.calls.append(("nb_create_session", path, name, cluster_id))
        return {"id": "sess-1", "kernel": {"id": "kern-1"}}

    def nb_execute_code(self, kernel_id, session_id, code, timeout=120):
        self.calls.append(("nb_execute_code", kernel_id, session_id, timeout))
        assert "spark.sql(" in code
        return {"status": "ok", "outputs": [
            {"output_type": "spark_event", "text": "[{\"id\": 3}]"},
            {"output_type": "stream", "text": _echo_mark(code) + json.dumps(self.sql_rows) + _echo_mark(code) + chr(10)},
        ]}

    def nb_delete_session(self, session_id):
        self.calls.append(("nb_delete_session", session_id))

    def list_recent_job_runs(self, **kw):
        now = datetime.now(timezone.utc)
        return {"items": [
            {"key": "old", "state": "FAILED", "timeStarted": (now - timedelta(hours=40)).isoformat()},
            {"key": "new", "state": "FAILED", "timeStarted": (now - timedelta(hours=2)).isoformat()},
            {"key": "undated", "state": "SUCCEEDED"},
        ]}


def test_summarize_metrics_empty_results_is_none_not_zero():
    fc = FakeClient(metrics={"results": []})
    io = AidpIO(Env(), client=fc)
    assert io.summarize_metrics("c1", "CpuUtilization", "2026-11-01T00:00:00Z", "2026-11-01T01:00:00Z") is None
    assert fc.calls[0][2] == {"metricName": "CpuUtilization", "timeBegin": "2026-11-01T00:00:00Z",
                              "timeEnd": "2026-11-01T01:00:00Z", "aggregationType": "MEAN", "interval": "5m"}
    assert AidpIO.metric_mean(None) is None


def test_summarize_metrics_returns_results_and_mean():
    fc = FakeClient(metrics={"results": [
        {"name": "CpuUtilization", "aggregatedDataPoints": [{"timestamp": "t", "value": 10.0}, {"timestamp": "t", "value": 30.0}]},
        {"name": "CpuUtilization", "aggregatedDataPoints": [{"timestamp": "t", "value": 20.0}]},
    ]})
    io = AidpIO(Env(), client=fc)
    res = io.summarize_metrics("c1", "MemoryUtilization", "b", "e", aggregation="MAX", interval="1h")
    assert len(res) == 2 and AidpIO.metric_mean(res) == 20.0


@pytest.mark.parametrize("kwargs", [
    {"aggregation": "AVG"}, {"aggregation": "COUNT"}, {"interval": "30s"}, {"interval": "1w"},
])
def test_summarize_metrics_invalid_enum_raises_before_any_call(kwargs):
    fc = FakeClient()
    io = AidpIO(Env(), client=fc)
    with pytest.raises(ValueError):
        io.summarize_metrics("c1", "CpuUtilization", "b", "e", **kwargs)
    assert fc.calls == []


def test_summarize_metrics_unknown_metric_name_raises_before_call():
    fc = FakeClient()
    with pytest.raises(ValueError):
        AidpIO(Env(), client=fc).summarize_metrics("c1", "BogusMetric", "b", "e")
    assert fc.calls == []


def test_mutations_honour_dry_run_by_default():
    fc = FakeClient()
    io = AidpIO(Env(), client=fc)
    assert io.dry_run is True
    assert io.update_job("j", {"name": "x"})["dry_run"] is True
    assert io.stop_cluster("c")["dry_run"] is True
    assert io.update_cluster_workers("c", 1, 3, 15)["dry_run"] is True
    assert fc.calls == []
    io.dry_run = False
    io.stop_cluster("c")
    io.update_cluster_workers("c", 1, 3, 15)
    assert fc.calls[0] == ("stop_cluster", "c")
    assert fc.calls[1][2] == {"workerConfig": {"minWorkerCount": 1, "maxWorkerCount": 3}, "autoTerminationMinutes": 15}


def test_run_sql_single_lazy_session_and_close():
    fc = FakeClient(sql_rows=[["2026-11-02T03:00:00", 1.5, None]])
    env = Env()
    io = AidpIO(env, client=fc)
    assert fc.sessions_created == 0
    rows = io.run_sql("SELECT 1")
    rows2 = io.run_sql("SELECT 2", timeout=10)
    assert rows == [("2026-11-02T03:00:00", 1.5, None)] and rows2 == rows
    assert fc.sessions_created == 1
    assert fc.calls[0] == ("nb_create_session", env.probe_notebook, "_nightshift_runner.ipynb", env.cluster_id)
    assert fc.calls[2][3] == 10
    io.close()
    assert fc.calls[-1] == ("nb_delete_session", "sess-1")
    io.close()  # idempotent
    assert fc.calls[-1] == ("nb_delete_session", "sess-1")


def test_parse_sql_result_errors_and_empty():
    with pytest.raises(RuntimeError):
        parse_sql_result({"error": {"ename": "AnalysisException", "evalue": "table not found"}, "outputs": []})
    # no marker = the statement is not confirmed to have completed, whatever status the kernel reports
    with pytest.raises(RuntimeError, match="not confirmed"):
        parse_sql_result({"status": "ok", "outputs": []})
    with pytest.raises(RuntimeError):
        parse_sql_result({"status": "error", "outputs": []})
    with pytest.raises(RuntimeError, match="not confirmed"):
        parse_sql_result({"outputs": [{"output_type": "stream", "text": "some other output\n"}]})
    # a write prints the marker around an empty list
    done = {"status": "ok", "outputs": [{"output_type": "stream", "text": "__M__[]__M__\n"}]}
    assert parse_sql_result(done, "__M__") == []


def test_list_recent_runs_window_filter_and_failures():
    io = AidpIO(Env(), client=FakeClient())
    keys = [r["key"] for r in io.list_recent_runs(hours=24)]
    assert keys == ["new", "undated"]
    assert [r["key"] for r in io.recent_failures()] == ["new"]


class RunsClient:
    """Job-runs endpoint as the Workbench serves it: one page of history, and a status filter."""

    def __init__(self, history, active=None, fail_status=None):
        self.history, self.active, self.fail_status, self.calls = history, active or {}, fail_status, []

    def list_job_runs(self, **kw):
        self.calls.append(kw)
        if "status" in kw:
            if kw["status"] == self.fail_status:
                raise RuntimeError("jobRuns 429")
            return {"items": list(self.active.get(kw["status"], []))}
        return self.history


def _ms(hours_ago: float) -> int:
    return int((datetime.now(timezone.utc) - timedelta(hours=hours_ago)).timestamp() * 1000)


def test_a_run_still_active_is_never_dropped_for_being_old():
    """The window filter applies to finished runs only: a run that started 30 hours ago and is still running stays."""
    hist = {"items": [{"key": "old-done", "state": {"status": "SUCCESS"}, "startTime": _ms(30)},
                      {"key": "old-running", "state": {"status": "RUNNING"}, "startTime": _ms(30)},
                      {"key": "old-odd", "state": {"status": "DISPATCHING"}, "timeCreated": _ms(40)},
                      {"key": "new-done", "state": {"status": "SUCCESS"}, "startTime": _ms(1)}]}
    io = AidpIO(Env(), client=RunsClient(hist))
    assert [r["key"] for r in io.list_recent_runs(hours=24)] == ["old-running", "old-odd", "new-done"]
    assert io.client.calls[0] == {"limit": 100}


@pytest.mark.parametrize("payload", [None, {"code": "TooManyRequests", "message": "slow down"}, {"jobRuns": []}, {"items": None}, "oops", 7])
def test_an_unrecognised_run_list_response_is_an_error_not_an_empty_list(payload):
    class Bad:
        def list_job_runs(self, **kw):
            return payload

        def list_recent_job_runs(self, **kw):
            return payload

    io = AidpIO(Env(), client=Bad())
    with pytest.raises(RuntimeError, match="not recognised"):
        io.list_recent_runs()
    with pytest.raises(RuntimeError, match="not recognised"):
        io.list_active_runs()
    # and through the tick: unknown, so nothing is stopped or resized
    io.dry_run = False
    notes: list[str] = []
    ctx = build_context(_ClusterIO(io), FakeStore(), T0, notes=notes)
    assert ctx.kv["active_runs"] == {} and any("active runs unknown" in n for n in notes)


class _ClusterIO:
    """AidpIO's run reads over a scripted cluster body (the tick needs get_cluster too)."""

    def __init__(self, io):
        self._io, self.env = io, io.env

    def get_cluster(self, key):
        return {"key": key, "state": "ACTIVE", "minWorkers": 2, "maxWorkers": 10, "workerShape": "amd.generic"}

    def list_recent_runs(self, hours=24):
        return self._io.list_recent_runs(hours)

    def list_active_runs(self):
        return self._io.list_active_runs()


def test_active_runs_are_asked_for_by_status_so_a_page_of_history_cannot_hide_one():
    """The newest page of history holds only finished runs; a run that started before that page is still running.
    The status query finds it, the cluster is busy, and a failed status query means unknown."""
    hist = {"items": [{"key": f"done-{i}", "state": {"status": "SUCCESS"}, "startTime": _ms(1)} for i in range(100)]}
    long_run = {"key": "long", "state": {"status": "RUNNING"}, "startTime": _ms(72)}
    io = AidpIO(Env(), client=RunsClient(hist, active={"RUNNING": [long_run], "BLOCKED": [{"key": "b1", "state": {"status": "BLOCKED"}}]}))
    assert [r["key"] for r in io.list_active_runs()] == ["long", "b1"]
    assert [c.get("status") for c in io.client.calls] == ["RUNNING", "PENDING", "QUEUED", "BLOCKED"]
    ctx = build_context(_ClusterIO(io), FakeStore(), T0)
    assert ctx.kv["active_runs"] == {io.env.cluster_id: 2}

    # the same run in both lists is counted once
    both = AidpIO(Env(), client=RunsClient({"items": [long_run]}, active={"RUNNING": [long_run]}))
    assert build_context(_ClusterIO(both), FakeStore(), T0).kv["active_runs"] == {both.env.cluster_id: 1}

    broken = AidpIO(Env(), client=RunsClient(hist, fail_status="QUEUED"))
    notes: list[str] = []
    assert build_context(_ClusterIO(broken), FakeStore(), T0, notes=notes).kv["active_runs"] == {}
    assert any("active runs unknown" in n for n in notes)


def test_a_run_on_a_cluster_given_as_a_number_counts_against_that_cluster():
    io = FakeIO(runs=[{"key": "r1", "state": {"status": "RUNNING"}, "cluster": {"id": 12345}}],
                clusters={"12345": {"key": "12345", "state": "ACTIVE", "minWorkers": 1, "maxWorkers": 2}})
    ctx = build_context(io, FakeStore(), T0, kv={"managed_clusters": ["12345"]})
    assert ctx.kv["active_runs"] == {"12345": 1}


# ----------------------------------------------------------------------------- approval loop
def test_action_from_json_roundtrip_and_validation():
    a = _quarantined_action(FakeIO())
    b = action_from_json(_action_json(a))
    assert b == a and b.signature == a.signature
    assert action_from_json({"kind": "cluster_stop", "target": "c1"}) == Action("cluster_stop", "c1", {})
    for bad in ("{}", json.dumps({"kind": "x"}), json.dumps({"kind": "x", "target": "t", "params": [1]}), "not json"):
        with pytest.raises(ValueError):
            action_from_json(bad)


def test_tick_drains_approved_row_and_executes_through_gate():
    io = FakeIO()
    a = _quarantined_action(io)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, store, dry_run=False)
    assert report.tier == "low_compute"
    assert report.approvals_executed == 1 and report.approvals_opened == 0
    # executed through _act with the approved params, recorded as an action row
    assert io.mutations() == [("update_cluster_workers", io.env.cluster_id, 1, 3, 15, {"dry_run": False})]
    assert report.outcomes[a.signature] == {"ok": True, "op": "update_cluster_workers"}
    assert store.count(f"INSERT INTO {OPS}.actions") == 1 and "'applied'" in store.sql[store.idx(f"INSERT INTO {OPS}.actions")]
    # the quarantine row is still written, then the allow-by-approval row the action points at
    decision_rows = [s for s in store.sql if s.startswith(f"INSERT INTO {OPS}.policy_decisions")]
    assert len(decision_rows) == 2
    assert "'quarantine'" in decision_rows[0] and "'allow'" in decision_rows[1]
    assert "'APPROVED_BY:reviewer'" in decision_rows[1] and "'approval'" in decision_rows[1] and "'reviewer'" in decision_rows[1]
    assert report.decisions[0].decision == "allow" and report.decisions[0].reason == "APPROVED_BY:reviewer"
    assert report.decisions[0].rule_id == "budget.big_resize"
    # approval marked executed, before the tick row; no new approval for the same signature
    mark = store.idx("SET status = 'executed'")
    assert "approval_id = 'ap-1'" in store.sql[mark] and mark < store.idx(f"INSERT INTO {OPS}.ticks")
    assert store.count(f"INSERT INTO {OPS}.approvals") == 0
    assert any("executed from an approval this tick; not re-planned" in n for n in report.notes)
    assert [x.signature for x in report.actions] == [a.signature]
    # order: expire -> pending read -> approved read -> drain
    assert store.idx("SET status = 'expired'") < store.idx("status = 'pending' ORDER BY") < store.idx("status = 'approved' AND")
    assert "approved_signatures" not in json.dumps(report.to_dict())


def test_tick_drain_in_apply_mode_marks_applied():
    io = FakeIO()
    a = _quarantined_action(io)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 1
    assert io.mutations()[0][-1] == {"dry_run": False}
    assert "'applied'" in store.sql[store.idx(f"INSERT INTO {OPS}.actions")]
    assert "applied by tick" in store.sql[store.idx("SET status = 'executed'")]
    assert ", 1, 0, 0," in store.sql[-1]  # ticks row: actions_applied 1, quarantined 0, denied 0


def test_denied_reevaluation_leaves_approval_approved_with_note():
    io = FakeIO(runs=[{"key": "r1", "state": "RUNNING"}])  # active run -> safety.active_runs denies cluster_update
    a = _quarantined_action(io)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, store)
    assert report.approvals_executed == 0
    assert io.mutations() == []
    assert store.count(f"INSERT INTO {OPS}.actions") == 0
    assert store.count("SET status = 'executed'") == 0 and store.count("SET status = 'failed'") == 0
    note_sql = store.sql[store.idx("DENIED_ON_EXECUTE")]
    assert note_sql.startswith(f"UPDATE {OPS}.approvals SET status = 'approved'") and "safety.active_runs" in note_sql
    assert report.decisions[0].decision == "deny" and report.decisions[0].rule_id == "safety.active_runs"
    assert any("left approved, not executed" in n for n in report.notes)
    # the planner wanted the same resize but it is covered by the open approval: no new approval row
    assert store.count(f"INSERT INTO {OPS}.approvals") == 0
    assert any("awaiting approval" in n for n in report.notes)


def test_planning_skips_signature_with_pending_approval():
    io = FakeIO()
    a = _quarantined_action(io)
    pending = [("ap-0", a.signature, _action_json(a), T0 - timedelta(hours=1), T0 + timedelta(hours=23), "budget.big_resize: BIG_RESIZE")]
    store = ApprovalStore(budget_rows=[ROW_LOW], pending_rows=pending)
    report = run(io, store)
    assert report.tier == "low_compute"
    assert report.actions == [] and report.decisions == []
    assert report.approvals_opened == 0 and store.count(f"INSERT INTO {OPS}.approvals") == 0
    assert store.count(f"INSERT INTO {OPS}.policy_decisions") == 0
    assert any("awaiting approval; not re-planned" in n for n in report.notes)
    assert io.mutations() == []
    # without the pending row the same tick quarantines and opens the approval (control)
    control = ApprovalStore(budget_rows=[ROW_LOW])
    assert run(FakeIO(), control).approvals_opened == 1


def test_pending_signature_does_not_feed_loop_guard_streak():
    io, kv = FakeIO(), MemoryKV()
    a = _quarantined_action(io)
    pending = [("ap-0", a.signature, _action_json(a), T0, T0 + timedelta(hours=24), None)]
    run(io, ApprovalStore(budget_rows=[ROW_LOW], pending_rows=pending), kv, dry_run=False)   # a dry run counts nothing at all
    assert a.signature not in kv.data.get("sig_streak", {})


def test_expire_runs_before_drain_and_uses_tick_clock():
    store = ApprovalStore()
    run(FakeIO(), store)
    sql = store.sql[store.idx("SET status = 'expired'")]
    assert sql == L.expire_approvals_sql(OPS, T0)
    assert "expires_at <= TIMESTAMP '2026-11-28 03:07:00.000000+00:00'" in sql
    assert store.idx("SET status = 'expired'") < store.idx("status = 'approved' AND")
    assert store.idx("status = 'approved' AND") < store.idx(f"INSERT INTO {OPS}.policy_decisions")


def test_drain_marks_failed_on_bad_json_and_signature_mismatch():
    io = FakeIO()
    a = _quarantined_action(io)
    tampered = Action(a.kind, a.target, {**a.params, "max_workers": 24}, a.previous_value, a.reversible)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[
        ("ap-bad", "sig-bad", "{not json", "reviewer", None),
        ("ap-mismatch", a.signature, _action_json(tampered), "reviewer", None),  # action_json edited after quarantine
    ])
    report = run(io, store)
    assert report.approvals_executed == 0 and io.mutations() == []
    failed = [s for s in store.sql if "SET status = 'failed'" in s]
    assert len(failed) == 2
    assert "approval_id = 'ap-bad'" in failed[0] and "BAD_ACTION_JSON" in failed[0]
    assert "approval_id = 'ap-mismatch'" in failed[1] and "SIGNATURE_MISMATCH" in failed[1]
    drained = [s for s in store.sql[:store.idx("SET status = 'failed'") + 2] if s.startswith(f"INSERT INTO {OPS}.policy_decisions")]
    assert drained == []  # neither row reached the gate
    # a row marked failed is not an open approval: the planner proposes the resize itself and the gate quarantines it
    assert report.approvals_opened == 1 and not any("awaiting approval" in n for n in report.notes)


def test_drain_marks_failed_when_the_platform_refuses_the_action():
    io = FakeIO()
    a = _quarantined_action(io)

    def boom(key, min_w, max_w, auto=None):
        raise RuntimeError("PUT HTTP 409")

    io.update_cluster_workers = boom
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 0
    assert "'failed'" in store.sql[store.idx(f"INSERT INTO {OPS}.actions")]
    sql = store.sql[store.idx("SET status = 'failed'")]
    assert "approval_id = 'ap-1'" in sql and "RuntimeError: PUT HTTP 409" in sql
    assert report.outcomes[a.signature] == {"error": "RuntimeError: PUT HTTP 409"}


def test_drain_planned_only_action_stays_approved():
    io = FakeIO(jobs=[{"key": "j1", "name": "bronze_orders", "schedule": None}])
    a = Action("job_disable", "j1", {"enabled": False, "sla_protected": False, "reason": "tier paused",
                                     "requires_schedule_body": True}, previous_value={"schedule": None})
    store = ApprovalStore(approved_rows=[_approved_row(a, aid="ap-dis")])
    report = run(io, store, dry_run=False)  # tier normal: budget.disable_pipeline quarantines job_disable -> lifted by approval
    assert report.decisions[0].decision == "allow" and report.decisions[0].reason == "APPROVED_BY:reviewer"
    assert report.outcomes[a.signature] == {"skipped": "requires_schedule_body"}
    assert report.approvals_executed == 0 and io.mutations("update_job") == []
    sql = store.sql[store.idx("PLANNED_ONLY")]
    assert sql.startswith(f"UPDATE {OPS}.approvals SET status = 'approved'") and "approval_id = 'ap-dis'" in sql


def test_drain_accepts_dict_rows_and_parsed_action_json(monkeypatch):
    monkeypatch.setenv("NS_APPROVERS", "ops-lead")
    io = FakeIO()
    a = _quarantined_action(io)
    row = {"approval_id": "ap-d", "action_signature": a.signature, "action_json": json.loads(_action_json(a)),
           "approved_by": "ops-lead", "expires_at": None}
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[row])
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 1
    assert "'APPROVED_BY:ops-lead'" in next(s for s in store.sql if "'allow'" in s and s.startswith(f"INSERT INTO {OPS}.policy_decisions"))


def test_approvals_read_failure_is_noted_not_fatal():
    store = ApprovalStore(fail_on="SET status = 'expired'")
    report = run(FakeIO(), store)
    assert any(n.startswith("approvals: expire failed") for n in report.notes)
    assert store.sql[-1].startswith(f"INSERT INTO {OPS}.ticks")

    class Broken(ApprovalStore):
        def run_sql(self, sql, timeout=300):
            if sql.startswith("SELECT") and f"FROM {OPS}.approvals" in sql:
                self.sql.append(sql)
                raise RuntimeError("kernel down")
            return super().run_sql(sql, timeout)

    store = Broken(budget_rows=[ROW_LOW])
    report = run(FakeIO(), store)
    assert any("pending read failed" in n for n in report.notes) and any("approved read failed" in n for n in report.notes)
    assert report.approvals_opened == 1  # degraded: cannot see open rows, so the quarantine opens one


def test_report_json_carries_approvals_executed():
    io = FakeIO()
    a = _quarantined_action(io)
    report = run(io, ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)]), dry_run=False)
    d = json.loads(report.to_json())
    assert d["approvals_executed"] == 1 and d["approvals_opened"] == 0
    assert TickReport("t", "normal", None).approvals_executed == 0


# ----------------------------------------------------------------------------- scripts/approve.py (SQL only, no platform)
def _load_approve_script():
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[1] / "scripts" / "approve.py"
    spec = importlib.util.spec_from_file_location("ns_approve_script", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_approve_script_print_only_and_list_formatting(capsys):
    mod = _load_approve_script()
    assert mod.main(["--print-only", "approve", "ap-1", "--by", "reviewer", "--note", "resize ok"]) == 0
    out = capsys.readouterr().out
    assert out.startswith(f"UPDATE {OPS}.approvals SET status = 'approved', approved_by = 'reviewer'")
    assert f"profile={Env().config_profile}; resize ok" in out and "status = 'pending'" in out
    assert mod.main(["--print-only", "reject", "ap-1", "--by", "reviewer"]) == 0
    assert "SET status = 'rejected'" in capsys.readouterr().out
    assert mod.main(["--print-only", "list"]) == 0
    assert capsys.readouterr().out.strip() == L.pending_approvals_sql(OPS)

    a = _quarantined_action(FakeIO())
    rows = [("ap-1", a.signature, _action_json(a), T0, T0 + timedelta(hours=24), "budget.big_resize: BIG_RESIZE: 10 -> 3 (x0.30)")]
    table = mod.format_pending(rows)
    lines = table.splitlines()
    assert lines[0].startswith("id") and "kind" in lines[0] and "expires_at" in lines[0]
    assert lines[1].startswith("ap-1") and "cluster_update" in lines[1] and '"max_workers": 3' in lines[1]
    assert "2026-11-29 03:07:00" in lines[1]
    assert "(no pending approvals)" in mod.format_pending([])


def test_approve_script_runs_against_injected_store(capsys):
    mod = _load_approve_script()

    class Io:
        def __init__(self):
            self.sql = []
            self.closed = False

        def run_sql(self, sql, timeout=300):
            self.sql.append(sql)
            if sql.startswith("SELECT approval_id, status"):
                # the one read after the write: ..., expires_at, still live, this call's decision
                return [("ap-1", "approved", "reviewer", T0, "budget.big_resize | approved by reviewer: profile=DEFAULT",
                         "2026-11-29 03:07:00.000000", True, True)]
            return []

        def close(self):
            self.closed = True

    io = Io()
    assert mod.main(["approve", "ap-1", "--by", "reviewer"], io=io) == 0
    assert io.sql[0] == "SELECT 1" and io.sql[1].startswith(f"UPDATE {OPS}.approvals SET status = 'approved'") and io.closed
    out = capsys.readouterr().out
    assert '"status": "approved"' in out and "next actuator tick" in out
    io2 = Io()
    io2.run_sql = lambda sql, timeout=300: ([("ap-1", "executed", "lee", T0, "", None, True, False)]
                                            if sql.startswith("SELECT approval_id") else [])
    assert mod.main(["reject", "ap-1", "--by", "reviewer"], io=io2) == 1  # not pending any more

def test_actuator_refuses_service_or_unlisted_approver(monkeypatch):
    """Gate parity with the in-cluster drain: a row approved by a service identity, or by a name not on NS_APPROVERS,
    is left approved with DENIED_ON_EXECUTE approver.identity and nothing is executed."""
    io = FakeIO()
    a = _quarantined_action(io)
    for by, approvers in (("dataflow", ""), ("reviewer", "priya,lee")):
        monkeypatch.setenv("NS_APPROVERS", approvers)
        store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a, by=by)])
        report = run(io, store)
        assert report.approvals_executed == 0
        assert any("DENIED_ON_EXECUTE approver.identity" in q for q in store.sql), by
        assert not any("executed" in q and "SET status = 'executed'" in q for q in store.sql), by


# ----------------------------------------------------------------------------- forged or unprovable approvals
def _forged_row(kind: str, target: str, params: dict | None = None, by: str = "mallory", aid: str = "ap-forged"):
    """An approval row written straight into the table (status approved), the way a principal with INSERT could."""
    a = Action(kind, target, params or {})
    return a, (aid, a.signature, _action_json(a), by, None)


@pytest.mark.parametrize("kind,target,params", [
    ("job_run", "victim-job-key", {"body": {}}),
    ("cluster_stop", "cluster-test", {"reason": "forged"}),
    ("job_update_schedule", "victim-job-key", {"cron": "0 * * * *"}),
    ("drop_everything", "cluster-test", {}),
])
def test_forged_approval_of_a_kind_no_quarantine_holds_is_never_executed(kind, target, params, monkeypatch):
    """An approval lifts a quarantine and nothing else. A row carrying a kind no quarantine rule can hold was not
    opened by the gate: it is marked failed and no control-plane call is made, in apply mode, even for a listed approver."""
    monkeypatch.setenv("NS_APPROVERS", "mallory")
    io = FakeIO(jobs=[{"key": "victim-job-key", "name": "victim", "schedule": {"cron": "0 0 * * *"}}])
    _, row = _forged_row(kind, target, params)
    store = ApprovalStore(budget_rows=[ROW_NORMAL], approved_rows=[row], traced=False)
    report = run(io, store, dry_run=False)
    # the tick's own plan may still resize the managed cluster; nothing the forged row asked for is called
    assert report.approvals_executed == 0
    assert [c[0] for c in io.mutations() if c[0] != "update_cluster_workers"] == []
    failed = store.sql[store.idx("SET status = 'failed'")]
    assert "approval.kind: KIND_NOT_APPROVABLE" in failed
    assert store.count("SET status = 'executing'") == 0 and store.count("SET status = 'executed'") == 0
    assert any("KIND_NOT_APPROVABLE" in n for n in report.notes)


def test_forged_approval_of_an_approvable_kind_fails_without_a_quarantine_decision(monkeypatch):
    """A cluster_update row inserted with a spoofed, listed approver name still needs the gate's own quarantine
    decision for that exact action; without one it is marked failed and nothing is called."""
    monkeypatch.setenv("NS_APPROVERS", "reviewer")
    io = FakeIO()
    _, row = _forged_row("cluster_update", io.env.cluster_id, {"min_workers": 1, "max_workers": 24}, by="reviewer")
    store = ApprovalStore(budget_rows=[ROW_NORMAL], approved_rows=[row], traced=False)
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 0
    assert not any(c[0] == "update_cluster_workers" and c[3] == 24 for c in io.mutations())   # the forged 24 workers
    assert "approval.trace: NO_QUARANTINE_DECISION" in store.sql[store.idx("SET status = 'failed'")]
    assert store.count("COUNT(*) AS quarantined") == 1


@pytest.mark.parametrize("kw,reason", [
    ({"bound": False}, "NO_DECISION_ID"),            # written straight into the table: names no gate decision
    ({"same_id": 2}, "DUPLICATE_APPROVAL_ID"),       # a second row with a real row's id
    ({"same_id": 0}, "DUPLICATE_APPROVAL_ID"),       # the id read back matches no row
    ({"holders": 2}, "DECISION_SHARED"),             # a copy of a real row, naming the same quarantine decision
])
def test_an_approval_row_that_is_not_the_one_the_gate_opened_is_never_executed(kw, reason):
    """The approval is bound to the row the gate opened, not to the action: a copy of a real approval (same action,
    same decision, a listed approver's name) is marked failed and nothing is called, and it does not block planning."""
    io = FakeIO()
    a = _quarantined_action(io)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)], **kw)
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 0 and io.mutations() == []
    assert f"approval.trace: {reason}" in store.sql[store.idx("SET status = 'failed'")]
    assert store.count("SET status = 'executing'") == 0
    assert report.approvals_opened == 1   # the failed row is not an open approval; the gate quarantines the plan itself


def test_dry_run_tick_leaves_a_control_plane_approval_for_a_tick_that_applies():
    """A dry-run tick shows what it would execute. It must not consume the person's approval: no allow-by-approval
    decision, no claim, no status change, no action row; the next applying tick executes it."""
    io = FakeIO()
    a = _quarantined_action(io)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, store)                                     # dry_run=True is the default
    assert report.approvals_executed == 0 and io.mutations() == []
    assert any("dry run" in n and "would be executed" in n and "left approved" in n for n in report.notes)
    assert store.count(f"UPDATE {OPS}.approvals SET status = 'executing'") == 0
    assert store.count("SET status = 'executed'") == 0 and store.count(f"INSERT INTO {OPS}.actions") == 0
    assert not any("APPROVED_BY" in s for s in store.sql)
    assert report.approvals_opened == 0 and any("awaiting approval" in n for n in report.notes)   # still open, not re-planned


def test_control_plane_approval_needs_the_approver_allowlist(monkeypatch):
    """Without NS_APPROVERS a control-plane approval is not executed, whoever the row names; it stays approved."""
    monkeypatch.delenv("NS_APPROVERS", raising=False)
    io = FakeIO()
    a = _quarantined_action(io)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 0 and io.mutations() == []
    assert "DENIED_ON_EXECUTE approver.allowlist" in store.sql[store.idx("DENIED_ON_EXECUTE")]
    assert store.count("SET status = 'executing'") == 0


def test_quarantine_trace_read_failure_fails_closed():
    io = FakeIO()
    a = _quarantined_action(io)
    store = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)], fail_on="COUNT(*) AS quarantined")
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 0 and store.count("SET status = 'executing'") == 0
    assert "DENIED_ON_EXECUTE approval.trace" in store.sql[store.idx("DENIED_ON_EXECUTE")]


def test_only_the_claim_holder_executes_an_approval():
    """Two drainers can reach the same approved row. The row is moved to executing before anything is called, and a
    drainer that reads back another drainer's claim does nothing."""
    io = FakeIO()
    a = _quarantined_action(io)
    won = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, won, dry_run=False)
    assert report.approvals_executed == 1 and len(io.mutations("update_cluster_workers")) == 1
    assert won.idx("SET status = 'executing'") < won.idx(f"INSERT INTO {OPS}.actions") < won.idx("SET status = 'executed'")
    assert "claim:" in won.sql[won.idx("SET status = 'executing'")] and "AND status = 'approved'" in won.sql[won.idx("SET status = 'executing'")]

    io2 = FakeIO()
    lost = ApprovalStore(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)], claim_lost=True)
    report = run(io2, lost, dry_run=False)
    assert report.approvals_executed == 0 and io2.mutations() == []
    assert lost.count(f"INSERT INTO {OPS}.actions") == 0 and lost.count("SET status = 'executed'") == 0
    assert any("claimed by another drainer" in n for n in report.notes)


def test_a_claim_that_cannot_be_read_back_is_handed_back_not_left_stuck():
    """The claim UPDATE ran but the read-back fails: the drainer does not act, and it returns the row to approved
    (only if the claim on it is its own) so the next tick can take it."""
    class NoReadBack(ApprovalStore):
        def run_sql(self, sql, timeout=300):
            if sql.startswith(f"SELECT status, note FROM {OPS}.approvals WHERE approval_id"):
                self.sql.append(sql)
                raise RuntimeError("kernel restarted")
            return super().run_sql(sql, timeout)

    io = FakeIO()
    a = _quarantined_action(io)
    store = NoReadBack(budget_rows=[ROW_LOW], approved_rows=[_approved_row(a)])
    report = run(io, store, dry_run=False)
    assert report.approvals_executed == 0 and io.mutations() == []
    assert store.count(f"SELECT status, note FROM {OPS}.approvals") == 2            # read twice before giving up
    release = store.sql[store.idx("claim released")]
    claim = store.claims["ap-1"]
    assert release.startswith(f"UPDATE {OPS}.approvals SET status = 'approved'")
    assert f"status = 'executing' AND note LIKE '%claim:{claim}'" in release
    assert any("claim read-back failed" in n for n in report.notes) and not any("another drainer" in n for n in report.notes)


# ----------------------------------------------------------------------------- busy clusters are never read as idle
@pytest.mark.parametrize("run_row", [
    {"key": "r1", "state": {"status": "RUNNING", "stateMessage": "In run"}},        # the Workbench REST shape
    {"key": "r1", "state": {"status": "PENDING"}},
    {"key": "r1", "state": "RUNNING"},                                              # plain string
    {"key": "r1", "lifecycleState": "IN_PROGRESS"},
    {"key": "r1", "state": {"status": "DISPATCHING"}},                              # a state this code has never seen
    {"key": "r1"},                                                                  # no state at all
])
def test_a_running_job_run_in_any_shape_keeps_the_cluster_busy(run_row):
    """The run state arrives as an object on the REST API. Stringifying it once read a busy cluster as idle; the
    state is now read from the object, and anything not known to be finished counts as active."""
    io = FakeIO(runs=[run_row, {"key": "r0", "state": {"status": "SUCCESS"}}, {"key": "rf", "state": {"status": "FAILED"}}])
    ctx = build_context(io, FakeStore(), T0)
    assert ctx.kv["active_runs"] == {io.env.cluster_id: 1}
    assert [r["key"] for r in ctx.recent_failures] == ["rf"]
    report = run(io, FakeStore(), MemoryKV({"prev_tier": "paused"}), dry_run=False)
    assert "cluster_stop" not in [a.kind for a in report.actions] and io.mutations("stop_cluster") == []
    from nightshift import gate
    ctx.kv["tier"] = "paused"
    d = gate.PolicyEngine(gate.default_rules(), lambda d, a: None).evaluate(Action("cluster_stop", io.env.cluster_id, {}), ctx)
    assert (d.decision, d.rule_id) == ("deny", "safety.active_runs") and d.reason.startswith("ACTIVE_RUNS: 1")


def test_finished_runs_leave_the_cluster_idle():
    io = FakeIO(runs=[{"key": "r0", "state": {"status": "SUCCESS"}}, {"key": "r1", "state": {"status": "SKIPPED"}},
                      {"key": "r2", "state": "TIMED_OUT"}])
    ctx = build_context(io, FakeStore(), T0)
    assert ctx.kv["active_runs"] == {io.env.cluster_id: 0}


def test_failed_run_list_read_means_unknown_and_nothing_is_stopped_or_resized():
    """When the run list cannot be read the tick does not know whether the cluster is busy: no count is recorded, the
    planner proposes no stop, and the gate denies stop and resize alike."""
    class NoRuns(FakeIO):
        def list_recent_runs(self, hours=24):
            raise RuntimeError("jobRuns 503")

    io = NoRuns()
    notes: list[str] = []
    ctx = build_context(io, FakeStore(), T0, notes=notes)
    assert ctx.kv["active_runs"] == {} and any("active runs unknown" in n for n in notes)
    report = run(io, FakeStore(budget_rows=[ROW_LOW]), MemoryKV({"prev_tier": "paused"}), dry_run=False)
    assert "cluster_stop" not in [a.kind for a in report.actions]
    assert io.mutations() == []
    assert report.decisions and all(d.decision == "deny" and d.rule_id == "safety.active_runs"
                                    and d.reason.startswith("ACTIVE_RUNS_UNKNOWN") for d in report.decisions)


def test_a_full_page_of_active_runs_is_unknown_not_a_count():
    """The status query returns at most one page. A full page may be cut off, and the runs left out could be the ones
    on this cluster, so it is an error (unknown, which denies), never a count."""
    page = [{"key": f"r{i}", "state": {"status": "RUNNING"}} for i in range(100)]
    io = AidpIO(Env(), client=RunsClient({"items": []}, active={"RUNNING": page}))
    with pytest.raises(RuntimeError, match="fill a whole page"):
        io.list_active_runs()
    notes: list[str] = []
    assert build_context(_ClusterIO(io), FakeStore(), T0, notes=notes).kv["active_runs"] == {}
    assert any("active runs unknown" in n for n in notes)
    under = AidpIO(Env(), client=RunsClient({"items": []}, active={"RUNNING": page[:99]}))
    assert len(under.list_active_runs()) == 99
