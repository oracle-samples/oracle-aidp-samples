"""The actuator's drafting pass (run_tick --draft): the ledger queries that pick the work, the selection against a
watch list, the kernel cell it runs (the heartbeat file in draft-only mode with verdict reuse), the parsing of the
heartbeat's printed lines, and the plumbing through tick(). The heartbeat itself is not imported here (it needs Spark)."""
from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone

import pytest

from nightshift import actuator as A
from nightshift import ledger as L

from helpers import OPS, ROW_NORMAL, T0, FakeIO, FakeStore, MemoryKV, run

NOW = datetime(2026, 11, 3, 19, 0, tzinfo=timezone.utc)
W1 = {"name": "a", "table": "default.demo.a_silver", "ts": "updated_at", "source": "default.demo.a_bronze",
      "statement": "MERGE INTO default.demo.a_silver t USING default.demo.a_bronze s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"}
W2 = {"name": "b", "table": "default.demo.b_silver", "ts": "updated_at", "source": "default.demo.b_bronze",
      "statement": "MERGE INTO default.demo.b_silver t USING default.demo.b_bronze s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"}
W3 = {"name": "c", "table": "default.demo.c_silver", "ts": "updated_at", "source": "default.demo.c_bronze",
      "statement": "MERGE INTO default.demo.c_silver t USING default.demo.c_bronze s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"}
SHA = {k: A.statement_sha(w["statement"]) for k, w in (("a", W1), ("b", W2), ("c", W3))}


# ---------------------------------------------------------------- ledger queries (shape + duckdb)
def test_query_shapes():
    q = L.latest_verdict_for_statement_sql(OPS, "s" * 64, 24, NOW)
    assert "INTERVAL 1440 MINUTES" in q and "ORDER BY created_at DESC, verdict_id DESC LIMIT 1" in q and ("s" * 64) in q
    q = L.graded_statements_sql(OPS, 24, NOW)
    assert "ROW_NUMBER() OVER (PARTITION BY statement_sha256" in q and q.rstrip().endswith("WHERE verdict IN ('replay_safe', 'silent_wrong', 'snapshot_wrong', 'insufficient_coverage') OR (verdict = 'crash' AND age_hours < 2.0)")
    q = L.statements_needing_draft_sql(OPS, 24, NOW, cap=3)
    assert "v.verdict = 'silent_wrong'" in q and "NOT EXISTS" in q and "< 3" in q and "a.status IN ('pending', 'approved', 'executing', 'executed')" in q
    assert "d.validation = 'claim' AND d.status = 'drafting' AND d.updated_at >=" in q and "NOT LIKE 'rejected: ai_generate failed%'" in q
    q = L.drafts_today_sql(OPS, "s" * 64, NOW)
    assert "AS failed_recent" in q and "INTERVAL 60 MINUTES" in q and "d.validation <> 'claim'" in q
    assert not q.rstrip().endswith("INTERVAL 24 HOURS")           # the live-approval count is not time-bounded
    cid = L.claim_id_for("s" * 64)
    assert len(cid) == 16 and L.claim_owner_sql(OPS, cid) == f"SELECT tick_id, provenance, status, updated_at FROM {OPS}.repair_drafts WHERE draft_id = '{cid}'"
    q = L.claim_take_over_sql(OPS, cid, "nonce1", "nightshift_actuator", NOW)
    assert "SET tick_id = 'nonce1', provenance = 'nightshift_actuator', status = 'drafting'" in q and "(status <> 'drafting' OR updated_at <" in q
    q = L.claim_release_sql(OPS, cid, "nonce1", NOW)
    assert q.startswith(f"UPDATE {OPS}.repair_drafts SET status = 'done'") and "tick_id = 'nonce1' AND status = 'drafting'" in q


def _verdict(ops, con, sha, verdict, when, table="t", candidate="c"):
    con.execute(L.insert_replay_verdict(ops, {
        "tick_id": "tick" + sha[:4] + candidate, "table_name": table, "statement_sha256": sha, "candidate": candidate,
        "verdict": verdict, "passes_snapshot": True, "passes_run_twice": True,
        "hazards_json": {"late": True, "revision": verdict == "replay_safe"}, "diffs_json": {"baseline": 0, "revision": 0 if verdict == "replay_safe" else 5},
        "diff_rows": 0 if verdict == "replay_safe" else 5, "statements_run": 10, "elapsed_s": 300.0}, now=when))


def _draft(ops, con, sha, draft_sha, verdict, approval_id, when, validation="accepted", status=None):
    row = {"tick_id": "t" + draft_sha[:4], "table_name": "t", "statement_sha256": sha, "model": "m", "attempt": 0,
           "prompt_sha256": "p" * 64, "draft_sql": "MERGE ...", "draft_sha256": draft_sha, "validation": validation,
           "verdict": verdict, "diff_rows": 0, "approval_id": approval_id, "provenance": "test"}
    if status:
        row["status"] = status
    con.execute(L.insert_repair_draft(ops, row, now=when))


def test_duckdb_needing_draft_and_graded(ops_db):
    ops, con = ops_db
    # Spark's unix_timestamp(ts) is not a duckdb function; register the equivalent for the age arithmetic
    con._con.create_function("unix_timestamp", lambda ts: ts.timestamp(), ["TIMESTAMP"], "DOUBLE")
    a, b, c = SHA["a"], SHA["b"], SHA["c"]
    # a: silently wrong, no drafts            -> needs a draft
    # b: silently wrong, replay_safe draft with a pending unexpired approval -> covered
    # c: silently wrong but three drafts today -> capped
    # d: replay_safe                           -> graded, nothing to do
    _verdict(ops, con, a, "silent_wrong", NOW - timedelta(hours=1))
    _verdict(ops, con, b, "silent_wrong", NOW - timedelta(hours=2))
    _draft(ops, con, b, "d" * 64, "replay_safe", "appr1", NOW - timedelta(hours=1))
    con.execute(L.insert_approval(ops, {"approval_id": "appr1", "tick_id": "t", "action_signature": "sig1",
                                        "action_json": {"kind": "statement_repair"}, "note": "n",
                                        "expires_at": NOW + timedelta(hours=20), "status": "pending"}, now=NOW - timedelta(hours=1)))
    _verdict(ops, con, c, "silent_wrong", NOW - timedelta(hours=3))
    for i in range(3):
        _draft(ops, con, c, f"{i}" * 64, "silent_wrong", None, NOW - timedelta(hours=2, minutes=i))
    _verdict(ops, con, "e" * 64, "replay_safe", NOW - timedelta(minutes=30))
    # f: silently wrong with three FAILED model calls today -> failed calls do not eat the cap, still needs a draft
    f = "f" * 64
    _verdict(ops, con, f, "silent_wrong", NOW - timedelta(hours=1))
    for i in range(3):
        _draft(ops, con, f, f"a{i}" * 32, None, None, NOW - timedelta(hours=3, minutes=i), validation="rejected: ai_generate failed: boom")
    # g: silently wrong with a live lease (another runner drafting right now) -> not needing; h: same but the lease is stale
    g, h = "9" * 64, "8" * 64
    _verdict(ops, con, g, "silent_wrong", NOW - timedelta(hours=1))
    _draft(ops, con, g, "c1" * 32, None, None, NOW - timedelta(minutes=10), validation="claim", status="drafting")
    _verdict(ops, con, h, "silent_wrong", NOW - timedelta(hours=1))
    _draft(ops, con, h, "c2" * 32, None, None, NOW - timedelta(hours=2), validation="claim", status="drafting")
    # i: an older silent_wrong verdict but the LATEST row is a three-hour-old crash -> neither graded nor needing (regraded)
    # j: latest row is a crash from 30 minutes ago -> counted as graded (not retried every pass), not needing
    # k: latest row snapshot_wrong -> graded, never needing
    i_, j_, k_ = "7" * 64, "6" * 64, "5" * 64
    _verdict(ops, con, i_, "silent_wrong", NOW - timedelta(hours=5))
    _verdict(ops, con, i_, "crash", NOW - timedelta(hours=3), candidate="again")
    _verdict(ops, con, j_, "crash", NOW - timedelta(minutes=30))
    _verdict(ops, con, k_, "snapshot_wrong", NOW - timedelta(minutes=30))
    needing = {r[0] for r in con.execute(L.statements_needing_draft_sql(ops, 24, NOW)).fetchall()}
    assert needing == {a, f, h}
    graded = {r[0] for r in con.execute(L.graded_statements_sql(ops, 24, NOW)).fetchall()}
    assert graded == {a, b, c, "e" * 64, f, g, h, j_, k_}
    # the live-approval block does not age out: an executed repair from two days ago still covers its statement
    m = "4" * 64
    _verdict(ops, con, m, "silent_wrong", NOW - timedelta(hours=1))
    _draft(ops, con, m, "d2" * 32, "replay_safe", "appr2", NOW - timedelta(days=2))
    con.execute(L.insert_approval(ops, {"approval_id": "appr2", "tick_id": "t", "action_signature": "sig2",
                                        "action_json": {"kind": "statement_repair"}, "note": "n",
                                        "expires_at": NOW - timedelta(days=1), "status": "executed"}, now=NOW - timedelta(days=2)))
    assert con.execute(L.drafts_today_sql(ops, m, NOW)).fetchall()[0][:2] == (0, 1)
    assert m not in {r[0] for r in con.execute(L.statements_needing_draft_sql(ops, 24, NOW)).fetchall()}
    # the lease: insert-if-absent, take-over only when released or stale, release only by the holder
    cid = L.claim_id_for(a)
    def lease_row(**kw):
        return {"draft_id": cid, "tick_id": kw["nonce"], "table_name": "t", "statement_sha256": a, "model": "m", "attempt": -1,
                "prompt_sha256": "", "draft_sql": "", "draft_sha256": cid, "validation": "claim", "status": "drafting", "provenance": kw["who"]}
    con.execute(L.insert_repair_draft(ops, lease_row(nonce="n1", who="job"), now=NOW - timedelta(minutes=5)))
    con.execute(L.insert_repair_draft(ops, lease_row(nonce="n2", who="actuator"), now=NOW))      # no-op: the lease exists
    con.execute(L.claim_take_over_sql(ops, cid, "n2", "actuator", NOW))                           # fresh lease: left alone
    assert con.execute(L.claim_owner_sql(ops, cid)).fetchall()[0][:3] == ("n1", "job", "drafting")
    con.execute(L.claim_release_sql(ops, cid, "n2", NOW))                                        # not the holder: no-op
    assert con.execute(L.claim_owner_sql(ops, cid)).fetchall()[0][2] == "drafting"
    con.execute(L.claim_release_sql(ops, cid, "n1", NOW))
    assert con.execute(L.claim_owner_sql(ops, cid)).fetchall()[0][2] == "done"
    con.execute(L.claim_take_over_sql(ops, cid, "n2", "actuator", NOW))                           # released: re-armed
    assert con.execute(L.claim_owner_sql(ops, cid)).fetchall()[0][:3] == ("n2", "actuator", "drafting")
    con.execute(L.claim_take_over_sql(ops, cid, "n3", "job", NOW + timedelta(minutes=61)))        # stale: re-armed by the next run
    assert con.execute(L.claim_owner_sql(ops, cid)).fetchall()[0][:3] == ("n3", "job", "drafting")
    n, safe, failed_recent = con.execute(L.drafts_today_sql(ops, f, NOW)).fetchall()[0]
    assert (n, safe, failed_recent) == (0, 0, 0)
    _draft(ops, con, f, "a9" * 32, None, None, NOW - timedelta(minutes=20), validation="rejected: ai_generate failed: boom")
    assert con.execute(L.drafts_today_sql(ops, f, NOW)).fetchall()[0][2] == 1
    assert con.execute(L.drafts_today_sql(ops, f, NOW, runner="test")).fetchall()[0][2] == 1      # my own failure backs me off
    assert con.execute(L.drafts_today_sql(ops, f, NOW, runner="nightshift_actuator")).fetchall()[0][2] == 0   # the job's failure does not block the actuator
    row = con.execute(L.latest_verdict_for_statement_sql(ops, a, 24, NOW)).fetchall()
    assert len(row) == 1 and row[0][1] == "silent_wrong" and json.loads(row[0][2])["revision"] == 5
    # a verdict older than the window is not reused
    assert con.execute(L.latest_verdict_for_statement_sql(ops, a, 0.5, NOW)).fetchall() == []


# ---------------------------------------------------------------- selection against the watch list
class DraftStore(FakeStore):
    def __init__(self, graded=(), needing=(), **kw):
        super().__init__(**kw)
        self.graded, self.needing = list(graded), list(needing)

    def run_sql(self, sql, timeout=300):
        if ") g" in sql and "WHERE verdict IN ('replay_safe', 'silent_wrong', 'snapshot_wrong', 'insufficient_coverage')" in sql:
            self.sql.append(sql)
            return [(s,) for s in self.graded]
        if "v.verdict = 'silent_wrong'" in sql:
            self.sql.append(sql)
            return [(s,) for s in self.needing]
        return super().run_sql(sql, timeout)


def test_select_draft_work_grades_unseen_and_drafts_silent_wrong():
    store = DraftStore(graded=[SHA["a"], SHA["b"]], needing=[SHA["a"]])
    work, notes = A.select_draft_work(store, OPS, [W1, W2, W3, "junk", {"table": "x"}], NOW)
    assert [w["table"] for w in work] == [W1["table"], W3["table"]]
    assert any("silently wrong" in n for n in notes) and any("no verdict" in n for n in notes)
    work, notes = A.select_draft_work(DraftStore(graded=[SHA["a"]], needing=[]), OPS, [W1], NOW)
    assert work == [] and notes[-1].startswith("draft pass: nothing to draft")
    assert A.select_draft_work(store, OPS, [], NOW) == ([], ["draft pass: no watched statements"])


@pytest.mark.parametrize("live", [True, False])
def test_the_draft_pass_reads_a_pending_approvals_expiry_off_the_ledgers_clock_on_the_live_ledger(live):
    """An approval's expires_at is written with the ledger's clock, so whether it still covers its statement is read
    off that clock; a stand-in for the ledger lives in the time the tick is told."""
    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]])
    store.simulated_time = not live

    A.select_draft_work(store, OPS, [W1], NOW)

    (needing,) = [q for q in store.sql if "v.verdict = 'silent_wrong'" in q]
    assert (f"a.expires_at > {L.LEDGER_NOW})" in needing) is live


# ---------------------------------------------------------------- the kernel cell and its output
def test_heartbeat_kernel_code_bundles_sources_sets_knobs_and_execs_from_a_private_dir():
    sources = {"nightshift_heartbeat.py": "print('hb')", "pkg/nightshift/__init__.py": "", "pkg/nightshift/ledger.py": "X = 1"}
    code = A.heartbeat_kernel_code([W1], sources)
    assert '"NS_DRAFT_ONLY": "1"' in code and '"NS_REUSE_VERDICT_H": "24"' in code and '"NS_FORCE_TICK": "1"' in code
    assert "os.environ['NS_WATCHED'] = _watch" in code and "os.environ['NS_PKG'] = os.path.join(_dir, 'pkg')" in code
    assert json.dumps(json.dumps([W1])) in code and json.dumps(json.dumps(sources, sort_keys=True)) in code
    assert "/Workspace/Shared" not in code                             # nothing is read from the shared folder
    assert "exec(compile(_src['nightshift_heartbeat.py']" in code and "shutil.rmtree(_dir, ignore_errors=True)" in code
    assert "sys.dont_write_bytecode = True" in code and "del sys.modules[_m]" in code
    compile(code, "cell", "exec")   # it is valid Python
    with pytest.raises(ValueError):
        A.heartbeat_kernel_code([W1], {"pkg/nightshift/x.py": ""})


FORWARDED = ("NS_APPROVERS", "NS_SBX", "NS_DRAFT_MODEL", "NS_DRAFT_MODEL_LOW")


def _kernel_env(code: str) -> dict:
    """The environment the cell sets in the kernel before it runs the heartbeat."""
    return json.loads(re.search(r"^os\.environ\.update\((\{.*\})\)$", code, re.M).group(1))


def test_the_kernel_heartbeat_runs_with_the_actuators_ledger_allowlist_sandbox_and_models(monkeypatch):
    """The kernel has its own environment. Without these the heartbeat would drain approvals with no allowlist and
    grade against the default ledger, whatever the actuator was configured with."""
    for name, value in zip(FORWARDED, ("alice,priya", "main.ns_sbx", "model.a", "model.b")):
        monkeypatch.setenv(name, value)

    env = _kernel_env(A.heartbeat_kernel_code([W1], {"nightshift_heartbeat.py": "print('hb')"}, ops="main.ns_ops"))

    assert env["NS_OPS"] == "main.ns_ops"
    assert [env[name] for name in FORWARDED] == ["alice,priya", "main.ns_sbx", "model.a", "model.b"]


def test_a_setting_the_actuator_does_not_have_is_left_to_the_kernel(monkeypatch):
    for name in FORWARDED:
        monkeypatch.delenv(name, raising=False)

    env = _kernel_env(A.heartbeat_kernel_code([W1], {"nightshift_heartbeat.py": "print('hb')"}, ops="main.ns_ops"))

    assert not set(FORWARDED) & env.keys()


def test_the_draft_pass_points_the_kernel_heartbeat_at_the_ledger_the_tick_used():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL])

    run(io, store, draft=True, watched=[W1])

    assert _kernel_env(io.codes[0][0])["NS_OPS"] == OPS


def test_the_kernel_heartbeat_is_given_the_tier_and_an_empty_value_clears_one_an_earlier_pass_left():
    """The kernel keeps its environment from one cell to the next, so the value is always set: empty means the
    heartbeat reads the budget itself."""
    sources = {"nightshift_heartbeat.py": "print('hb')"}

    assert _kernel_env(A.heartbeat_kernel_code([W1], sources, tier="critical"))["NS_TIER"] == "critical"
    assert _kernel_env(A.heartbeat_kernel_code([W1], sources))["NS_TIER"] == ""


def test_bundle_sources_has_heartbeat_and_every_package_module(tmp_path):
    (tmp_path / "jobs").mkdir(); (tmp_path / "nightshift").mkdir()
    (tmp_path / "jobs" / "nightshift_heartbeat.py").write_text("print(1)", encoding="utf-8")
    (tmp_path / "nightshift" / "a.py").write_text("x = 1", encoding="utf-8")
    assert A.bundle_sources(tmp_path) == {"nightshift_heartbeat.py": "print(1)", "pkg/nightshift/a.py": "x = 1"}
    real = A.bundle_sources()
    assert "nightshift_heartbeat.py" in real and "pkg/nightshift/actuator.py" in real and len(real) >= 15
    assert 'os.environ.get("NS_PKG"' in real["nightshift_heartbeat.py"]


def test_parse_heartbeat_output_finds_summary_and_events():
    res = {"outputs": [{"output_type": "stream", "text": '{"event": "replaying", "table": "t"}\nnoise\n'},
                       {"output_type": "stream", "text": '{"event": "draft_graded", "verdict": "replay_safe"}\n{"tick_id": "abc", "result": "tick recorded"}\n'}]}
    summary, events = A.parse_heartbeat_output(res)
    assert summary == {"tick_id": "abc", "result": "tick recorded"} and [e["event"] for e in events] == ["replaying", "draft_graded"]
    assert A.parse_heartbeat_output({"outputs": []}) == (None, [])
    assert A.parse_heartbeat_output("garbage") == (None, [])


# ---------------------------------------------------------------- the pass through tick()
class KernelIO(FakeIO):
    """FakeIO with the two things the pass uses: client.nb_save_file and run_code."""

    def __init__(self, output: dict, **kw):
        super().__init__(**kw)
        self.output = output
        self.saved: list[tuple[str, str]] = []
        self.codes: list[tuple[str, int]] = []
        io = self

        class _C:
            def nb_save_file(self, path, content):
                io.saved.append((path, content))
                return {"path": path}
        self.client = _C()

    def run_code(self, code, timeout=300):
        self.codes.append((code, timeout))
        return self.output


SUMMARY = {"tick_id": "deadbeef", "job": "nightshift_actuator", "sandbox": "default.nightshift_sbx_dead_1", "sandbox_dropped": True,
           "result": "tick recorded", "elapsed_s": 700.0,
           "replay_verdicts": [{"table": W1["table"], "verdict": "silent_wrong",
                                "drafting": {"attempts": [{"attempt": 0, "verdict": "replay_safe", "approval_id": "ap12"}], "approval_opened": True}}]}


def test_tick_draft_pass_runs_heartbeat_on_selected_entries_and_reports():
    out = {"outputs": [{"output_type": "stream", "text": '{"event": "verdict_reused"}\n' + json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[SHA["a"], SHA["b"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL])
    rep = run(io, store, draft=True, watched=[W1, W2])
    assert io.saved == []                                               # nothing is written to the shared workspace
    assert len(io.codes) == 1 and io.codes[0][1] == A.DRAFT_PASS_TIMEOUT_S and "NS_DRAFT_ONLY" in io.codes[0][0]
    assert f'"NS_TASK_BUDGET_S": "{A.DRAFT_PASS_TIMEOUT_S - 300}"' in io.codes[0][0]
    assert json.dumps(json.dumps([W1])) in io.codes[0][0] and W2["table"] not in io.codes[0][0]   # only the selected entry
    assert rep.draft["sources"] >= 15 and rep.draft["kernel_status"] is None and "error" not in rep.draft
    assert rep.draft["entries"] == 1 and rep.draft["summary"]["tick_id"] == "deadbeef" and rep.draft["events"] == ["verdict_reused"]
    assert any("approval opened ap12" in n for n in rep.notes)
    # the tick row is written before the pass starts (the pass can run for most of an hour)
    assert store.idx(f"INSERT INTO {OPS}.ticks") < store.idx(") g")


def test_tick_draft_pass_does_nothing_when_nothing_to_draft_or_when_off():
    io = KernelIO({"outputs": []})
    store = DraftStore(graded=[SHA["a"]], needing=[], budget_rows=[ROW_NORMAL])
    rep = run(io, store, draft=True, watched=[W1])
    assert io.codes == [] and rep.draft == {"entries": 0, "tables": []}
    rep = run(KernelIO({"outputs": []}), DraftStore(graded=[], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), draft=False, watched=[W1])
    assert rep.draft is None


def test_tick_draft_pass_failure_is_a_note_not_a_crash():
    class Boom(KernelIO):
        def run_code(self, code, timeout=300):
            raise RuntimeError("kernel gone")
    io = Boom({"outputs": []})
    store = DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL])
    rep = run(io, store, draft=True, watched=[W1])
    assert rep.draft["error"].startswith("RuntimeError") and any("draft pass failed" in n for n in rep.notes)
    assert store.count(f"INSERT INTO {OPS}.ticks") == 1


def test_tick_draft_pass_without_summary_is_noted():
    io = KernelIO({"outputs": [{"output_type": "stream", "text": "nothing useful\n"}]})
    store = DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL])
    rep = run(io, store, draft=True, watched=[W1])
    assert rep.draft["summary"] is None and rep.draft["error"].startswith("the heartbeat run printed no summary") and any("no summary line" in n for n in rep.notes)


def test_tick_draft_pass_reports_client_deadline_and_kernel_errors():
    io = KernelIO({"status": "pending", "outputs": [{"output_type": "stream", "text": '{"event": "replaying"}\n'}], "error": None})
    rep = run(io, DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL]), draft=True, watched=[W1])
    assert rep.draft["kernel_status"] == "pending" and "client deadline" in rep.draft["error"] and rep.draft["events"] == ["replaying"]
    assert io.keep_session is True                                   # run_tick's close() must not kill the running heartbeat
    io = KernelIO({"status": "error", "outputs": [], "error": {"ename": "ImportError", "evalue": "no module named nightshift.ledger"}})
    rep = run(io, DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL]), draft=True, watched=[W1])
    assert rep.draft["error"] == "ImportError: no module named nightshift.ledger" and any("raised ImportError" in n for n in rep.notes)


def test_tick_draft_pass_runs_even_when_the_window_already_ticked():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL], replayed=True)
    rep = run(io, store, draft=True, watched=[W1])
    assert rep.tier == "unchanged" and rep.draft["entries"] == 1 and len(io.codes) == 1
    assert not any(s.startswith(f"INSERT INTO {OPS}.ticks") for s in store.sql)   # no second tick row for the window


def test_the_draft_pass_runs_the_heartbeat_at_the_tier_of_the_tick_that_launched_it():
    """The budget reads normal, but the actuator is paused and nothing has approved a resume. The pass it launches
    runs at that tier, so it grades and does not draft: the heartbeat's own budget reading does not open the lock."""
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL])

    rep = run(io, store, MemoryKV({"prev_tier": "paused"}), draft=True, watched=[W1])

    assert rep.tier == "paused" and _kernel_env(io.codes[0][0])["NS_TIER"] == "paused"


def _paused_run_with_a_draft_pass(kv, **kw):
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL])
    return io, run(io, store, kv, draft=True, watched=[W1], **kw)


def test_a_run_that_stopped_its_cluster_does_not_then_draft_on_it():
    """At the paused tier an idle cluster is stopped: the budget is spent, and saving compute is what the actuator is
    for. The same run used to start its drafting pass on that cluster right after. Now the stop stands and the pass
    is left for a run that does not stop the cluster."""
    io, rep = _paused_run_with_a_draft_pass(MemoryKV({"prev_tier": "paused"}), dry_run=False)
    assert rep.tier == "paused" and [c for c in io.calls if c[0] == "stop_cluster"] == [("stop_cluster", io.env.cluster_id, {"dry_run": False})]
    assert io.codes == [] and io.saved == []                         # no kernel run, nothing staged for one
    assert rep.draft == {"entries": 0, "tables": [], "skipped": f"this run stops cluster {io.env.cluster_id}, which the pass runs on, as its last step"}
    assert any(n.startswith("draft pass skipped: this run stops cluster") for n in rep.notes)


def test_a_dry_run_stops_nothing_so_its_drafting_pass_runs():
    io, rep = _paused_run_with_a_draft_pass(MemoryKV({"prev_tier": "paused"}), dry_run=True)
    assert [c[-1] for c in io.calls if c[0] == "stop_cluster"] == [{"dry_run": True}]
    assert len(io.codes) == 1 and "skipped" not in rep.draft


def test_a_run_that_did_not_stop_its_cluster_drafts_on_it():
    """Only a stop this run carried out counts: a run at a tier that keeps the cluster, or one whose stop the gate
    denied because a job is running, drafts as before."""
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    busy = KernelIO(out, runs=[{"key": "r1", "state": "RUNNING"}])
    rep = run(busy, DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), MemoryKV({"prev_tier": "paused"}),
              dry_run=False, draft=True, watched=[W1])
    assert rep.tier == "paused" and not [c for c in busy.calls if c[0] == "stop_cluster"]
    assert len(busy.codes) == 1 and "skipped" not in rep.draft


def test_a_draft_pass_from_the_second_run_of_a_half_hour_runs_at_the_tier_the_first_run_decided():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    kv = MemoryKV()
    run(FakeIO(), FakeStore(budget_rows=[ROW_NORMAL]), kv)           # the preview counts this half hour's check
    io = KernelIO(out)
    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL])

    rep = run(io, store, kv, dry_run=False, draft=True, watched=[W1])

    assert any("already counted" in n for n in rep.notes)
    assert rep.tier == "normal" and _kernel_env(io.codes[0][0])["NS_TIER"] == "normal"


def test_a_draft_pass_in_a_window_that_already_ticked_runs_at_the_tier_that_tick_ended_with():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL], replayed=True)

    rep = run(io, store, MemoryKV({"prev_tier": "critical"}), draft=True, watched=[W1])

    assert rep.tier == "unchanged" and _kernel_env(io.codes[0][0])["NS_TIER"] == "critical"


def test_a_resume_given_with_a_draft_pass_in_a_window_that_already_ticked_is_stored_and_reported():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL], replayed=True)
    kv = MemoryKV({"prev_tier": "paused"})

    rep = run(io, store, kv, draft=True, watched=[W1], resume=True)

    assert rep.tier == "unchanged" and kv.data["resume_approved"] is True
    assert any(n.startswith("resume: approved") for n in rep.notes)
    assert _kernel_env(io.codes[0][0])["NS_TIER"] == "paused"        # no tick ran, so the tier has not left paused


class LastTickStore(DraftStore):
    """DraftStore whose newest tick row carries a given tier."""

    def __init__(self, last_tier, **kw):
        super().__init__(**kw)
        self.last_tier = last_tier

    def run_sql(self, sql, timeout=300):
        if sql.startswith("SELECT compute_tier FROM") and "ORDER BY started_at DESC LIMIT 1" in sql and not self.fail_on:
            self.sql.append(sql)
            return [(self.last_tier,)]
        return super().run_sql(sql, timeout)


def test_a_draft_pass_with_no_actuator_state_takes_the_tier_from_the_newest_tick_row():
    """The state file is gone and the window already ticked. The pass falls back to the newest tick row, as a full
    tick does, so a paused actuator does not start drafting because its state was lost."""
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = LastTickStore("paused", graded=[], needing=[], budget_rows=[ROW_NORMAL], replayed=True)

    run(io, store, MemoryKV(), draft=True, watched=[W1])

    assert _kernel_env(io.codes[0][0])["NS_TIER"] == "paused"


@pytest.mark.parametrize("fail_on", [None, "SELECT compute_tier"])
def test_a_draft_pass_with_no_state_and_no_readable_tick_row_leaves_the_tier_to_the_heartbeat(fail_on):
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL], replayed=True, fail_on=fail_on)

    rep = run(io, store, MemoryKV(), draft=True, watched=[W1])

    assert rep.tier == "unchanged" and _kernel_env(io.codes[0][0])["NS_TIER"] == ""


def test_tick_draft_pass_runs_after_the_tick_row():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    io = KernelIO(out)
    store = DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL])
    run(io, store, draft=True, watched=[W1])
    tick_at = store.idx(f"INSERT INTO {OPS}.ticks")
    select_at = store.idx(") g")
    assert select_at > tick_at


def test_the_state_is_not_held_while_the_drafting_pass_runs():
    """A run holds the actuator's state so that two runs do not overlap. The drafting pass can run for most of an hour
    and touches no state: the hold ends before it starts, or the next half hour's run would be refused."""
    import contextlib

    class WatchedKV(MemoryKV):
        held = False

        @contextlib.contextmanager
        def hold(self):
            self.held = True
            try:
                yield
            finally:
                self.held = False

    kv, seen = WatchedKV({"prev_tier": "normal"}), []

    class WatchingIO(KernelIO):
        def run_code(self, code, timeout=300):
            seen.append(kv.held)
            return super().run_code(code, timeout)

        def get_cluster(self, key):
            seen.append(("planning", kv.held))
            return super().get_cluster(key)

    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    run(WatchingIO(out), DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), kv, draft=True, watched=[W1])

    assert ("planning", True) in seen and seen[-1] is False


def test_the_state_is_not_held_while_a_drafting_pass_runs_in_a_half_hour_already_recorded():
    import contextlib

    class WatchedKV(MemoryKV):
        held = False

        @contextlib.contextmanager
        def hold(self):
            self.held = True
            try:
                yield
            finally:
                self.held = False

    kv, seen = WatchedKV({"prev_tier": "normal"}), []

    class WatchingIO(KernelIO):
        def run_code(self, code, timeout=300):
            seen.append(kv.held)
            return super().run_code(code, timeout)

    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL], replayed=True)
    rep = run(WatchingIO(out), store, kv, draft=True, watched=[W1])

    assert rep.tier == "unchanged" and seen == [False]


# ----------------------------------------------------------------------------- a stop while a drafting pass runs
def test_another_run_does_not_stop_the_cluster_while_a_drafting_pass_is_running_on_it():
    """A preview launches its drafting pass, which runs on the cluster for up to an hour, and lets go of the state so
    that other runs are not refused meanwhile. A run with --apply that starts during the pass finds the cluster
    without job runs: it must not take it for idle and stop it under the pass. Once the pass has ended, it may."""
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    kv, during = MemoryKV({"prev_tier": "paused"}), []

    class PassIO(KernelIO):
        def run_code(self, code, timeout=300):
            applying = FakeIO()
            rep = run(applying, DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL]), kv,
                      now=T0 + timedelta(minutes=5), dry_run=False)
            during.append(([c[0] for c in applying.calls if c[0] == "stop_cluster"], rep.notes))
            return super().run_code(code, timeout)

    preview = PassIO(out)
    run(preview, DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), kv, draft=True, watched=[W1])

    (stops, notes), = during
    assert stops == [] and any("a drafting pass is running on cluster" in n for n in notes)
    # the pass has ended: the next applying run stops the idle cluster
    later = FakeIO()
    run(later, DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL]), kv, now=T0 + timedelta(minutes=35), dry_run=False)
    assert [c[0] for c in later.calls if c[0] == "stop_cluster"] == ["stop_cluster"]
    assert not kv.data.get("drafting_passes")


def test_a_drafting_pass_whose_run_died_stops_counting_once_its_time_is_up(monkeypatch):
    """The run that launched the pass is killed, so nobody takes its mark out of the state. The mark says until when
    the pass can run; after that the cluster is idle again."""
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    kv = MemoryKV({"prev_tier": "paused"})

    class KilledIO(KernelIO):
        def run_code(self, code, timeout=300):
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run(KilledIO(out), DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), kv, draft=True, watched=[W1])
    assert len(kv.data["drafting_passes"]) == 1

    soon, much_later = FakeIO(), FakeIO()
    run(soon, DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL]), kv, now=T0 + timedelta(minutes=30), dry_run=False)
    two_hours_on = datetime.now(timezone.utc) + timedelta(hours=2)
    monkeypatch.setattr(A, "_wall_clock", lambda: two_hours_on)
    run(much_later, DraftStore(graded=[], needing=[], budget_rows=[ROW_NORMAL]), kv, now=T0 + timedelta(hours=2), dry_run=False)

    assert [c[0] for c in soon.calls if c[0] == "stop_cluster"] == []
    assert [c[0] for c in much_later.calls if c[0] == "stop_cluster"] == ["stop_cluster"]


def test_a_pass_the_client_gave_up_waiting_for_still_counts_until_its_time_is_up():
    """The client deadline passes and the kernel session is left open so the heartbeat can finish: the pass is still
    running on the cluster, so its mark stays."""
    kv = MemoryKV({"prev_tier": "paused"})
    io = KernelIO({"status": "pending", "outputs": []})

    run(io, DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), kv, draft=True, watched=[W1])

    assert len(kv.data["drafting_passes"]) == 1


# ----------------------------------------------------------------------------- the mark a drafting pass leaves
def _mark(cluster, minutes=60, pass_id="other-pass"):
    """A mark as a pass in another run left it: live for ``minutes`` more by the wall clock."""
    return {"id": pass_id, "cluster": cluster, "until": (datetime.now(timezone.utc) + timedelta(minutes=minutes)).isoformat()}


def _apply(io, kv, minute, row=ROW_NORMAL):
    return run(io, DraftStore(graded=[], needing=[], budget_rows=[row]), kv, now=T0 + timedelta(minutes=minute), dry_run=False)


def test_a_resize_put_off_while_a_pass_runs_is_carried_out_when_the_pass_has_ended():
    """A resize the gate refuses because a pass is running is not an attempt that failed: however many applying ticks
    go by under the pass, the loop guard does not then refuse the resize for good."""
    from helpers import ROW_LOW

    io = FakeIO()
    io.clusters[io.env.cluster_id].update(minWorkers=1, maxWorkers=5, autoStopInMinutes=15)   # wants 1..3 at low_compute
    kv = MemoryKV({"prev_tier": "low_compute", "drafting_passes": [_mark(io.env.cluster_id)]})

    for minute in (0, 30, 60):
        report = _apply(io, kv, minute, ROW_LOW)
        assert any("safety.active_runs" in n for n in report.notes) and io.mutations("update_cluster_workers") == []
    kv.data["drafting_passes"] = []

    _apply(io, kv, 90, ROW_LOW)
    assert [c[1:4] for c in io.mutations("update_cluster_workers")] == [(io.env.cluster_id, 1, 3)]


def test_a_pass_launched_in_a_half_hour_already_recorded_leaves_its_mark_too():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    kv, during = MemoryKV({"prev_tier": "paused"}), []

    class PassIO(KernelIO):
        def run_code(self, code, timeout=300):
            applying = FakeIO()
            _apply(applying, kv, 5)
            during.append([c[0] for c in applying.calls if c[0] == "stop_cluster"])
            return super().run_code(code, timeout)

    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL], replayed=True)
    rep = run(PassIO(out), store, kv, draft=True, watched=[W1])

    assert rep.tier == "unchanged" and during == [[]] and not kv.data.get("drafting_passes")


def test_a_pass_on_one_cluster_does_not_keep_another_cluster_running():
    io = FakeIO()
    own = io.env.cluster_id
    io.clusters["c-other"] = {"key": "c-other", "displayName": "Other", "state": "ACTIVE", "minWorkers": 1, "maxWorkers": 1,
                              "autoStopInMinutes": 5, "workerShape": "amd.generic"}
    kv = MemoryKV({"prev_tier": "paused", "managed_clusters": [own, "c-other"], "drafting_passes": [_mark(own)]})

    _apply(io, kv, 0)

    assert [c[1] for c in io.calls if c[0] == "stop_cluster"] == ["c-other"]


def test_each_pass_has_its_own_mark():
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}
    other = _mark("cluster-elsewhere")
    kv, during = MemoryKV({"prev_tier": "normal", "drafting_passes": [other]}), []

    class PassIO(KernelIO):
        def run_code(self, code, timeout=300):
            during.append(list(kv.data["drafting_passes"]))
            return super().run_code(code, timeout)

    run(PassIO(out), DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), kv, draft=True, watched=[W1])

    assert len(during[0]) == 2 and other in during[0]          # this pass's mark beside the other one
    assert kv.data["drafting_passes"] == [other]               # and only its own is taken out


def test_a_mark_whose_time_is_up_is_dropped_from_the_state():
    io = FakeIO()
    kv = MemoryKV({"prev_tier": "normal", "drafting_passes": [_mark(io.env.cluster_id, minutes=-1)]})

    _apply(io, kv, 0)

    assert kv.data["drafting_passes"] == []


def test_the_mark_is_written_and_taken_out_while_the_state_is_held():
    import contextlib

    class WatchedKV(MemoryKV):
        held, log = False, None

        @contextlib.contextmanager
        def hold(self):
            self.held = True
            try:
                yield
            finally:
                self.held = False

        def save(self, kv):
            before, after = len(self.data.get("drafting_passes") or []), len(kv.get("drafting_passes") or [])
            if before != after:
                self.log.append((after - before, self.held))
            super().save(kv)

    kv = WatchedKV({"prev_tier": "normal"})
    kv.log = []
    out = {"outputs": [{"output_type": "stream", "text": json.dumps(SUMMARY) + "\n"}]}

    run(KernelIO(out), DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL]), kv, draft=True, watched=[W1])

    assert kv.log == [(1, True), (-1, True)]


def test_a_pass_that_never_reached_the_kernel_leaves_no_mark():
    """The pass fails before anything runs on the cluster (here the read of what to grade). Nothing is running, so
    nothing keeps the cluster from being stopped for the next hour."""
    class NoWorkList(DraftStore):
        def run_sql(self, sql, timeout=300):
            if ") g" in sql and "WHERE verdict IN" in sql:
                raise RuntimeError("kernel error: the read of graded statements failed")
            return super().run_sql(sql, timeout)

    io = KernelIO({"outputs": []})
    kv = MemoryKV({"prev_tier": "normal"})
    store = NoWorkList(graded=[], needing=[], budget_rows=[ROW_NORMAL])

    rep = run(io, store, kv, draft=True, watched=[W1])

    assert io.codes == [] and "error" in rep.draft and not kv.data.get("drafting_passes")


def test_a_mark_is_kept_by_the_wall_clock_whatever_time_a_run_is_told_it_is(monkeypatch):
    """--now is for replaying a half hour. A run told it is three hours later must not take a running pass's mark for
    expired; when the wall clock says the pass's time is up, it is."""
    io = FakeIO()
    kv = MemoryKV({"prev_tier": "paused", "drafting_passes": [_mark(io.env.cluster_id, minutes=30)]})

    _apply(io, kv, 180)
    assert [c[0] for c in io.calls if c[0] == "stop_cluster"] == [] and len(kv.data["drafting_passes"]) == 1

    later = datetime.now(timezone.utc) + timedelta(minutes=31)
    monkeypatch.setattr(A, "_wall_clock", lambda: later)
    _apply(io, kv, 210)
    assert [c[0] for c in io.calls if c[0] == "stop_cluster"] == ["stop_cluster"]


def test_a_state_that_cannot_be_written_for_the_pass_does_not_make_the_half_hour_tick_again():
    """The half hour is already recorded and only the drafting pass is asked for. Its mark cannot be saved: the run
    fails there. It must not go on to plan and act a second time in a half hour that already ticked."""
    class FullDisk(MemoryKV):
        def save(self, kv):
            raise OSError("No space left on device")

    io = KernelIO({"outputs": []}, dry_run=False)
    store = DraftStore(graded=[SHA["a"]], needing=[SHA["a"]], budget_rows=[ROW_NORMAL], replayed=True)

    with pytest.raises(OSError, match="No space left"):
        run(io, store, FullDisk({"prev_tier": "paused"}), dry_run=False, draft=True, watched=[W1])
    assert io.mutations() == [] and io.codes == []
    assert not any(q.startswith("INSERT") for q in store.sql)          # no decision, action or tick row either
