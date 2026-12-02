"""The scheduled job itself (jobs/nightshift_heartbeat.py), run end to end without a platform.

The file is executed the way the task runtime executes it, with a stand-in ``spark``. Ledger statements go to a real
duckdb copy of the ops schema, so leases, drafts, decisions, verdict read-backs and approvals behave as they do in
Delta; statements against the watched table and the sandbox are answered by the stand-in (row counts, coverage counts
and per-check diffs), and ``ai_generate`` returns a scripted reply. Only the platform parser is stubbed
(``nightshift.watch.parse_tree``); every other validation of the watch list and of the model's reply is the real one.

What this pins: every model call of a run is made before its first replay; a replay-safe draft opens exactly one
approval behind a quarantine decision; a verdict whose check exercised no row is insufficient_coverage and opens
nothing; a table over NS_REPLAY_MAX_ROWS is reported, not replayed; draft counts are read again under the lease.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from nightshift import draft as D
from nightshift import ledger as L
from nightshift import replay as R

from helpers import FrameSink, _to_duckdb, stub_spark_ui

ROOT = Path(__file__).resolve().parents[1]
OPS = "nightshift_ops"
SILVER, BRONZE = "default.nightshift_demo.orders_silver", "default.nightshift_demo.orders_bronze"
RETURNS, RETURNS_SRC = "default.nightshift_demo.returns_silver", "default.nightshift_demo.returns_bronze"
COLS = [("order_id", "int"), ("status", "string"), ("amount", "double"), ("updated_at", "timestamp")]
INSERT_ONLY = ("MERGE INTO {t} t USING {s} s ON t.order_id = s.order_id WHEN NOT MATCHED THEN INSERT "
               "(order_id, status, amount, updated_at) VALUES (s.order_id, s.status, s.amount, s.updated_at)")
GUARDED = ("MERGE INTO {t} t USING {s} s ON t.order_id = s.order_id WHEN MATCHED AND s.updated_at > t.updated_at THEN "
           "UPDATE SET t.status = s.status, t.amount = s.amount, t.updated_at = s.updated_at WHEN NOT MATCHED THEN INSERT "
           "(order_id, status, amount, updated_at) VALUES (s.order_id, s.status, s.amount, s.updated_at)")


class Row(tuple):
    """Enough of a Spark Row: positional, by name, asDict()."""

    def __new__(cls, **kw):
        self = super().__new__(cls, kw.values())
        self._names = list(kw)
        return self

    def asDict(self):
        return dict(zip(self._names, self))

    def __getitem__(self, k):
        return super().__getitem__(self._names.index(k)) if isinstance(k, str) else super().__getitem__(k)


class _NamedRow(tuple):
    """A row whose column names need not be identifiers (a coverage count named `revision:<column>`)."""
    def __new__(cls, data):
        self = super().__new__(cls, data.values())
        self._data = dict(data)
        return self

    def asDict(self):
        return dict(self._data)


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return list(self._rows)


class FakeSpark:
    """Routes each statement: the model, the watched tables, the sandbox plan, or the duckdb ledger."""

    def __init__(self, con, n_rows=1000, coverage=None, table_rows=None, reply=None, clock=None, replay_s=0.0, fail_count_at=0):
        self.con = con
        self.n_rows = n_rows
        self.table_rows = table_rows or {}
        self.coverage = coverage                 # overrides for the coverage statement's counts
        self.reply = reply                       # the statement the model returns ({t}/{s} filled); default: the guarded upsert
        self.clock, self.replay_s = clock, replay_s   # a replay advances the stand-in clock by replay_s seconds
        self.fail_count_at, self.counts = fail_count_at, 0   # the nth row count of a watched table raises
        self.events: list[tuple] = []            # ("model", table) / ("replay", sandbox target) in the order they happen
        self.statements: list[str] = []
        self.last_merge = ""                     # the statement text of the plan in flight decides its diffs

    def sql(self, q: str):
        self.statements.append(q)
        if q.startswith("SELECT ai_generate("):
            table = RETURNS if "returns_silver" in q else SILVER
            self.events.append(("model", table))
            src = RETURNS_SRC if table == RETURNS else BRONZE
            return _Result([("Here is the fix:\n```sql\n" + (self.reply or GUARDED).format(t=table, s=src) + ";\n```\nIt keeps the newest row.",)])
        if q.startswith("SHOW SCHEMAS"):
            return _Result([])
        if q.startswith("DESCRIBE DETAIL"):
            return _Result([Row(format="delta")])
        if q.startswith("DESCRIBE HISTORY"):
            return _Result([Row(version=7), Row(version=6)])
        if q.startswith("DESCRIBE "):
            return _Result(COLS)
        m = re.match(r"SELECT COUNT\(\*\) FROM (default\.nightshift_demo\.\w+)$", q)
        if m:
            self.counts += 1
            if self.counts == self.fail_count_at:
                raise RuntimeError("AnalysisException: table is being rewritten")
            return _Result([(self.table_rows.get(m.group(1), self.n_rows),)])
        if "nightshift_sbx" in q or q.startswith("DROP VIEW IF EXISTS ns_batch_"):
            return self._plan(q)
        cur = self.con.execute(_to_duckdb(q))
        return _Result([tuple(r) for r in cur.fetchall()] if cur.description else [])

    def _plan(self, q: str):
        if q.startswith("CREATE SCHEMA IF NOT EXISTS"):
            self.events.append(("replay", q.split()[-1]))
            self.last_merge = ""
            if self.clock is not None:
                self.clock["t"] += self.replay_s
        elif q.startswith("MERGE INTO"):
            self.last_merge = q
        elif q.startswith("SELECT COUNT(*) AS n_rows"):
            names = re.findall(r" AS `?([\w:]+)`?", q)
            default = lambda n: self.n_rows if n == "n_rows" else 0 if n.startswith("revision:") else 50   # noqa: E731
            return _Result([_NamedRow({n: (self.coverage or {}).get(n, default(n)) for n in names})])
        elif "AS diff_rows" in q:
            # an insert-only statement keeps the stale row under the revision hazard; a guarded upsert is clean
            wrong = "WHEN MATCHED" not in self.last_merge and "_tgt_revision" in q
            return _Result([(220 if wrong else 0,)])
        return _Result([])


@pytest.fixture
def ledger_db():
    con = duckdb.connect()
    con.create_function("unix_timestamp", lambda ts: ts.timestamp(), ["TIMESTAMP"], "DOUBLE")
    for stmt in L.ddl_statements(OPS):
        con.execute(_to_duckdb(stmt))
    yield con
    con.close()


def _watch(tmp_path, entries):
    path = tmp_path / "watched_merges.json"
    path.write_text(json.dumps(entries), encoding="utf-8")
    return path


def _entry(table, source, statement=INSERT_ONLY, **kw):
    return {"name": f"insert-if-absent on {table.split('.')[-1]}", "table": table, "ts": "updated_at", "key": ["order_id"],
            "source": source, "statement": statement.format(t=table, s=source), **kw}


def _seed_verdict(con, statement, verdict="silent_wrong", table=SILVER, minutes_ago=20, elapsed=30.0, error=None):
    """A verdict the scheduled job wrote on an earlier tick, so this run drafts from it without replaying first."""
    wrong = verdict == "silent_wrong"
    con.execute(_to_duckdb(L.insert_replay_verdict(OPS, {
        "tick_id": "earlier-tick", "table_name": table, "statement_sha256": D.sha(statement), "candidate": "production",
        "verdict": verdict, "passes_snapshot": True, "passes_run_twice": True,
        "hazards_json": {**{h: True for h in R.DELIVERY_HAZARDS}, "revision": not wrong},
        "diffs_json": {"baseline": 0, "run_twice": 0, **{h: 0 for h in R.DELIVERY_HAZARDS}, "revision": 220 if wrong else 0},
        "diff_rows": 220 if wrong else 0, "statements_run": 80, "elapsed_s": elapsed, "error": error},
        datetime.now(timezone.utc) - timedelta(minutes=minutes_ago))))


def _run_heartbeat(monkeypatch, capsys, spark, watched: Path, **env):
    def parse_tree(_spark, stmt):  # the one platform call checked_watch makes; shape of a plain two-table MERGE
        return {"class": "org.apache.spark.sql.catalyst.plans.logical.MergeIntoTable",
                "children": [{"class": "x.UnresolvedRelation"}, {"class": "x.UnresolvedRelation"}]}

    monkeypatch.setattr("nightshift.watch.parse_tree", parse_tree)
    for k, v in {"NS_PKG": str(ROOT), "NS_OPS": OPS, "NS_WATCHED": str(watched), "NS_DRAFT_ONLY": "1", **env}.items():
        monkeypatch.setenv(k, v)
    for k in ("NS_FORCE_TICK", "NS_SBX", "NS_REUSE_VERDICT_H", "NS_DRAFT_ATTEMPTS", "NS_TASK_BUDGET_S", "NS_JOB_NAME", "NS_TIER"):
        if k not in env:
            monkeypatch.delenv(k, raising=False)
    src = (ROOT / "jobs" / "nightshift_heartbeat.py").read_text(encoding="utf-8")
    capsys.readouterr()
    exec(compile(src, "nightshift_heartbeat.py", "exec"), {"spark": spark, "__name__": "__heartbeat__"})
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    return lines[-1], [e for e in lines if "event" in e]


def _approvals(con):
    return con.execute(f"SELECT approval_id, status, action_signature, action_json FROM {OPS}.approvals").fetchall()


def test_every_model_call_precedes_the_first_replay_and_each_safe_draft_opens_one_approval(ledger_db, tmp_path, monkeypatch, capsys):
    """Two statements carry a silently-wrong verdict from an earlier tick and a third has never been graded. The run
    asks the model for both drafts, then replays both drafts, then replays the ungraded statement."""
    a, b, c = _entry(SILVER, BRONZE), _entry(RETURNS, RETURNS_SRC), _entry(SILVER, BRONZE, statement=GUARDED, draft=False)
    _seed_verdict(ledger_db, a["statement"])
    _seed_verdict(ledger_db, b["statement"], table=RETURNS)
    spark = FakeSpark(ledger_db)
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a, b, c]))

    kinds = [k for k, _ in spark.events]
    assert kinds == ["model", "model", "replay", "replay", "replay"]            # no model call after a replay
    assert [t for k, t in spark.events if k == "model"] == [SILVER, RETURNS]
    names = [e["event"] for e in events]
    assert names.index("draft_validated") < names.index("draft_graded")
    assert names.count("draft_received") == 2 and names.count("draft_graded") == 2 and names.count("approval_opened") == 2
    assert max(i for i, n in enumerate(names) if n == "draft_received") < min(i for i, n in enumerate(names) if n == "draft_graded")

    by_table = {(v["table"], v["verdict"]): v for v in summary["replay_verdicts"]}
    assert set(by_table) == {(SILVER, "silent_wrong"), (RETURNS, "silent_wrong"), (SILVER, "replay_safe")}
    for key in ((SILVER, "silent_wrong"), (RETURNS, "silent_wrong")):
        drafting = by_table[key]["drafting"]
        assert drafting["approval_opened"] and [x["verdict"] for x in drafting["attempts"]] == ["replay_safe"]
        assert drafting["attempts"][0]["gate"] == {"decision": "quarantine", "rule": "tier.repair_quarantine",
                                                   "reason": drafting["attempts"][0]["gate"]["reason"]}
    assert by_table[(SILVER, "replay_safe")]["coverage"]["revision"] == 50

    # the ledger: two pending approvals, each behind a quarantine decision for the same action, both leases released
    approvals = _approvals(ledger_db)
    assert len(approvals) == 2 and {r[1] for r in approvals} == {"pending"}
    # each is requested at the ledger's own clock and has its 24 hours from it: that clock is what judges the expiry
    opened = [q for q in spark.statements if q.startswith(f"INSERT INTO {OPS}.approvals")]
    assert len(opened) == 2 and all(f"{L.LEDGER_NOW} + INTERVAL 86400 SECONDS" in q for q in opened)
    # and the decision behind each is dated by that clock too: its age is read off it when the approval is executed
    # so is whether a pending approval still covers its statement, when the job asks if it may draft again
    covered = [q for q in spark.statements if "AS failed_recent" in q]
    assert covered and all(f"a.expires_at > {L.LEDGER_NOW})" in q for q in covered)
    decided = [q for q in spark.statements if q.startswith(f"INSERT INTO {OPS}.policy_decisions")]
    assert decided and all(L.LEDGER_NOW in q and "TIMESTAMP '" not in q for q in decided)
    for aid, _, sig, action_json in approvals:
        assert json.loads(action_json)["kind"] == "statement_repair"
        (did, bound_sig, opened_in), = ledger_db.execute(L.approval_binding_sql(OPS, aid)).fetchall()
        assert bound_sig == sig and ledger_db.execute(_to_duckdb(L.quarantine_trace_sql(OPS, did, sig, opened_in))).fetchone()[0] == 1
        assert ledger_db.execute(L.decision_holders_sql(OPS, did)).fetchone()[0] == 1
    leases = ledger_db.execute(f"SELECT status FROM {OPS}.repair_drafts WHERE validation = 'claim'").fetchall()
    assert leases == [("done",), ("done",)]
    assert ledger_db.execute(f"SELECT COUNT(*) FROM {OPS}.replay_verdicts WHERE verdict = 'replay_safe'").fetchone()[0] == 3
    assert summary["sandbox_dropped"] is True and summary["result"] == "tick recorded"
    assert ledger_db.execute(f"SELECT COUNT(*) FROM {OPS}.ticks").fetchone()[0] == 1


def test_a_passing_replay_with_an_unexercised_check_is_insufficient_coverage_and_opens_nothing(ledger_db, tmp_path, monkeypatch, capsys):
    """Three rows: the plan uses three deliveries, and here the coverage statement reports that the revision check
    touched no row. The draft passes every diff, but it is not replay_safe and no approval is opened."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db, n_rows=3, coverage={"revision": 0, "late": 1, "duplicate": 1, "retried": 1, "run_twice": 1, "out_of_order": 3})
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert any("NTILE(3) OVER" in q for q in spark.statements) and not any("NTILE(4) OVER" in q for q in spark.statements)
    attempt = summary["replay_verdicts"][0]["drafting"]["attempts"][0]
    assert attempt["verdict"] == "insufficient_coverage" and summary["replay_verdicts"][0]["drafting"]["approval_opened"] is False
    assert _approvals(ledger_db) == []
    row = ledger_db.execute(f"SELECT verdict, error FROM {OPS}.replay_verdicts WHERE candidate LIKE 'draft:%'").fetchone()
    assert row[0] == "insufficient_coverage" and "no row exercised revision" in row[1] and "3 row(s)" in row[1]


def test_a_table_over_the_row_cap_is_reported_and_not_replayed(ledger_db, tmp_path, monkeypatch, capsys):
    a = _entry(SILVER, BRONZE)
    spark = FakeSpark(ledger_db, n_rows=5_000_001)
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]), NS_REPLAY_MAX_ROWS="5000000")
    assert spark.events == []                                                      # nothing staged, nothing asked
    assert summary["replay_verdicts"] == [{"table": SILVER, "verdict": "skipped",
                                           "error": "5000001 rows is over NS_REPLAY_MAX_ROWS (5000000); not replayed"}]
    assert [e["event"] for e in events] == ["replay_skipped"]
    assert ledger_db.execute(f"SELECT COUNT(*) FROM {OPS}.replay_verdicts").fetchone()[0] == 0


def test_draft_counts_are_read_again_under_the_lease(ledger_db, tmp_path, monkeypatch, capsys):
    """Another runner finishes a replay-safe draft (with a live approval) between this run's first count and its
    claim. The count taken under the lease sees it: no model call is made and the lease is released."""
    a = _entry(SILVER, BRONZE)
    sha = D.sha(a["statement"])
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db)
    real_sql = spark.sql
    seen = {"counts": 0}

    def sql(q):
        if q.startswith("SELECT SUM(CASE WHEN d.validation <> 'claim'"):
            seen["counts"] += 1
            if seen["counts"] == 2:   # the read under the lease: the other runner's draft and approval are there now
                when = datetime.now(timezone.utc)
                spark.con.execute(_to_duckdb(L.insert_approval(OPS, {"approval_id": "other-appr", "tick_id": "other", "action_signature": "sig-other",
                                                                      "action_json": {"kind": "statement_repair", "target": SILVER},
                                                                      "expires_at": when + timedelta(hours=24)}, when)))
                spark.con.execute(_to_duckdb(L.insert_repair_draft(OPS, {
                    "draft_id": "other-draft", "tick_id": "other", "table_name": SILVER, "statement_sha256": sha, "model": "m", "attempt": 0,
                    "prompt_sha256": "p", "draft_sql": "MERGE ...", "draft_sha256": "d" * 64, "validation": "accepted", "verdict": "replay_safe",
                    "diff_rows": 0, "approval_id": "other-appr", "provenance": "nightshift_actuator"}, when)))
        return real_sql(q)

    spark.sql = sql
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert seen["counts"] == 2 and spark.events == []
    drafting = summary["replay_verdicts"][0]["drafting"]
    assert drafting["attempts"] == [] and "already exists" in drafting["skipped"]
    assert ledger_db.execute(f"SELECT status FROM {OPS}.repair_drafts WHERE validation = 'claim'").fetchall() == [("done",)]
    assert [r[0] for r in _approvals(ledger_db)] == ["other-appr"]


def test_interleaved_mode_still_drafts_and_proves_in_one_pass(ledger_db, tmp_path, monkeypatch, capsys):
    """NS_DRAFT_BEFORE_REPLAY=0 keeps the older order (model call, replay, next statement) for instances where a
    model call after Spark work is not a problem."""
    a, b = _entry(SILVER, BRONZE), _entry(RETURNS, RETURNS_SRC)
    _seed_verdict(ledger_db, a["statement"])
    _seed_verdict(ledger_db, b["statement"], table=RETURNS)
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a, b]), NS_DRAFT_BEFORE_REPLAY="0")
    assert [k for k, _ in spark.events] == ["model", "replay", "model", "replay"]
    assert len(_approvals(ledger_db)) == 2


def _open_one_approval(ledger_db, tmp_path, monkeypatch, capsys):
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    watched = _watch(tmp_path, [a])
    _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), watched)
    (aid, status, sig, _), = _approvals(ledger_db)
    assert status == "pending"
    return a, watched, aid, sig


def test_the_loop_closes_in_the_job_an_approved_repair_becomes_a_runbook_on_the_next_run(ledger_db, tmp_path, monkeypatch, capsys):
    """Run 1 drafts, proves and opens the approval. A person approves the row. Run 2 drains it: gate first, claim,
    runbook row with the approver's name, approval executed. Nothing but ledger writes."""
    a, watched, aid, sig = _open_one_approval(ledger_db, tmp_path, monkeypatch, capsys)
    ledger_db.execute(_to_duckdb(L.approve_sql(OPS, aid, "reviewer", now=datetime.now(timezone.utc))))
    summary, events = _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), watched, NS_FORCE_TICK="1", NS_APPROVERS="reviewer")
    drained = summary["approvals_drained"]
    assert [e["approval_id"] for e in drained["executed"]] == [aid] and drained["errors"] == [] and drained["left"] == []
    assert "approval_executed" in [e["event"] for e in events]
    (status, note), = ledger_db.execute(f"SELECT status, note FROM {OPS}.approvals").fetchall()
    assert status == "executed" and "claim:" in note
    (label, by, procedure), = ledger_db.execute(f"SELECT label, approved_by, procedure FROM {OPS}.runbooks").fetchall()
    assert label == "STATEMENT_REPAIR" and by == "reviewer" and procedure.startswith("MERGE INTO default.nightshift_demo.orders_silver")
    assert "WHEN MATCHED AND s.updated_at > t.updated_at" in procedure


@pytest.mark.parametrize("approver,allowlist,left_reason", [("reviewer", "priya,lee", "not on the NS_APPROVERS list"),
                                                             ("nightshift_heartbeat", "", "missing or a service identity")])
def test_the_job_applies_the_approver_checks_before_it_writes_a_runbook(ledger_db, tmp_path, monkeypatch, capsys, approver, allowlist, left_reason):
    a, watched, aid, sig = _open_one_approval(ledger_db, tmp_path, monkeypatch, capsys)
    ledger_db.execute(_to_duckdb(L.approve_sql(OPS, aid, approver, now=datetime.now(timezone.utc))))
    summary, _ = _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), watched, NS_FORCE_TICK="1", NS_APPROVERS=allowlist)
    drained = summary["approvals_drained"]
    assert drained["executed"] == [] and left_reason in drained["left"][0]["reason"]
    assert ledger_db.execute(f"SELECT COUNT(*) FROM {OPS}.runbooks").fetchone()[0] == 0
    assert ledger_db.execute(f"SELECT status FROM {OPS}.approvals").fetchall() == [("approved",)]


def test_a_copy_of_a_pending_repair_approval_writes_no_runbook_in_the_job(ledger_db, tmp_path, monkeypatch, capsys):
    """A second row for the same repair, inserted as already approved (with the real row's decision id): the job
    marks it failed and writes nothing; the row the gate opened is still pending."""
    a, watched, aid, sig = _open_one_approval(ledger_db, tmp_path, monkeypatch, capsys)
    (did, action_json, opened_in), = ledger_db.execute(f"SELECT decision_id, action_json, tick_id FROM {OPS}.approvals").fetchall()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    ledger_db.execute(f"INSERT INTO {OPS}.approvals (approval_id, tick_id, action_signature, action_json, decision_id, status, approved_by, "
                      "approved_at, requested_at, created_at) VALUES ('copy', ?, ?, ?, ?, 'approved', 'mallory', ?, ?, ?)",
                      [opened_in, sig, action_json, did, now, now, now])
    summary, _ = _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), watched, NS_FORCE_TICK="1")
    drained = summary["approvals_drained"]
    assert drained["executed"] == [] and "DECISION_SHARED" in drained["errors"][0]
    assert ledger_db.execute(f"SELECT COUNT(*) FROM {OPS}.runbooks").fetchone()[0] == 0
    assert dict(ledger_db.execute(f"SELECT approval_id, status FROM {OPS}.approvals").fetchall()) == {aid: "pending", "copy": "failed"}


# ----------------------------------------------------------------------------- drafting: what is asked for, and when not
STILL_WRONG = ("MERGE INTO {t} t USING {s} s ON t.order_id = s.order_id WHEN NOT MATCHED AND s.order_id IS NOT NULL THEN INSERT "
               "(order_id, status, amount, updated_at) VALUES (s.order_id, s.status, s.amount, s.updated_at)")


def _drafts(con):
    return con.execute(f"SELECT validation, status, verdict, prompt_sha256 FROM {OPS}.repair_drafts WHERE validation <> 'claim' "
                       "ORDER BY created_at").fetchall()


def _leases(con):
    return [r[0] for r in con.execute(f"SELECT status FROM {OPS}.repair_drafts WHERE validation = 'claim'").fetchall()]


def test_the_row_cap_also_covers_a_draft_no_model_call_for_a_table_too_large_to_replay(ledger_db, tmp_path, monkeypatch, capsys):
    """The base verdict is reused from an earlier tick; the table has since grown past the cap. Nothing is asked."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db, n_rows=5_000_001)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]), NS_REPLAY_MAX_ROWS="5000000")
    assert spark.events == [] and _drafts(ledger_db) == []
    assert "over NS_REPLAY_MAX_ROWS (5000000)" in summary["replay_verdicts"][0]["drafting"]["skipped"]


def test_a_one_row_table_is_not_drafted_for(ledger_db, tmp_path, monkeypatch, capsys):
    """No draft can be proven on a table where a hazard has nothing to act on; asking would spend the daily cap."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db, n_rows=1)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert spark.events == [] and "no draft can be proven" in summary["replay_verdicts"][0]["drafting"]["skipped"]


def test_a_table_with_a_column_a_correction_cannot_change_is_not_drafted_for(ledger_db, tmp_path, monkeypatch, capsys):
    """Every verdict on a table with an array column is insufficient_coverage, a draft's included, so no draft there can
    open an approval. Asking would spend a model call, a replay and the daily cap on it, every day."""
    monkeypatch.setitem(globals(), "COLS", [*COLS, ("tags", "array<string>")])
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert spark.events == [] and _drafts(ledger_db) == []
    skipped = summary["replay_verdicts"][0]["drafting"]["skipped"]
    assert "a correction cannot change tags" in skipped and "no draft can be proven" in skipped


def _prompts(spark):
    return [q for q in spark.statements if q.startswith("SELECT ai_generate(")]


def test_a_wide_table_is_drafted_for_with_the_whole_statement_in_the_prompt(ledger_db, tmp_path, monkeypatch, capsys):
    """200 more columns than the prompt has room for. The model is still given the statement it must repair and the
    final instruction; the column list is what is shortened."""
    wide = [*COLS, *[(f"measurement_value_{i:03d}", "decimal(18,4)") for i in range(200)]]
    monkeypatch.setitem(globals(), "COLS", wide)
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db)
    _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    (prompt,) = _prompts(spark)
    assert f"<sql>\n{a['statement']}\n</sql>" in prompt and "Answer with the corrected MERGE statement only." in prompt
    assert "order_id int" in prompt and "updated_at timestamp" in prompt and "more columns not listed)" in prompt


LONG_LIST = INSERT_ONLY.replace("s.amount", "s.amount" + " + 0" * 1500)       # a 6,000-character INSERT list
MARKED_REPLY = ("MERGE INTO {t} t USING {s} s ON t.order_id = s.order_id WHEN MATCHED AND s.updated_at > t.updated_at THEN "
                "UPDATE SET * WHEN NOT MATCHED THEN INSERT [[INSERT_LIST_1]]")


def _draft_rows(con):
    return con.execute(f"SELECT validation, draft_sql FROM {OPS}.repair_drafts WHERE validation <> 'claim' ORDER BY created_at").fetchall()


def test_a_statement_too_long_for_the_prompt_is_sent_with_markers_and_its_draft_gets_the_lists_back(ledger_db, tmp_path, monkeypatch, capsys):
    """The statement does not fit even with no column listed. Its long INSERT list is shown as a marker; the model keeps
    the marker, and the draft that is validated, replayed and offered for approval has the list back in it."""
    a = _entry(SILVER, BRONZE, statement=LONG_LIST)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db, reply=MARKED_REPLY)
    _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    (prompt,) = _prompts(spark)
    assert "THEN INSERT [[INSERT_LIST_1]]\n</sql>" in prompt and " + 0 + 0" not in prompt
    assert "[[INSERT_LIST_1]] stands for the whole \"(columns) VALUES (values)\" after INSERT" in prompt
    ((validation, draft_sql),) = _draft_rows(ledger_db)
    inserted = a["statement"].split("THEN INSERT ", 1)[1]
    assert validation == "accepted" and "[[" not in draft_sql
    assert draft_sql == MARKED_REPLY.format(t=SILVER, s=BRONZE).replace("[[INSERT_LIST_1]]", inserted)
    assert [e[0] for e in spark.events] == ["model", "replay"] and len(_approvals(ledger_db)) == 1


def test_a_reply_with_a_marker_the_prompt_did_not_give_is_rejected_and_not_replayed(ledger_db, tmp_path, monkeypatch, capsys):
    a = _entry(SILVER, BRONZE, statement=LONG_LIST)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db, reply=MARKED_REPLY.replace("[[INSERT_LIST_1]]", "[[INSERT_LIST_2]]"))
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]), NS_DRAFT_ATTEMPTS="1")
    ((validation, draft_sql),) = _draft_rows(ledger_db)
    assert validation.startswith("rejected: ") and "[[INSERT_LIST_2]]" in validation and "[[INSERT_LIST_2]]" in draft_sql
    assert [e[0] for e in spark.events] == ["model"] and _approvals(ledger_db) == []
    assert summary["replay_verdicts"][0]["drafting"]["attempts"][0]["validation"] == validation


def test_a_statement_whose_prompt_only_just_fits_is_sent_whole_as_before(ledger_db, tmp_path, monkeypatch, capsys):
    """Four columns, and a statement that fills the prompt to the last character with the first attempt's wording. It
    was sent whole before; it is not refused because a longer wording would not fit, and it gets no marker."""
    diffs = {"baseline": 0, "run_twice": 0, **{h: 0 for h in R.DELIVERY_HAZARDS}, "revision": 220}

    def prompt_for(statement):
        return D.build_prompt(statement, SILVER, BRONZE, ["order_id"], "updated_at", COLS, ["revision"], diffs, 0)

    base = INSERT_ONLY.format(t=SILVER, s=BRONZE)
    padded = base.replace("s.amount", "s.amount" + " " * (D.PROMPT_MAX_CHARS - len(prompt_for(base))))
    assert len(prompt_for(padded)) == D.PROMPT_MAX_CHARS
    a = _entry(SILVER, BRONZE, statement=padded.replace(SILVER, "{t}").replace(BRONZE, "{s}"))
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]), NS_DRAFT_ATTEMPTS="1")
    attempt = summary["replay_verdicts"][0]["drafting"]["attempts"][0]
    assert _prompts(spark) == [D.ai_generate_sql(attempt["model"], prompt_for(padded))] and "markers" not in attempt


def test_a_statement_too_long_even_with_markers_is_not_sent_to_the_model(ledger_db, tmp_path, monkeypatch, capsys):
    """Here the length is in the ON condition, which no marker stands for. A cut statement is not a question the model
    can answer: nothing is asked, no lease is taken, and the summary says why."""
    long_on = INSERT_ONLY.replace("ON t.order_id = s.order_id", "ON t.order_id = s.order_id" + " AND s.order_id = s.order_id" * 250)
    a = _entry(SILVER, BRONZE, statement=long_on)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert spark.events == [] and _drafts(ledger_db) == [] and _leases(ledger_db) == []
    skipped = summary["replay_verdicts"][0]["drafting"]["skipped"]
    assert "the drafting prompt cannot hold this statement" in skipped and "the limit is 6000" in skipped


def test_no_draft_is_asked_for_when_its_replay_would_not_fit_after_the_queued_ones(ledger_db, tmp_path, monkeypatch, capsys):
    """Three silently-wrong statements whose replays take 400 s each, a task of 1100 s. Two drafts fit; the third is
    not asked for (a reply that cannot be replayed is a model call spent for nothing), and both that were asked are replayed."""
    third, third_src = "default.nightshift_demo.refunds_silver", "default.nightshift_demo.refunds_bronze"
    entries = [_entry(SILVER, BRONZE), _entry(RETURNS, RETURNS_SRC), _entry(third, third_src)]
    for e in entries:
        _seed_verdict(ledger_db, e["statement"], table=e["table"], elapsed=400.0)
    clock = {"t": 1_000_000.0}
    monkeypatch.setattr("time.time", lambda: clock["t"])
    spark = FakeSpark(ledger_db, clock=clock, replay_s=400.0)
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, entries), NS_TASK_BUDGET_S="1100")
    assert [k for k, _ in spark.events] == ["model", "model", "replay", "replay"]
    skipped = summary["replay_verdicts"][2]["drafting"]["skipped"]
    assert "800s already promised to queued replays" in skipped
    assert [d[1] for d in _drafts(ledger_db)] == ["proposed", "proposed"]        # both asked drafts were replayed and proposed
    assert "draft_replay_skipped" not in [e["event"] for e in events] and _leases(ledger_db) == ["done", "done", "done"]


def test_the_prompt_changes_from_tick_to_tick_until_the_daily_cap(ledger_db, tmp_path, monkeypatch, capsys):
    """One model call per tick in the default mode. Each uses the next wording (it follows the drafts already made
    today), and the fourth tick asks nothing: three replies in 24 hours is the cap."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    watched = _watch(tmp_path, [a])
    calls = []
    for _ in range(4):
        spark = FakeSpark(ledger_db, reply=STILL_WRONG)
        summary, _ = _run_heartbeat(monkeypatch, capsys, spark, watched, NS_FORCE_TICK="1")
        calls.append([k for k, _ in spark.events])
    assert calls == [["model", "replay"]] * 3 + [[]]
    rows = _drafts(ledger_db)
    assert [(r[0], r[2]) for r in rows] == [("accepted", "silent_wrong")] * 3 and len({r[3] for r in rows}) == 3
    assert "cap 3" in summary["replay_verdicts"][0]["drafting"]["skipped"]


def test_an_accepted_reply_is_recorded_even_when_its_replay_cannot_start(ledger_db, tmp_path, monkeypatch, capsys):
    """The row count before the draft's replay fails. The reply is still a row (accepted, never replayed), so the
    daily cap counts it; the lease is released; nothing is proposed."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db, fail_count_at=2)      # 1st count: before asking; 2nd: before the replay
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert [k for k, _ in spark.events] == ["model"]
    assert [r[:3] for r in _drafts(ledger_db)] == [("accepted", "validated", None)]
    attempt = summary["replay_verdicts"][0]["drafting"]["attempts"][0]
    assert attempt["error"].startswith("row count failed") and _leases(ledger_db) == ["done"] and _approvals(ledger_db) == []
    assert "draft_proof_failed" in [e["event"] for e in events]


def test_a_statement_listed_twice_is_asked_for_once(ledger_db, tmp_path, monkeypatch, capsys):
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a, dict(a)]))
    assert [k for k, _ in spark.events] == ["model", "replay"] and len(_approvals(ledger_db)) == 1
    assert "listed more than once" in summary["replay_verdicts"][1]["drafting"]["skipped"]


def test_with_verdict_reuse_off_a_run_drafts_right_after_its_own_replay(ledger_db, tmp_path, monkeypatch, capsys):
    """Deferring the draft to the next tick only works when that tick reuses this tick's verdict. With
    NS_REUSE_VERDICT_H=0 nothing would ever be drafted, so the run drafts after its replay instead."""
    a = _entry(SILVER, BRONZE)
    spark = FakeSpark(ledger_db)
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]), NS_REUSE_VERDICT_H="0")
    assert [k for k, _ in spark.events] == ["replay", "model", "replay"]
    assert summary["replay_verdicts"][0]["drafting"]["approval_opened"] and "drafting_deferred" not in [e["event"] for e in events]


def test_a_reused_insufficient_coverage_verdict_keeps_its_explanation(ledger_db, tmp_path, monkeypatch, capsys):
    a = _entry(SILVER, BRONZE)
    why = "insufficient coverage: no row exercised late, out_of_order (1 row(s) in the table)"
    _seed_verdict(ledger_db, a["statement"], verdict="insufficient_coverage", error=why)
    spark = FakeSpark(ledger_db, n_rows=1)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    entry = summary["replay_verdicts"][0]
    assert spark.events == [] and entry["verdict"] == "insufficient_coverage" and entry["error"] == why and "drafting" not in entry


# ----------------------------------------------------------------------------- housekeeping: the stale-sandbox sweep
class SchemaListingSpark(FakeSpark):
    """FakeSpark whose catalog lists the given schemas, so the sweep has something to choose from."""

    def __init__(self, con, schemas, **kw):
        super().__init__(con, **kw)
        self.schemas = schemas

    def sql(self, q: str):
        if q.startswith("SHOW SCHEMAS"):
            self.statements.append(q)
            return _Result([(s,) for s in self.schemas])
        return super().sql(q)


def test_the_sandbox_sweep_drops_only_stale_schemas_named_the_way_a_run_names_them(ledger_db, tmp_path, monkeypatch, capsys):
    """A run's sandbox is <base>_<tick8>_<start minute>. Other schemas that merely share the base (a team's
    date-stamped schema, a date range) are never dropped, and neither is a run that is still inside its window."""
    minute = int(datetime.now(timezone.utc).timestamp()) // 60
    stale, fresh = f"nightshift_sbx_0a1b2c3d_{minute - 600}", f"nightshift_sbx_0a1b2c3d_{minute - 10}"
    foreign = ["nightshift_sbx_reports_20250131_2", "nightshift_sbx_archive_deadbeef_7",
               "nightshift_sbx_20250131_2", "nightshift_sbx_20250101_20250131"]
    spark = SchemaListingSpark(ledger_db, [stale, fresh, *foreign])

    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, []))

    assert summary["sandbox_swept"] == [stale]
    dropped = " ".join(q for q in spark.statements if q.startswith("DROP SCHEMA"))
    assert stale in dropped
    assert not [name for name in [fresh, *foreign] if name in dropped]


# ----------------------------------------------------------------------------- the drain never costs the tick
def test_the_tick_is_still_graded_and_recorded_when_the_approval_drain_raises(ledger_db, tmp_path, monkeypatch, capsys):
    def broken_drain(*args, **kwargs):
        raise RuntimeError("approvals table unavailable")

    monkeypatch.setattr("nightshift.drain.drain_approvals", broken_drain)
    a = _entry(SILVER, BRONZE)

    summary, _ = _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), _watch(tmp_path, [a]))

    assert summary["approvals_drained"]["errors"] == ["drain failed: RuntimeError: approvals table unavailable"]
    assert summary["approvals_drained"]["executed"] == []
    assert [v["table"] for v in summary["replay_verdicts"]] == [SILVER]
    assert ledger_db.execute(f"SELECT COUNT(*) FROM {OPS}.ticks").fetchone()[0] == 1


# ----------------------------------------------------------------------------- evidence: the flight recorder's own report
UI_SAMPLE = {"app_id": "app-1", "jobs": [], "sql": [], "executors": [],
             "stages": [{"stageId": 1, "attemptId": 0, "status": "COMPLETE", "numTasks": 1, "name": "count at <stdin>:1"}]}


def test_the_tick_says_why_when_the_flight_recorder_recorded_nothing(ledger_db, tmp_path, monkeypatch, capsys):
    """The generated cell catches its own errors and prints them; the tick summary repeats what the cell reported."""
    stub_spark_ui(monkeypatch, None)

    summary, _ = _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), _watch(tmp_path, []), NS_DRAFT_ONLY="0")

    assert summary["flight_recorder"].startswith("skipped: ")
    assert "no applications from Spark UI" in summary["flight_recorder"]


def test_the_tick_says_ok_when_the_flight_recorder_wrote_its_rows(ledger_db, tmp_path, monkeypatch, capsys):
    stub_spark_ui(monkeypatch, UI_SAMPLE)
    spark, sink = FakeSpark(ledger_db), FrameSink()
    spark.sparkContext = SimpleNamespace(uiWebUrl="http://driver:4040")
    spark.createDataFrame = sink.createDataFrame

    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, []), NS_DRAFT_ONLY="0")

    assert summary["flight_recorder"] == "ok"
    assert len(sink.saved) == 1 and len(sink.saved[0][2]) == 1


# ---------------------------------------------------------------------------------------------------------------------
# review round 3
# ---------------------------------------------------------------------------------------------------------------------
VERSIONED = ("MERGE INTO {t} t USING {s} s ON t.order_id = s.order_id AND t.updated_at = s.updated_at WHEN NOT MATCHED THEN INSERT "
             "(order_id, status, amount, updated_at) VALUES (s.order_id, s.status, s.amount, s.updated_at)")


def test_an_ordering_column_in_the_key_is_rejected_before_any_replay_or_model_call(ledger_db, tmp_path, monkeypatch, capsys):
    """The keys come from the statement's ON equalities in the first entry and from `key` in the second. Neither is
    replayed, drafted for or written to the ledger as a verdict: with the ordering column in the key the revision
    check would have passed without exercising anything."""
    from_on = {"table": SILVER, "ts": "updated_at", "source": BRONZE, "statement": VERSIONED.format(t=SILVER, s=BRONZE)}
    declared = _entry(SILVER, BRONZE, key=["order_id", "updated_at"])
    _seed_verdict(ledger_db, declared["statement"])
    spark = FakeSpark(ledger_db)
    summary, events = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [from_on, declared]))
    assert [(v["verdict"], v["table"]) for v in summary["replay_verdicts"]] == [("rejected", SILVER)] * 2
    assert all("ordering column cannot be a key" in v["error"] for v in summary["replay_verdicts"])
    assert spark.events == [] and _approvals(ledger_db) == []
    assert ledger_db.execute(f"SELECT COUNT(*) FROM {OPS}.replay_verdicts WHERE tick_id <> 'earlier-tick'").fetchone()[0] == 0
    # the same statement with the business key declared is graded
    graded = {**from_on, "key": ["order_id"], "draft": False}
    summary, _ = _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), _watch(tmp_path, [graded]), NS_FORCE_TICK="1")
    assert summary["replay_verdicts"][0]["verdict"] == "silent_wrong"


def test_the_ledger_is_never_watched_also_when_ns_ops_names_no_catalog(ledger_db, tmp_path, monkeypatch, capsys):
    """NS_OPS here is `nightshift_ops`, the schema alone: the ledger is default.nightshift_ops. A watched table is always
    written catalog.schema.table, so the job has to compare it with the ledger under its catalog."""
    a = _entry(f"default.{OPS}.approvals", BRONZE)
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    v = summary["replay_verdicts"][0]
    assert v["verdict"] == "rejected" and "own ledger and sandbox schemas are never watched" in v["error"]
    assert spark.events == []


@pytest.mark.parametrize("bad", ["a.b.c", "lake.night ops", "night_ops\n"])
def test_a_ledger_name_the_configuration_refuses_stops_the_job_before_it_reads_or_spends_anything(ledger_db, tmp_path, monkeypatch, capsys, bad):
    """The job and the gate read the same NS_OPS. A value the gate's configuration refuses would otherwise fail every
    gate check, after the model calls and the replays of the run were already spent."""
    spark = FakeSpark(ledger_db)
    with pytest.raises(ValueError, match="NS_OPS must be"):
        _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [_entry(SILVER, BRONZE)]), NS_OPS=bad)
    assert spark.statements == []


def test_a_table_with_a_column_a_correction_cannot_change_is_insufficient_coverage_by_name(ledger_db, tmp_path, monkeypatch, capsys):
    """An array column is passed through the corrections unchanged, so an UPDATE that forgets it would look right. The
    plan reports a zero count under the column's name; the verdict is not replay_safe and the ledger row says why."""
    monkeypatch.setitem(globals(), "COLS", [*COLS, ("tags", "array<string>")])
    a = _entry(SILVER, BRONZE, statement=GUARDED, draft=False)
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    v = summary["replay_verdicts"][0]
    assert v["verdict"] == "insufficient_coverage" and v["coverage"]["revision:tags"] == 0 and v["coverage"]["revision"] == 50
    assert any("0 AS `revision:tags`" in q for q in spark.statements)
    row = ledger_db.execute(f"SELECT verdict, error FROM {OPS}.replay_verdicts").fetchone()
    assert row[0] == "insufficient_coverage" and "a correction cannot change tags" in row[1] and "no row exercised" not in row[1]


# ---------------------------------------------------------------- the job's tier: this tick's budget reading, no memory

DAILY_BUDGET_EST = 20.0   # the job's allowance per day of the month so far (jobs/nightshift_heartbeat.py)


def _seed_budget(con, remaining_pct):
    """One budget row that leaves ``remaining_pct`` of the month's allowance, as the job reads it."""
    now = datetime.now(timezone.utc)
    row = {"entry_id": f"seed-{remaining_pct}", "cluster_key": "cluster-1", "category": "compute", "ocpu_hours": 1.0,
           "est_cost": (1 - remaining_pct / 100.0) * DAILY_BUDGET_EST * now.day, "window_day": now.date().isoformat(),
           "created_at": now}
    cols = [c for c, _ in L.COLUMNS["budget_ledger"]]
    con.execute(_to_duckdb(f"INSERT INTO {OPS}.budget_ledger ({', '.join(cols)}) VALUES ({', '.join(L.lit(row.get(c)) for c in cols)})"))


def _seed_tick(con, tier, minutes_ago=40):
    """A tick row an earlier run left (the job's or the actuator's: the table does not say which)."""
    at = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
    con.execute(_to_duckdb(L.insert_tick(OPS, {
        "tick_id": f"earlier-{tier}", "started_at": at, "finished_at": at, "compute_tier": tier, "llm_tier": tier,
        "remaining_pct": 50.0, "projected_overrun_pct": 0.0, "llm_remaining_pct": None, "budget_source": "ledger",
        "actions_proposed": 0, "actions_applied": 0, "actions_quarantined": 0, "actions_denied": 0, "dry_run": False}, at)))


def _model_calls(spark):
    return [q for q in spark.statements if q.startswith("SELECT ai_generate(")]


def _recorded_tier(con):
    """The tier in the newest tick row, which is the one the run just wrote."""
    return con.execute(f"SELECT compute_tier FROM {OPS}.ticks ORDER BY started_at DESC LIMIT 1").fetchone()[0]


def _assert_drafting_follows(spark, summary, tier):
    """One model call with the tier's model, or none and the reason when the tier has no drafting model."""
    model = D.DRAFT_MODEL_BY_TIER[tier]
    if model:
        (call,) = _model_calls(spark)
        assert call.startswith(f"SELECT ai_generate('{model}'")
    else:
        assert _model_calls(spark) == []
        assert summary["replay_verdicts"][0]["drafting"]["skipped"] == f"no drafting model at tier {tier}"


def test_the_job_alone_reaches_the_high_tier_and_drafts_with_its_model(ledger_db, tmp_path, monkeypatch, capsys):
    """No actuator, no earlier tick, 90 % of the budget left. The job does not meter LLM spend, and that unknown does
    not hold the tier at low_compute: the draft is asked of the high-tier model."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    _seed_budget(ledger_db, 90.0)
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert summary["tier"] == "high" and summary["tier_from"] == "budget" and summary["budget_source"] == "ledger"
    assert _recorded_tier(ledger_db) == "high"
    _assert_drafting_follows(spark, summary, "high")


@pytest.mark.parametrize("last_tick, remaining, expected", [
    ("critical", 90.0, "high"),        # a budget that recovered is used on the next tick
    ("high", 5.0, "critical"),         # a budget that is nearly spent stops drafting on the next tick
    ("normal", 20.0, "low_compute"),
    ("high", None, "low_compute"),     # no budget rows: unknown, so conservative
    ("paused", 90.0, "high"),          # the resume lock is the actuator's: a paused row does not lock the job
    ("paused", 0.0, "critical"),       # a spent budget is critical in the job, never paused
])
def test_the_job_tier_is_this_ticks_budget_reading_whatever_the_last_tick_row_says(ledger_db, tmp_path, monkeypatch, capsys,
                                                                                   last_tick, remaining, expected):
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    _seed_tick(ledger_db, last_tick)
    if remaining is not None:
        _seed_budget(ledger_db, remaining)
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]))
    assert summary["tier"] == expected and _recorded_tier(ledger_db) == expected
    _assert_drafting_follows(spark, summary, expected)


@pytest.mark.parametrize("given", ["critical", "paused", "low_compute"])
def test_a_tier_the_actuator_hands_over_is_used_instead_of_the_budget_reading(ledger_db, tmp_path, monkeypatch, capsys, given):
    """The actuator's drafting pass runs this file with NS_TIER set to the actuator's own tier. The actuator keeps the
    state the full rule needs (hysteresis, grace, the resume lock), so its tier stands, `paused` included, although the
    budget here reads 90 % left."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    _seed_budget(ledger_db, 90.0)
    spark = FakeSpark(ledger_db)
    summary, _ = _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [a]), NS_TIER=given)
    assert summary["tier"] == given and summary["tier_from"] == "NS_TIER" and _recorded_tier(ledger_db) == given
    _assert_drafting_follows(spark, summary, given)


def test_an_empty_ns_tier_means_the_job_reads_the_budget(ledger_db, tmp_path, monkeypatch, capsys):
    """The actuator always sets the value in its kernel, empty when it has no tier to hand over."""
    a = _entry(SILVER, BRONZE)
    _seed_verdict(ledger_db, a["statement"])
    _seed_budget(ledger_db, 90.0)
    summary, _ = _run_heartbeat(monkeypatch, capsys, FakeSpark(ledger_db), _watch(tmp_path, [a]), NS_TIER="")
    assert summary["tier"] == "high" and summary["tier_from"] == "budget"


def test_a_tier_name_the_job_does_not_know_stops_it_before_it_reads_or_spends_anything(ledger_db, tmp_path, monkeypatch, capsys):
    spark = FakeSpark(ledger_db)
    with pytest.raises(ValueError, match="NS_TIER must be one of"):
        _run_heartbeat(monkeypatch, capsys, spark, _watch(tmp_path, [_entry(SILVER, BRONZE)]), NS_TIER="turbo")
    assert spark.statements == []
