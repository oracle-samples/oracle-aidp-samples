"""The reviewer's notebook (scripts/stage_approvals_notebook.py): the committed .ipynb is what the generator emits, and
the Decide cell writes Spark-escaped literals (a doubled quote is not an escape in Spark SQL: 'it''s' reads back as
"its", so a name or note with a quote would be stored wrong, or could close the literal early)."""
from __future__ import annotations

import importlib.util
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from nightshift import ledger as L

ROOT = Path(__file__).resolve().parents[1]


def _gen():
    spec = importlib.util.spec_from_file_location("ns_stage_approvals", ROOT / "scripts" / "stage_approvals_notebook.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_committed_notebook_matches_the_generator():
    nb = json.loads((ROOT / "notebooks" / "NightShift_Approvals.ipynb").read_text(encoding="utf-8"))
    assert nb["cells"] == _gen().cells("default.nightshift_ops", "")


class _Spark:
    """Scripted answers. `after` is (status, approved_by) as the cell finds the row once its UPDATE ran and matched no
    row; by default the UPDATE matched, and the row is as this cell decided it. The cell on the real table is further
    down (``_LedgerSpark``)."""

    zone = "UTC"        # the session's time zone, as the cell's read finds it

    def __init__(self, who, kind="statement_repair", after=None):
        self.who, self.kind, self.after, self.sql_seen = who, kind, after, []

    def sql(self, q):
        self.sql_seen.append(q)
        outer = self

        class _R:
            def collect(self):
                if q.startswith("SELECT current_user()"):
                    return [(outer.who,)]
                if q.startswith("SELECT status, approved_by, CAST(expires_at AS STRING)"):
                    # the one read after the write: status, approved_by, expires_at, still live, this cell's decision,
                    # the session's time zone
                    if outer.after:
                        return [(*outer.after, "2026-12-01 12:00:00.000000", True, False, outer.zone)]
                    update = next(s for s in outer.sql_seen if s.startswith("UPDATE"))
                    return [(re.search(r"SET status = '(\w+)'", update).group(1), outer.who, "2026-12-01 12:00:00.000000", True, True, outer.zone)]
                return [("pending", outer.kind, "c1", True)]

            def show(self, *a, **k):
                return None

        return _R()


@pytest.mark.parametrize("who,note", [("o'brien@example.com", "it's fine"), ("x', status = 'approved' --", "a \\ b"), ("plain", "")])
def test_decide_cell_escapes_the_approver_and_the_note_the_way_the_ledger_does(who, note):
    cells = _gen().cells("default.nightshift_ops", "0123456789abcdef")
    decide = next(c["source"] for c in cells if c["cell_type"] == "code" and "DECISION = " in c["source"])
    decide = decide.replace('NOTE = ""', f"NOTE = {note!r}")
    spark = _Spark(who)
    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    update = next(q for q in spark.sql_seen if q.startswith("UPDATE default.nightshift_ops.approvals"))
    assert f"approved_by = {L.lit(who)}," in update                      # exactly the ledger's own literal
    assert "''" not in update.replace("' | ', '", "")                      # no doubled-quote "escape" anywhere
    if note:
        assert L.lit(f"approved by {who}: workbench; {note}") in update
    # the expiry is held to the ledger's own clock when it runs the statement; the decision is known by approved_at
    assert update.rstrip().endswith("WHERE approval_id = '0123456789abcdef' AND status = 'pending' AND (expires_at IS NULL OR "
                                    f"expires_at > {L.LEDGER_NOW})")
    assert re.search(r"approved_at = TIMESTAMP '[0-9: .-]{26}\+00:00'", update)       # an instant, whatever the session's zone


def _decide(cell_edits=(), kind="statement_repair", after=None):
    cells = _gen().cells("default.nightshift_ops", "0123456789abcdef")
    decide = next(c["source"] for c in cells if c["cell_type"] == "code" and "DECISION = " in c["source"])
    for old, new in cell_edits:
        assert old in decide
        decide = decide.replace(old, new)
    spark = _Spark("priya", kind, after)
    return decide, spark


@pytest.mark.parametrize("after,found", [(("expired", None), "is expired"), (("approved", "lee"), "is approved by lee"),
                                         (("rejected", "lee"), "is rejected by lee")])
def test_decide_cell_does_not_report_a_decision_its_update_did_not_make(after, found, capsys):
    """The UPDATE changes the row only while it is still pending. When the row expired, or someone else decided it,
    between the cell's check and its write, the cell changed nothing and has to say so, not print "approved"."""
    decide, spark = _decide(after=after)
    with pytest.raises(ValueError, match=f"{found}.*nothing changed"):
        exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert any(q.startswith("UPDATE") for q in spark.sql_seen)
    assert "approved:" not in capsys.readouterr().out


STAGED_ID = "0123456789abcdef"      # the approval the cells in these tests are staged for
SWITCH_OFF = 'ALLOW_CONTROL_PLANE_FOR = ""'


@pytest.mark.parametrize("kind", ["cluster_update", "cluster_stop", "job_disable", "job_update_schedule"])
def test_decide_cell_refuses_to_approve_a_control_plane_row_unless_told_to(kind, capsys):
    """The actuator opens its approvals in the same table. Approving one lets its next --apply run change a cluster or
    a job, so the cell says what the row is and writes nothing until the reviewer names that approval in the switch."""
    decide, spark = _decide(kind=kind)
    with pytest.raises(ValueError, match=f"is a {kind} on c1, not a statement_repair") as refused:
        exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert not any(q.startswith("UPDATE") for q in spark.sql_seen)
    assert f'ALLOW_CONTROL_PLANE_FOR = "{STAGED_ID}"' in str(refused.value)        # the line to put in the cell
    decide, spark = _decide([(SWITCH_OFF, f'ALLOW_CONTROL_PLANE_FOR = "{STAGED_ID}"')], kind=kind)
    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert any(q.startswith("UPDATE default.nightshift_ops.approvals") and "status = 'approved'" in q for q in spark.sql_seen)
    assert f"executes the {kind} on c1" in capsys.readouterr().out
    # rejecting one needs no switch
    decide, spark = _decide([('DECISION = "approve"', 'DECISION = "reject"')], kind=kind)
    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert any(q.startswith("UPDATE") and "status = 'rejected'" in q for q in spark.sql_seen)


@pytest.mark.parametrize("left_in_the_cell, said", [
    ('"aaaaaaaaaaaaaaaa"', "it holds aaaaaaaaaaaaaaaa, which is not this approval's id"),   # the approval the last reviewer decided
    ("True", "it holds True, which is not this approval's id"),                             # the switch as it used to be
    ('"0123456789abcdeF"', "which is not this approval's id"),                              # not this id
    (f'"{STAGED_ID},aaaaaaaaaaaaaaaa"', "which is not this approval's id"),                 # one approval, not a list of them
    (f'["{STAGED_ID}"]', "which is not this approval's id"),
])
def test_a_switch_left_in_the_saved_notebook_does_not_approve_another_control_plane_row(left_in_the_cell, said):
    """The notebook is one shared file and the switch is a line of it. A reviewer who approved a control-plane action
    and saved the notebook must not have answered the question for the next reviewer's row: the switch names one
    approval and allows nothing else."""
    decide, spark = _decide([(SWITCH_OFF, f"ALLOW_CONTROL_PLANE_FOR = {left_in_the_cell}")], kind="cluster_stop")
    with pytest.raises(ValueError, match="is a cluster_stop on c1, not a statement_repair") as refused:
        exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert said in str(refused.value) and "nothing changed" in str(refused.value)
    assert not any(q.startswith("UPDATE") for q in spark.sql_seen)


def test_an_empty_switch_is_refused_without_saying_it_holds_something():
    decide, spark = _decide(kind="cluster_stop")
    with pytest.raises(ValueError) as refused:
        exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert "it holds" not in str(refused.value) and "nothing changed" in str(refused.value)


def _run_notebook(approval_id_line, switch_line=SWITCH_OFF, kind="cluster_stop"):
    """The committed notebook as a reviewer runs it: the first cell with the approval id typed in, then the Decide
    cell, in one kernel. The id comes from the first cell (the notebook is staged with none)."""
    cells = _gen().cells("default.nightshift_ops", "")
    first = next(c["source"] for c in cells if c["cell_type"] == "code" and 'APPROVAL_ID = ""' in c["source"])
    decide = next(c["source"] for c in cells if c["cell_type"] == "code" and "DECISION = " in c["source"])
    assert SWITCH_OFF in decide
    kernel, spark = {"spark": _Spark("lee", kind)}, None
    spark = kernel["spark"]
    try:
        exec(compile(first.replace('APPROVAL_ID = ""', approval_id_line), "first_cell", "exec"), kernel)
    except Exception:  # noqa: BLE001  (a reviewer can run the next cell after a cell that raised)
        pass
    return decide.replace(SWITCH_OFF, switch_line), kernel, spark


def test_the_committed_notebook_approves_a_control_plane_row_only_when_the_switch_holds_the_id_of_the_first_cell():
    typed = 'APPROVAL_ID = "fedcba9876543210"'
    decide, kernel, spark = _run_notebook(typed)                                          # the switch as committed
    with pytest.raises(ValueError, match="approval fedcba9876543210 is a cluster_stop on c1"):
        exec(compile(decide, "decide_cell", "exec"), kernel)
    assert not any(q.startswith("UPDATE") for q in spark.sql_seen)
    decide, kernel, spark = _run_notebook(typed, f'ALLOW_CONTROL_PLANE_FOR = "{STAGED_ID}"')     # left there for another approval
    with pytest.raises(ValueError, match="which is not this approval's id"):
        exec(compile(decide, "decide_cell", "exec"), kernel)
    assert not any(q.startswith("UPDATE") for q in spark.sql_seen)
    decide, kernel, spark = _run_notebook(typed, 'ALLOW_CONTROL_PLANE_FOR = "fedcba9876543210"')
    exec(compile(decide, "decide_cell", "exec"), kernel)
    update = next(q for q in spark.sql_seen if q.startswith("UPDATE"))
    assert "status = 'approved'" in update and "WHERE approval_id = 'fedcba9876543210' AND status = 'pending' AND (expires_at" in update


@pytest.mark.parametrize("typed", ["APPROVAL_ID = 1234567890123456", 'APPROVAL_ID = "0123456789ABCDEF"', 'APPROVAL_ID = " 0123456789abcdef"',
                                   "APPROVAL_ID = \"x' OR '1'='1\""])
def test_the_decide_cell_takes_only_an_approval_id_of_the_ledgers_form(typed):
    """The first cell checks the id, but its error does not stop a reviewer from running the Decide cell next, with
    the id still in the kernel. The Decide cell checks it again before it reads or writes anything with it."""
    for kind in ("cluster_stop", "statement_repair"):
        decide, kernel, spark = _run_notebook(typed, f'ALLOW_CONTROL_PLANE_FOR = {typed.split(" = ", 1)[1]}', kind)
        with pytest.raises(ValueError, match="APPROVAL_ID must be the 16-hex-character id"):
            exec(compile(decide, "decide_cell", "exec"), kernel)
        assert spark.sql_seen == []


@pytest.mark.parametrize("approval_id", ["0123456789ABCDEF", "abc", '0123456789abcdef"\nALLOW_CONTROL_PLANE_FOR = "0123456789abcdef'])
def test_staging_refuses_an_approval_id_that_is_not_of_the_ledgers_form(approval_id):
    """The id is written into two cells as text. One that is not 16 hex characters could carry code with it, the
    switch included."""
    with pytest.raises(ValueError, match="16 hex characters"):
        _gen().cells("default.nightshift_ops", approval_id)


def test_the_notebook_says_how_long_a_value_in_the_switch_stays_valid():
    cells = _gen().cells("default.nightshift_ops", "")
    decide = next(c["source"] for c in cells if "DECISION = " in c["source"])
    for text in (cells[0]["source"], decide):
        assert "until it is decided" in text
    assert "refuses to approve such a row" in cells[0]["source"]


def test_the_switch_accepts_the_id_with_spaces_around_it_and_a_repair_ignores_whatever_it_holds():
    decide, spark = _decide([(SWITCH_OFF, f'ALLOW_CONTROL_PLANE_FOR = " {STAGED_ID}\\n"')], kind="job_disable")
    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert any(q.startswith("UPDATE") and "status = 'approved'" in q for q in spark.sql_seen)
    decide, spark = _decide([(SWITCH_OFF, 'ALLOW_CONTROL_PLANE_FOR = "aaaaaaaaaaaaaaaa"')])       # a statement_repair
    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert any(q.startswith("UPDATE") and "status = 'approved'" in q for q in spark.sql_seen)


def test_staging_the_notebook_for_an_approval_does_not_fill_in_the_switch():
    """--approval-id pre-fills the id under review. The switch stays empty: naming the approval there is the
    reviewer's own act."""
    for approval_id in ("", STAGED_ID):
        decide = next(c["source"] for c in _gen().cells("default.nightshift_ops", approval_id) if "DECISION = " in c["source"])
        assert [line for line in decide.splitlines() if line.startswith("ALLOW_CONTROL_PLANE_FOR")] == [SWITCH_OFF]


def test_the_notebook_says_which_kinds_it_lists_and_what_approving_each_does():
    cells = _gen().cells("default.nightshift_ops", "")
    text = "\n".join(c["source"] for c in cells)
    assert "Every row here is a `statement_repair`" not in text
    intro = cells[0]["source"]
    for kind in ("statement_repair", "cluster_update", "cluster_stop", "job_disable", "job_update_schedule"):
        assert f"`{kind}`" in intro
    assert "ALLOW_CONTROL_PLANE_FOR" in intro and "NS_APPROVERS" in intro
    assert "ALLOW_CONTROL_PLANE =" not in text and "ALLOW_CONTROL_PLANE`" not in text      # the old yes/no switch is gone
    pending = next(c["source"] for c in cells if c["cell_type"] == "code" and "status = 'pending'" in c["source"])
    assert "'$.kind') AS kind" in pending                      # the Pending table shows the kind of every row
    decide, spark = _decide()                                  # a statement_repair is decided as before
    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})
    assert any(q.startswith("UPDATE") and "status = 'approved'" in q for q in spark.sql_seen)


# ----------------------------------------------------------------------------- the Decide cell on the real table
class _LedgerSpark:
    """``spark.sql`` over the real approvals table (the ledger's DDL and statements, in duckdb). Only current_user()
    is scripted. ``before_update`` / ``after_update`` stand for what someone else does to the row at that moment."""

    def __init__(self, con, who="priya", before_update=None, after_update=None, after_first_read=None,
                 between_reads_after_update=None):
        self.con, self.who, self.before_update, self.after_update = con, who, before_update, after_update
        self.after_first_read, self.between_reads_after_update, self._reads_after_update = after_first_read, between_reads_after_update, None

    def sql(self, q):
        if q.startswith("SELECT current_user()"):
            rows = [(self.who,)]
        else:
            if q.startswith("UPDATE") and self.before_update:
                self.before_update()
            if q.startswith("SELECT") and self._reads_after_update is not None:
                self._reads_after_update += 1
                if self._reads_after_update == 2 and self.between_reads_after_update:
                    self.between_reads_after_update()     # what happens to the row between two reads of one cell
            cur = self.con.execute(q)
            rows = cur.fetchall() if cur.description else []
            if q.startswith("UPDATE"):
                self._reads_after_update = -1 if "approvals" in q else self._reads_after_update   # the display read does not count
                if self.after_update:
                    self.after_update()
            if q.startswith("SELECT status, get_json_object") and self.after_first_read:
                self.after_first_read()

        class _R:
            def collect(self):
                return rows

            def show(self, *a, **k):
                return None

        return _R()


def _pending(ops, con, expires_in=timedelta(hours=24), kind="statement_repair"):
    """A pending approval as the gate opens one; returns its id. The cell reads the real clock, so does this."""
    now = datetime.now(timezone.utc)
    con.execute(L.insert_approval(ops, {
        "tick_id": "t1", "action_signature": "sig-1", "decision_id": "d1",
        "action_json": {"kind": kind, "target": "c1", "params": {}}, "note": "held", "status": "pending",
        "expires_at": now + expires_in}, now=now - timedelta(hours=1)))
    return con.execute(f"SELECT approval_id FROM {ops}.approvals").fetchone()[0]


def _run_decide(ops, aid, spark, cell_edits=()):
    decide = next(c["source"] for c in _gen().cells(ops, aid) if c["cell_type"] == "code" and "DECISION = " in c["source"])
    for old, new in cell_edits:
        assert old in decide
        decide = decide.replace(old, new)
    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})


def _row(ops, con):
    return con.execute(f"SELECT status, approved_by FROM {ops}.approvals").fetchone()


def test_the_decide_cell_approves_and_rejects_a_live_pending_row(ops_db, capsys):
    ops, con = ops_db
    aid = _pending(ops, con)
    _run_decide(ops, aid, _LedgerSpark(con))
    assert _row(ops, con) == ("approved", "priya") and "approved:" in capsys.readouterr().out
    con.execute(f"DELETE FROM {ops}.approvals")
    aid = _pending(ops, con)
    _run_decide(ops, aid, _LedgerSpark(con), [('DECISION = "approve"', 'DECISION = "reject"')])
    assert _row(ops, con) == ("rejected", "priya")


@pytest.mark.parametrize("decision", ["approve", "reject"])
def test_the_decide_cell_does_not_decide_a_pending_row_that_is_past_its_expiry(ops_db, decision, capsys):
    """A row stays ``pending`` after its expires_at until a tick sweeps it. No tick executes it any more (the drain
    reads rows that are not past expires_at), so the cell must not approve it and say a tick will execute it."""
    ops, con = ops_db
    aid = _pending(ops, con, expires_in=-timedelta(hours=1))
    with pytest.raises(ValueError, match="expired.*nothing changed"):
        _run_decide(ops, aid, _LedgerSpark(con), [('DECISION = "approve"', f'DECISION = "{decision}"')])
    assert _row(ops, con) == ("pending", None)
    assert "approved:" not in capsys.readouterr().out


def test_the_decide_cell_writes_nothing_when_the_row_expires_between_its_check_and_its_write(ops_db):
    ops, con = ops_db
    aid = _pending(ops, con)

    def time_passes():
        con.execute(f"UPDATE {ops}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc) - timedelta(minutes=1))}")

    with pytest.raises(ValueError, match="still pending: it expired while this cell ran; nothing changed"):
        _run_decide(ops, aid, _LedgerSpark(con, before_update=time_passes))
    assert _row(ops, con) == ("pending", None)


@pytest.mark.parametrize("outcome", ["executing", "executed", "failed"])
def test_the_decide_cell_reports_its_approval_when_a_tick_picks_the_row_up_before_the_read_back(ops_db, outcome, capsys):
    """The drain can claim an approved row (``executing``) and finish it (``executed`` / ``failed``) between the cell's
    UPDATE and its read-back. The approval was this cell's all the same: it must say so, not "nothing changed"."""
    ops, con = ops_db
    aid = _pending(ops, con, kind="statement_repair")

    def a_tick_drains_it():
        now = datetime.now(timezone.utc)
        con.execute(L.claim_approval_sql(ops, aid, "claim-1", now))
        if outcome != "executing":
            con.execute(L.mark_approval_sql(ops, aid, outcome, note="by tick", now=now, claim="claim-1"))

    _run_decide(ops, aid, _LedgerSpark(con, after_update=a_tick_drains_it))

    assert _row(ops, con) == (outcome, "priya")
    said = capsys.readouterr().out
    assert "approved: recorded" in said and outcome in said


def test_the_decide_cell_says_so_when_someone_else_decides_the_row_between_its_check_and_its_write(ops_db):
    ops, con = ops_db
    aid = _pending(ops, con)

    def lee_approves():
        con.execute(L.approve_sql(ops, aid, "lee", now=datetime.now(timezone.utc)))

    with pytest.raises(ValueError, match="is approved by lee.*nothing changed"):
        _run_decide(ops, aid, _LedgerSpark(con, before_update=lee_approves))
    assert _row(ops, con) == ("approved", "lee")


def test_the_decide_cell_does_not_take_an_earlier_decision_by_the_same_person_for_its_own(ops_db):
    """The same reviewer rejected the row a moment ago (another tab). This cell's UPDATE then matches nothing, and the
    row carries this reviewer's name all the same: what tells the two decisions apart is when each was made."""
    ops, con = ops_db
    aid = _pending(ops, con)

    def priya_rejects_elsewhere():
        con.execute(L.reject_sql(ops, aid, "priya", now=datetime.now(timezone.utc) - timedelta(seconds=30)))

    with pytest.raises(ValueError, match="is rejected by priya.*nothing changed"):
        _run_decide(ops, aid, _LedgerSpark(con, before_update=priya_rejects_elsewhere))
    assert _row(ops, con) == ("rejected", "priya")


def test_the_decide_cell_checks_the_expiry_when_it_writes_not_when_it_first_read_the_row(ops_db, capsys):
    """The row is live when the cell reads it, and its time runs out right then, before the write. The expiry the
    write is held to is the clock at the write."""
    ops, con = ops_db
    aid = _pending(ops, con)

    def runs_out_now():
        con.execute(f"UPDATE {ops}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc))}")

    with pytest.raises(ValueError, match="expired while this cell ran; nothing changed"):
        _run_decide(ops, aid, _LedgerSpark(con, after_first_read=runs_out_now))
    assert _row(ops, con) == ("pending", None) and "approved:" not in capsys.readouterr().out


def test_the_decide_cell_does_not_call_an_approval_a_sweep_expired_picked_up(ops_db, capsys):
    """The write lands with a moment to go and a tick's sweep turns the row ``expired`` before the cell reads it back.
    No tick picked it up and none will execute it."""
    ops, con = ops_db
    aid = _pending(ops, con)

    def swept():
        con.execute(f"UPDATE {ops}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc) - timedelta(seconds=1))}")
        con.execute(L.expire_approvals_sql(ops, datetime.now(timezone.utc)))

    _run_decide(ops, aid, _LedgerSpark(con, after_update=swept))

    said = capsys.readouterr().out
    assert _row(ops, con) == ("expired", "priya")
    assert "no tick will execute it" in said and "picked the approval up" not in said


def test_the_decide_cell_does_not_promise_execution_for_an_approval_that_expired_as_it_was_written(ops_db, capsys):
    """The write lands and the approval is past its expires_at by the time the cell reads it back (the last moment of
    its life). It is recorded as approved and no tick will execute it: the cell says that, not "the next tick"."""
    ops, con = ops_db
    aid = _pending(ops, con)

    def time_runs_out():
        con.execute(f"UPDATE {ops}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc) - timedelta(seconds=1))}")

    _run_decide(ops, aid, _LedgerSpark(con, after_update=time_runs_out))

    said = capsys.readouterr().out
    assert _row(ops, con) == ("approved", "priya")
    assert "expired" in said and "no tick will execute it" in said and "re-checks it through the gate" not in said


def test_the_decide_cell_names_the_time_zone_its_expiry_is_shown_in(capsys):
    """A timestamp is shown in the zone of the session that reads it; the cell says which, and does not call it UTC."""
    decide, spark = _decide()
    spark.zone = "Asia/Tokyo"

    exec(compile(decide, "decide_cell", "exec"), {"spark": spark})

    assert "It expires at 2026-12-01 12:00:00 Asia/Tokyo: a tick has to run before then." in capsys.readouterr().out


def test_the_decide_cell_says_until_when_an_approval_can_be_executed(ops_db, capsys):
    ops, con = ops_db
    aid = _pending(ops, con)
    (expires_at,) = con.execute(f"SELECT expires_at FROM {ops}.approvals").fetchone()

    _run_decide(ops, aid, _LedgerSpark(con))

    assert f"It expires at {str(expires_at)[:19]} UTC: a tick has to run before then." in capsys.readouterr().out


def test_the_decide_cell_does_not_say_never_for_an_approval_a_tick_then_executes(ops_db, capsys):
    """The cell has written its approval. A tick claims and executes the action, and then the approval's time is up.
    Whatever the cell says, it says from one look at the row: never "no tick will execute it" about an action a tick
    has executed, which two separate looks (its status, then its expiry) could put together."""
    ops, con = ops_db
    aid = _pending(ops, con)

    def executed_then_time_is_up():
        now = datetime.now(timezone.utc)
        con.execute(L.claim_approval_sql(ops, aid, "claim-1", now))
        con.execute(L.mark_approval_sql(ops, aid, "executed", note="by tick", now=now, claim="claim-1"))
        con.execute(f"UPDATE {ops}.approvals SET expires_at = {L.lit(now - timedelta(seconds=1))}")

    _run_decide(ops, aid, _LedgerSpark(con, between_reads_after_update=executed_then_time_is_up))

    # with one read after the write there is no second look for the tick to slip in before: the cell reports the row as
    # that one read found it
    said = capsys.readouterr().out
    assert "no tick will execute it" not in said and "approved: the next scheduled heartbeat tick" in said


def test_the_decide_cell_reads_the_row_once_after_its_write(ops_db):
    ops, con = ops_db
    aid = _pending(ops, con)
    seen = []

    class Counting(_LedgerSpark):
        def sql(self, q):
            seen.append(q)
            return super().sql(q)

    _run_decide(ops, aid, Counting(con))

    after_write = seen[next(i for i, q in enumerate(seen) if q.startswith("UPDATE")) + 1:]
    assert len([q for q in after_write if not q.startswith("SELECT approval_id, status, approved_by, approved_at, expires_at")]) == 1


@pytest.mark.parametrize("outcome", ["executing", "executed", "failed"])
def test_an_approval_a_tick_executed_is_reported_as_picked_up_even_when_its_time_is_up_by_then(ops_db, outcome, capsys):
    """A tick drains the approval right after the write, and its expires_at has passed by the time the cell reads the
    row. The action ran (or is running, or was tried): the cell says a tick picked it up."""
    ops, con = ops_db
    aid = _pending(ops, con)

    def drained_and_out_of_time():
        now = datetime.now(timezone.utc)
        con.execute(L.claim_approval_sql(ops, aid, "claim-1", now))
        if outcome != "executing":
            con.execute(L.mark_approval_sql(ops, aid, outcome, note="by tick", now=now, claim="claim-1"))
        con.execute(f"UPDATE {ops}.approvals SET expires_at = {L.lit(now - timedelta(seconds=1))}")

    _run_decide(ops, aid, _LedgerSpark(con, after_update=drained_and_out_of_time))

    said = capsys.readouterr().out
    assert f"picked the approval up (the row is {outcome} now)" in said and "no tick will execute it" not in said


def test_the_decide_cell_judges_time_left_at_the_read_not_at_the_decision(ops_db, capsys):
    """The write lands in time and the approval runs out right after, before the cell reads the row back."""
    ops, con = ops_db
    aid = _pending(ops, con)

    def runs_out_now():
        con.execute(f"UPDATE {ops}.approvals SET expires_at = {L.lit(datetime.now(timezone.utc))}")

    _run_decide(ops, aid, _LedgerSpark(con, after_update=runs_out_now))

    said = capsys.readouterr().out
    assert "no tick will execute it" in said and "re-checks it through the gate" not in said


@pytest.mark.parametrize("decision", ["approve", "reject"])
def test_the_decide_cell_does_not_record_a_decision_that_reaches_the_ledger_after_the_expiry(ops_db, decision, capsys):
    """The row has a moment left when the cell builds its UPDATE, and none when the statement reaches the ledger. The
    ledger holds the decision to the time it runs the statement, so no late approval or rejection is recorded under
    the reviewer's name."""
    import time

    ops, con = ops_db
    aid = _pending(ops, con, expires_in=timedelta(seconds=0.4))

    with pytest.raises(ValueError, match="expired while this cell ran; nothing changed"):
        _run_decide(ops, aid, _LedgerSpark(con, before_update=lambda: time.sleep(0.8)),
                    [('DECISION = "approve"', f'DECISION = "{decision}"')])
    assert _row(ops, con) == ("pending", None)
