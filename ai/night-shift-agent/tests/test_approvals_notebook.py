"""The reviewer's notebook (scripts/stage_approvals_notebook.py): the committed .ipynb is what the generator emits, and
the Decide cell writes Spark-escaped literals (a doubled quote is not an escape in Spark SQL: 'it''s' reads back as
"its", so a name or note with a quote would be stored wrong, or could close the literal early)."""
from __future__ import annotations

import importlib.util
import json
import re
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
    """`after` is (status, approved_by) as the cell's read-back finds the row once its UPDATE ran; by default the row
    is as this cell decided it. Another value stands for an UPDATE that matched no row."""

    def __init__(self, who, kind="statement_repair", after=None):
        self.who, self.kind, self.after, self.sql_seen = who, kind, after, []

    def sql(self, q):
        self.sql_seen.append(q)
        outer = self

        class _R:
            def collect(self):
                if q.startswith("SELECT current_user()"):
                    return [(outer.who,)]
                if q.startswith("SELECT status, approved_by"):
                    update = next(s for s in outer.sql_seen if s.startswith("UPDATE"))
                    return [outer.after or (re.search(r"SET status = '(\w+)'", update).group(1), outer.who)]
                return [("pending", outer.kind, "c1")]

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
    assert update.rstrip().endswith("WHERE approval_id = '0123456789abcdef' AND status = 'pending'")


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
    assert "status = 'approved'" in update and update.rstrip().endswith("WHERE approval_id = 'fedcba9876543210' AND status = 'pending'")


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
