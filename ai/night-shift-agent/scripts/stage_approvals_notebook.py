"""Create (or refresh) the Night Shift approvals notebook in the Workbench: the place where a person reviews what the
agent drafted and lifts or refuses the quarantine, inside the product, with their own signed-in identity.

  python scripts/stage_approvals_notebook.py                              # Shared/nightshift/NightShift_Approvals.ipynb
  python scripts/stage_approvals_notebook.py --approval-id <id>           # pre-fill the first cell with a pending approval id
  python scripts/stage_approvals_notebook.py --ops default.nightshift_ops  # ledger location templated into every cell (default: NS_OPS)
  python scripts/stage_approvals_notebook.py --out notebooks/NightShift_Approvals.ipynb   # write locally, no client needed
  python scripts/stage_approvals_notebook.py --path Shared/x.ipynb

Every cell is driven by APPROVAL_ID in the first code cell, so each query is an equality lookup on the ledger (a
join-based evidence query is slow while a tick is replaying). Approving writes approvals.status = 'approved' with
approved_by = current_user() (the kernel's identity, not an attestation typed on a laptop); the next scheduled heartbeat
tick drains the row through the policy gate and writes the draft as a runbook row.

The notebook itself only updates the approvals table. What an approval then allows depends on the row's kind, which the
Pending table shows. A `statement_repair` touches nothing but the ledger (a runbook row). The external actuator, when
it is used, opens approvals of other kinds in the same table (`cluster_update`, `job_disable`, `cluster_stop`,
`job_update_schedule`): approving one of those lets the actuator's next `--apply` run change the cluster or the job, so
the Decide cell refuses to approve it unless ALLOW_CONTROL_PLANE_FOR in that cell holds that approval's id. The switch
names one approval because the notebook is a shared file and the switch is a line of it: a yes/no left on by one
reviewer would have answered for the next reviewer's row too. A value left in the saved notebook still stands for the
approval it names until that one is decided. --approval-id never fills the switch in, and takes only an id of the
ledger's form (16 hex characters), since the id is written into the cells as text.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nightshift.aidp_io import AidpIO  # noqa: E402
from nightshift.config import Env  # noqa: E402

NL = chr(10)

PARAM = '''# The approval under review: its id drives every cell below. Pick one from the Pending table in step 1.
import re as _re
APPROVAL_ID = "{approval_id}"
if APPROVAL_ID and not _re.fullmatch(r"[0-9a-f]{{16}}", APPROVAL_ID):
    raise ValueError("APPROVAL_ID must be the 16-hex-character id from the Pending table")
'''

EVIDENCE = '''# The verdicts behind it: the original statement and the draft, same five hazards, each on its own shallow clone of the table.
_ops = "{ops}"
_d = spark.sql(f"SELECT statement_sha256, verdict_id, table_name FROM {{_ops}}.repair_drafts WHERE approval_id = '{{APPROVAL_ID}}'").collect()
if not _d:
    raise ValueError(f"no draft row for approval {{APPROVAL_ID}}: only a statement_repair has replay evidence "
                     "(a control-plane approval from the external actuator has none; see its kind and note in the Pending table)")
_sha, _vid, _table = _d[0]
print(_table)
_orig = spark.sql(f"SELECT 'original' AS which, verdict, diffs_json, elapsed_s FROM {{_ops}}.replay_verdicts WHERE statement_sha256 = '{{_sha}}' AND candidate NOT LIKE 'draft:%' ORDER BY created_at DESC LIMIT 1")
_draft = spark.sql(f"SELECT 'draft' AS which, verdict, diffs_json, elapsed_s FROM {{_ops}}.replay_verdicts WHERE verdict_id = '{{_vid}}'")
_orig.unionAll(_draft).show(truncate=False)
'''

DRAFT_TEXT = '''# The draft itself, as text. It becomes a runbook procedure if approved; it is never applied to anyone's job.
spark.sql(f"SELECT draft_id, model, validation, verdict, draft_sql FROM {ops}.repair_drafts WHERE approval_id = '{{APPROVAL_ID}}'").show(truncate=False)
'''

DECIDE = '''# Decide the approval named above. Set DECISION to "approve" or "reject", run the cell.
# The row is updated only if it is still pending and not past its expires_at; approved_by is the identity this kernel
# runs as.
DECISION = "approve"
NOTE = ""
# A row whose kind is not statement_repair is a control-plane action the external actuator proposed (stop or resize a
# cluster, change or disable a job). Approving it lets the actuator's next --apply run execute it. To approve one, put
# its approval id here. The value is for that one approval: left in a saved notebook, it allows no other. It stays
# valid for that approval until it is decided, so clear it if you leave without deciding.
ALLOW_CONTROL_PLANE_FOR = ""

_ops = "{ops}"
_status = {{"approve": "approved", "reject": "rejected"}}[DECISION]
# Works on its own too: if the first cell was not run in this kernel, the id staged into this notebook is used.
APPROVAL_ID = globals().get("APPROVAL_ID") or "{approval_id}"
if not APPROVAL_ID:
    raise ValueError("set APPROVAL_ID in the first cell")
# Checked here too: an error in the first cell does not stop this one from running with the id still in the kernel.
import re as _re
if not isinstance(APPROVAL_ID, str) or not _re.fullmatch(r"[0-9a-f]{{16}}", APPROVAL_ID):
    raise ValueError("APPROVAL_ID must be the 16-hex-character id from the Pending table, in quotes; nothing changed")
_who = spark.sql("SELECT current_user()").collect()[0][0]
# Spark SQL escaping for the literals below: backslash doubled, quote backslash-escaped. A doubled quote ('') is NOT an
# escape in Spark (it reads as two adjacent literals and the quote is lost), so the ledger's own rule is used here.
_esc = lambda s: s.replace("\\\\", "\\\\\\\\").replace("'", "\\\\'")  # noqa: E731
_who_sql = _esc(_who)
_note_sql = _esc(NOTE)
print(f"deciding {{APPROVAL_ID}} as {{_who}}")
# Whether a row is past its expires_at is the ledger's to say, by its own clock at the moment it runs a statement: the
# time written here would be the time the statement was built, and a row can expire before the statement arrives.
# current_timestamp() is that clock, and it is the same instant in every session, whatever the session's time zone:
# an approval's expires_at is written with it, so it is judged the same from this notebook as from a tick.
import datetime as _dt
_live = "(expires_at IS NULL OR expires_at > current_timestamp())"
_row = spark.sql(f"SELECT status, get_json_object(action_json, '$.kind'), get_json_object(action_json, '$.target'), {{_live}} FROM {{_ops}}.approvals WHERE approval_id = '{{APPROVAL_ID}}'").collect()
if not _row:
    raise ValueError(f"no approval {{APPROVAL_ID}}")
if _row[0][0] != "pending":
    raise ValueError(f"approval {{APPROVAL_ID}} is {{_row[0][0]}}, not pending; nothing changed")
if not _row[0][3]:
    # still pending only because no tick has swept it yet; no tick executes a row past its expires_at
    raise ValueError(f"approval {{APPROVAL_ID}} has expired (it is past its expires_at, and no tick executes it any more); nothing changed")
_kind, _target = _row[0][1], _row[0][2]
_is_repair = _kind == "statement_repair"
print(f"kind: {{_kind}} on {{_target}}")
_named = str(ALLOW_CONTROL_PLANE_FOR).strip()
if _status == "approved" and not _is_repair and _named != APPROVAL_ID:
    _left = f" (it holds {{_named}}, which is not this approval's id)" if _named else ""
    raise ValueError(f"approval {{APPROVAL_ID}} is a {{_kind}} on {{_target}}, not a statement_repair: approving it lets the external "
                     f"actuator's next --apply run execute that action. Set ALLOW_CONTROL_PLANE_FOR = \\"{{APPROVAL_ID}}\\" in this cell "
                     f"to approve it{{_left}}; nothing changed")
_suffix = f"{{_status}} by {{_who_sql}}: workbench" + (f"; {{_note_sql}}" if NOTE else "")
# The time of this decision, read now: it is the row's approved_at, which is what this cell later knows its own
# decision by. It is not what the row's expires_at is held to: that is the ledger's clock when it runs the UPDATE, so
# a decision that reaches the ledger after the expiry is not recorded. The literal names its zone (+00:00): without
# one Spark reads it in this session's time zone, and the decision would be dated hours off in a session not in UTC.
_at = _dt.datetime.now(_dt.timezone.utc).strftime("TIMESTAMP '%Y-%m-%d %H:%M:%S.%f+00:00'")
spark.sql(f"""UPDATE {{_ops}}.approvals
SET status = '{{_status}}', approved_by = '{{_who_sql}}', approved_at = {{_at}},
    note = CASE WHEN note IS NULL THEN '{{_suffix}}' ELSE CONCAT(note, ' | ', '{{_suffix}}') END
WHERE approval_id = '{{APPROVAL_ID}}' AND status = 'pending' AND {{_live}}""")
spark.sql(f"SELECT approval_id, status, approved_by, approved_at, expires_at FROM {{_ops}}.approvals WHERE approval_id = '{{APPROVAL_ID}}'").show(truncate=False)
# The UPDATE changes the row only while it is still pending and not expired. If it expired, or someone else decided it,
# between the check above and the write, this cell changed nothing: read the row back before saying what happened.
# One read says it all: whether the row carries this cell's decision (its approved_by and approved_at, not its status:
# a tick can pick an approved row up, executing and then executed or failed, before this read), what the row is now,
# and whether it is past its expires_at. Two reads could disagree, and call an action a tick executed in between one
# that will never run.
_snap = spark.sql(f"SELECT status, approved_by, CAST(expires_at AS STRING), {{_live}}, COALESCE(approved_by = '{{_who_sql}}' AND approved_at = {{_at}}, FALSE), current_timezone() FROM {{_ops}}.approvals WHERE approval_id = '{{APPROVAL_ID}}'").collect()
if not _snap or not _snap[0][4]:
    if not _snap:
        _found, _why = "gone", "it stopped being pending while this cell ran"
    elif _snap[0][0] == "pending":
        _found, _why = "still pending", ("it expired while this cell ran" if not _snap[0][3] else "this cell's update did not match it")
    else:
        _found = _snap[0][0] + (f" by {{_snap[0][1]}}" if _snap[0][1] else "")
        _why = "it stopped being pending while this cell ran"
    raise ValueError(f"approval {{APPROVAL_ID}} is {{_found}}: {{_why}}; nothing changed")
_now, _still_live = _snap[0][0], _snap[0][3]
# An approved row is executed by a tick, and only before its expires_at. The time is shown in this session's time
# zone, which is named with it.
_expires = f"{{str(_snap[0][2])[:19]}} {{_snap[0][5]}}" if _snap[0][2] else None
_until = f" It expires at {{_expires}}: a tick has to run before then." if _expires else ""
if _status != "approved":
    print("rejected: recorded; the draft is never applied" if _is_repair else f"rejected: recorded; the {{_kind}} is never executed")
elif _now in ("executing", "executed", "failed"):
    print(f"approved: recorded; a tick has already picked the approval up (the row is {{_now}} now)")
elif _now == "expired" or not _still_live:
    # ran out as it was written; a tick's sweep may already have turned the row ``expired``
    print(f"approved: recorded, but the approval expired at {{_expires}} before a tick could run: no tick will execute it. "
          "A new approval is opened when the action is proposed again.")
elif _is_repair:
    print("approved: the next scheduled heartbeat tick (within 30 minutes) re-checks it through the gate and writes the runbook row."
          + _until)
else:
    print(f"approved: the external actuator's next --apply run re-checks it through the gate and executes the {{_kind}} on {{_target}} "
          "(only when NS_APPROVERS is set where the actuator runs and names you)." + _until)
'''


def cells(ops: str, approval_id: str = "") -> list[dict]:
    if approval_id and not re.fullmatch(r"[0-9a-f]{16}", approval_id):
        raise ValueError(f"approval id must be 16 hex characters, as the ledger writes it: {approval_id!r}")

    def md(text: str) -> dict:
        return {"cell_type": "markdown", "metadata": {}, "source": text}

    def code(text: str) -> dict:
        return {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": text}

    def q(sql: str, n: int = 20) -> dict:
        return code('spark.sql("""' + sql + '""").show(' + str(n) + ', truncate=False)')

    pending = (
        f"SELECT a.approval_id, get_json_object(a.action_json, '$.kind') AS kind, get_json_object(a.action_json, '$.target') AS target,{NL}"
        f"       d.verdict, d.diff_rows, d.model, a.requested_at, a.expires_at, a.note{NL}"
        f"FROM {ops}.approvals a LEFT JOIN {ops}.repair_drafts d ON d.approval_id = a.approval_id{NL}"
        f"WHERE a.status = 'pending' ORDER BY a.requested_at"
    )
    intro = (
        "# Night Shift - approvals" + NL + NL +
        "What the agent drafted overnight and proved by replay, waiting for a person. The scheduled job opens one kind of "
        "row, a `statement_repair` the policy gate quarantined: a replacement MERGE that graded replay_safe under late, "
        "duplicate, out-of-order, retried and corrected deliveries, where the original did not." + NL + NL +
        "Approving a `statement_repair` does not change anyone's job. The next scheduled heartbeat tick re-evaluates the "
        "approval through the same gate (the verdict must still be fresh) and writes the draft as a runbook row with your name on it." + NL + NL +
        "**Check the `kind` column.** If the optional external actuator is used, it opens its approvals in the same table: "
        "`cluster_update`, `cluster_stop`, `job_disable`, `job_update_schedule`. Those are control-plane actions with no replay "
        "evidence. Approving one lets the actuator's next `--apply` run stop or resize the cluster, or change or disable the job "
        "(it runs only when `NS_APPROVERS` is set where the actuator runs and names you). The Decide cell refuses to approve such a row "
        "unless you put that row's approval id in `ALLOW_CONTROL_PLANE_FOR` there. The switch is for that one approval: "
        "a value left in the saved notebook allows no other, and stays valid for that one until it is decided."
    )
    after = "## 4. After the next tick" + NL + NL + "The runbook row carries who approved it and when, and the draft as its procedure."
    return [
        md(intro),
        code(PARAM.format(approval_id=approval_id)),                       # code 0
        md("## 1. Pending" + NL + NL + "`kind` says what approving allows: a `statement_repair` writes a runbook row; any other kind "
           "is a control-plane action of the external actuator (its `note` carries the rule and the reason; `verdict` is empty)."),
        q(pending),                                                        # code 1
        md("## 2. The evidence: original and draft, same hazards, same table"),
        code(EVIDENCE.format(ops=ops)),                                    # code 2
        code(DRAFT_TEXT.format(ops=ops)),                                  # code 3
        md("## 3. Decide"),
        code(DECIDE.format(ops=ops, approval_id=approval_id)),            # code 4
        md(after),
        q(f"SELECT approved_at, approved_by, label, title, provenance, procedure FROM {ops}.runbooks ORDER BY approved_at DESC", 10),  # code 5
        q(f"SELECT approval_id, status, approved_by, approved_at, note FROM {ops}.approvals ORDER BY requested_at DESC", 10),         # code 6
    ]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", default="Shared/nightshift/NightShift_Approvals.ipynb")
    ap.add_argument("--approval-id", default="", help="pre-fill the first cell with this pending approval id")
    ap.add_argument("--ops", default=os.environ.get("NS_OPS", "default.nightshift_ops"),
                    help="ledger location (catalog.schema) templated into every cell; default NS_OPS or default.nightshift_ops")
    ap.add_argument("--out", default="", help="write the notebook to this local .ipynb file instead of saving it to the workspace (no client needed)")
    args = ap.parse_args()
    nb = {"cells": cells(args.ops, args.approval_id), "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3"}},
          "nbformat": 4, "nbformat_minor": 5}
    if args.out:
        pathlib.Path(args.out).write_text(json.dumps(nb, indent=1), encoding="utf-8")
        print("notebook written:", args.out)
        return 0
    io = AidpIO(Env(), dry_run=True)
    try:
        res = io.client.nb_save_notebook(args.path, nb)
        print("notebook saved:", args.path, json.dumps(res, default=str)[:160])
    finally:
        io.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
