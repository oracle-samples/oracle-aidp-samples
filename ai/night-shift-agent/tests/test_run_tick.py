"""scripts/run_tick.py --resume: the person running the actuator lets it leave ``paused``. Offline runs on a state file
in a temporary directory. No platform calls."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOW = "2026-11-28T03:07:00+00:00"
NEXT_TICK = "2026-11-28T03:37:00+00:00"
# an actuator the budget paused, whose budget has since read recovered for three ticks (offline, the budget is the cached one)
PAUSED_STATE = {
    "prev_tier": "paused", "pending_tier": "high", "pending_ticks": 3,
    "last_known_budget": {"remaining_pct": 99.0, "projected_overrun_pct": 0.0, "llm_remaining_pct": 100.0,
                          "as_of": "2026-11-28T02:30:00+00:00"},
}


def _load_script():
    spec = importlib.util.spec_from_file_location("ns_run_tick", ROOT / "scripts" / "run_tick.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _state_file(tmp_path: Path, state: dict) -> Path:
    path = tmp_path / "kv.json"
    path.write_text(json.dumps(state), encoding="utf-8")
    return path


def _run(capsys, *argv: str, now: str = NOW) -> dict:
    assert _load_script().main(["--offline", "--now", now, *argv]) == 0
    return json.loads(capsys.readouterr().out)


def test_without_resume_the_paused_actuator_stays_paused_and_the_report_says_how_to_resume(tmp_path, capsys):
    path = _state_file(tmp_path, PAUSED_STATE)

    report = _run(capsys, "--state-file", str(path))

    assert report["tier"] == "paused"
    assert any("run_tick.py --resume" in n for n in report["notes"])
    assert json.loads(path.read_text(encoding="utf-8"))["prev_tier"] == "paused"


def test_resume_lets_the_paused_actuator_leave(tmp_path, capsys):
    path = _state_file(tmp_path, PAUSED_STATE)

    report = _run(capsys, "--state-file", str(path), "--resume")

    assert report["tier"] == "high" and report["prev_tier"] == "paused"
    state = json.loads(path.read_text(encoding="utf-8"))
    assert state["prev_tier"] == "high" and state["resume_approved"] is False


def test_a_resume_given_one_tick_early_stays_in_the_state_file_and_the_next_run_uses_it(tmp_path, capsys):
    path = _state_file(tmp_path, {**PAUSED_STATE, "pending_tier": None, "pending_ticks": 0})

    early = _run(capsys, "--state-file", str(path), "--resume")
    kept = json.loads(path.read_text(encoding="utf-8"))
    later = _run(capsys, "--state-file", str(path), now=NEXT_TICK)

    assert early["tier"] == "paused" and kept["prev_tier"] == "paused" and kept["resume_approved"] is True
    assert later["tier"] == "high"
    assert json.loads(path.read_text(encoding="utf-8"))["resume_approved"] is False


def test_offline_runs_on_one_state_file_count_one_budget_check_per_half_hour(tmp_path, capsys):
    """--offline and --no-store record no tick, so nothing stops a second run in the same half hour. It still counts
    as one check: the half hour of the last counted check is in the state file."""
    path = _state_file(tmp_path, {**PAUSED_STATE, "pending_tier": None, "pending_ticks": 0})

    first = _run(capsys, "--state-file", str(path), "--resume")
    again = _run(capsys, "--state-file", str(path))
    later = _run(capsys, "--state-file", str(path), now=NEXT_TICK)

    assert [first["tier"], again["tier"], later["tier"]] == ["paused", "paused", "high"]
    assert any("this half hour's budget check is already counted" in n for n in again["notes"])


def test_a_now_given_with_another_utc_offset_is_the_same_half_hour(tmp_path, capsys):
    path = _state_file(tmp_path, {**PAUSED_STATE, "pending_tier": None, "pending_ticks": 0})

    first = _run(capsys, "--state-file", str(path), "--resume")                          # 03:07 UTC
    again = _run(capsys, "--state-file", str(path), now="2026-11-28T04:09:00+01:00")     # 03:09 UTC

    assert [first["tier"], again["tier"]] == ["paused", "paused"]
    assert json.loads(path.read_text(encoding="utf-8"))["tier_window"] == "2026-11-28T03:00:00+00:00"


@pytest.mark.parametrize("mode", ["--offline", "--no-store"])
def test_resume_is_refused_where_the_run_has_no_state_file_to_act_on(mode):
    """--offline and --no-store keep the state in memory unless --state-file names one: a resume there would say
    "not paused" about an actuator it never looked at."""
    with pytest.raises(SystemExit) as stopped:
        _load_script().main([mode, "--resume"])

    assert "--state-file" in str(stopped.value)


def test_a_run_is_refused_while_another_run_holds_the_state_file(tmp_path, monkeypatch, capsys):
    """Two runs on one state file do not overlap. The second waits (NS_STATE_WAIT_S, here no time at all) and is then
    refused, having read and written nothing."""
    from nightshift.actuator import FileKV

    monkeypatch.setenv("NS_STATE_WAIT_S", "0")
    path = _state_file(tmp_path, PAUSED_STATE)
    before = path.read_text(encoding="utf-8")

    with FileKV(path).hold():
        code = _load_script().main(["--offline", "--now", NOW, "--state-file", str(path)])

    said = capsys.readouterr()
    assert code == 75 and said.out == "" and "not run: another actuator run holds the state file" in said.err
    assert path.read_text(encoding="utf-8") == before
    assert _load_script().main(["--offline", "--now", NOW, "--state-file", str(path)]) == 0


def test_the_script_leaves_the_clock_to_the_tick_unless_now_is_given(tmp_path, monkeypatch, capsys):
    """A run that waits for another one to let go of the state must tick the half hour it starts in. The tick reads
    the clock once it holds the state, so the script passes no time of its own."""
    from datetime import datetime, timezone

    from nightshift import actuator

    seen, real = [], actuator.tick
    monkeypatch.setattr(actuator, "tick", lambda *a, **kw: (seen.append(kw["now"]), real(*a, **kw))[1])
    path = _state_file(tmp_path, PAUSED_STATE)

    assert _load_script().main(["--offline", "--state-file", str(path)]) == 0
    assert _load_script().main(["--offline", "--state-file", str(path), "--now", NOW]) == 0
    capsys.readouterr()

    assert seen == [None, datetime(2026, 11, 28, 3, 7, tzinfo=timezone.utc)]


def test_a_state_file_that_cannot_be_locked_ends_the_script_with_what_to_do(tmp_path, monkeypatch):
    import errno
    import fcntl

    monkeypatch.setattr(fcntl, "flock", lambda fd, op: (_ for _ in ()).throw(OSError(errno.ENOLCK, "No locks available")))
    path = _state_file(tmp_path, PAUSED_STATE)

    with pytest.raises(SystemExit, match="not run: the state file .* cannot be locked.*NS_STATE_LOCK=off"):
        _load_script().main(["--offline", "--now", NOW, "--state-file", str(path)])


def test_the_scripts_offline_store_says_it_is_not_the_ledger():
    """--offline and --no-store put a store that holds nothing in the ledger's place; it lives in the time the tick is
    told, where the live ledger is held to its own clock."""
    from nightshift import ledger

    mod = _load_script()

    assert ledger.ledger_is_live(mod._MemoryStore()) is False and ledger.ledger_is_live(object()) is True
