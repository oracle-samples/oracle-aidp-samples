"""Pins for the OpenAI Responses adapter (scripts/openai_model.py).

The Codex bundle routes model calls through OpenAIModelCompatClient, which
answers the Anthropic `messages.create` surface. These tests pin the v0.3.0
contract points the forward-port added: system-as-blocks, cache_control
stripping, dict text/tool_result conversion, output_config -> reasoning
effort, cached-token usage mapping, and transport-error translation."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import pytest

import openai_model as om


def test_system_blocks_join_and_drop_cache_control():
    system = [
        {"type": "text", "text": "part one", "cache_control": {"type": "ephemeral"}},
        {"type": "text", "text": "part two"},
    ]
    assert om._system_text(system) == "part one\n\npart two"
    assert om._system_text("plain") == "plain"
    assert om._system_text(None) is None


def test_convert_content_handles_dict_text_and_tool_result_lists():
    out = om.CompatMessages._convert_content([
        {"type": "text", "text": "hello", "cache_control": {"type": "ephemeral"}},
        {"type": "tool_result", "tool_use_id": "t1",
         "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]},
        {"type": "thinking", "thinking": "internal"},
    ])
    assert out[0] == {"type": "output_text", "text": "hello"}
    assert out[1] == {"type": "function_call_output", "call_id": "t1", "output": "ab"}
    assert len(out) == 2  # thinking dropped


def test_user_text_blocks_never_become_str_dict():
    msgs = om.CompatMessages._convert_messages([
        {"role": "user", "content": [{"type": "text", "text": "ask", "cache_control": {"type": "ephemeral"}}]},
    ])
    assert msgs == [{"role": "user", "content": "ask"}]


def test_create_maps_output_config_effort_and_absorbs_thinking(monkeypatch):
    seen = {}
    def fake_responses_create(**kw):
        seen.update(kw)
        class R:
            output = []
            output_text = "ok"
            usage = None
        return R()
    monkeypatch.setattr(om, "responses_create", fake_responses_create)
    client = om.OpenAIModelCompatClient(api_key="k")
    resp = client.messages.create(
        model="gpt-5.5", max_tokens=100,
        system=[{"type": "text", "text": "sys", "cache_control": {"type": "ephemeral"}}],
        messages=[{"role": "user", "content": "hi"}],
        output_config={"effort": "low"},
        thinking={"type": "adaptive"},
    )
    assert seen["effort"] == "low"
    assert seen["model"] == "gpt-5.5"
    assert seen["instructions"] == "sys"
    assert resp.content[0].text == "ok"
    assert resp.stop_reason == "end_turn"


def test_usage_maps_cached_tokens():
    class Details:
        cached_tokens = 7
    class U:
        input_tokens = 10
        output_tokens = 3
        input_tokens_details = Details()
    class R:
        output = []
        output_text = "x"
        usage = U()
    resp = om.CompatResponse(R())
    assert resp.usage.input_tokens == 3   # uncached = total(10) - cached(7)
    assert resp.usage.cache_read_input_tokens == 7
    assert resp.usage.cache_creation_input_tokens == 0


def test_transport_errors_translate_to_anthropic_types():
    openai = pytest.importorskip("openai")
    anthropic = pytest.importorskip("anthropic")
    import httpx
    req = httpx.Request("POST", "https://api.openai.com/v1/responses")
    out = om._translate_error(openai.APIConnectionError(message="boom", request=req))
    assert isinstance(out, anthropic.APIConnectionError)
    out = om._translate_error(openai.APITimeoutError(request=req))
    assert isinstance(out, anthropic.APITimeoutError)
    plain = ValueError("x")
    assert om._translate_error(plain) is plain


def test_incomplete_response_maps_to_max_tokens():
    class R:
        output = []
        output_text = "partial PASS:"
        usage = None
        status = "incomplete"
    resp = om.CompatResponse(R())
    assert resp.stop_reason == "max_tokens"


def test_reasoning_only_reply_yields_empty_text_not_indexerror():
    """A reply whose only output item is reasoning (budget exhausted
    mid-reasoning) must still expose content[0].text — single-shot engine
    callers index it directly (review #184 should-fix 3)."""
    class _Reasoning:
        type = "reasoning"
        id = "rs_1"
        encrypted_content = "opaque"
    class R:
        output = [_Reasoning()]
        output_text = ""
        usage = None
        status = "incomplete"
    resp = om.CompatResponse(R())
    assert resp.stop_reason == "max_tokens"  # truncation stays visible
    assert len(resp.content) == 1
    assert resp.content[0].type == "text"
    assert resp.content[0].text == ""  # honest empty facade, no crash


def _reasoning_only_incomplete():
    class _Reasoning:
        type = "reasoning"
        id = "rs_1"
        encrypted_content = "opaque"
    class R:
        output = [_Reasoning()]
        output_text = ""
        usage = None
        status = "incomplete"
    return R()


def test_no_tools_truncated_before_text_raises_not_empty_answer(monkeypatch):
    """A single-shot (no-tools) call that is truncated before any text must
    FAIL LOUDLY: callers like migrate_validate read content[0].text without
    checking stop_reason, so an empty facade would be saved as an empty 'fix'
    or cached as a finished analysis (review #184 round 4, item 5)."""
    monkeypatch.setattr(om, "responses_create", lambda **kw: _reasoning_only_incomplete())
    with pytest.raises(RuntimeError, match="truncated before any text"):
        om.OpenAIModelCompatClient(api_key="k").messages.create(
            model="gpt-5.5", max_tokens=64,
            messages=[{"role": "user", "content": "x"}])


def _usage_ns(inp=7, out=3):
    from types import SimpleNamespace as NS
    return NS(input_tokens=inp, output_tokens=out,
              cache_read_input_tokens=0, cache_creation_input_tokens=0)


def test_monitor_truncation_defaults_to_notebook_specific(monkeypatch):
    """The failure monitor is advisory: a reply truncated before any text must
    not end the task as ERROR (round-5 regression catch) — it defaults to the
    non-escalating verdict."""
    import asyncio
    import job_migrate as jm

    def _boom(*a, **k):
        raise om.TruncatedBeforeTextError("truncated before any text", usage=_usage_ns())

    monkeypatch.setattr(jm, "call_opus", _boom)
    verdict, diagnosis = asyncio.run(
        jm.monitor_analyze_failures(["err1", "err2"], "/Workspace/nb.ipynb"))
    assert verdict == "notebook_specific"
    assert "truncated" in diagnosis


def test_call_opus_records_usage_when_truncated(monkeypatch):
    """The spent tokens of a truncated reply must reach the usage ledger even
    though the call raises (round-5: the discarded response never reached the
    ledger)."""
    from types import SimpleNamespace as NS
    import agent_migrate as am

    recorded = []
    monkeypatch.setattr(am, "_record_usage", lambda *a, **k: recorded.append(a))

    class _Stream:
        def __enter__(self):
            raise om.TruncatedBeforeTextError("truncated before any text",
                                              usage=_usage_ns())

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(am, "claude",
                        lambda: NS(messages=NS(stream=lambda **k: _Stream())))
    with pytest.raises(om.TruncatedBeforeTextError):
        am.call_opus("sys", "user", max_tokens=100)
    assert recorded and recorded[0][1].input_tokens == 7


def test_forced_final_truncation_returns_empty_and_records_usage(monkeypatch):
    """The forced-final (no-tools) turn keeps its old contract when truncated
    before any text: return no text instead of failing the cell, with the
    spent tokens recorded (round-5 item 2)."""
    import asyncio
    from types import SimpleNamespace as NS
    import agent_migrate as am

    def _create(**kwargs):
        if not kwargs.get("tools"):
            raise om.TruncatedBeforeTextError("truncated before any text",
                                              usage=_usage_ns())
        return NS(content=[NS(type="tool_use", name="run_on_cluster", id="t1",
                              input={})],
                  stop_reason="tool_use",
                  usage=NS(input_tokens=10, output_tokens=5,
                           cache_read_input_tokens=0, cache_creation_input_tokens=0))

    monkeypatch.setattr(am, "claude", lambda: NS(messages=NS(create=_create)))
    monkeypatch.setattr(am, "_format_history_context", lambda: "")

    async def _tool(name, args, **kwargs):
        return "ok"

    monkeypatch.setattr(am, "_handle_tool_call", _tool)
    text, usage = asyncio.run(am.call_opus_with_tools(
        "sys", "user", max_tool_rounds=0, require_end_turn=True))
    assert text == ""
    assert usage["input"] == 17 and usage["output"] == 8  # truncated turn counted


def test_tools_call_keeps_empty_facade_for_truncated_reasoning(monkeypatch):
    """With tools present the agentic loop checks stop_reason itself — the
    adapter returns the honest empty facade instead of raising."""
    monkeypatch.setattr(om, "responses_create", lambda **kw: _reasoning_only_incomplete())
    resp = om.OpenAIModelCompatClient(api_key="k").messages.create(
        model="gpt-5.5", max_tokens=64,
        messages=[{"role": "user", "content": "x"}],
        tools=[{"name": "t", "description": "", "input_schema": {"type": "object"}}])
    assert resp.stop_reason == "max_tokens"
    assert resp.content[0].text == ""


def test_insufficient_quota_fails_fast_not_retried():
    """429 insufficient_quota is an exhausted account, not a transient rate
    limit: it must translate to a non-retried type whose message no longer
    carries the engine retry matcher's markers (review #184 should-fix 4)."""
    openai = pytest.importorskip("openai")
    anthropic = pytest.importorskip("anthropic")
    import httpx
    req = httpx.Request("POST", "https://api.openai.com/v1/responses")
    resp429 = httpx.Response(429, request=req)
    e = openai.RateLimitError(
        "Error code: 429 - {'error': {'message': 'You exceeded your current "
        "quota, please check your plan and billing details.', 'type': "
        "'insufficient_quota', 'code': 'insufficient_quota'}}",
        response=resp429, body=None)
    out = om._translate_error(e)
    assert isinstance(out, anthropic.PermissionDeniedError)
    assert "insufficient_quota" in str(out)
    assert "Error code: 429" not in str(out)   # engine 429-retry marker
    assert "rate_limit_error" not in str(out)  # engine 429-retry marker

    # A genuine transient rate limit stays untranslated so the engine's
    # bounded 429 backoff still fires.
    e2 = openai.RateLimitError(
        "Error code: 429 - {'error': {'message': 'Rate limit reached', "
        "'type': 'requests', 'code': 'rate_limit_exceeded'}}",
        response=resp429, body=None)
    assert om._translate_error(e2) is e2


def test_usage_meters_are_disjoint():
    class Details:
        cached_tokens = 60
    class U:
        input_tokens = 100
        output_tokens = 5
        input_tokens_details = Details()
    class R:
        output = []
        output_text = "x"
        usage = U()
    resp = om.CompatResponse(R())
    assert resp.usage.input_tokens == 40          # uncached only
    assert resp.usage.cache_read_input_tokens == 60
    # billed sum per engine ledger = uncached + cache_read + cache_write + output
    assert 40 + 60 + 0 + 5 == 105


def test_client_never_mutates_openai_env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-right")
    om._EXPLICIT_API_KEY = None
    om.OpenAIModelCompatClient(api_key="sk-ant-wrong-provider-key")
    import os
    assert os.environ["OPENAI_API_KEY"] == "sk-right"
    om._EXPLICIT_API_KEY = None  # reset module state for other tests


class _Reasoning:
    type = "reasoning"
    id = "rs_1"
    encrypted_content = "enc"


class _Call:
    type = "function_call"
    name = "run_sql"
    arguments = "{}"
    call_id = "c1"
    id = "fc_1"


def test_reasoning_rides_on_the_tool_use_block():
    class R:
        output = [_Reasoning(), _Call()]
        output_text = ""
        usage = None
    resp = om.CompatResponse(R())
    kinds = [b.type for b in resp.content]
    assert kinds == ["tool_use"]            # never a leading thinking block
    assert resp.content[0].preceding_items and resp.content[0].preceding_items[0].type == "reasoning"
    replay = om.CompatMessages._convert_messages([
        {"role": "assistant", "content": resp.content},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "c1", "content": "ok"}]},
    ])
    # raw reasoning item immediately precedes the RAW function_call item (ids intact)
    r_idx = next(i for i, x in enumerate(replay) if getattr(x, "type", None) == "reasoning")
    assert getattr(replay[r_idx + 1], "type", None) == "function_call"
    assert getattr(replay[r_idx + 1], "id", None) == "fc_1"
    assert any(isinstance(x, dict) and x.get("type") == "function_call_output" for x in replay)


def test_reasoning_then_message_keeps_text_first():
    class _C:
        type = "output_text"
        text = "the answer"
    class Msg:
        type = "message"
        content = [_C()]
    class R:
        output = [_Reasoning(), Msg()]
        output_text = "the answer"
        usage = None
    resp = om.CompatResponse(R())
    assert resp.content[0].type == "text"
    assert resp.content[0].text == "the answer"


def test_requests_are_stateless_with_encrypted_reasoning(monkeypatch):
    seen = {}
    class FakeResponses:
        def create(self, **kw):
            seen.update(kw)
            class R:
                output = []
                output_text = "ok"
                usage = None
            return R()
    class FakeClient:
        responses = FakeResponses()
        def with_options(self, **kw):
            return self
    monkeypatch.setattr(om, "_CLIENT", FakeClient())
    om.responses_create(instructions=None, input=[], max_tokens=10)
    assert seen["store"] is False
    assert seen["include"] == ["reasoning.encrypted_content"]
    om._CLIENT = None


def test_effort_max_clamps_to_xhigh(monkeypatch):
    seen = {}
    def fake(**kw):
        seen.update(kw)
        class R:
            output = []
            output_text = "ok"
            usage = None
        return R()
    monkeypatch.setattr(om, "responses_create", fake)
    om.OpenAIModelCompatClient(api_key="k").messages.create(
        model="gpt-5.5", messages=[{"role": "user", "content": "x"}],
        output_config={"effort": "max"})
    assert seen["effort"] == "max"  # clamped inside responses_create
    assert om._clamp_effort("max") == "xhigh"
    assert om._clamp_effort("low") == "low"


def test_error_translation_overflow_and_5xx():
    openai = pytest.importorskip("openai")
    anthropic = pytest.importorskip("anthropic")
    import httpx
    req = httpx.Request("POST", "https://api.openai.com/v1/responses")
    resp400 = httpx.Response(400, request=req)
    e = openai.BadRequestError("This model's maximum context length is exceeded",
                               response=resp400, body=None)
    out = om._translate_error(e)
    assert isinstance(out, anthropic.BadRequestError) and "prompt is too long" in str(out)
    resp503 = httpx.Response(503, request=req)
    e = openai.InternalServerError("upstream connect error", response=resp503, body=None)
    out = om._translate_error(e)
    assert isinstance(out, anthropic.InternalServerError) and "overloaded_error" in str(out)


def test_mixed_response_replays_in_native_order():
    """reasoning -> commentary message -> function_call must replay in that
    order with raw items (ids/phase intact), not text-first."""
    class _C2:
        type = "output_text"
        text = "let me check"
    class _Msg:
        type = "message"
        id = "msg_1"
        phase = "commentary"
        content = [_C2()]
    class R:
        output = [_Reasoning(), _Msg(), _Call()]
        output_text = "let me check"
        usage = None
    resp = om.CompatResponse(R())
    assert [b.type for b in resp.content] == ["text", "tool_use"]
    assert resp.content[0].text == "let me check"      # legacy facade intact
    replay = om.CompatMessages._convert_messages([
        {"role": "assistant", "content": resp.content},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "c1", "content": "ok"}]},
    ])
    kinds = [getattr(x, "type", None) if not isinstance(x, dict) else x.get("type") for x in replay]
    r, m, f = kinds.index("reasoning"), kinds.index("message"), kinds.index("function_call")
    assert r < m < f, kinds                             # native order
    assert getattr(replay[m], "id", None) == "msg_1"    # id preserved
    assert getattr(replay[m], "phase", None) == "commentary"


def test_multipart_message_replays_exactly_once():
    class _A:
        type = "output_text"
        text = "part A"
    class _B:
        type = "output_text"
        text = "part B"
    class _Msg:
        type = "message"
        id = "msg_2"
        content = [_A(), _B()]
    class R:
        output = [_Reasoning(), _Msg(), _Call()]
        output_text = "part Apart B"
        usage = None
    resp = om.CompatResponse(R())
    texts = [b.text for b in resp.content if b.type == "text"]
    assert texts == ["part A", "part B"]   # facade keeps every part
    replay = om.CompatMessages._convert_messages([
        {"role": "assistant", "content": resp.content},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "c1", "content": "ok"}]},
    ])
    msg_ids = [getattr(x, "id", None) for x in replay if getattr(x, "type", None) == "message"]
    assert msg_ids == ["msg_2"], msg_ids   # the native message exactly once
    kinds = [getattr(x, "type", None) if not isinstance(x, dict) else x.get("type") for x in replay]
    assert kinds.index("reasoning") < kinds.index("message") < kinds.index("function_call")
