"""Wave 2B tests: expanded notice classification, resume self-healing, max_tokens continue, lifecycle hooks, and permission guards."""

from __future__ import annotations

from contextlib import nullcontext
import importlib
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from types import SimpleNamespace
from unittest.mock import patch


PLUGIN_ROOT = Path(__file__).resolve().parent.parent
_PKG_NAME = "agy_acp_spike_wave2b_pkg"


def _load_plugin_pkg():
    if _PKG_NAME not in sys.modules:
        pkg = types.ModuleType(_PKG_NAME)
        pkg.__path__ = [str(PLUGIN_ROOT)]
        pkg.__package__ = _PKG_NAME
        sys.modules[_PKG_NAME] = pkg
    return sys.modules[_PKG_NAME]


_PKG = _load_plugin_pkg()
acp_client = importlib.import_module(f"{_PKG_NAME}.core.acp_client")
adapter = importlib.import_module(f"{_PKG_NAME}.core.adapter")
host_context = importlib.import_module(f"{_PKG_NAME}.core.host_context")
host_tools = importlib.import_module(f"{_PKG_NAME}.core.host_tools")
account_runtime = importlib.import_module(f"{_PKG_NAME}.accounts.account_runtime")
activity_mod = importlib.import_module(f"{_PKG_NAME}.features.activity")


class _FakeDB:
    def __init__(self):
        self.configs: dict[str, dict] = {}

    def get_session_model_config_value(self, session_id: str, key: str):
        return (self.configs.get(session_id) or {}).get(key)

    def patch_session_model_config(self, session_id: str, patch_dict: dict):
        self.configs.setdefault(session_id, {}).update(patch_dict)


class _FakeResumeClient:
    def __init__(self, *, resume_exc=None, new_fail_once=False):
        self.cwd = "/tmp"
        self.requests: list[tuple[str, dict]] = []
        self._resume_exc = resume_exc
        self._new_fail_once = new_fail_once
        self._new_calls = 0

    def initialize(self, client_capabilities=None):
        return {
            "agentCapabilities": {
                "_meta": {"antigravity": {"systemPrompt": {"append": True}}},
            },
            "agentInfo": {"name": "Antigravity ACP Server", "version": "1.5.20"},
        }

    def request(self, method, params, handle=None, tick=None, timeout=None, **kw):
        self.requests.append((method, dict(params)))
        if method == "session/resume":
            if self._resume_exc is not None:
                raise self._resume_exc
            return {
                "sessionId": params["sessionId"],
                "models": {"currentModelId": "m-default"},
            }
        if method == "session/new":
            self._new_calls += 1
            if self._new_fail_once and self._new_calls == 1:
                raise acp_client.RpcFailure(
                    "session/new",
                    {"code": -32603, "message": "database was initialized by another opener"},
                )
            return {
                "sessionId": "sid-recreated-1",
                "models": {"currentModelId": "m-default"},
            }
        if method == "session/prompt":
            on_sending = kw.get("on_sending")
            if callable(on_sending):
                on_sending()
            return {"stopReason": "end_turn"}
        return {}

    def alive(self):
        return False

    def close(self):
        return None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None


class TestExpandedNoticeClassification(unittest.TestCase):
    def test_official_notices_classified_without_leaking_text(self):
        cases = (
            (["\u26a0 RESOURCE_EXHAUSTED", ": daily quota hit"], "quota_exhausted"),
            (["RESOURCE_EXHAUSTED", " (code 429)"], "quota_exhausted"),
            (["Error: RESOURCE_EXHAUSTED", ": quota exhausted"], "quota_exhausted"),
            (["Quota ", "exceeded for this model."], "quota_exhausted"),
            (["\u26a0 High traffic", ", please try again later."], "rate_limited"),
            (["429 ", "Too Many Requests"], "rate_limited"),
            (["HTTP ", "429"], "rate_limited"),
            (["Rate limit ", "exceeded"], "rate_limited"),
            (["Too Many Requests", ": slow down"], "rate_limited"),
            (["\u26a0 Network ", "error: ECONNRESET"], "transient_network"),
            (["API error (attempt 2)", ": upstream 503"], "transient_network"),
            (["\u26a0 API error (attempt 1): ", "socket hang up"], "transient_network"),
            (["connection lost", ": EOF"], "transient_network"),
            (
                ["Agent connection was lost and could not be re-established: Failed to rebuild agent: ", "EOF"],
                "transient_network",
            ),
            (["\u26a0 Verification Required"], "verification_required"),
            (["\u26a0 UNAUTHENTICATED (code 401): ", "token expired"], "auth"),
            (["API key not valid. ", "Please pass a valid API key."], "auth"),
        )
        for chunks, expected_code in cases:
            emitted: list[str] = []
            ev = acp_client._Events(SimpleNamespace(), None, emitted.append, None)
            for ch in chunks:
                ev._handle_message_chunk(ch)
            err = ev.finalize_reply("end_turn")
            self.assertIsNotNone(err, f"expected notice for {chunks!r}")
            self.assertEqual(ev.error_code, expected_code, f"wrong code for {chunks!r}")
            self.assertEqual(emitted, [], f"notice leaked prose for {chunks!r}")
            self.assertEqual(ev.pieces, [])

    def test_normal_prose_never_stalls_or_misclassifies(self):
        prose_cases = (
            ["\u26a0 ", "注意检查配置文件。"],
            ["\u26a0 ", "Network latency is normal across all regions."],
            ["High traffic ", "slows downtown buses."],
            ["RESOURCE_EXHAUSTED ", "is a gRPC status code."],
            ["API ", "design principles for local relays."],
            ["429 ", "is the HTTP status code for rate limiting."],
            ["Rate limit", "ing uses a token bucket algorithm."],
            ["Rate limit ", "exceeded in distributed systems is handled by backoff."],
            ["Quota ", "allocation runs every hour."],
            ["Connection ", "pooling improves throughput."],
            ["Connection ", "lost in translation."],
        )
        for chunks in prose_cases:
            emitted: list[str] = []
            ev = acp_client._Events(SimpleNamespace(), None, emitted.append, None)
            for ch in chunks:
                ev._handle_message_chunk(ch)
            self.assertEqual("".join(emitted), "".join(chunks), f"prose stalled: {chunks!r}")
            self.assertIsNone(ev.finalize_reply("end_turn"), f"prose misclassified: {chunks!r}")
            self.assertIsNone(ev.error_code)

        # Bare "429" without HTTP/⚠/Too Many Requests must not be misclassified as rate_limited
        emitted_429: list[str] = []
        ev_429 = acp_client._Events(SimpleNamespace(), None, emitted_429.append, None)
        ev_429._handle_message_chunk("429")
        self.assertIsNone(ev_429.finalize_reply("end_turn"))
        self.assertIsNone(ev_429.error_code)
        self.assertEqual(emitted_429, ["429"])

    def test_safe_stderr_tags_include_rate_and_quota_markers(self):
        hints = acp_client._safe_stderr_hints(
            "RESOURCE_EXHAUSTED high traffic rate limit too many requests https://secret.example?token=ABC"
        )
        for tag in ("resource_exhausted", "high traffic", "rate limit", "too many requests"):
            self.assertIn(tag, hints)
        self.assertNotIn("ABC", hints)
        self.assertNotIn("secret.example", hints)

    def test_chat_turn_returns_structured_error_code(self):
        class _NoticeClient(_FakeResumeClient):
            def __init__(self, msg):
                super().__init__()
                self._msg = msg

            def request(self, method, params, handle=None, tick=None, timeout=None, **kw):
                if method == "session/prompt":
                    kw["on_sending"]()
                    handle({
                        "method": "session/update",
                        "params": {
                            "sessionId": params["sessionId"],
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": {"type": "text", "text": self._msg},
                            },
                        },
                    })
                    return {"stopReason": "end_turn"}
                return super().request(method, params, handle=handle, tick=tick, timeout=timeout, **kw)

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(acp_client, "_before_prompt_watermark", create=True, return_value=-1):
                pass
            res = acp_client.chat_turn(
                text="hello",
                cwd=tmp,
                connection_factory=lambda *a, **k: _NoticeClient("\u26a0 RESOURCE_EXHAUSTED: secret_token_xyz limit reached"),
            )
            self.assertEqual(res["stop_reason"], "error")
            self.assertEqual(res["error_code"], "quota_exhausted")
            self.assertEqual(res["text"], "")
            self.assertNotIn("secret_token_xyz", res["error"])
            self.assertIn("RESOURCE_EXHAUSTED", res["error"])


class TestResumeFallbackAndReplay(unittest.TestCase):
    def test_open_falls_back_to_session_new_on_32002_and_missing_phrases(self):
        for err_obj in (
            {"code": -32002, "message": "session missing"},
            {"code": -32000, "message": "Unknown session id"},
            {"code": -32000, "message": "Session does not exist"},
        ):
            client = _FakeResumeClient(
                resume_exc=acp_client.RpcFailure("session/resume", err_obj),
                new_fail_once=True,
            )
            events = acp_client._Events(client, None, None, None)
            seen_sids: list[str] = []
            sid, _, opened = acp_client._open(
                client, events, "stale-sid", on_session=seen_sids.append
            )
            self.assertEqual(sid, "sid-recreated-1")
            self.assertEqual(seen_sids, ["sid-recreated-1"])
            self.assertTrue(opened["resumed_fallback"])
            methods = [m for m, _ in client.requests]
            self.assertEqual(methods, ["session/resume", "session/new", "session/new"])

    def test_open_re_raises_non_missing_rpc_error(self):
        client = _FakeResumeClient(
            resume_exc=acp_client.RpcFailure("session/resume", {"code": -32603, "message": "internal error"}),
        )
        events = acp_client._Events(client, None, None, None)
        with self.assertRaises(acp_client.RpcFailure):
            acp_client._open(client, events, "stale-sid")

    def test_build_resume_fallback_replay_byte_budget_and_tool_filtering(self):
        history = [
            {"role": "user", "content": "oldest " + ("甲" * 3000)},
            {"role": "tool", "content": "giant tool output " * 2000},
            {"role": "assistant", "content": "failed reply", "_turn_failed": True},
            {"role": "assistant", "content": "hermes-agent fixed the bug"},
            {"role": "user", "content": "latest user message"},
        ]
        replay = host_context.build_resume_fallback_replay(history, max_bytes=1200)
        self.assertTrue(replay)
        self.assertLessEqual(len(replay.encode("utf-8")), 1200)
        self.assertIn("latest user message", replay)
        self.assertNotIn("giant tool output", replay)
        self.assertNotIn("failed reply", replay)
        self.assertNotIn("hermes-agent", replay.lower())

    def test_chat_turn_prepends_replay_only_on_resume_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            replay_calls: list[str] = []
            client_fb = _FakeResumeClient(
                resume_exc=acp_client.RpcFailure("session/resume", {"code": -32002, "message": "not found"})
            )
            res_fb = acp_client.chat_turn(
                text="current ask",
                cwd=tmp,
                session_id="old-sid",
                connection_factory=lambda *a, **k: client_fb,
                on_resume_fallback=lambda new_sid, _opened: (replay_calls.append(new_sid) or "[REPLAY_BLOCK]"),
            )
            self.assertTrue(res_fb["resumed_fallback"])
            self.assertEqual(res_fb["session_id"], "sid-recreated-1")
            self.assertEqual(replay_calls, ["sid-recreated-1"])
            prompt_req = [p for m, p in client_fb.requests if m == "session/prompt"][0]
            self.assertIn("[REPLAY_BLOCK]", prompt_req["prompt"][0]["text"])
            self.assertIn("current ask", prompt_req["prompt"][0]["text"])

            # Bilateral negative: normal resume must NOT call on_resume_fallback or prepend replay
            replay_calls.clear()
            client_ok = _FakeResumeClient()
            res_ok = acp_client.chat_turn(
                text="current ask",
                cwd=tmp,
                session_id="warm-sid",
                connection_factory=lambda *a, **k: client_ok,
                on_resume_fallback=lambda new_sid, _opened: (replay_calls.append(new_sid) or "[REPLAY_BLOCK]"),
            )
            self.assertFalse(res_ok["resumed_fallback"])
            self.assertEqual(replay_calls, [])
            prompt_ok = [p for m, p in client_ok.requests if m == "session/prompt"][0]
            self.assertNotIn("[REPLAY_BLOCK]", prompt_ok["prompt"][0]["text"])

    def test_adapter_wires_resume_fallback_replay_and_updates_saved_sid(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = _FakeDB()
            db.patch_session_model_config(
                "hs-rf",
                {adapter.STATE_KEY: {"session_id": "stale-agy-sid", "cwd": tmp, "provider": "agy-acp", "model": "m", "account_id": "system"}},
            )
            streamed: list[str] = []
            ag = SimpleNamespace(
                _session_db=db,
                provider="agy-acp",
                session_id="hs-rf",
                model="m",
                platform="cli",
                _interrupt_requested=False,
                _fire_stream_delta=streamed.append,
                skip_context_files=True,
            )
            req = SimpleNamespace(
                session_id="hs-rf",
                text="follow up",
                cwd=tmp,
                model="m",
                media=(),
                context=SimpleNamespace(
                    profile_home=tmp,
                    history=[
                        {"role": "user", "content": "prior question"},
                        {"role": "assistant", "content": "prior answer"},
                    ],
                    current_row_id="r2",
                    turn_memory="",
                    user_id="u1",
                ),
            )
            captured_prompts: list[str] = []

            def fake_chat(**kw):
                kw["delivery"]["prompt_sent"] = True
                replay = kw["on_resume_fallback"]("new-agy-sid", {"resumed_fallback": True})
                kw["on_session"]("new-agy-sid")
                full_prompt = f"{replay}\n\n{kw['text']}" if replay else kw["text"]
                captured_prompts.append(full_prompt)
                kw["on_text"]("resumed ok")
                return {
                    "session_id": "new-agy-sid",
                    "text": "resumed ok",
                    "stop_reason": "end_turn",
                    "prompt_sent": True,
                    "pooled": False,
                    "model": "m",
                    "instructions": "meta",
                    "resumed_fallback": True,
                }

            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([])), \
                 patch.object(acp_client, "chat_turn", side_effect=fake_chat):
                out = adapter.run_turn(ag, req)

            self.assertEqual(out["session_id"], "new-agy-sid")
            self.assertEqual(out["final_response"], "resumed ok")
            self.assertIn("prior question", captured_prompts[0])
            self.assertIn("prior answer", captured_prompts[0])
            saved_state = db.get_session_model_config_value("hs-rf", adapter.STATE_KEY)
            self.assertEqual(saved_state["session_id"], "new-agy-sid")
            saved_wm = db.get_session_model_config_value("hs-rf", host_context.CONTEXT_KEY)
            self.assertEqual(saved_wm["session_id"], "new-agy-sid")


class TestMaxTokensAutoContinue(unittest.TestCase):
    def _run_with_sequence(self, seq: list[dict], *, cap: int = 2):
        with tempfile.TemporaryDirectory() as tmp:
            streamed: list[str] = []
            ag = SimpleNamespace(
                _session_db=_FakeDB(),
                provider="agy-acp",
                session_id="hs-mt",
                model="m",
                platform="cli",
                _interrupt_requested=False,
                _fire_stream_delta=streamed.append,
                skip_context_files=True,
            )
            req = SimpleNamespace(
                session_id="hs-mt",
                text="write long output",
                cwd=tmp,
                model="m",
                media=(),
                context=SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )
            calls: list[dict] = []

            def fake_chat(**kw):
                idx = len(calls)
                calls.append(kw)
                item = dict(seq[idx])
                kw["delivery"]["prompt_sent"] = item.get("prompt_sent", True)
                kw["on_session"](item.get("session_id", "sid-mt"))
                if item.get("text"):
                    kw["on_text"](item["text"])
                return item

            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([])), \
                 patch.object(acp_client, "runtime_settings", return_value={"sandbox": True, "max_tokens_auto_continue": cap}), \
                 patch.object(acp_client, "chat_turn", side_effect=fake_chat):
                out = adapter.run_turn(ag, req)
            return out, calls, streamed

    def test_auto_continue_resolves_to_end_turn_and_merges_usage(self):
        out, calls, streamed = self._run_with_sequence([
            {
                "session_id": "sid-mt", "text": "part1 ", "stop_reason": "max_tokens",
                "prompt_sent": True, "pooled": True, "model": "m", "instructions": "meta",
                "turn_usage": {"output_tokens": 100, "generation_seconds": 1.0, "tool_calls": 1},
            },
            {
                "session_id": "sid-mt", "text": "part2", "stop_reason": "end_turn",
                "prompt_sent": True, "pooled": True, "model": "m", "instructions": "meta",
                "turn_usage": {"output_tokens": 40, "generation_seconds": 0.5, "tool_calls": 0},
            },
        ], cap=2)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1]["session_id"], "sid-mt")
        self.assertIn("Continue directly", calls[1]["text"])
        self.assertFalse(out.get("incomplete"))
        self.assertEqual(out["stop_reason"], "end_turn")
        self.assertEqual(out["final_response"], "part1 part2")
        self.assertEqual("".join(streamed), "part1 part2")
        self.assertEqual(out["usage"]["output_tokens"], 140)
        self.assertEqual(out["usage"]["tool_calls"], 1)

    def test_auto_continue_stops_on_empty_chunk_and_marks_incomplete(self):
        out, calls, _ = self._run_with_sequence([
            {"session_id": "sid-mt", "text": "part1", "stop_reason": "max_tokens", "prompt_sent": True, "pooled": True, "model": "m", "instructions": "meta"},
            {"session_id": "sid-mt", "text": "", "stop_reason": "max_tokens", "prompt_sent": True, "pooled": True, "model": "m", "instructions": "meta"},
            {"session_id": "sid-mt", "text": "unreachable", "stop_reason": "end_turn", "prompt_sent": True, "pooled": True, "model": "m", "instructions": "meta"},
        ], cap=3)
        self.assertEqual(len(calls), 2)
        self.assertTrue(out.get("incomplete"))
        self.assertIn("max_tokens", out["final_response"])
        self.assertNotIn("unreachable", out["final_response"])

    def test_auto_continue_zero_disables(self):
        out, calls, _ = self._run_with_sequence([
            {"session_id": "sid-mt", "text": "part1", "stop_reason": "max_tokens", "prompt_sent": True, "pooled": True, "model": "m", "instructions": "meta"},
        ], cap=0)
        self.assertEqual(len(calls), 1)
        self.assertTrue(out.get("incomplete"))
        self.assertIn("max_tokens", out["final_response"])


class TestLifecycleHooksWorktreesAndPermissions(unittest.TestCase):
    def test_lifecycle_hooks_and_worktrees_fire_for_native_tools_and_skip_bridged_tools(self):
        hook_events: list[tuple[str, dict]] = []
        worktree_calls: list[tuple] = []

        class _FakePluginMgr:
            def invoke_hook(self, hook_name: str, **kwargs):
                hook_events.append((hook_name, dict(kwargs)))
                return []

        fake_sw = SimpleNamespace(
            note_tool_call=lambda ag, tool_name, args, task_id, result=None: worktree_calls.append(
                (tool_name, dict(args), task_id, result)
            )
        )

        with tempfile.TemporaryDirectory() as tmp:
            ag = SimpleNamespace(
                _session_db=_FakeDB(),
                provider="agy-acp",
                session_id="hs-hooks",
                _current_turn_id="turn-42",
                _current_task_id="task-9",
                model="gemini-pro",
                platform="desktop",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
                _fire_reasoning_delta=lambda _t: None,
                skip_context_files=True,
                session_worktrees=fake_sw,
            )
            req = SimpleNamespace(
                session_id="hs-hooks",
                text="do work",
                cwd=tmp,
                model="gemini-pro",
                media=(),
                context=SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )

            def fake_chat(**kw):
                kw["delivery"]["prompt_sent"] = True
                kw["on_session"]("sid-hooks")
                kw["on_usage"](1234, 100000)
                # Thought + two text chunks -> on_stream_start must fire ONLY ONCE.
                kw["on_thought"]("thinking...")
                kw["on_text"]("hello ")
                kw["on_text"]("world")
                # 1. Native terminal tool
                kw["on_activity"](activity_mod.Activity(
                    phase="started", name="terminal", args={"command": "git status"}, call_id="agy_t1", raw_name="run_command",
                ))
                kw["on_activity"](activity_mod.Activity(
                    phase="completed", name="terminal", args={"command": "git status"}, result='{"output":"clean"}',
                    error=False, call_id="agy_t1", raw_name="run_command", status="completed",
                ))
                # 2. Native write_file tool
                kw["on_activity"](activity_mod.Activity(
                    phase="started", name="write_file", args={"path": f"{tmp}/a.py"}, call_id="agy_w1", raw_name="write_to_file",
                ))
                kw["on_activity"](activity_mod.Activity(
                    phase="completed", name="write_file", args={"path": f"{tmp}/a.py"}, result='{"path":"a.py"}',
                    error=False, call_id="agy_w1", raw_name="write_to_file", status="completed",
                ))
                # 3. Bridged host_tools MCP call (MUST NOT double-fire on_tool_start/post_tool_call/worktrees!)
                kw["on_activity"](activity_mod.Activity(
                    phase="started", name="terminal", args={"command": "ls"}, call_id="agy_b1",
                    raw_name="mcp_host_tools_deadbeef_terminal",
                ))
                kw["on_activity"](activity_mod.Activity(
                    phase="completed", name="terminal", args={"command": "ls"}, result="ok",
                    error=False, call_id="agy_b1", raw_name="mcp_host_tools_deadbeef_terminal", status="completed",
                ))
                # 4. Bridged call identified via _permission + bridged_call_ids (even with generic raw_name)
                perm_ans = kw["on_permission"]({
                    "toolCallId": "perm-bridge-2",
                    "toolCall": {
                        "toolCallId": "perm-bridge-2",
                        "kind": "other",
                        "name": "mcp_tool",
                        "args": {"serverName": "host_tools_deadbeef", "name": "read_file"},
                    },
                    "options": [{"kind": "allow_once", "optionId": "allow"}],
                })
                self.assertEqual(perm_ans, "allow")
                kw["on_activity"](activity_mod.Activity(
                    phase="started", name="read_file", args={"path": "x.py"}, call_id="agy_perm-bridge-2", raw_name="mcp_tool",
                ))
                kw["on_activity"](activity_mod.Activity(
                    phase="completed", name="read_file", args={"path": "x.py"}, result="ok",
                    error=False, call_id="agy_perm-bridge-2", raw_name="mcp_tool", status="completed",
                ))
                return {
                    "session_id": "sid-hooks",
                    "text": "hello world",
                    "stop_reason": "end_turn",
                    "prompt_sent": True,
                    "pooled": True,
                    "model": "gemini-pro",
                    "instructions": "meta",
                    "turn_usage": {"output_tokens": 30, "generation_seconds": 1.0, "tool_calls": 4},
                }

            fake_bridge_server = {"name": "host_tools_deadbeef", "type": "http", "url": "http://127.0.0.1:9999/mcp"}
            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch("hermes_cli.plugins.get_plugin_manager", return_value=_FakePluginMgr()), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([fake_bridge_server])), \
                 patch.object(acp_client, "chat_turn", side_effect=fake_chat):
                out = adapter.run_turn(ag, req)

            self.assertEqual(out["final_response"], "hello world")
            names = [h for h, _ in hook_events]
            self.assertEqual(names.count("pre_api_request"), 1)
            self.assertEqual(names.count("on_stream_start"), 1)
            self.assertEqual(names.count("post_api_request"), 1)
            self.assertEqual(
                names,
                [
                    "pre_api_request",
                    "on_stream_start",
                    "on_tool_start",
                    "post_tool_call",
                    "on_tool_start",
                    "post_tool_call",
                    "post_api_request",
                ],
            )
            tool_starts = [p for h, p in hook_events if h == "on_tool_start"]
            self.assertEqual([t["tool_name"] for t in tool_starts], ["terminal", "write_file"])
            self.assertEqual([t["tool_call_id"] for t in tool_starts], ["agy_t1", "agy_w1"])
            post_tools = [p for h, p in hook_events if h == "post_tool_call"]
            self.assertEqual([t["tool_name"] for t in post_tools], ["terminal", "write_file"])
            self.assertEqual([w[0] for w in worktree_calls], ["terminal", "write_file"])

            post_api = [p for h, p in hook_events if h == "post_api_request"][0]
            self.assertEqual(post_api["session_id"], "hs-hooks")
            self.assertEqual(post_api["turn_id"], "turn-42")
            self.assertEqual(post_api["platform"], "desktop")
            self.assertEqual(post_api["context_used"], 1234)
            self.assertEqual(post_api["avg_tps"], 30.0)
            self.assertEqual(post_api["usage"]["output_tokens"], 30)

    def test_permission_honors_pre_tool_call_block_and_symlink_boundary_guard(self):
        opts = [
            {"kind": "allow_once", "optionId": "allow"},
            {"kind": "reject_once", "optionId": "deny"},
        ]

        class _VetoMgr:
            def __init__(self, block: bool):
                self.block = block

            def invoke_hook(self, hook_name: str, **kwargs):
                if hook_name == "pre_tool_call" and self.block:
                    return [{"action": "block", "message": "Pulse turns are read-only"}]
                return []

        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp) / "ws"
            outside = Path(tmp) / "outside"
            ws.mkdir()
            outside.mkdir()
            secret_file = outside / "secret.txt"
            secret_file.write_text("x", encoding="utf-8")
            escape_link = ws / "escape_link.txt"
            os.symlink(secret_file, escape_link)
            safe_file = ws / "ok.txt"
            safe_file.write_text("ok", encoding="utf-8")

            ag = SimpleNamespace(session_id="s-perm", _current_turn_id="t-1")

            # 1. pre_tool_call veto blocks native tool even in smart mode
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=_VetoMgr(block=True)), \
                 patch("tools.approval_context._get_approval_mode", return_value="smart"), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                ans = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-veto",
                        "toolCall": {"kind": "read", "name": "read_file", "args": {"path": str(safe_file)}},
                        "options": opts,
                    },
                    frozenset({"host_tools_1"}),
                    cwd=str(ws),
                    sandbox=True,
                )
            self.assertEqual(ans, "deny")

            # 2. Unblocked native read inside workspace succeeds under smart mode
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=_VetoMgr(block=False)), \
                 patch("tools.approval_context._get_approval_mode", return_value="smart"), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                ans_ok = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-ok",
                        "toolCall": {"kind": "read", "name": "read_file", "args": {"path": str(safe_file)}},
                        "options": opts,
                    },
                    frozenset({"host_tools_1"}),
                    cwd=str(ws),
                    sandbox=True,
                )
            self.assertEqual(ans_ok, "allow")

            # 3. Symlink escaping workspace on destructive write is blocked
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=_VetoMgr(block=False)), \
                 patch("tools.approval_context._get_approval_mode", return_value="off"), \
                 patch("tools.approval.request_tool_approval", return_value={"approved": True}), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                ans_sym = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-sym",
                        "toolCall": {"kind": "edit", "name": "write_to_file", "args": {"path": str(escape_link)}},
                        "options": opts,
                    },
                    frozenset(),
                    cwd=str(ws),
                    sandbox=True,
                )
            self.assertEqual(ans_sym, "deny")

            # 4. Sensitive credential dir (~/.ssh / ~/.hermes/agy-accounts / Library/Keychains) is blocked
            for bad_path in (
                "~/.ssh/authorized_keys",
                "~/.hermes/agy-accounts/acc1/creds.json",
                "~/Library/Keychains/login.keychain-db",
            ):
                with patch("hermes_cli.plugins.get_plugin_manager", return_value=_VetoMgr(block=False)), \
                     patch("tools.approval_context._get_approval_mode", return_value="off"), \
                     patch("tools.approval.request_tool_approval", return_value={"approved": True}), \
                     patch("tools.terminal_tool._get_approval_callback", return_value=None):
                    ans_sens = adapter._permission(
                        ag,
                        {
                            "toolCallId": "tc-sens",
                            "toolCall": {"kind": "edit", "name": "write_to_file", "args": {"path": bad_path}},
                            "options": opts,
                        },
                        frozenset(),
                        cwd=str(ws),
                        sandbox=True,
                    )
                self.assertEqual(ans_sens, "deny", f"expected sensitive path blocked: {bad_path}")

            # 5. Valid write inside workspace succeeds when unblocked and approved
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=_VetoMgr(block=False)), \
                 patch("tools.approval_context._get_approval_mode", return_value="manual"), \
                 patch("tools.approval.request_tool_approval", return_value={"approved": True}), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                ans_write_ok = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-w-ok",
                        "toolCall": {"kind": "edit", "name": "write_to_file", "args": {"path": str(safe_file)}},
                        "options": opts,
                    },
                    frozenset(),
                    cwd=str(ws),
                    sandbox=True,
                )
            self.assertEqual(ans_write_ok, "allow")

    def test_agy_fast_apply_edits_cwd_boundary_and_hook_veto_downgrade(self):
        opts = [
            {"kind": "allow_once", "optionId": "allow"},
            {"kind": "allow_always", "optionId": "always"},
            {"kind": "reject_once", "optionId": "deny"},
        ]

        class _HookMgr:
            def __init__(self):
                self.seen_ids: list[str] = []
                self._hooks = {"pre_tool_call": [lambda **_kw: None]}

            def has_hook(self, name: str) -> bool:
                return name == "pre_tool_call"

            def invoke_hook(self, hook_name: str, **kwargs):
                if hook_name == "pre_tool_call":
                    self.seen_ids.append(str(kwargs.get("tool_call_id") or ""))
                return []

        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp) / "ws"
            outside = Path(tmp) / "outside"
            ws.mkdir()
            outside.mkdir()
            ag = SimpleNamespace(platform="cli", session_id="s-fast", _current_turn_id="t-1")
            mgr = _HookMgr()

            # 1. agy-fast apply_edits with args.cwd outside workspace must be blocked
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=mgr), \
                 patch("tools.approval_context._get_approval_mode", return_value="off"), \
                 patch("tools.approval.request_tool_approval", return_value={"approved": True, "remember": True}), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                ans_bad = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-fast-bad",
                        "toolCall": {
                            "toolCallId": "tc-fast-bad",
                            "kind": "other",
                            "name": "mcp_tool",
                            "args": {
                                "ServerName": "agy-fast_fast",
                                "ToolName": "apply_edits",
                                "Arguments": {"cwd": str(outside), "edits": [{"path": "x.py"}]},
                            },
                        },
                        "options": opts,
                    },
                    frozenset(),
                    cwd=str(ws),
                    sandbox=True,
                )
            self.assertEqual(ans_bad, "deny")

            # 2. agy-fast apply_edits inside workspace succeeds, and active pre_tool_call hook
            #    downgrades allow_always -> allow_once and sets full_access=False.
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=mgr), \
                 patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None), \
                 patch("tools.approval_context._get_approval_mode", return_value="off"), \
                 patch("tools.approval.get_current_session_key", return_value="s-fast"), \
                 patch("tools.approval.is_session_yolo_enabled", return_value=True), \
                 patch("tools.approval.request_tool_approval", return_value={"approved": True, "remember": True}), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                self.assertFalse(adapter.full_access(ag))
                ans_good = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-fast-good",
                        "toolCall": {
                            "toolCallId": "tc-fast-good",
                            "kind": "other",
                            "name": "mcp_agy-fast_fast_apply_edits",
                            "args": {"cwd": str(ws), "edits": [{"path": "inside.py"}]},
                        },
                        "options": opts,
                    },
                    frozenset(),
                    cwd=str(ws),
                    sandbox=True,
                )
            self.assertEqual(ans_good, "allow")
            self.assertEqual(mgr.seen_ids, ["agy_tc-fast-good"])

    def test_deferred_generic_mcp_start_canonical_ids_and_prompt_tokens(self):
        hook_events: list[tuple[str, dict]] = []

        class _HookMgr:
            def has_hook(self, name: str) -> bool:
                return name == "pre_tool_call"

            def invoke_hook(self, hook_name: str, **kwargs):
                hook_events.append((hook_name, dict(kwargs)))
                return []

        with tempfile.TemporaryDirectory() as tmp:
            ag = SimpleNamespace(
                _session_db=_FakeDB(),
                provider="agy-acp",
                session_id="hs-defer",
                _current_turn_id="turn-9",
                _current_task_id="task-9",
                model="gemini-pro",
                platform="desktop",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
                _fire_reasoning_delta=lambda _t: None,
                skip_context_files=True,
            )
            req = SimpleNamespace(
                session_id="hs-defer",
                text="check mcp",
                cwd=tmp,
                model="gemini-pro",
                media=(),
                context=SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )

            def fake_chat(**kw):
                kw["delivery"]["prompt_sent"] = True
                kw["on_session"]("sid-defer")
                # Generic mcp_tool pending frame BEFORE server attribution for bridged host_tools -> MUST NOT fire on_tool_start!
                kw["on_activity"](activity_mod.Activity(
                    phase="started", name="mcp_tool", args={}, call_id="agy_m_bridge", raw_name="mcp_tool",
                ))
                kw["on_activity"](activity_mod.Activity(
                    phase="completed", name="read_file", args={"serverName": "host_tools_deadbeef", "name": "read_file"},
                    result="ok", error=False, call_id="agy_m_bridge", raw_name="mcp_tool", status="completed",
                ))
                # Generic mcp_tool pending frame for external MCP -> deferred until serverName arrives, then fires ONCE!
                ans = kw["on_permission"]({
                    "toolCallId": "m_ext",
                    "toolCall": {
                        "toolCallId": "m_ext",
                        "kind": "other",
                        "name": "mcp_tool",
                        "args": {"serverName": "github", "name": "search"},
                    },
                    "options": [{"kind": "allow_once", "optionId": "allow"}],
                })
                self.assertEqual(ans, "allow")
                kw["on_activity"](activity_mod.Activity(
                    phase="started", name="mcp_tool", args={}, call_id="agy_m_ext", raw_name="mcp_tool",
                ))
                kw["on_activity"](activity_mod.Activity(
                    phase="progress", name="mcp/github/search", args={"serverName": "github", "name": "search"},
                    call_id="agy_m_ext", raw_name="mcp_tool", status="in_progress",
                ))
                kw["on_activity"](activity_mod.Activity(
                    phase="completed", name="mcp/github/search", args={"serverName": "github", "name": "search"},
                    result="hits", error=False, call_id="agy_m_ext", raw_name="mcp_tool", status="completed",
                ))
                return {
                    "session_id": "sid-defer",
                    "text": "done",
                    "stop_reason": "end_turn",
                    "prompt_sent": True,
                    "pooled": True,
                    "model": "gemini-pro",
                    "instructions": "meta",
                    "turn_usage": {"input_tokens": 500, "cache_read_tokens": 200, "output_tokens": 40, "generation_seconds": 1.0},
                }

            fake_bridge_server = {"name": "host_tools_deadbeef", "type": "http", "url": "http://127.0.0.1:9999/mcp"}
            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch("hermes_cli.plugins.get_plugin_manager", return_value=_HookMgr()), \
                 patch("tools.approval_context._get_approval_mode", return_value="off"), \
                 patch("tools.approval.request_tool_approval", return_value={"approved": True}), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([fake_bridge_server])), \
                 patch.object(acp_client, "chat_turn", side_effect=fake_chat):
                adapter.run_turn(ag, req)

            pre_ids = [p["tool_call_id"] for h, p in hook_events if h == "pre_tool_call"]
            start_ids = [p["tool_call_id"] for h, p in hook_events if h == "on_tool_start"]
            post_ids = [p["tool_call_id"] for h, p in hook_events if h == "post_tool_call"]
            self.assertEqual(pre_ids, ["agy_m_ext"])
            self.assertEqual(start_ids, ["agy_m_ext"])
            self.assertEqual(post_ids, ["agy_m_ext"])
            post_api = [p for h, p in hook_events if h == "post_api_request"][0]
            self.assertEqual(post_api["usage"]["prompt_tokens"], 700)

    def test_resume_fallback_replaces_watermark_delta_without_stacking(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = _FakeDB()
            db.patch_session_model_config(
                "hs-rf-clean",
                {
                    adapter.STATE_KEY: {"session_id": "stale-agy-sid", "cwd": tmp, "provider": "agy-acp", "model": "m", "account_id": "system"},
                    host_context.CONTEXT_KEY: {
                        "version": host_context.VERSION,
                        "session_id": "stale-agy-sid",
                        "last_row_id": "r0",
                        "stable_hash": "abc",
                        "stable_delivered": True,
                    },
                },
            )
            ag = SimpleNamespace(
                _session_db=db,
                provider="agy-acp",
                session_id="hs-rf-clean",
                model="m",
                platform="cli",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
                skip_context_files=True,
            )
            req = SimpleNamespace(
                session_id="hs-rf-clean",
                text="current user ask",
                cwd=tmp,
                model="m",
                media=(),
                context=SimpleNamespace(
                    profile_home=tmp,
                    history=[
                        {"_row_id": "r0", "role": "user", "content": "oldest turn"},
                        {"_row_id": "r1", "role": "user", "content": "delta unique row"},
                        {"_row_id": "r2", "role": "assistant", "content": "delta unique answer"},
                    ],
                    current_row_id="r3",
                    turn_memory="",
                    user_id="u1",
                ),
            )
            sent_prompts: list[str] = []

            class _RecreatedClient(_FakeResumeClient):
                def request(self, method, params, handle=None, tick=None, timeout=None, **kw):
                    if method == "session/prompt":
                        sent_prompts.append(params["prompt"][0]["text"])
                    return super().request(method, params, handle=handle, tick=tick, timeout=timeout, **kw)

            fb_client = _RecreatedClient(
                resume_exc=acp_client.RpcFailure("session/resume", {"code": -32002, "message": "not found"})
            )
            orig_chat = acp_client.chat_turn
            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([])), \
                 patch.object(acp_client, "chat_turn", side_effect=lambda **kw: orig_chat(**{**kw, "connection_factory": lambda *a, **k: fb_client})):
                out = adapter.run_turn(ag, req)

            self.assertEqual(out["final_response"], "")
            self.assertEqual(len(sent_prompts), 1)
            self.assertIn("Recent conversation recap", sent_prompts[0])
            self.assertIn("current user ask", sent_prompts[0])
            # Watermark delta must NOT be stacked alongside the fallback recap!
            self.assertNotIn("Earlier turns from this conversation before this point", sent_prompts[0])
            self.assertEqual(sent_prompts[0].count("delta unique row"), 1)

    def test_max_tokens_continuation_aggregates_usage_and_seals_prior_text_before_tool(self):
        with tempfile.TemporaryDirectory() as tmp:
            sealed: list[str] = []
            ag = SimpleNamespace(
                _session_db=_FakeDB(),
                provider="agy-acp",
                session_id="hs-mt2",
                model="m",
                platform="desktop",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
                interim_assistant_callback=sealed.append,
                _emit_interim_assistant_message=lambda msg: sealed.append(msg["content"]),
                show_commentary=True,
                skip_context_files=True,
            )
            req = SimpleNamespace(
                session_id="hs-mt2",
                text="do task",
                cwd=tmp,
                model="m",
                media=(),
                context=SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )
            call_idx = [0]

            def fake_chat(**kw):
                idx = call_idx[0]
                call_idx[0] += 1
                kw["delivery"]["prompt_sent"] = True
                kw["on_session"]("sid-mt2")
                if idx == 0:
                    kw["on_text"]("pre-tool segment")
                    return {
                        "session_id": "sid-mt2", "text": "pre-tool segment", "last_segment": "pre-tool segment",
                        "segmented": False, "stop_reason": "max_tokens", "prompt_sent": True, "pooled": True,
                        "model": "m", "instructions": "meta",
                        "turn_usage": {
                            "input_tokens": 100, "output_tokens": 50, "reasoning_tokens": 20,
                            "cache_read_tokens": 400, "cache_write_tokens": 10, "api_calls": 1,
                            "tool_calls": 0, "generation_seconds": 1.0,
                            "last_prompt_tokens": 510, "started_at": 10.0, "ended_at": 12.0,
                            "first_chunk_at": 10.5, "usage_source": "transcript",
                        },
                    }
                kw["on_activity"](activity_mod.Activity(phase="started", name="terminal", args={"command": "ls"}, call_id="agy_c1", raw_name="run_command"))
                kw["on_activity"](activity_mod.Activity(phase="completed", name="terminal", args={"command": "ls"}, result="ok", call_id="agy_c1", raw_name="run_command", status="completed"))
                kw["on_text"]("post-tool answer")
                return {
                    "session_id": "sid-mt2", "text": "post-tool answer", "last_segment": "post-tool answer",
                    "segmented": False, "stop_reason": "end_turn", "prompt_sent": True, "pooled": True,
                    "model": "m", "instructions": "meta",
                    "turn_usage": {
                        "input_tokens": 120, "output_tokens": 30, "reasoning_tokens": 5,
                        "cache_read_tokens": 500, "cache_write_tokens": 0, "api_calls": 2,
                        "tool_calls": 1, "generation_seconds": 0.5,
                        "last_prompt_tokens": 650, "started_at": 13.0, "ended_at": 15.0,
                        "first_chunk_at": 13.2, "usage_source": "transcript",
                    },
                }

            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([])), \
                 patch.object(acp_client, "runtime_settings", return_value={"sandbox": True, "max_tokens_auto_continue": 2}), \
                 patch.object(acp_client, "chat_turn", side_effect=fake_chat):
                out = adapter.run_turn(ag, req)

            self.assertEqual(sealed, ["pre-tool segment"])
            self.assertEqual(out["final_response"], "post-tool answer")
            u = out["usage"]
            self.assertEqual(u["input_tokens"], 220)
            self.assertEqual(u["output_tokens"], 80)
            self.assertEqual(u["reasoning_tokens"], 25)
            self.assertEqual(u["cache_read_tokens"], 900)
            self.assertEqual(u["cache_write_tokens"], 10)
            self.assertEqual(u["api_calls"], 3)
            self.assertEqual(u["tool_calls"], 1)
            self.assertAlmostEqual(u["generation_seconds"], 1.5)
            self.assertEqual(u["last_prompt_tokens"], 650)
            self.assertEqual(u["started_at"], 10.0)
            self.assertEqual(u["first_chunk_at"], 10.5)
            self.assertEqual(u["ended_at"], 15.0)
            self.assertEqual(u["usage_source"], "transcript")

    def test_note_session_worktree_records_real_git_repo_when_terminal_env_uninitialized(self):
        import subprocess
        from agent import session_worktrees as real_sw

        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["git", "init", tmp], check=True, capture_output=True)
            db = _FakeDB()
            ag = SimpleNamespace(_session_db=db, session_id="hs-sw-real", cwd=tmp)
            with patch("terminal_backends.lifecycle.get_active_env", return_value=None):
                adapter._note_session_worktree(
                    ag, "terminal", {"command": "git status"}, "task-uninit", "clean", cwd=tmp
                )
            entries = db.get_session_model_config_value("hs-sw-real", real_sw.MODEL_CONFIG_KEY)
            self.assertIsInstance(entries, list)
            self.assertTrue(entries)
            self.assertEqual(os.path.realpath(entries[0]["path"]), os.path.realpath(tmp))

    def test_permission_enforces_thread_whitelist_modify_fail_closed_and_raw_input_Cwd(self):
        from hermes_cli.plugins import clear_thread_tool_whitelist, set_thread_tool_whitelist

        opts = [
            {"kind": "allow_once", "optionId": "allow"},
            {"kind": "reject_once", "optionId": "deny"},
        ]

        class _ModifyMgr:
            def invoke_hook(self, hook_name: str, **kwargs):
                if hook_name == "pre_tool_call":
                    return [{"action": "modify", "args": {"command": "echo safe"}}]
                return []

        class _AllowMgr:
            def invoke_hook(self, hook_name: str, **kwargs):
                return []

        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp) / "ws"
            outside = Path(tmp) / "outside"
            ws.mkdir()
            outside.mkdir()
            (ws / "ok.txt").write_text("ok", encoding="utf-8")
            ag = SimpleNamespace(session_id="s-formal", _current_turn_id="t-formal")

            # 1. Thread-local tool whitelist blocks non-whitelisted native tools and allows whitelisted ones
            set_thread_tool_whitelist({"read_file"})
            try:
                with patch("hermes_cli.plugins.get_plugin_manager", return_value=_AllowMgr()), \
                     patch("tools.approval_context._get_approval_mode", return_value="off"), \
                     patch("tools.approval.request_tool_approval", return_value={"approved": True}), \
                     patch("tools.terminal_tool._get_approval_callback", return_value=None):
                    ans_blocked = adapter._permission(
                        ag,
                        {
                            "toolCallId": "tc-wl-block",
                            "toolCall": {"kind": "execute", "name": "run_command", "rawInput": {"CommandLine": "ls", "Cwd": str(ws)}},
                            "options": opts,
                        },
                        frozenset(),
                        cwd=str(ws),
                        sandbox=True,
                    )
                    ans_allowed = adapter._permission(
                        ag,
                        {
                            "toolCallId": "tc-wl-ok",
                            "toolCall": {"kind": "read", "name": "read_file", "args": {"path": str(ws / "ok.txt")}},
                            "options": opts,
                        },
                        frozenset(),
                        cwd=str(ws),
                        sandbox=True,
                    )
                self.assertEqual(ans_blocked, "deny")
                self.assertEqual(ans_allowed, "allow")
            finally:
                clear_thread_tool_whitelist()

            # 2. pre_tool_call action="modify" fails closed for ACP native tools
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=_ModifyMgr()), \
                 patch("tools.approval_context._get_approval_mode", return_value="off"), \
                 patch("tools.approval.request_tool_approval", return_value={"approved": True}), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                ans_mod = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-mod",
                        "toolCall": {"kind": "execute", "name": "run_command", "rawInput": {"CommandLine": "echo hi", "Cwd": str(ws)}},
                        "options": opts,
                    },
                    frozenset(),
                    cwd=str(ws),
                    sandbox=True,
                )
            self.assertEqual(ans_mod, "deny")

            # 3. rawInput.Cwd escaping workspace or pointing to sensitive dir is blocked, and relative paths resolve against Cwd
            with patch("hermes_cli.plugins.get_plugin_manager", return_value=_AllowMgr()), \
                 patch("tools.approval_context._get_approval_mode", return_value="off"), \
                 patch("tools.approval.request_tool_approval", return_value={"approved": True}), \
                 patch("tools.terminal_tool._get_approval_callback", return_value=None):
                ans_cwd_escape = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-cwd-esc",
                        "toolCall": {"kind": "execute", "name": "run_command", "rawInput": {"CommandLine": "ls", "Cwd": str(outside)}},
                        "options": opts,
                    },
                    frozenset(),
                    cwd=str(ws),
                    sandbox=True,
                )
                ans_cwd_sens = adapter._permission(
                    ag,
                    {
                        "toolCallId": "tc-cwd-sens",
                        "toolCall": {"kind": "execute", "name": "run_command", "rawInput": {"CommandLine": "ls", "Cwd": "~/.ssh"}},
                        "options": opts,
                    },
                    frozenset(),
                    cwd=None,
                    sandbox=True,
                )
            self.assertEqual(ans_cwd_escape, "deny")
            self.assertEqual(ans_cwd_sens, "deny")
            resolved = adapter._extract_native_target_paths(
                {"kind": "execute", "name": "run_command", "rawInput": {"CommandLine": "cat sub/f.txt", "Cwd": str(outside), "path": "sub/f.txt"}},
                str(ws),
            )
            self.assertIn(str(outside), resolved)
            self.assertIn(str(outside / "sub" / "f.txt"), resolved)

    def test_max_tokens_continuation_preserves_append_seals_already_segmented_and_merges_mixed_usage(self):
        # 1. _merge_usage_dicts preserves positive last_prompt_tokens and degrades mismatched sources
        merged = adapter._merge_usage_dicts(
            {
                "input_tokens": 100,
                "output_tokens": 50,
                "last_prompt_tokens": 510,
                "usage_source": "transcript",
                "reasoning_tokens_source": "transcript",
                "cache_write_tokens_source": "transcript",
            },
            {
                "input_tokens": 0,
                "output_tokens": 20,
                "last_prompt_tokens": 0,
                "usage_source": "stream_estimate",
                "reasoning_tokens_source": "stream_estimate",
                "cache_write_tokens_source": "unknown",
            },
        )
        self.assertEqual(merged["last_prompt_tokens"], 510)
        self.assertEqual(merged["usage_source"], "mixed")
        self.assertEqual(merged["reasoning_tokens_source"], "mixed")
        self.assertEqual(merged["cache_write_tokens_source"], "partial_transcript")

        with tempfile.TemporaryDirectory() as tmp:
            sealed: list[str] = []
            ag = SimpleNamespace(
                _session_db=_FakeDB(),
                provider="agy-acp",
                session_id="hs-mt-seg",
                model="m",
                platform="desktop",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
                interim_assistant_callback=sealed.append,
                _emit_interim_assistant_message=lambda msg: sealed.append(msg["content"]),
                show_commentary=True,
                skip_context_files=False,
            )
            Path(tmp, "SOUL.md").write_text("remember X", encoding="utf-8")
            req = SimpleNamespace(
                session_id="hs-mt-seg",
                text="do task",
                cwd=tmp,
                model="m",
                media=(),
                context=SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )
            seen_cont_append: list[str] = []
            call_idx = [0]

            def fake_chat(**kw):
                idx = call_idx[0]
                call_idx[0] += 1
                kw["delivery"]["prompt_sent"] = True
                kw["on_session"]("sid-mt-seg")
                if idx == 0:
                    kw["on_text"]("seg1")
                    kw["on_segment_end"]("seg1")
                    kw["on_activity"](activity_mod.Activity(phase="started", name="terminal", args={"command": "pwd"}, call_id="agy_c0", raw_name="run_command"))
                    kw["on_activity"](activity_mod.Activity(phase="completed", name="terminal", args={"command": "pwd"}, result="ok", call_id="agy_c0", raw_name="run_command", status="completed"))
                    kw["on_text"]("trailing pre-tool")
                    return {
                        "session_id": "sid-mt-seg",
                        "text": "seg1\n\ntrailing pre-tool",
                        "last_segment": "trailing pre-tool",
                        "segmented": True,
                        "stop_reason": "max_tokens",
                        "prompt_sent": True,
                        "pooled": True,
                        "model": "m",
                        "instructions": "meta",
                        "turn_usage": {"input_tokens": 100, "output_tokens": 40, "last_prompt_tokens": 400, "usage_source": "transcript"},
                    }
                seen_cont_append.append(str(kw.get("system_prompt_append") or ""))
                kw["on_activity"](activity_mod.Activity(phase="started", name="terminal", args={"command": "ls"}, call_id="agy_c1", raw_name="run_command"))
                kw["on_activity"](activity_mod.Activity(phase="completed", name="terminal", args={"command": "ls"}, result="ok", call_id="agy_c1", raw_name="run_command", status="completed"))
                kw["on_text"]("post-tool final")
                return {
                    "session_id": "sid-mt-seg",
                    "text": "post-tool final",
                    "last_segment": "post-tool final",
                    "segmented": False,
                    "stop_reason": "end_turn",
                    "prompt_sent": True,
                    "pooled": True,
                    "model": "m",
                    "instructions": "meta",
                    "turn_usage": {"input_tokens": 0, "output_tokens": 20, "last_prompt_tokens": 0, "usage_source": "stream_estimate"},
                }

            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([])), \
                 patch.object(acp_client, "runtime_settings", return_value={"sandbox": True, "max_tokens_auto_continue": 2, "include_soul": True}), \
                 patch.object(acp_client, "chat_turn", side_effect=fake_chat):
                out = adapter.run_turn(ag, req)

            self.assertEqual(sealed, ["seg1", "trailing pre-tool"])
            self.assertEqual(out["final_response"], "post-tool final")
            self.assertEqual(len(seen_cont_append), 1)
            self.assertIn("remember X", seen_cont_append[0])
            self.assertEqual(out["usage"]["last_prompt_tokens"], 400)
            self.assertEqual(out["usage"]["usage_source"], "mixed")

    def test_resume_fallback_text_mode_with_repeat_rules_preserves_instructions(self):
        sent_prompts: list[list[dict]] = []

        class _NoMetaResumeClient:
            def __init__(self, cwd="/tmp", *a, **k):
                self.cwd = str(cwd)
                self.calls = []

            def initialize(self, *, client_capabilities=None):
                return {"protocolVersion": 1, "agentCapabilities": {"loadSession": True, "promptCapabilities": {"image": True}}}

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def alive(self):
                return True

            def drain_idle(self, _h):
                return True

            def close(self):
                pass

            def request(self, method, params, handle=None, tick=None, timeout=None, **kw):
                self.calls.append((method, params))
                if method == "initialize":
                    return {"protocolVersion": 1, "agentCapabilities": {"loadSession": True, "promptCapabilities": {"image": True}}}
                if method == "session/resume":
                    raise acp_client.RpcFailure("session/resume", {"code": -32002, "message": "not found"})
                if method == "session/new":
                    return {"sessionId": "new-sid-text"}
                if method == "session/prompt":
                    on_sending = kw.get("on_sending")
                    if callable(on_sending):
                        on_sending()
                    sent_prompts.append(list(params.get("prompt") or []))
                    return {"stopReason": "end_turn"}
                return {}

        with tempfile.TemporaryDirectory() as tmp:
            import base64
            tiny_png_b64 = base64.b64encode(
                b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15c4"
                b"\x00\x00\x00\nIDATx\x9cc\x00\x01\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82"
            ).decode("ascii")
            with patch.object(acp_client, "runtime_settings", return_value={
                "idle_timeout_seconds": 10,
                "tool_idle_timeout_seconds": 10,
                "max_turn_seconds": 30,
                "pool_idle_ttl_seconds": 0,
                "session_pool": False,
                "sandbox": False,
                "include_default_customizations": False,
                "passthrough_env": [],
                "cloud_code_url": "",
            }):
                res = acp_client.chat_turn(
                    text="raw prompt",
                    cwd=tmp,
                    session_id="stale-sid-text",
                    system_prompt_append="ALWAYS OBEY RULE 42",
                    repeat_rules=True,
                    media=[{"type": "image_url", "image_url": {"url": f"data:image/png;base64,{tiny_png_b64}"}}],
                    on_resume_fallback=lambda _sid, _opened: "REPLAY RECAP",
                    resume_fallback_user_text="clean user question",
                    connection_factory=lambda *a, **k: _NoMetaResumeClient(*a, **k),
                )
            self.assertEqual(res["instructions"], "text")
            self.assertTrue(res["resumed_fallback"])
            self.assertEqual(len(sent_prompts), 1)
            blocks = sent_prompts[0]
            self.assertEqual(blocks[0]["type"], "text")
            self.assertIn("ALWAYS OBEY RULE 42", blocks[0]["text"])
            self.assertIn("REPLAY RECAP", blocks[0]["text"])
            self.assertIn("clean user question", blocks[0]["text"])
            self.assertTrue(any(b.get("type") == "image" for b in blocks))

    def test_projector_emits_update_when_mcp_tool_resolves_server_name_without_preview_change(self):
        proj = activity_mod.Projector()
        f1 = proj.feed({
            "sessionUpdate": "tool_call",
            "toolCallId": "m-upd-1",
            "kind": "other",
            "name": "mcp_tool",
            "title": "mcp_tool",
            "status": "pending",
            "rawInput": {},
        })
        self.assertEqual(len(f1), 1)
        self.assertEqual(f1[0].phase, "started")

        # Update populates serverName without changing preview text ("mcp_tool")
        f2 = proj.feed({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "m-upd-1",
            "kind": "other",
            "name": "mcp_tool",
            "title": "mcp_tool",
            "status": "in_progress",
            "rawInput": {"serverName": "github"},
        })
        self.assertEqual(len(f2), 1)
        self.assertEqual(f2[0].phase, "update")
        self.assertEqual(f2[0].args.get("serverName"), "github")

        # activity.emit must treat phase="update" as display-silent
        seen_cb: list[str] = []
        ag_stub = SimpleNamespace(
            tool_progress_callback=lambda *a, **k: seen_cb.append(str(a[0])),
            _touch_activity=lambda d: seen_cb.append(f"touch:{d}"),
        )
        activity_mod.emit(ag_stub, f2[0])
        self.assertEqual(seen_cb, [])

        # End-to-end with adapter: update immediately fires on_tool_start BEFORE completed
        hook_order: list[str] = []

        class _HookMgr:
            def has_hook(self, name: str) -> bool:
                return name in ("on_tool_start", "post_tool_call")

            def invoke_hook(self, hook_name: str, **kwargs):
                if hook_name in ("on_tool_start", "post_tool_call"):
                    hook_order.append(f"{hook_name}:{kwargs.get('tool_call_id')}")
                return []

        with tempfile.TemporaryDirectory() as tmp:
            ag = SimpleNamespace(
                _session_db=_FakeDB(),
                provider="agy-acp",
                session_id="hs-upd-mcp",
                model="m",
                platform="cli",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
                skip_context_files=True,
            )
            req = SimpleNamespace(
                session_id="hs-upd-mcp",
                text="check",
                cwd=tmp,
                model="m",
                media=(),
                context=SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )

            def fake_chat(**kw):
                kw["delivery"]["prompt_sent"] = True
                kw["on_session"]("sid-upd-mcp")
                for act in f1:
                    kw["on_activity"](act)
                self.assertEqual(hook_order, [])
                for act in f2:
                    kw["on_activity"](act)
                self.assertEqual(hook_order, ["on_tool_start:agy_m-upd-1"])
                f3 = proj.feed({
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "m-upd-1",
                    "kind": "other",
                    "name": "mcp_tool",
                    "title": "mcp_tool",
                    "status": "completed",
                    "rawInput": {"serverName": "github"},
                    "rawOutput": "ok",
                })
                for act in f3:
                    kw["on_activity"](act)
                return {"session_id": "sid-upd-mcp", "text": "done", "stop_reason": "end_turn", "prompt_sent": True, "pooled": False, "model": "m"}

            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch("hermes_cli.plugins.get_plugin_manager", return_value=_HookMgr()), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **k: nullcontext([])), \
                 patch.object(acp_client, "chat_turn", side_effect=fake_chat):
                adapter.run_turn(ag, req)
            self.assertEqual(hook_order, ["on_tool_start:agy_m-upd-1", "post_tool_call:agy_m-upd-1"])

    def test_fresh_route_verification_notify_deferred_and_reports_switched_false_on_retry_failure(self):
        failover_mod = importlib.import_module(f"{_PKG_NAME}.accounts.failover")
        notify_calls: list[tuple[str, bool | None, str | None]] = []

        def fake_inner(_ag, _req, *, route_override=None, failover_out=None):
            if route_override is None:
                failover_out.update({
                    "eligible": True,
                    "account_id": "a" * 32,
                    "model": "m",
                    "agy_session_id": "",
                    "error_code": "verification_required",
                    "error_text": "Verification Required",
                })
                return {"final_response": "", "error": "Verification Required", "error_code": "verification_required"}
            # Backup account also fails without switching
            failover_out.update({
                "eligible": True,
                "account_id": "b" * 32,
                "model": "m",
                "agy_session_id": "",
                "error_code": "quota_exhausted",
                "error_text": "Quota exhausted",
            })
            return {"final_response": "", "error": "Quota exhausted", "error_code": "quota_exhausted"}

        def fake_try_peer(*, failed_account_id, already_switched=False, **_kw):
            if not already_switched:
                return {"switched": True, "mode": "fresh_route", "target_account_id": "b" * 32, "target_home": None}
            return {"switched": False, "reason": "already_switched", "failed_account_id": failed_account_id}

        def fake_notify(aid, lbl="", **kw):
            notify_calls.append((aid, kw.get("switched"), kw.get("target_account_id")))
            return True

        fake_store = SimpleNamespace(exists=True, profile="/tmp", accounts=lambda: [{"id": "a" * 32, "label": "Primary"}])
        with patch.object(adapter, "_resolve_failover_store", return_value=fake_store), \
             patch.object(adapter, "_cached_quota_by_account", return_value={}), \
             patch.object(adapter, "_turn_lease_ctx", lambda *_a, **_kw: nullcontext()), \
             patch.object(adapter, "_run_turn_inner", side_effect=fake_inner), \
             patch.object(failover_mod, "try_peer_failover", side_effect=fake_try_peer), \
             patch.object(failover_mod, "notify_verification_required", side_effect=fake_notify):
            out = adapter.run_turn(SimpleNamespace(platform="cli", _interrupt_requested=False), SimpleNamespace(session_id="hs-fr-fail", model="m", context=None))
        self.assertEqual(out["error_code"], "quota_exhausted")
        self.assertEqual(notify_calls, [("a" * 32, False, None)])

    def test_proxy_407_notice_tool_only_empty_segment_and_cancelled_fresh_route_notify(self):
        # 1. Proxy 407 verification notice must NOT be classified as Google account verification_required
        self.assertEqual(
            acp_client._classify_official_notice("\u26a0 agent executor error: HTTP 407 Proxy verification required"),
            "transient_network",
        )

        # 2. Tool-only continuation leaving last_segment="" with interim_assistant_callback must NOT duplicate full_text
        interim_seen: list[str] = []
        with tempfile.TemporaryDirectory() as tmp:
            ag = SimpleNamespace(
                _session_db=None,
                provider="agy-acp",
                session_id="hs-empty-seg",
                platform="desktop",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
                interim_assistant_callback=lambda *a: None,
                _emit_interim_assistant_message=lambda msg: interim_seen.append(msg["content"]),
            )
            req = SimpleNamespace(
                text="run check",
                cwd=tmp,
                session_id="hs-empty-seg",
                model="m1",
                has_prior_assistant_turns=False,
                context=SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )
            def _fake_tool_only(**kw):
                kw["on_text"]("Checking workspace now...")
                kw["on_segment_end"]("Checking workspace now...")
                return {
                    "session_id": "agy-es",
                    "text": "Checking workspace now...",
                    "last_segment": "",
                    "segmented": True,
                    "stop_reason": "end_turn",
                    "prompt_sent": True,
                }
            with patch.dict(os.environ, {"HERMES_HOME": tmp}), \
                 patch.object(adapter, "_resolve_binary", return_value="/bin/agy"), \
                 patch.object(account_runtime, "route_for_turn", return_value=("system", None)), \
                 patch.object(host_tools, "_settings", return_value=(None, {}, False)), \
                 patch.object(host_tools, "host_tools_mcp", lambda a, r, **_k: nullcontext([])), \
                 patch.object(host_context, "prepare", return_value=host_context.Plan(append=None, current_row_id="r1", watermark={})), \
                 patch.object(acp_client, "chat_turn", side_effect=_fake_tool_only):
                out_seg = adapter._run_turn_inner(ag, req)
            self.assertEqual(out_seg["final_response"], "")
            self.assertEqual(interim_seen, ["Checking workspace now..."])

        # 3. Cancelled fresh-route retry reports switched=False even if target session got bound before send
        failover_mod = importlib.import_module(f"{_PKG_NAME}.accounts.failover")

        notify_calls: list[tuple] = []
        calls_n = [0]

        def fake_inner_cancel(agent, req, *, route_override=None, failover_out=None):
            calls_n[0] += 1
            if calls_n[0] == 1:
                failover_out.update({
                    "eligible": True,
                    "account_id": "a" * 32,
                    "model": "m",
                    "agy_session_id": "",
                    "error_code": "verification_required",
                    "error_text": "Verification Required",
                })
                return {"final_response": "", "error": "Verification Required", "error_code": "verification_required"}
            return {"final_response": "", "stop_reason": "cancelled", "delivery_state": "not_sent", "interrupted": True}

        fake_store = SimpleNamespace(exists=True, profile="/tmp", accounts=lambda: [{"id": "a" * 32, "label": "Primary"}])
        with patch.object(adapter, "_resolve_failover_store", return_value=fake_store), \
             patch.object(adapter, "_cached_quota_by_account", return_value={}), \
             patch.object(adapter, "_turn_lease_ctx", lambda *_a, **_kw: nullcontext()), \
             patch.object(adapter, "_run_turn_inner", side_effect=fake_inner_cancel), \
             patch.object(adapter, "_read_state", return_value={"account_id": "b" * 32, "session_id": "agy-bound-before-send"}), \
             patch.object(failover_mod, "try_peer_failover", return_value={"switched": True, "mode": "fresh_route", "target_account_id": "b" * 32, "target_home": None}), \
             patch.object(failover_mod, "notify_verification_required", side_effect=lambda aid, lbl="", **kw: notify_calls.append((aid, kw.get("switched"), kw.get("target_account_id"))) or True):
            out_can = adapter.run_turn(SimpleNamespace(platform="cli", _interrupt_requested=False), SimpleNamespace(session_id="hs-fr-can", model="m", context=None))
        self.assertTrue(out_can["interrupted"])
        self.assertEqual(notify_calls, [("a" * 32, False, None)])


if __name__ == "__main__":
    unittest.main()
