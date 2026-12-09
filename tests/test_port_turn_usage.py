"""Single-turn ACP usage regressions with a synthetic transcript and stdio peer."""

from contextlib import nullcontext
import importlib
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from test_runtime_and_bridge import (
    _FakeDB, _PipeTransport, _PKG_NAME, account_runtime, acp_client, adapter,
    host_tools, native_usage,
)

host_shim = importlib.import_module(f"{_PKG_NAME}.core.host_shim")
_SID = "12345678-1234-4123-8123-123456789abc"


def _planner(step, **fields):
    return {"step_index": step, "type": "PLANNER_RESPONSE", **fields}


class TestPortTurnUsage(unittest.TestCase):
    def setUp(self):
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.transcript = (
            self.home / ".gemini" / "antigravity-cli" / "brain" / _SID
            / ".system_generated" / "logs" / "transcript.jsonl"
        )
        self.transcript.parent.mkdir(parents=True)

    def _append(self, *steps):
        with self.transcript.open("a", encoding="utf-8") as stream:
            for step in steps:
                stream.write(json.dumps(step) + "\n")

    def _collect(self, *steps):
        self._append(*steps)
        return native_usage.collect_turn_usage(_SID, managed_home=self.home)

    def test_exact_numbers_reach_host_from_actual_turn_entry(self):
        self._append(_planner(1, output_tokens=500, reasoning_tokens=490, cache_write_tokens=480))
        pipe = _PipeTransport()
        requests = []

        def connect(conn):
            conn.proc = pipe
            return conn

        def serve():
            for line in pipe.peer_in:
                request = json.loads(line)
                method = request["method"]
                requests.append(method)
                if method == "initialize":
                    result = {"protocolVersion": 1, "agentCapabilities": {}}
                elif method == "session/new":
                    result = {"sessionId": _SID}
                elif method == "session/prompt":
                    row = _planner(2, input_tokens=100, cache_read_tokens=40,
                                   cache_write_tokens=11, output_tokens=30, reasoning_tokens=17,
                                   content="Fixture answer")
                    self._append(row, row)  # replay must not add another call or any tokens
                    pipe.write_server({"jsonrpc": "2.0", "method": "session/update", "params": {
                        "sessionId": _SID, "update": {"sessionUpdate": "agent_message_chunk",
                                                       "content": {"type": "text", "text": "Fixture answer"}},
                    }})
                    result = {"stopReason": "end_turn"}
                else:
                    pipe.write_server({"jsonrpc": "2.0", "id": request["id"],
                                       "error": {"code": -32601, "message": "Unexpected fixture method"}})
                    continue
                pipe.write_server({"jsonrpc": "2.0", "id": request["id"], "result": result})

        db = _FakeDB()
        db.queue_token_counts = Mock()
        agent = SimpleNamespace(
            _session_db=db, provider="agy-acp", model="fixture-model", session_id="fixture-turn",
            _interrupt_requested=False, _fire_stream_delta=lambda _text: None,
        )
        request = SimpleNamespace(
            session_id=agent.session_id, cwd=str(self.home), model="", text="Fixture prompt", media=(),
            context=SimpleNamespace(profile_home=str(self.home), history=(), current_row_id="fixture-row",
                                    turn_memory="", user_id="fixture-user"),
        )
        cfg = dict(idle_timeout_seconds=2.0, max_turn_seconds=3.0, session_pool=False,
                   pool_idle_ttl_seconds=0.0, sandbox=False)
        peer = threading.Thread(target=serve, daemon=True)
        peer.start()
        try:
            with (
                patch.object(adapter, "_resolve_binary", return_value="/fixture/not-an-executable"),
                patch.object(account_runtime, "route_for_turn", return_value=("system", self.home)),
                patch.object(host_tools, "_settings", return_value=(None, {}, False)),
                patch.object(host_tools, "host_tools_mcp", return_value=nullcontext([])),
                patch.object(acp_client, "runtime_settings", return_value=cfg),
                patch.object(acp_client.Connection, "__enter__", connect),
                patch.object(acp_client.Connection, "__exit__", return_value=None),
            ):
                result = adapter.run_turn(agent, request)
        finally:
            pipe.stdin.close()
            peer.join(timeout=2.0)
            pipe.close()

        self.assertEqual(requests, ["initialize", "session/new", "session/prompt"])
        self.assertEqual(result.get("final_response"), "Fixture answer", result)
        usage = result["usage"]
        state = SimpleNamespace(api_call_count=0)
        host_shim._record_whole_turn_usage(agent, state, usage, result["final_response"])
        queued = db.queue_token_counts.call_args.kwargs
        for stats in (usage, agent._last_turn_usage, queued):
            self.assertEqual((stats["reasoning_tokens"], stats["cache_write_tokens"]), (17, 11))
            self.assertEqual(stats["output_tokens"], 30)
        self.assertEqual(state.api_call_count, 1)
        self.assertEqual(usage["api_calls"], 1)
        self.assertEqual(usage["reasoning_tokens_source"], "transcript")
        self.assertEqual(usage["cache_write_tokens_source"], "transcript")
        self.assertEqual(agent._last_turn_usage["total_tokens"], 181)

    def test_explicit_zero_beats_text_estimate(self):
        usage = self._collect(_planner(1, output_tokens=30, reasoning_tokens=0,
                                       cache_write_tokens=0, thinking="not a zero estimate"))
        self.assertEqual((usage["reasoning_tokens"], usage["cache_write_tokens"]), (0, 0))
        self.assertEqual(usage["reasoning_tokens_source"], "transcript")
        self.assertEqual(usage["cache_write_tokens_source"], "transcript")

    def test_estimate_uses_actual_text_before_compaction_without_retaining_it(self):
        row = _planner(1, thinking="private-thought" * 8, content="private-answer" * 4,
                       output_tokens=20, reasoning_tokens=True, cache_write_tokens="17",
                       tool_calls=[{"arguments": "private-tool-arguments"}])
        usage = self._collect(row)
        # 56 ASCII content characters ≈ 14 output tokens; at most 6 are thought.
        self.assertEqual(usage["reasoning_tokens"], 6)
        self.assertEqual(usage["reasoning_tokens_source"], "transcript_estimate")
        self.assertEqual(usage["cache_write_tokens_source"], "unknown")
        for structure in (native_usage._compact_planner_row(row), usage):
            self.assertNotIn("private-", json.dumps(structure))

    def test_missing_fields_stay_unknown_with_numeric_host_fallbacks(self):
        usage = self._collect(_planner(1, output_tokens=30, thinking="   "))
        for field in ("reasoning_tokens", "cache_write_tokens"):
            self.assertIs(type(usage[field]), int)
            self.assertEqual(usage[field], 0)
            self.assertEqual(usage[field + "_source"], "unknown")

    def test_mixed_steps_keep_the_subtotal_and_mark_incomplete_coverage(self):
        usage = self._collect(
            _planner(1, output_tokens=30, reasoning_tokens=17, cache_write_tokens=11),
            _planner(2, output_tokens=10, thinking="abcd"),
            _planner(3, output_tokens=3),
        )
        self.assertEqual((usage["reasoning_tokens"], usage["cache_write_tokens"]), (18, 11))
        self.assertEqual(usage["reasoning_tokens_source"], "partial_mixed")
        self.assertEqual(usage["cache_write_tokens_source"], "partial_transcript")

    def test_no_transcript_uses_stream_estimate_only_when_thought_was_seen(self):
        for chars, count, source in ((0, 0, "unknown"), (8, 3, "stream_estimate")):
            with self.subTest(chars=chars):
                usage = native_usage.collect_turn_usage(
                    _SID, managed_home=self.home, thought_chars=chars, text_chars=12,
                )
                self.assertEqual(usage["reasoning_tokens"], count)
                self.assertEqual(usage["reasoning_tokens_source"], source)
                self.assertEqual(usage["cache_write_tokens_source"], "unknown")
