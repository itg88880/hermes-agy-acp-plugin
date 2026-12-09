"""Regression coverage for the actual model-facing text in loopback MCP results."""
from __future__ import annotations

from contextlib import contextmanager
import importlib
import importlib.util
import json
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

from agent.subagent_lifecycle import SubagentLifecycleService

_PKG = "agy_acp_spike_result_budget_tests"
pkg = types.ModuleType(_PKG)
pkg.__path__ = [str(Path(__file__).resolve().parents[1])]
sys.modules[_PKG] = pkg
host_tools = importlib.import_module(f"{_PKG}.core.host_tools")
host_transport = importlib.import_module(f"{_PKG}.core.host_tools_transport")
delegation = importlib.import_module(f"{_PKG}.subagents.delegation_bridge")

_BUDGET = 9600


def _size(text: str) -> int:
    return len(text.encode("utf-8"))


def _call(desc: dict, name: str, **arguments) -> dict:
    req = Request(
        desc["url"],
        data=json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }).encode(),
        headers={
            **{h["name"]: h["value"] for h in desc["headers"]},
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
    )
    with urlopen(req, timeout=5) as response:
        return json.load(response)["result"]


class ResultBudgetTests(unittest.TestCase):
    @contextmanager
    def _host(self, tool, reply, *, blocked=False):
        agent = types.SimpleNamespace(session_id="host-budget", valid_tool_names={tool})
        scope = host_tools.Scope(agent, agent.session_id, "read", sessions=True)

        def execute(_name, args, tier):
            return types.SimpleNamespace(result=reply(args), args=args, blocked=blocked), False, [], tier

        with patch.object(scope, "_run_through_executor", side_effect=execute), \
             host_transport.open_host_tools_mcp(lambda: [], scope.call) as desc:
            yield desc

    def test_host_budget_passes_short_and_exact_and_trims_one_byte_over(self):
        head, tail = "HEAD_中文🙂\n", "\nTAIL_错误🙂"
        middle = "中🙂" * 1350
        exact = head + middle + "x" * (_BUDGET - _size(head + middle + tail)) + tail
        over = exact.replace(head, head + "x", 1)
        self.assertEqual((_size(exact), _size(over)), (_BUDGET, _BUDGET + 1))
        with self._host("session_search", lambda args: {0: "短🙂\n", 1: exact, 2: over}[args["case"]]) as desc:
            for case, original in enumerate(("短🙂\n", exact, over)):
                with self.subTest(case=case):
                    result = _call(desc, "session_search", case=case)
                    self.assertFalse(result["isError"])
                    text = result["content"][0]["text"]
                    self.assertLessEqual(_size(text), _BUDGET)
                    if case < 2:
                        self.assertEqual(text, original)
                    else:
                        self.assertTrue(text.startswith(head))
                        self.assertTrue(text.endswith(tail))
                        self.assertIn("trimmed", text)
                        self.assertNotIn("\ufffd", text)

    def test_host_error_budget_includes_formatted_code_and_preserves_tail(self):
        head, tail = "BLOCKED: 错误起点🙂", "真实诊断终点🙂"
        prefix = head + "中🙂" * 1300
        message = prefix + "x" * (_BUDGET + 1 - _size(prefix + tail)) + tail
        self.assertEqual(_size(message), _BUDGET + 1)
        detail = message.removeprefix("BLOCKED: ")
        with self._host("skill_view", lambda _: detail, blocked=True) as desc:
            result = _call(desc, "skill_view")
        self.assertTrue(result["isError"])
        text = result["content"][0]["text"]
        self.assertLessEqual(_size(text), _BUDGET)
        self.assertTrue(text.startswith(head))
        self.assertTrue(text.endswith(tail))

    def test_host_deduplicated_result_is_still_bounded(self):
        original = "x" * (_BUDGET - len("TAIL")) + "TAIL"
        with self._host("skill_view", lambda _: original) as desc:
            first = _call(desc, "skill_view", name_hint="stable")["content"][0]["text"]
            repeat = _call(desc, "skill_view", name_hint="stable")["content"][0]["text"]
        self.assertEqual(first, original)
        self.assertTrue(repeat.startswith("[identical call already answered"))
        self.assertTrue(repeat.endswith("TAIL"))
        self.assertLessEqual(_size(repeat), _BUDGET)

    def test_session_digest_pages_are_json_with_character_offsets(self):
        full = "".join(f'行{i:03d}🙂\n"\\;' for i in range(760))
        seen = []

        def reply(args):
            offset = args["offset"]
            seen.append(offset)
            page = full[offset:offset + args["max_chars"]]
            end = offset + len(page)
            return json.dumps({
                "action": "digest", "session_id": "saved-session", "total_chars": len(full),
                "offset": offset, "returned_chars": len(page), "has_more": end < len(full),
                "next_offset": end if end < len(full) else None, "digest": page,
            }, ensure_ascii=False)

        with self._host("session_digest", reply) as desc:
            raw = _call(desc, "session_digest", action="digest", offset=0, max_chars=8000)["content"][0]["text"]
            self.assertLessEqual(_size(raw), _BUDGET)
            first = json.loads(raw)
            self.assertTrue(first["has_more"])
            self.assertGreater(first["next_offset"], 0)
            self.assertEqual(first["next_offset"], len(first["digest"]))
            raw = _call(desc, "session_digest", action="digest", offset=first["next_offset"], max_chars=8000)["content"][0]["text"]
            self.assertLessEqual(_size(raw), _BUDGET)
            second = json.loads(raw)
        self.assertEqual(seen, [0, first["next_offset"]])
        self.assertEqual(second["offset"], first["next_offset"])
        self.assertEqual(first["digest"] + second["digest"], full)
        for page in (first, second):
            self.assertEqual(page["returned_chars"], len(page["digest"]))
            self.assertEqual(page["total_chars"], len(full))
            self.assertEqual(page["session_id"], "saved-session")
        self.assertFalse(second["has_more"])
        self.assertIsNone(second["next_offset"])

    def test_delegation_budget_counts_json_wrapper_and_preserves_terminal_fields(self):
        agent = types.SimpleNamespace(session_id="delegation-budget", enabled_toolsets={"delegation"})
        worktree = {"path": "/scratch/路径🙂", "branch": "budget-branch", "dirty": True, "commits": 2}
        lifecycle = SubagentLifecycleService(lambda: agent)
        native_handles, summaries = {}, {}
        launch_native = lifecycle.launch

        def capture_launch(request):
            handle = native_handles[request.goal] = launch_native(request)
            return handle

        def build_child(*, goal, **_):
            return types.SimpleNamespace(_subagent_id=f"budget-child-{goal}", provider="fixture", model="fixture-model")

        def run_child(_index, goal, _child, _parent):
            return {"status": "completed", "summary": summaries[goal], "worktree": worktree}

        def wrap(data):
            return json.dumps(data, ensure_ascii=False)

        policy = {"oneshot_max_children": 0, "max_concurrent_children": 4}
        routes = {"default": {"provider": "fixture", "model": "fixture-model"}}
        self.addCleanup(delegation.close_session_mcp, agent.session_id)
        modern = importlib.util.find_spec("agent.subagents") is not None
        config_mod = "agent.subagents.config" if modern else "tools.delegate_tool_config"
        spawn_mod = "agent.subagents.spawn" if modern else "tools.delegate_tool"
        with (
            patch.object(delegation, "_bridge_config", return_value=({}, True, "tool_free", None)),
            patch.object(delegation, "_require_policy", return_value=(policy, routes, "default", "tool_free", None)),
            patch.object(delegation, "get_active_subagent_parent", return_value=agent),
            patch.object(delegation, "SubagentLifecycleService", return_value=lifecycle),
            patch.object(delegation, "_is_full_access", return_value=True),
            patch.object(lifecycle, "launch", side_effect=capture_launch),
            patch(f"{config_mod}._resolve_delegation_credentials", return_value={
                **routes["default"], "base_url": "", "api_key": "", "api_mode": "chat_completions",
            }),
            patch(f"{spawn_mod}._build_child_preserving_parent_tools", side_effect=build_child),
            patch(f"{spawn_mod}._run_child_lifecycle", delegation._wrap_child_lifecycle_fn(run_child)),
            patch.object(delegation, "_ensure_worktree_capture_hook"),  # fixture supplies the real wrapper above
            delegation.delegation_mcp(agent, types.SimpleNamespace(session_id=agent.session_id)) as (desc,),
        ):
            for case in ("short", "exact", "plus-one", "large"):
                with self.subTest(case=case):
                    # Profile-dependent handles/hashes differ in value, not in their ASCII width.
                    expected = {
                        "job_key": case, "handle": "h" * 43, "target": "default", "provider": "fixture",
                        "model": "fixture-model", "ready": True, "state": "SUCCEEDED",
                        "result_hash": "0" * 64, "summary": "", "worktree": worktree,
                    }
                    head, tail = '开始🙂\n"', '唯一完整结尾🙂'
                    middle = '中文🙂\n"\\' * 490
                    if case == "short":
                        summary = head + tail
                    elif case == "large":
                        summary = head + middle * 9 + tail
                        self.assertGreater(len(summary), 24_000)
                        self.assertEqual(summary.count(tail), 1)
                    else:
                        prefix = head + middle
                        base = _size(wrap({**expected, "summary": prefix + tail}))
                        self.assertLess(base, _BUDGET)
                        summary = prefix + "x" * (_BUDGET - base + (case == "plus-one")) + tail
                    summaries[case] = summary
                    launched = _call(desc, "delegate_launch", job_key=case, goal=case)
                    self.assertFalse(launched["isError"], launched)
                    handle = json.loads(launched["content"][0]["text"])["handle"]
                    native = native_handles[case]
                    lifecycle.wait(native, timeout_seconds=2)
                    native_result = lifecycle.result(native)
                    self.assertEqual(native_result.summary, summary)
                    self.assertRegex(native_result.result_hash, r"^[0-9a-f]{64}$")
                    expected["handle"] = handle
                    expected["result_hash"] = native_result.result_hash
                    expected["summary"] = summary
                    raw_expected = wrap(expected)
                    if case in ("exact", "plus-one"):
                        self.assertLess(_size(summary), _BUDGET)
                        self.assertEqual(_size(raw_expected), _BUDGET + (case == "plus-one"))

                    wire = _call(desc, "delegate_result", handle=handle, wait_seconds=0)
                    self.assertFalse(wire["isError"])
                    raw = wire["content"][0]["text"]
                    parsed = json.loads(raw)
                    self.assertEqual({k: v for k, v in parsed.items() if k != "summary"},
                                     {k: v for k, v in expected.items() if k != "summary"})
                    self.assertTrue(parsed["summary"].startswith(head))
                    self.assertTrue(parsed["summary"].endswith(tail))
                    self.assertLessEqual(_size(raw), _BUDGET)
                    if case in ("short", "exact"):
                        self.assertEqual(raw, raw_expected)
                    else:
                        self.assertIn("trimmed", parsed["summary"])
                    self.assertEqual(_call(desc, "delegate_result", handle=handle, wait_seconds=0), wire)
