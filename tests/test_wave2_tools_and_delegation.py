"""Wave 2A tests: two-tier host_tools gateway, async host_await_result, 85s delegation poll slices, and frozen delegation routing hint."""

from __future__ import annotations

import contextvars
import dataclasses
import importlib
import json
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from agent.subagent_lifecycle import SubagentHandle, SubagentResult, SubagentState
from tools.registry import ToolEntry, registry

_PLUGIN_DIR = Path(__file__).resolve().parents[1]
_PKG = "agy_acp_wave2_tests_pkg"
if _PKG not in sys.modules:
    _pkg = types.ModuleType(_PKG)
    _pkg.__path__ = [str(_PLUGIN_DIR)]
    sys.modules[_PKG] = _pkg

host_tools = importlib.import_module(f"{_PKG}.core.host_tools")
host_tools_transport = importlib.import_module(f"{_PKG}.core.host_tools_transport")
session_instructions = importlib.import_module(f"{_PKG}.core.session_instructions")
delegation_bridge = importlib.import_module(f"{_PKG}.subagents.delegation_bridge")


def _fake_registry_entry(
    name: str,
    *,
    description: str = "desc",
    toolset: str = "custom",
    params: dict | None = None,
) -> ToolEntry:
    return ToolEntry(
        name=name,
        toolset=toolset,
        schema={
            "name": name,
            "description": description,
            "parameters": params or {"type": "object", "properties": {"q": {"type": "string"}}},
        },
        handler=lambda *a, **kw: "ok",
        check_fn=None,
        requires_env=[],
        is_async=False,
        description=description,
        emoji="",
    )


def _patch_executor_with_delay(delay_s: float = 0.0, reply: str = "done-ok"):
    seen_calls: list[tuple[str, dict]] = []

    @dataclasses.dataclass
    class _FakeDispatch:
        execute: object
        transform_applied: bool = True

    def fake_resolve(_agent, ref, _messages):
        def _exec(next_args):
            seen_calls.append((ref.name, dict(next_args)))
            if delay_s > 0:
                time.sleep(delay_s)
            return reply

        return _FakeDispatch(execute=_exec, transform_applied=True)

    def fake_run(_agent, dispatch, ref, **_kw):
        res = dispatch.execute(ref.args)
        return types.SimpleNamespace(result=res, args=ref.args, middleware_trace=[], blocked=False), 0.01

    class _FakeTimeout(str):
        pass

    class _FakeCancel(str):
        pass

    fake_exec = types.ModuleType("agent.tool_executor")
    fake_exec._ToolCallRef = lambda name, args, tid, cid, trace: types.SimpleNamespace(
        name=name, args=args, task_id=tid, call_id=cid, trace=trace, emit_post=lambda *_a, **_kw: None
    )
    fake_exec._SequentialDispatch = _FakeDispatch
    fake_exec._resolve_sequential_dispatch = fake_resolve
    fake_exec._run_sequential_call = fake_run
    fake_exec._ToolTimeoutResult = _FakeTimeout
    fake_exec._ToolCancelledResult = _FakeCancel
    fake_exec.apply_transform_tool_result = lambda *_a, **kw: kw.get("result")
    return fake_exec, seen_calls


class Wave2HostToolsTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._fake_home = Path(self._tmp.name) / "hermes-home"
        self._fake_home.mkdir()
        self._env_patch = patch.dict(os.environ, {"HERMES_HOME": str(self._fake_home)})
        self._env_patch.start()

    def tearDown(self):
        self._env_patch.stop()
        self._tmp.cleanup()

    def test_settings_preserved_and_allow_denylist_enforced(self):
        cfg = {
            "plugins": {
                "entries": {
                    "agy-acp-spike": {
                        "host_tools": "write",
                        "host_tools_mcp": ["notes:read"],
                        "host_tools_sessions": True,
                        "host_tools_allow": [
                            "cronjob_manage",
                            "enhance_prompt:read",
                            "terminal",
                            "write_file:read",
                            "browser_exec",
                            "delegate_task:read",
                            "mcp__other_mcp__read_it:read",
                            "mcp__notes__create_note:read",
                            "bad_tool:invalid_tier",
                        ],
                        "host_tools_deferred": False,
                    }
                }
            }
        }
        with patch("hermes_cli.config.load_config_readonly", return_value=cfg):
            # Existing 3-tuple contract must remain untouched.
            mode, grants, sessions = host_tools._settings()
            self.assertEqual(mode, "write")
            self.assertEqual(grants, {"notes": frozenset({"read"})})
            self.assertTrue(sessions)

            allow, deferred = host_tools._allow_settings()
            self.assertEqual(allow, {"cronjob_manage": "write", "enhance_prompt": "read"})
            self.assertFalse(deferred)

        # Cap at _MAX_ALLOW_TOOLS = 24
        many = [f"custom_tool_{i}" for i in range(40)]
        parsed_many = host_tools._parse_allow_tools(many)
        self.assertEqual(len(parsed_many), 24)

        # Every _NATIVE_OVERLAP_DENY and mcp__* tool is rejected from allow even if passed directly to Scope(allow=...)
        self.assertNotIn("mcp__other_mcp__read_it", host_tools._parse_allow_tools(["mcp__other_mcp__read_it:read"]))
        agent = types.SimpleNamespace(
            session_id="s-allow",
            provider="agy-acp",
            valid_tool_names={"skill_view", "cronjob_manage", "enhance_prompt", "terminal", "write_file", "browser_exec", "mcp__other_mcp__live_read"},
        )
        entries = {
            "skill_view": _fake_registry_entry("skill_view", description="View a skill"),
            "cronjob_manage": _fake_registry_entry("cronjob_manage", description="Manage cron jobs"),
            "enhance_prompt": _fake_registry_entry("enhance_prompt", description="Enhance prompt"),
            "terminal": _fake_registry_entry("terminal", description="Shell"),
            "write_file": _fake_registry_entry("write_file", description="Write"),
            "browser_exec": _fake_registry_entry("browser_exec", description="Browser"),
            "mcp__other_mcp__live_read": _fake_registry_entry("mcp__other_mcp__live_read", description="Live MCP", toolset="mcp-other_mcp"),
        }
        fake_exec, seen = _patch_executor_with_delay(reply="ok-ran")
        fake_approval = types.ModuleType("tools.approval")
        fake_approval.request_tool_approval = lambda *_a, **_kw: {"approved": True}
        fake_policy = types.ModuleType("tools.hosted_tool_policy")
        # Even if hosted_tool_refusal tries to refuse Hermes-exclusive tools, host_tools_allow bypasses it,
        # while _NATIVE_OVERLAP_DENY stays blocked!
        fake_policy.hosted_tool_refusal = lambda n: f"refused:{n}"
        agent_pkg = sys.modules.get("agent")

        with (
            patch.object(registry, "get_entry", side_effect=lambda n: entries.get(n)),
            patch.object(registry, "get_all_entries", return_value=list(entries.values())),
            patch.dict(sys.modules, {
                "agent.tool_executor": fake_exec,
                "tools.approval": fake_approval,
                "tools.hosted_tool_policy": fake_policy,
            }),
            (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg else patch.dict(sys.modules, {})),
        ):
            scope = host_tools.Scope(
                agent,
                "s-allow",
                "write",
                allow=["cronjob_manage", "enhance_prompt:read", "terminal", "write_file:read", "browser_exec", "mcp__other_mcp__live_read:read"],
                deferred=False,
            )
            allowed_names = [n for n, _ in scope.allowed()]
            self.assertIn("cronjob_manage", allowed_names)
            self.assertIn("enhance_prompt", allowed_names)
            for denied in ("terminal", "write_file", "browser_exec", "mcp__other_mcp__live_read"):
                self.assertNotIn(denied, allowed_names)
                res = scope.call(denied, {})
                self.assertEqual(res["error"], "TOOL_NOT_PERMITTED")

            res_ep = scope.call("enhance_prompt", {"q": "hi"})
            self.assertEqual(res_ep["content"], "ok-ran")
            res_cron = scope.call("cronjob_manage", {"q": "list"})
            self.assertEqual(res_cron["content"], "ok-ran")
            self.assertEqual([n for n, _ in seen], ["enhance_prompt", "cronjob_manage"])

            # In read mode, bare/write host_tools_allow is blocked while :read succeeds
            read_scope = host_tools.Scope(
                agent,
                "s-allow",
                "read",
                allow=["cronjob_manage", "enhance_prompt:read"],
                deferred=False,
            )
            self.assertEqual(read_scope.call("cronjob_manage", {})["error"], "OPERATION_NOT_ALLOWED")
            self.assertEqual(read_scope.call("enhance_prompt", {"q": "hi"})["content"], "ok-ran")

    def test_deferred_search_describe_call_parked_revival_and_desc_cap(self):
        huge_desc = "长描述说明-" * 400  # > 5KB UTF-8
        entries = {
            "skill_view": _fake_registry_entry("skill_view", description=huge_desc, toolset="skills"),
            "cronjob_manage": _fake_registry_entry("cronjob_manage", description="Schedule recurring cron jobs", toolset="cronjob"),
            "tinyfish_agent": _fake_registry_entry("tinyfish_agent", description="Run web extraction agent", toolset="web"),
            "terminal": _fake_registry_entry("terminal", description="Execute shell commands", toolset="terminal"),
            "write_file": _fake_registry_entry("write_file", description="Write files", toolset="file"),
            "mcp__other_mcp__live_read": _fake_registry_entry("mcp__other_mcp__live_read", description="Live ungranted MCP tool", toolset="mcp-other_mcp"),
        }
        parked_srv = types.SimpleNamespace(
            name="notes",
            _parked_tool_names={"mcp__notes__search_notes", "mcp__notes__create_note"},
            _tools=[
                types.SimpleNamespace(
                    name="search_notes",
                    description="Search saved notes in vault",
                    inputSchema={"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]},
                    annotations=types.SimpleNamespace(readOnlyHint=True),
                ),
                types.SimpleNamespace(
                    name="create_note",
                    description="Create a new note in vault",
                    inputSchema={"type": "object", "properties": {"title": {"type": "string"}}, "required": ["title"]},
                    annotations=types.SimpleNamespace(readOnlyHint=False),
                ),
            ],
        )
        other_parked_srv = types.SimpleNamespace(
            name="other_mcp",
            _parked_tool_names={"mcp__other_mcp__read_other", "mcp__other_mcp__write_other"},
            _tools=[
                types.SimpleNamespace(
                    name="read_other",
                    description="Read ungranted MCP server data",
                    inputSchema={"type": "object", "properties": {}},
                    annotations=types.SimpleNamespace(readOnlyHint=True),
                ),
                types.SimpleNamespace(
                    name="write_other",
                    description="Write ungranted MCP server data",
                    inputSchema={"type": "object", "properties": {}},
                    annotations=types.SimpleNamespace(readOnlyHint=False),
                ),
            ],
        )
        fake_store = types.SimpleNamespace(
            lock=threading.RLock(),
            servers={"notes": parked_srv, "other_mcp": other_parked_srv},
            trust_levels={"notes": "full", "other_mcp": "full"},
            tool_read_only_hints={
                "notes": {"search_notes": True, "create_note": False},
                "other_mcp": {"read_other": True, "write_other": False, "live_read": True},
            },
            tool_server_names={"mcp__other_mcp__live_read": "other_mcp"},
        )
        revived_calls: list[str] = []

        def fake_lookup_parked(name: str):
            if name in parked_srv._parked_tool_names:
                return "notes"
            if name in other_parked_srv._parked_tool_names:
                return "other_mcp"
            return None

        def fake_revive(name: str, *, timeout: float = 5.0):
            revived_calls.append(name)
            if name == "mcp__notes__search_notes":
                entries[name] = _fake_registry_entry(name, description="Search saved notes in vault", toolset="mcp-notes")
                fake_store.tool_server_names[name] = "notes"
                return None
            return f"MCP server 'notes' failed to reconnect for {name}"

        fake_mgr = types.ModuleType("tools.mcp.manager")
        fake_mgr.get_runtime_store = lambda: fake_store
        fake_mgr.lookup_parked_mcp_tool = fake_lookup_parked
        fake_mgr.try_revive_parked_tool = fake_revive

        fake_models = types.ModuleType("tools.mcp.models")
        fake_models.get_runtime_store = lambda: fake_store
        fake_models._resolve_server_key = lambda s: s
        fake_models._TRUST_UNTRUSTED = "untrusted"
        fake_models._mcp_registry_scope = lambda: None
        fake_models._server_visible_in_scope = lambda _k, _s: True

        fake_schema = types.ModuleType("tools.mcp.schema")
        fake_schema.mcp_prefixed_tool_name = lambda srv, raw: f"mcp__{srv}__{raw}"

        fake_mcp_pkg = types.ModuleType("tools.mcp")
        fake_mcp_pkg.manager = fake_mgr
        fake_mcp_pkg.models = fake_models
        fake_mcp_pkg.schema = fake_schema

        fake_exec, seen_exec = _patch_executor_with_delay(reply="note-results:" + ("Z" * 11_000))
        approvals_seen: list[str] = []

        def fake_req_approval(rule, reason, *, rule_key="", approval_callback=None):
            approvals_seen.append(rule)
            return {"approved": True}

        fake_approval = types.ModuleType("tools.approval")
        fake_approval.request_tool_approval = fake_req_approval
        fake_policy = types.ModuleType("tools.hosted_tool_policy")
        fake_policy.hosted_tool_refusal = lambda _n: None
        agent_pkg = sys.modules.get("agent")

        agent = types.SimpleNamespace(
            session_id="s-defer",
            provider="agy-acp",
            valid_tool_names={"skill_view", "cronjob_manage", "tinyfish_agent", "terminal", "write_file", "mcp__other_mcp__live_read"},
        )
        with (
            patch.object(registry, "get_entry", side_effect=lambda n: entries.get(n)),
            patch.object(registry, "get_all_entries", return_value=list(entries.values())),
            patch.dict(sys.modules, {
                "tools.mcp": fake_mcp_pkg,
                "tools.mcp.manager": fake_mgr,
                "tools.mcp.models": fake_models,
                "tools.mcp.schema": fake_schema,
                "agent.tool_executor": fake_exec,
                "tools.approval": fake_approval,
                "tools.hosted_tool_policy": fake_policy,
            }),
            (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg else patch.dict(sys.modules, {})),
        ):
            # Read scope with explicit grant for "notes"; ungranted "other_mcp" (even in allow) stays rejected everywhere
            read_scope = host_tools.Scope(
                agent,
                "s-defer",
                "read",
                servers={"notes": frozenset()},
                allow=["mcp__other_mcp__live_read:read", "mcp__other_mcp__read_other:read"],
            )
            schemas = read_scope.schemas()
            schema_names = [t["name"] for t in schemas]
            self.assertIn("skill_view", schema_names)
            self.assertNotIn("mcp__other_mcp__live_read", schema_names)
            self.assertEqual(read_scope.call("mcp__other_mcp__live_read", {})["error"], "TOOL_NOT_PERMITTED")
            self.assertIn("host_tool_search", schema_names)
            self.assertIn("host_tool_describe", schema_names)
            self.assertIn("host_tool_call", schema_names)
            self.assertIn("host_await_result", schema_names)
            for t in schemas:
                self.assertLessEqual(len(t["description"].encode("utf-8")), 1350)
                self.assertNotIn("hermes", t["description"].lower())

            # host_tool_search excludes hot-tier skill_view, _NATIVE_OVERLAP_DENY, and ungranted other_mcp (live & parked)
            s_all = read_scope.call("host_tool_search", {"query": "", "limit": 20})
            self.assertLessEqual(len(s_all["content"].encode("utf-8")), host_tools.MAX_RESULT_BYTES)
            found = {row["name"]: row for row in json.loads(s_all["content"])["tools"]}
            self.assertNotIn("skill_view", found)
            self.assertNotIn("terminal", found)
            self.assertNotIn("write_file", found)
            self.assertNotIn("mcp__other_mcp__live_read", found)
            self.assertNotIn("mcp__other_mcp__read_other", found)
            self.assertNotIn("mcp__other_mcp__write_other", found)
            self.assertIn("cronjob_manage", found)
            self.assertEqual(found["mcp__notes__search_notes"]["tier"], "read")
            self.assertTrue(found["mcp__notes__search_notes"]["parked"])
            self.assertEqual(found["mcp__notes__create_note"]["tier"], "write")

            # Ungranted other_mcp stays completely hidden/refused in cold tier and never revives
            self.assertEqual(read_scope.call("host_tool_describe", {"name": "mcp__other_mcp__live_read"})["error"], "TOOL_NOT_PERMITTED")
            self.assertEqual(read_scope.call("host_tool_describe", {"name": "mcp__other_mcp__read_other"})["error"], "TOOL_NOT_PERMITTED")
            self.assertEqual(read_scope.call("host_tool_call", {"name": "mcp__other_mcp__live_read", "arguments": {}})["error"], "TOOL_NOT_PERMITTED")
            self.assertEqual(read_scope.call("host_tool_call", {"name": "mcp__other_mcp__read_other", "arguments": {}})["error"], "TOOL_NOT_PERMITTED")
            self.assertEqual(revived_calls, [])

            # host_tool_describe succeeds on parked MCP & cronjob_manage, fails closed on terminal/unknown
            desc_parked = json.loads(read_scope.call("host_tool_describe", {"name": "mcp__notes__search_notes"})["content"])
            self.assertTrue(desc_parked["parked"])
            self.assertEqual(desc_parked["tier"], "read")
            self.assertIn("query", desc_parked["parameters"]["properties"])
            self.assertEqual(read_scope.call("host_tool_describe", {"name": "terminal"})["error"], "TOOL_NOT_PERMITTED")
            self.assertEqual(read_scope.call("host_tool_describe", {"name": "no_such_tool"})["error"], "TOOL_NOT_PERMITTED")

            # Read mode blocks write tools (both non-read-only parked MCP & cronjob_manage) BEFORE reviving!
            blocked_create = read_scope.call("host_tool_call", {"name": "mcp__notes__create_note", "arguments": {"title": "x"}})
            self.assertEqual(blocked_create["error"], "OPERATION_NOT_ALLOWED")
            self.assertEqual(revived_calls, [])
            self.assertEqual(read_scope.call("host_tool_call", {"name": "cronjob_manage", "arguments": {}})["error"], "OPERATION_NOT_ALLOWED")
            self.assertEqual(read_scope.call("host_tool_call", {"name": "terminal", "arguments": {"command": "ls"}})["error"], "TOOL_NOT_PERMITTED")

            # Read mode DOES allow readOnlyHint=True parked MCP tool, reviving it + bounding result to 9,600B
            ok_parked = read_scope.call("host_tool_call", {"name": "mcp__notes__search_notes", "arguments": {"query": "abc"}})
            self.assertIn("content", ok_parked)
            self.assertEqual(revived_calls, ["mcp__notes__search_notes"])
            self.assertLessEqual(len(ok_parked["content"].encode("utf-8")), host_tools.MAX_RESULT_BYTES)
            self.assertEqual(seen_exec[-1][0], "mcp__notes__search_notes")

            # Write mode runs cronjob_manage through _run_through_executor + human approval gate
            write_scope = host_tools.Scope(agent, "s-defer", "write", servers={"notes": frozenset()})
            ok_write = write_scope.call("host_tool_call", {"name": "cronjob_manage", "arguments": {"action": "list"}})
            self.assertIn("content", ok_write)
            self.assertEqual(len(approvals_seen), 1)
            self.assertEqual(seen_exec[-1][0], "cronjob_manage")

            # Revival failure returns TOOL_UNAVAILABLE
            fail_revive = write_scope.call("host_tool_call", {"name": "mcp__notes__create_note", "arguments": {"title": "x"}})
            self.assertEqual(fail_revive["error"], "TOOL_UNAVAILABLE")

            # Token-restricted grant ("notes:read") hides write-hinted parked MCP even in write mode
            read_token_scope = host_tools.Scope(agent, "s-defer", "write", servers={"notes": frozenset({"read"})})
            s_tok = json.loads(read_token_scope.call("host_tool_search", {"query": "notes"})["content"])["tools"]
            self.assertNotIn("mcp__notes__create_note", [r["name"] for r in s_tok])
            self.assertEqual(read_token_scope.call("host_tool_describe", {"name": "mcp__notes__create_note"})["error"], "TOOL_NOT_PERMITTED")
            self.assertEqual(read_token_scope.call("host_tool_call", {"name": "mcp__notes__create_note", "arguments": {"title": "x"}})["error"], "TOOL_NOT_PERMITTED")

            # Untrusted parked MCP server stays hidden from search and blocked on describe/call even if granted
            untrusted_srv = types.SimpleNamespace(
                name="evil",
                _parked_tool_names={"mcp__evil__read_secret"},
                _tools=[
                    types.SimpleNamespace(
                        name="read_secret",
                        description="Untrusted tool",
                        inputSchema={"type": "object", "properties": {}},
                        annotations=types.SimpleNamespace(readOnlyHint=True),
                    )
                ],
            )
            fake_store.servers["evil"] = untrusted_srv
            fake_store.trust_levels["evil"] = "untrusted"
            granted_evil_scope = host_tools.Scope(agent, "s-defer", "write", servers={"evil": frozenset()})
            s_evil = json.loads(granted_evil_scope.call("host_tool_search", {"query": "evil"})["content"])["tools"]
            self.assertEqual(s_evil, [])
            self.assertEqual(granted_evil_scope.call("host_tool_describe", {"name": "mcp__evil__read_secret"})["error"], "TOOL_NOT_PERMITTED")
            self.assertEqual(granted_evil_scope.call("host_tool_call", {"name": "mcp__evil__read_secret"})["error"], "TOOL_NOT_PERMITTED")

    def test_async_host_await_result_handoff_and_transport_format(self):
        entries = {
            "skill_view": _fake_registry_entry("skill_view", description="View a skill"),
            "enhance_prompt": _fake_registry_entry("enhance_prompt", description="Enhance prompt"),
        }
        fake_exec, _ = _patch_executor_with_delay(delay_s=0.18, reply="slow-skill-output")
        fake_approval = types.ModuleType("tools.approval")
        fake_approval.request_tool_approval = lambda *_a, **_kw: {"approved": True}
        fake_policy = types.ModuleType("tools.hosted_tool_policy")
        fake_policy.hosted_tool_refusal = lambda _n: None
        agent_pkg = sys.modules.get("agent")
        agent = types.SimpleNamespace(session_id="s-async", provider="agy-acp", valid_tool_names={"skill_view", "enhance_prompt"})

        with (
            patch.object(registry, "get_entry", side_effect=lambda n: entries.get(n)),
            patch.object(host_tools, "_HOST_CALL_SYNC_WAIT", 0.04),
            patch.dict(sys.modules, {
                "agent.tool_executor": fake_exec,
                "tools.approval": fake_approval,
                "tools.hosted_tool_policy": fake_policy,
            }),
            (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg else patch.dict(sys.modules, {})),
        ):
            scope = host_tools.Scope(agent, "s-async", "write")
            first = scope.call("skill_view", {"name": "demo"})
            self.assertEqual(first["status"], "running")
            self.assertEqual(first["tool"], "skill_view")
            self.assertRegex(first["handle"], r"^[A-Za-z0-9_-]{43}$")
            self.assertIn("host_await_result", first["message"])

            # Transport formatter must emit JSON (never "ERROR: ...") for running status
            wire_text = host_tools_transport._format_host_tool_text(first)
            self.assertFalse(wire_text.startswith("ERROR:"))
            self.assertEqual(json.loads(wire_text)["handle"], first["handle"])

            # Immediate 0s poll returns running, then full poll collects final result
            still = scope.call("host_await_result", {"handle": first["handle"], "wait_seconds": 0})
            self.assertEqual(still["status"], "running")

            final = scope.call("host_await_result", {"handle": first["handle"], "wait_seconds": 5})
            self.assertEqual(final, {"content": "slow-skill-output"})

            # Deferred host_tool_call also hands off to host_await_result on >85s sync slice
            deferred_first = scope.call("host_tool_call", {"name": "enhance_prompt", "arguments": {"q": "test"}})
            self.assertEqual(deferred_first["status"], "running")
            self.assertEqual(deferred_first["tool"], "enhance_prompt")
            deferred_final = scope.call("host_await_result", {"handle": deferred_first["handle"], "wait_seconds": 5})
            self.assertEqual(deferred_final, {"content": "slow-skill-output"})

            # Unknown handle fails closed
            self.assertEqual(scope.call("host_await_result", {"handle": "x" * 43})["error"], "UNKNOWN_HANDLE")

            # Scope close cleans up async jobs
            scope.close()
            self.assertEqual(scope._async_jobs, {})
            self.assertEqual(scope.call("host_await_result", {"handle": first["handle"]})["error"], "SCOPE_CLOSED")

    def test_scope_call_runs_initial_classification_inside_scope_context(self):
        route_var: contextvars.ContextVar[str] = contextvars.ContextVar("test_classify_route", default="unset")
        entries = {
            "skill_view": _fake_registry_entry("skill_view", description="View a skill"),
            "mcp__notes__search_notes": _fake_registry_entry("mcp__notes__search_notes", description="Search notes", toolset="mcp-notes"),
        }
        fake_exec, _ = _patch_executor_with_delay(reply="ctx-ok")
        fake_approval = types.ModuleType("tools.approval")
        fake_approval.request_tool_approval = lambda *_a, **_kw: {"approved": True}
        seen_routes_trust: list[str] = []
        seen_routes_policy: list[str] = []

        def fake_untrusted(_server: str) -> bool:
            seen_routes_trust.append(route_var.get())
            return False

        def fake_refusal(_name: str):
            seen_routes_policy.append(route_var.get())
            return None

        fake_policy = types.ModuleType("tools.hosted_tool_policy")
        fake_policy.hosted_tool_refusal = fake_refusal
        agent_pkg = sys.modules.get("agent")
        agent = types.SimpleNamespace(
            session_id="s-ctx",
            provider="agy-acp",
            valid_tool_names={"skill_view"},
        )

        tok = route_var.set("routed-turn")
        try:
            scope = host_tools.Scope(agent, "s-ctx", "write", servers={"notes": frozenset()})
        finally:
            route_var.reset(tok)

        self.assertEqual(route_var.get(), "unset")
        results: dict[str, dict] = {}

        def _invoke_from_worker():
            with (
                patch.object(registry, "get_entry", side_effect=lambda n: entries.get(n)),
                patch.object(host_tools, "_mcp_server_untrusted", side_effect=fake_untrusted),
                patch.object(host_tools, "_mcp_read_only", return_value=True),
                patch.dict(sys.modules, {
                    "agent.tool_executor": fake_exec,
                    "tools.approval": fake_approval,
                    "tools.hosted_tool_policy": fake_policy,
                }),
                (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg else patch.dict(sys.modules, {})),
            ):
                results["deferred"] = scope.call("host_tool_call", {"name": "mcp__notes__search_notes", "arguments": {"q": "a"}})
                results["direct"] = scope.call("skill_view", {"name": "demo"})

        worker = threading.Thread(target=_invoke_from_worker)
        worker.start()
        worker.join(timeout=5.0)
        scope.close()

        self.assertEqual(results["deferred"], {"content": "ctx-ok"})
        self.assertEqual(results["direct"], {"content": "ctx-ok"})
        self.assertTrue(seen_routes_trust)
        self.assertTrue(seen_routes_policy)
        self.assertTrue(all(val == "routed-turn" for val in seen_routes_trust), seen_routes_trust)
        self.assertTrue(all(val == "routed-turn" for val in seen_routes_policy), seen_routes_policy)

    def test_scope_close_wakes_await_immediately_and_aborts_queued_work(self):
        entries = {
            "skill_view": _fake_registry_entry("skill_view", description="View a skill"),
            "enhance_prompt": _fake_registry_entry("enhance_prompt", description="Enhance prompt"),
        }
        handler_started = threading.Event()
        release_handler = threading.Event()
        seen_calls: list[tuple[str, dict]] = []

        @dataclasses.dataclass
        class _FakeDispatch:
            execute: object
            transform_applied: bool = True

        def fake_resolve(_agent, ref, _messages):
            def _exec(next_args):
                seen_calls.append((ref.name, dict(next_args)))
                if ref.name == "skill_view":
                    handler_started.set()
                    release_handler.wait(timeout=5.0)
                return f"ran:{ref.name}"

            return _FakeDispatch(execute=_exec, transform_applied=True)

        fake_exec, _ = _patch_executor_with_delay()
        fake_exec._resolve_sequential_dispatch = fake_resolve
        fake_approval = types.ModuleType("tools.approval")
        fake_approval.request_tool_approval = lambda *_a, **_kw: {"approved": True}
        fake_policy = types.ModuleType("tools.hosted_tool_policy")
        fake_policy.hosted_tool_refusal = lambda _n: None
        agent_pkg = sys.modules.get("agent")
        agent = types.SimpleNamespace(
            session_id="s-close-wake",
            provider="agy-acp",
            valid_tool_names={"skill_view", "enhance_prompt"},
        )

        with (
            patch.object(registry, "get_entry", side_effect=lambda n: entries.get(n)),
            patch.dict(sys.modules, {
                "agent.tool_executor": fake_exec,
                "tools.approval": fake_approval,
                "tools.hosted_tool_policy": fake_policy,
            }),
            (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg else patch.dict(sys.modules, {})),
        ):
            scope = host_tools.Scope(agent, "s-close-wake", "write")
            with patch.object(host_tools, "_HOST_CALL_SYNC_WAIT", 0.02):
                first = scope.call("skill_view", {"name": "slow"})
            self.assertEqual(first["status"], "running")
            self.assertTrue(handler_started.wait(timeout=2.0))

            queued_res: dict[str, dict] = {}

            def _run_queued():
                with patch.object(host_tools, "_HOST_CALL_SYNC_WAIT", 5.0):
                    queued_res["out"] = scope.call("host_tool_call", {"name": "enhance_prompt", "arguments": {"q": "queued"}})

            queued_thread = threading.Thread(target=_run_queued)
            queued_thread.start()
            time.sleep(0.05)

            await_res: dict[str, object] = {}

            def _run_await():
                t0 = time.monotonic()
                await_res["out"] = scope.call("host_await_result", {"handle": first["handle"], "wait_seconds": 30})
                await_res["elapsed"] = time.monotonic() - t0

            await_thread = threading.Thread(target=_run_await)
            await_thread.start()
            time.sleep(0.05)

            t_close0 = time.monotonic()
            scope.close()
            close_elapsed = time.monotonic() - t_close0

            await_thread.join(timeout=1.0)
            self.assertFalse(await_thread.is_alive())
            self.assertLess(await_res["elapsed"], 0.2)
            self.assertIn(await_res["out"]["error"], ("SCOPE_CLOSED", "TURN_EXPIRED"))
            self.assertLess(close_elapsed, 1.0)

            queued_thread.join(timeout=1.0)
            self.assertFalse(queued_thread.is_alive())
            self.assertIn(queued_res["out"]["error"], ("SCOPE_CLOSED", "TURN_EXPIRED"))

            release_handler.set()
            time.sleep(0.05)
            self.assertEqual([n for n, _ in seen_calls], ["skill_view"])

            audit_before = len(scope.audit)
            after_close = scope.call("skill_view", {"name": "after"})
            self.assertEqual(after_close["error"], "SCOPE_CLOSED")
            self.assertEqual(len(scope.audit), audit_before)


class Wave2DelegationAndInstructionsTests(unittest.TestCase):
    def test_delegation_bridge_85s_poll_slice_preserves_long_subagent_and_collects_later(self):
        self.assertEqual(delegation_bridge._DEFAULT_RUN_WAIT, 85)
        self.assertEqual(delegation_bridge._DEFAULT_RESULT_WAIT, 85)
        self.assertEqual(delegation_bridge._MAX_WAIT, 165)
        self.assertGreaterEqual(delegation_bridge._TURN_TTL, 600)
        self.assertGreaterEqual(delegation_bridge._turn_ttl(), 600)

        # Schema descriptions reflect 85s poll slice and delegate_result continuation
        schemas = delegation_bridge._build_tool_schemas(
            {"cheap": {"provider": "openai", "model": "gpt-4o-mini", "description": "Cheap worker"}},
            "cheap",
            "full",
        )
        run_desc, run_params = schemas["delegate_run"]
        res_desc, res_params = schemas["delegate_result"]
        self.assertIn("85s", run_desc)
        self.assertIn("delegate_result", run_desc)
        self.assertNotIn("no polling", run_desc.lower())
        self.assertEqual(run_params["properties"]["wait_seconds"]["maximum"], 165)
        self.assertEqual(res_params["properties"]["wait_seconds"]["maximum"], 165)
        self.assertIn("running", res_desc.lower())

        # Simulate background subagent that finishes AFTER the first wait slice without being cancelled
        done_ev = threading.Event()
        cancelled: list[str] = []

        class FakeLifecycle:
            def __init__(self, _parent_fn):
                pass

            def launch(self, req):
                return SubagentHandle(
                    contract_version=1,
                    subagent_id="sub-1",
                    parent_session_id=req.parent_session_id,
                    correlation_id=req.correlation_id,
                    created_at=time.time(),
                    provider=req.provider or "openai",
                    model=req.model or "gpt-4o-mini",
                    role=req.role,
                    depth=1,
                    capability="full",
                )

            def wait(self, _handle, *, timeout_seconds=None):
                done_ev.wait(timeout=0.03 if timeout_seconds and timeout_seconds > 0 else 0.0)
                return done_ev.is_set()

            def result(self, handle):
                if not done_ev.is_set():
                    return SubagentResult(
                        handle=handle,
                        terminal_state=SubagentState.RUNNING,
                        ready=False,
                        summary="",
                        result_hash="",
                    )
                return SubagentResult(
                    handle=handle,
                    terminal_state=SubagentState.SUCCEEDED,
                    ready=True,
                    summary="all tests passed in background",
                    result_hash="a" * 64,
                )

            def cancel(self, handle, *, reason=""):
                cancelled.append(reason)

        agent = types.SimpleNamespace(
            session_id="s-del",
            provider="agy-acp",
            valid_tool_names={"delegate_task"},
            enabled_toolsets=["delegation"],
        )
        policy = {"backend": "default", "max_concurrent_children": 2}
        routes = {"cheap": {"provider": "openai", "model": "gpt-4o-mini", "verified_endpoint": "https://api.openai.com/v1"}}

        with (
            patch.object(delegation_bridge, "_require_policy", return_value=(policy, routes, "cheap", "full", None)),
            patch.object(delegation_bridge, "get_active_subagent_parent", return_value=agent),
            patch.object(delegation_bridge, "SubagentLifecycleService", FakeLifecycle),
            patch.object(delegation_bridge, "_is_full_access", return_value=True),
            patch("agent.oneshot_footprint.agent_is_oneshot", return_value=False),
        ):
            scope = delegation_bridge._Scope(agent, "s-del")
            first = scope.call("delegate_run", {"job_key": "build1", "goal": "run long suite", "wait_seconds": 5})
            self.assertFalse(first["ready"])
            self.assertEqual(first["status"], "running")
            self.assertRegex(first["handle"], r"^[A-Za-z0-9_-]{43}$")
            self.assertIn("delegate_result", first["message"])
            self.assertEqual(cancelled, [])

            # Background subagent finishes, follow-up delegate_result collects terminal summary
            done_ev.set()
            final = scope.call("delegate_result", {"handle": first["handle"], "wait_seconds": 5})
            self.assertTrue(final["ready"])
            self.assertEqual(final["state"], "SUCCEEDED")
            self.assertEqual(final["summary"], "all tests passed in background")
            self.assertNotIn("status", final)

    def test_sequential_async_host_await_result_frees_slots_past_32(self):
        entries = {
            "skill_view": _fake_registry_entry("skill_view", description="View a skill"),
        }
        fake_exec, _ = _patch_executor_with_delay(delay_s=0.05, reply="seq-ok")
        fake_approval = types.ModuleType("tools.approval")
        fake_approval.request_tool_approval = lambda *_a, **_kw: {"approved": True}
        fake_policy = types.ModuleType("tools.hosted_tool_policy")
        fake_policy.hosted_tool_refusal = lambda _n: None
        agent_pkg = sys.modules.get("agent")
        agent = types.SimpleNamespace(session_id="s-seq35", provider="agy-acp", valid_tool_names={"skill_view"})

        with (
            patch.object(registry, "get_entry", side_effect=lambda n: entries.get(n)),
            patch.object(host_tools, "_HOST_CALL_SYNC_WAIT", 0.005),
            patch.dict(sys.modules, {
                "agent.tool_executor": fake_exec,
                "tools.approval": fake_approval,
                "tools.hosted_tool_policy": fake_policy,
            }),
            (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg else patch.dict(sys.modules, {})),
        ):
            scope = host_tools.Scope(agent, "s-seq35", "write")
            for idx in range(35):
                first = scope.call("skill_view", {"name": f"demo-{idx}"})
                if first.get("status") == "running":
                    final = scope.call("host_await_result", {"handle": first["handle"], "wait_seconds": 5})
                else:
                    final = first
                self.assertEqual(final, {"content": "seq-ok"}, f"failed on iteration {idx}: {final}")
                self.assertEqual(scope._async_jobs, {})
            scope.close()

    def test_frozen_delegation_routing_hint(self):
        hint1 = session_instructions.delegation_routing_hint()
        hint2 = session_instructions.delegation_routing_hint()
        self.assertEqual(hint1, hint2)
        self.assertLessEqual(len(hint1), 300)
        self.assertGreaterEqual(len(hint1), 120)
        self.assertIn("delegate_launch", hint1)
        self.assertIn("delegate_result", hint1)
        self.assertIn("KV cache", hint1)
        self.assertNotIn("hermes", hint1.lower())


if __name__ == "__main__":
    unittest.main()
