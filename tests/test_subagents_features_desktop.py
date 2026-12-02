"""Regression tests for Worker D fixes: subagents, features, desktop/plugin.js, and metadata."""
from __future__ import annotations

from contextlib import contextmanager
import http.client
import importlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock
import urllib.request

PLUGIN_DIR = Path(__file__).resolve().parents[1]
PKG_NAME = "agy_acp_spike_testpkg"

if PKG_NAME not in sys.modules:
    pkg = types.ModuleType(PKG_NAME)
    pkg.__path__ = [str(PLUGIN_DIR)]
    sys.modules[PKG_NAME] = pkg


def _load(mod_path: str):
    return importlib.import_module(f"{PKG_NAME}.{mod_path}")


class DelegationBridgeTests(unittest.TestCase):
    def setUp(self):
        self.db_mod = _load("subagents.delegation_bridge")
        self.dt_mod = _load("subagents.delegation_transport")

    def tearDown(self):
        self.db_mod.close_session_mcp()

    def _fake_agent(self, sid="sess-1", *, toolsets=("delegation", "file")):
        agent = types.SimpleNamespace(
            session_id=sid,
            provider="agy-acp",
            _interrupt_requested=False,
            _parent_session_id=None,
            _delegate_depth=0,
            valid_tool_names={"delegate_task", "read_file"},
            enabled_toolsets=set(toolsets) if toolsets is not None else None,
            platform="desktop",
        )
        return agent

    def _base_cfg(self, *, mode="tool_free", toolsets=None, subagent_auto_approve=None):
        entry = {
            "delegation_bridge": True,
            "delegation_bridge_mode": mode,
        }
        if toolsets is not None:
            entry["delegation_bridge_toolsets"] = toolsets
        return {
            "plugins": {"entries": {"agy-acp-spike": entry}},
            "delegation": {
                "backend": "default",
                "provider": "openai",
                "model": "gpt-4o-mini",
                "max_concurrent_children": 2,
                "child_timeout_seconds": 30,
                "subagent_auto_approve": subagent_auto_approve,
            },
        }

    def test_tool_free_launch_single_request_arg_no_typeerror(self):
        agent = self._fake_agent()
        captured_requests = []

        class FakeLifecycle:
            def __init__(self, resolver):
                self.resolver = resolver

            def launch(self, request):
                captured_requests.append(request)
                return types.SimpleNamespace(provider="openai", model="gpt-4o-mini")

            def result(self, native):
                return types.SimpleNamespace(
                    ready=True,
                    terminal_state=types.SimpleNamespace(value="SUCCEEDED"),
                    summary="done",
                    result_hash="h1",
                )

            def wait(self, native, timeout_seconds=None):
                return None

            def cancel(self, native, reason=""):
                return None

        cfg = self._base_cfg(mode="tool_free")
        with (
            mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
            mock.patch.object(self.db_mod, "SubagentLifecycleService", FakeLifecycle),
            mock.patch.object(self.db_mod, "_is_full_access", return_value=True),
            mock.patch("hermes_cli.config.load_config_readonly", return_value=cfg),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch(
                "tools.delegate_tool_config._resolve_delegation_credentials",
                return_value={
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "api_mode": "chat_completions",
                    "api_key": "sk-test-key",
                    "base_url": "https://api.openai.com/v1",
                },
            ),
            mock.patch("agent.oneshot_footprint.agent_is_oneshot", return_value=False),
        ):
            scope = self.db_mod._Scope(agent, "sess-1")
            res = scope.call("delegate_launch", {"job_key": "job1", "goal": "summarize"})
            self.assertNotIn("error", res)
            self.assertEqual(len(captured_requests), 1)
            self.assertEqual(captured_requests[0].allowed_toolsets, ("delegation",))
            scope.close()

    def test_fail_closed_empty_toolsets_and_bad_mode_and_auto_approve(self):
        agent = self._fake_agent(toolsets=("delegation", "web"))

        def run_with_cfg(cfg):
            with (
                mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
                mock.patch("hermes_cli.config.load_config_readonly", return_value=cfg),
                mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
                mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
                mock.patch(
                    "tools.delegate_tool_config._resolve_delegation_credentials",
                    return_value={
                        "provider": "openai",
                        "model": "gpt-4o-mini",
                        "api_mode": "chat_completions",
                        "api_key": "sk-test-key",
                        "base_url": "https://api.openai.com/v1",
                    },
                ),
            ):
                return self.db_mod._Scope(agent, "sess-1")

        # Empty intersection in full mode must raise _Refused (never None)
        with self.assertRaises(self.db_mod._Refused):
            run_with_cfg(self._base_cfg(mode="full", toolsets=["terminal"]))

        # Unknown delegation_bridge_mode spelling must raise _Refused
        with self.assertRaises(self.db_mod._Refused):
            run_with_cfg(self._base_cfg(mode="tool-free"))

        # subagent_auto_approve=True is allowed in full mode (honoring Hermes config), refused in tool_free mode
        scope_full = run_with_cfg(self._base_cfg(mode="full", toolsets=["web"], subagent_auto_approve=True))
        scope_full.close()
        with self.assertRaises(self.db_mod._Refused):
            run_with_cfg(self._base_cfg(mode="tool_free", subagent_auto_approve=True))

    def test_non_full_access_requires_approval(self):
        agent = self._fake_agent()
        cfg = self._base_cfg(mode="tool_free")

        class FakeLifecycle:
            def __init__(self, resolver):
                pass

            def launch(self, request):
                raise AssertionError("launch must not run when approval is denied")

        with (
            mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
            mock.patch.object(self.db_mod, "SubagentLifecycleService", FakeLifecycle),
            mock.patch.object(self.db_mod, "_is_full_access", return_value=False),
            mock.patch("hermes_cli.config.load_config_readonly", return_value=cfg),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch(
                "tools.delegate_tool_config._resolve_delegation_credentials",
                return_value={
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "api_mode": "chat_completions",
                    "api_key": "sk-test-key",
                    "base_url": "https://api.openai.com/v1",
                },
            ),
            mock.patch("tools.approval_context._get_approval_mode", return_value="manual"),
            mock.patch("tools.approval.request_tool_approval", return_value={"approved": False, "message": "denied"}) as gate,
        ):
            scope = self.db_mod._Scope(agent, "sess-1")
            res = scope.call("delegate_launch", {"job_key": "job1", "goal": "do work"})
            self.assertEqual(res.get("error"), "NOT_APPROVED")
            self.assertTrue(gate.called)
            scope.close()

    def test_relay_bearer_rotation_random_name_refcount_and_startup_failure(self):
        agent = self._fake_agent()
        cfg = self._base_cfg(mode="tool_free")
        req = types.SimpleNamespace(session_id="sess-relay-1")

        with (
            mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
            mock.patch("hermes_cli.config.load_config_readonly", return_value=cfg),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch(
                "tools.delegate_tool_config._resolve_delegation_credentials",
                return_value={
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "api_mode": "chat_completions",
                    "api_key": "sk-test-key",
                    "base_url": "https://api.openai.com/v1",
                },
            ),
        ):
            agent.session_id = "sess-relay-1"
            with self.db_mod.delegation_mcp(agent, req) as descs1:
                self.assertEqual(len(descs1), 1)
                d1 = descs1[0]
                self.assertTrue(d1["name"].startswith("delegation_bridge_"))
                tok1 = d1["headers"][0]["value"]
                url1 = d1["url"]
                # Active scope blocks close_session_mcp from tearing down mid-turn
                self.db_mod.close_session_mcp("sess-relay-1")
                req_ok = urllib.request.Request(
                    url1,
                    data=b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
                    headers={"Authorization": tok1, "Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
                    method="POST",
                )
                with urllib.request.urlopen(req_ok, timeout=3) as resp:
                    self.assertEqual(resp.status, 200)

            with self.db_mod.delegation_mcp(agent, req) as descs2:
                tok2 = descs2[0]["headers"][0]["value"]
                self.assertNotEqual(tok1, tok2)
                # Stale turn 1 token must be rejected with 401
                req_old = urllib.request.Request(
                    descs2[0]["url"],
                    data=b'{"jsonrpc":"2.0","id":2,"method":"tools/list"}',
                    headers={"Authorization": tok1, "Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx_err:
                    urllib.request.urlopen(req_old, timeout=3)
                self.assertEqual(ctx_err.exception.code, 401)

            self.db_mod.close_session_mcp("sess-relay-1")

            # Startup failure degrades to yield [] with warning
            with (
                mock.patch.object(self.db_mod, "_SessionRelay", side_effect=RuntimeError("bind failed")),
                self.assertLogs(self.db_mod.logger, level="WARNING"),
            ):
                with self.db_mod.delegation_mcp(agent, req) as degraded:
                    self.assertEqual(degraded, [])

    def test_transport_does_not_close_socket_if_join_times_out(self):
        closed_flags = []

        class FakeSocket:
            def __init__(self, *_a, **_kw):
                pass

            def bind(self, _addr):
                pass

            def listen(self, _n):
                pass

            def getsockname(self):
                return ("127.0.0.1", 44444)

            def close(self):
                closed_flags.append("closed")

        class HungThread:
            def __init__(self, *a, **kw):
                pass

            def start(self):
                pass

            def join(self, _timeout=None):
                pass

            def is_alive(self):
                return True

        with (
            mock.patch("socket.socket", FakeSocket),
            mock.patch.object(self.dt_mod, "Thread", HungThread),
            mock.patch.object(self.dt_mod, "Event") as ev_cls,
        ):
            ev_cls.return_value.wait.return_value = True
            with self.dt_mod.open_mcp({}, lambda _n, _a: {}) as desc:
                self.assertIn("url", desc)
            self.assertEqual(closed_flags, [])

    def test_delegate_run_and_result_preserve_archived_worktree_from_lifecycle(self):
        from agent.subagent_lifecycle import SubagentLifecycleService

        agent = self._fake_agent(sid="sess-wt-1")
        cfg = self._base_cfg(mode="full", toolsets=["file"])
        wt_payload = {
            "path": "/tmp/repo/.worktrees/subagent-sa-wt-1",
            "branch": "hermes-subagent/subagent-sa-wt-1",
            "archive": "refs/hermes/archive/20261201-wt1",
            "pruned": True,
            "dirty": True,
            "commits": 1,
            "note": "Worktree archived to refs/hermes/archive/20261201-wt1 and removed; branch kept.",
        }

        def fake_build_child(**kwargs):
            return types.SimpleNamespace(
                _subagent_id="sa-wt-1",
                provider="openai",
                model=kwargs.get("model") or "gpt-4o-mini",
                _delegate_role=kwargs.get("role") or "leaf",
                _delegate_depth=1,
            )

        def fake_run_child_lifecycle(task_index, goal, child=None, parent_agent=None):
            return {
                "status": "completed",
                "summary": "Updated the fixture note.",
                "api_calls": 1,
                "duration_seconds": 0.4,
                "worktree": dict(wt_payload),
            }

        import tools.delegate_tool as dt_host
        import tools.delegate_tool_config as dt_cfg_host

        with (
            mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
            mock.patch.object(self.db_mod, "SubagentLifecycleService", SubagentLifecycleService),
            mock.patch.object(self.db_mod, "_is_full_access", return_value=True),
            mock.patch("hermes_cli.config.load_config_readonly", return_value=cfg),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch.object(dt_cfg_host, "_load_config", return_value=cfg["delegation"]),
            mock.patch.object(
                dt_cfg_host,
                "_resolve_delegation_credentials",
                return_value={
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "api_mode": "chat_completions",
                    "api_key": "sk-test-key",
                    "base_url": "https://api.openai.com/v1",
                },
            ),
            mock.patch.object(dt_host, "_build_child_preserving_parent_tools", side_effect=fake_build_child),
            mock.patch.object(dt_host, "_run_child_lifecycle", side_effect=fake_run_child_lifecycle),
            mock.patch("agent.oneshot_footprint.agent_is_oneshot", return_value=False),
        ):
            scope = self.db_mod._Scope(agent, "sess-wt-1")
            res_run = scope.call("delegate_run", {"job_key": "wt1", "goal": "update fixture"})
            self.assertEqual(res_run.get("state"), "SUCCEEDED")
            self.assertEqual(res_run.get("worktree"), wt_payload)

            res_read1 = scope.call("delegate_result", {"handle": res_run["handle"], "wait_seconds": 0})
            res_read2 = scope.call("delegate_result", {"handle": res_run["handle"], "wait_seconds": 0})
            self.assertEqual(res_read1.get("worktree"), wt_payload)
            self.assertEqual(res_read2.get("worktree"), wt_payload)
            scope.close()

        # Also verify alias normalization (worktree_path + archive_ref)
        norm = self.db_mod._sanitize_worktree_payload({
            "worktree_path": "/tmp/repo/.worktrees/subagent-x",
            "branch": "hermes-subagent/subagent-x",
            "archive_ref": "refs/hermes/archive/xyz",
            "pruned": False,
        })
        self.assertEqual(norm, {
            "path": "/tmp/repo/.worktrees/subagent-x",
            "branch": "hermes-subagent/subagent-x",
            "archive": "refs/hermes/archive/xyz",
            "pruned": False,
        })


class ChildTransportAndWorktreeTests(unittest.TestCase):
    def setUp(self):
        self.ct_mod = _load("subagents.child_transport")
        self.cw_mod = _load("subagents.child_worktree")

    def test_child_connection_allows_resume_config_option_meta_and_no_nested_sandbox(self):
        self.assertNotIn("--sandbox", self.ct_mod._ACP_ARGS)

        sent_objs = []
        with tempfile.TemporaryDirectory() as td:
            conn = self.ct_mod._ChildConnection(td, None, None, expected_session_id="sid-abc")
            with mock.patch.object(self.ct_mod.Connection, "send", side_effect=lambda obj: sent_objs.append(obj)):
                # Matching resume allowed
                conn.send({"method": "session/resume", "params": {"cwd": conn.cwd, "mcpServers": [], "sessionId": "sid-abc"}})
                # Config option allowed
                conn.send({"method": "session/set_config_option", "params": {"sessionId": "sid-abc", "configId": "model", "value": "gemini-2.5-pro"}})
                # Prompt with steering / antigravity _meta allowed
                conn._prompt_active = True
                conn.send({
                    "method": "session/prompt",
                    "params": {
                        "sessionId": "sid-abc",
                        "prompt": [{"type": "text", "text": "hello"}],
                        "_meta": {"acp.ext/turnBoundSteering": {"promptRequestId": 7}},
                    },
                })
                # Unsafe _meta key rejected
                with self.assertRaises(ValueError):
                    conn.send({
                        "method": "session/prompt",
                        "params": {
                            "sessionId": "sid-abc",
                            "prompt": [{"type": "text", "text": "hello"}],
                            "_meta": {"evil": {}},
                        },
                    })

            # Mismatched resume sid rejected
            conn2 = self.ct_mod._ChildConnection(td, None, None, expected_session_id="sid-abc")
            with self.assertRaises(ValueError):
                conn2.send({"method": "session/resume", "params": {"cwd": conn2.cwd, "mcpServers": [], "sessionId": "sid-other"}})

    def test_choose_once_supports_mcp_tool_and_rejects_external_servers(self):
        names = frozenset({"workspace_list", "workspace_read", "workspace_write", "workspace_test"})
        opts = [{"optionId": "allow-1", "kind": "allow_once"}]

        # Rejects non-workspace MCP servers or shell execute calls
        self.assertIsNone(self.cw_mod.choose_once({
            "toolCall": {"kind": "execute", "title": "Run mcp_hermes_workspace_workspace_test", "name": "run_command"},
            "options": opts,
        }, names))
        self.assertIsNone(self.cw_mod.choose_once({
            "toolCall": {"kind": "other", "name": "mcp_tool", "rawInput": {"serverName": "other_srv", "toolName": "workspace_test"}},
            "options": opts,
        }, names))

        # Loopback bridge forwards workspace_* to Hermes host perform(), where Hermes's approval mode decides
        self.assertEqual(self.cw_mod.choose_once({
            "toolCall": {"kind": "other", "title": "Run mcp_hermes_workspace_workspace_read", "name": "mcp_hermes_workspace_workspace_read"},
            "options": opts,
        }, names), "allow-1")
        self.assertEqual(self.cw_mod.choose_once({
            "toolCall": {"kind": "other", "name": "mcp_tool", "rawInput": {"serverName": "hermes_workspace", "toolName": "workspace_test"}},
            "options": opts,
        }, names), "allow-1")

    def test_granted_root_validates_host_worktree_info_and_rejects_arbitrary_cwd(self):
        from tools import subagent_worktree

        with tempfile.TemporaryDirectory() as td:
            repo = (Path(td) / "repo").resolve()
            repo.mkdir()
            env = {
                "GIT_AUTHOR_NAME": "test",
                "GIT_AUTHOR_EMAIL": "t@example.com",
                "GIT_COMMITTER_NAME": "test",
                "GIT_COMMITTER_EMAIL": "t@example.com",
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            }
            subprocess.run(["git", "init", str(repo)], env=env, check=True, capture_output=True)
            (repo / "README.md").write_text("hi\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "README.md"], env=env, check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], env=env, check=True, capture_output=True)

            wt_info = subagent_worktree.create_subagent_worktree(str(repo), subagent_id="sa-0-wtcheck")
            self.assertIsNotNone(wt_info)
            agent = types.SimpleNamespace(
                _subagent_id="sa-0-wtcheck",
                _delegate_worktree_info=dict(wt_info),
                session_cwd=str(repo),
            )
            granted = self.cw_mod.granted_root(agent)
            self.assertEqual(granted, Path(wt_info["path"]).resolve())

            # worktree_path alias is also accepted when ownership + git worktree list match
            alias_info = {
                "worktree_path": wt_info["path"],
                "branch": wt_info["branch"],
                "repo_root": wt_info["repo_root"],
            }
            agent_alias = types.SimpleNamespace(_subagent_id="sa-0-wtcheck", _delegate_worktree_info=alias_info)
            self.assertEqual(self.cw_mod.granted_root(agent_alias), Path(wt_info["path"]).resolve())

            # Missing _delegate_worktree_info must NEVER fall back to arbitrary cwd
            no_grant = types.SimpleNamespace(_subagent_id="sa-0-wtcheck", session_cwd=str(repo), cwd=wt_info["path"])
            with self.assertRaises(self.cw_mod.WorkspaceGrantError):
                self.cw_mod.granted_root(no_grant)

            # Wrong branch or unregistered directory is rejected cleanly as WorkspaceGrantError
            bad_branch = types.SimpleNamespace(
                _subagent_id="sa-0-wtcheck",
                _delegate_worktree_info={**wt_info, "branch": "main"},
            )
            with self.assertRaises(self.cw_mod.WorkspaceGrantError):
                self.cw_mod.granted_root(bad_branch)

            missing_path = types.SimpleNamespace(
                _subagent_id="sa-0-wtcheck",
                _delegate_worktree_info={**wt_info, "path": str(repo / ".worktrees" / "subagent-missing")},
            )
            with self.assertRaises(self.cw_mod.WorkspaceGrantError):
                self.cw_mod.granted_root(missing_path)

    def test_child_sessions_boolean_delegated_children_no_unbound_local_error(self):
        cs_mod = _load("subagents.child_sessions")
        ct_mod = _load("subagents.child_transport")
        acp_mod = _load("core.acp_client")

        agent = types.SimpleNamespace(
            _interrupt_requested=False,
            _session_db=None,
            _parent_session_id="parent-1",
            _subagent_id="sa-bool-1",
            _drain_pending_steer=lambda: None,
        )
        req = types.SimpleNamespace(session_id="child-sess-1", text="hello", model="gemini-2.5-pro")
        seen_kwargs = {}

        @contextmanager
        def fake_child_workspace(**_kw):
            yield "/tmp/isolated-cwd", object()

        def fake_chat_turn(**kw):
            seen_kwargs.update(kw)
            return {"text": "plain answer", "stop_reason": "end_turn"}

        with (
            mock.patch.object(cs_mod, "_settings", return_value={"delegated_children": True}),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch.object(ct_mod, "child_workspace", fake_child_workspace),
            mock.patch.object(acp_mod, "chat_turn", fake_chat_turn),
        ):
            res = cs_mod.run_turn(agent, req)

        self.assertEqual(res.get("final_response"), "plain answer")
        self.assertEqual(res.get("stop_reason"), "end_turn")
        self.assertFalse(res.get("interrupted"))
        self.assertNotIn("mcp_servers", seen_kwargs)
        self.assertNotIn("on_permission", seen_kwargs)


class WorkspaceCheckAndToolsTests(unittest.TestCase):
    def setUp(self):
        self.wc_mod = _load("subagents.workspace_check")
        self.wt_mod = _load("subagents.workspace_tools")

    def test_workspace_check_200kb_output_and_kills_grandchildren(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            pid_file = root / "grandchild.pid"
            # Write >200KB stdout AND spawn a detached background sleeper grandchild
            cmd = [
                sys.executable,
                "-c",
                (
                    "import os, subprocess, sys, time; "
                    "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
                    f"open({str(pid_file)!r}, 'w').write(str(p.pid)); "
                    "sys.stdout.write('A' * 210000); sys.stdout.flush()"
                ),
            ]
            # Wait: snapshot copies work into temp dir, so tell grandchild to write pid to a shared temp path
            with tempfile.TemporaryDirectory() as out_td:
                ext_pid_file = Path(out_td).resolve() / "gc.pid"
                cmd = [
                    sys.executable,
                    "-c",
                    (
                        "import subprocess, sys; "
                        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
                        f"open({str(ext_pid_file)!r}, 'w').write(str(p.pid)); "
                        "sys.stdout.write('A' * 210000); sys.stdout.flush()"
                    ),
                ]
                check = self.wc_mod.make_check(root, cmd, cancelled=lambda: False)
                t0 = time.monotonic()
                report = check()
                elapsed = time.monotonic() - t0
                self.assertTrue(report["ok"])
                self.assertLess(elapsed, 15.0)
                self.assertIn("AAAA", report["output"])
                self.assertLessEqual(len(report["output"]), self.wc_mod._MAX_OUTPUT_CHARS)
                gc_pid = int(ext_pid_file.read_text().strip())
                # Give kernel brief moment to reap SIGKILLed grandchild
                for _ in range(20):
                    try:
                        os.kill(gc_pid, 0)
                        time.sleep(0.05)
                    except ProcessLookupError:
                        break
                with self.assertRaises(ProcessLookupError):
                    os.kill(gc_pid, 0)

    def test_workspace_tools_close_no_deadlock_hardlink_and_sensitive_and_root_symlink(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            entered = threading.Event()
            release = threading.Event()

            def slow_test():
                entered.set()
                release.wait(timeout=5)
                return {"ok": True}

            with self.wt_mod.workspace_service(root, allow_read=True, allow_write=True, test_callback=slow_test) as (_schemas, call):
                t = threading.Thread(target=lambda: call("workspace_test", {}), daemon=True)
                t.start()
                self.assertTrue(entered.wait(timeout=2))
                # Exiting context calls service.close(); must NOT deadlock on slow_test
                t0 = time.monotonic()
            self.assertLess(time.monotonic() - t0, 1.0)
            release.set()
            t.join(timeout=2)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            outside = root / "outside.txt"
            outside.write_text("secret-data", encoding="utf-8")
            work = root / "work"
            work.mkdir()
            os.link(outside, work / "linked.txt")
            link_dir = root / "symwork"
            os.symlink(work, link_dir)

            # Root symlink must be rejected by stepwise O_NOFOLLOW
            with self.assertRaises(self.wt_mod.WorkspaceError):
                with self.wt_mod.workspace_service(link_dir, allow_read=True, allow_write=True):
                    pass

            with self.wt_mod.workspace_service(work, allow_read=True, allow_write=True) as (_s, call):
                # Hardlink write with expected_sha256 must fail with HARDLINK
                import hashlib
                h = hashlib.sha256(b"secret-data").hexdigest()
                res = call("workspace_write", {"path": "linked.txt", "content": "x", "expected_sha256": h})
                self.assertEqual(res.get("error"), "HARDLINK")
                # New sensitive blacklist items must fail with SENSITIVE
                for bad in (".config/app.json", ".pgpass", ".vault-token", "infra.tfstate", ".terraformrc", ".kube/config", ".docker/config.json", ".netrc", ".git-credentials", "ca.pem", "id.key"):
                    r = call("workspace_read", {"path": bad})
                    self.assertEqual(r.get("error"), "SENSITIVE", msg=bad)


class MediaActivityWatchTranslatorTests(unittest.TestCase):
    def setUp(self):
        self.media = _load("features.media")
        self.activity = _load("features.activity")
        self.watch = _load("subagents.subagent_watch")
        self.tt = _load("features.thought_translator")

    def test_media_rejects_netrc_and_hermes_config_and_drops_home_tmp(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td).resolve()
            fake_home = base / "home"
            fake_hermes = fake_home / ".hermes"
            cwd = base / "project"
            for d in (fake_home, fake_hermes, cwd):
                d.mkdir(parents=True)
            (fake_home / ".netrc").write_text("machine example password secret", encoding="utf-8")
            (fake_hermes / "config.yaml").write_text("model: test\n", encoding="utf-8")
            (cwd / "note.txt").write_text("hello", encoding="utf-8")
            session_in = fake_hermes / "sessions" / "s1" / "input"
            session_in.mkdir(parents=True)
            (session_in / "ok.txt").write_text("ok", encoding="utf-8")

            with (
                mock.patch("pathlib.Path.home", return_value=fake_home),
                mock.patch.object(self.media, "_home", return_value=fake_hermes),
            ):
                roots = self.media.approved_roots(cwd, None)
                self.assertEqual(roots, (cwd,))
                caps = self.media.Caps(image=True, audio=False, embedded=True, advertised=True)

                # Reject $HOME/.netrc even if cwd were $HOME
                with self.assertRaises(self.media.MediaRejected):
                    self.media.build_prompt("hi", [str(fake_home / ".netrc")], caps, cwd=fake_home)

                # Reject $HERMES_HOME/config.yaml even if cwd were $HERMES_HOME
                with self.assertRaises(self.media.MediaRejected):
                    self.media.build_prompt("hi", [str(fake_hermes / "config.yaml")], caps, cwd=fake_hermes)

                # Explicit session input dir under $HERMES_HOME works, while config.yaml stays blocked
                blocks, _ = self.media.build_prompt("hi", [str(session_in / "ok.txt")], caps, cwd=cwd, roots=[session_in])
                self.assertTrue(any(b.get("type") == "resource" for b in blocks))

    def test_activity_redactions_and_projector_keeps_plan_past_200_tools(self):
        sample = (
            "AWS=AKIAIOSFODNN7EXAMPLE "
            "SLACK=xoxb-1234567890-abcdef "
            "OAUTH=ya29.a0AfH6SMBx123456 "
            "Authorization: Basic dXNlcjpwYXNz "
            "https://alice:s3cr3t@example.com/db "
            '{"password": "hunter2", "total_tokens": 5000} '
            "_CUSTOM_API_KEY=mysecretvalue123\n"
            "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA\n-----END RSA PRIVATE KEY-----"
        )
        red = self.activity.redact_secrets(sample)
        for secret in ("AKIAIOSFODNN7EXAMPLE", "xoxb-1234567890-abcdef", "ya29.a0AfH6SMBx123456",
                       "dXNlcjpwYXNz", "s3cr3t", "hunter2", "mysecretvalue123", "MIIEowIBAAKCAQEA"):
            self.assertNotIn(secret, red)
        self.assertIn("5000", red)

        proj = self.activity.Projector()
        plan1 = proj.feed({"sessionUpdate": "plan", "entries": [{"content": "step1", "status": "in_progress"}]})
        self.assertEqual([a.phase for a in plan1], ["started"])
        proj.feed({"sessionUpdate": "tool_call", "toolCallId": "focus-1", "name": "update_focus", "rawInput": {"focus": "working"}})
        for i in range(210):
            proj.feed({"sessionUpdate": "tool_call", "toolCallId": f"tc-{i}", "kind": "read", "title": f"f{i}", "status": "completed"})
        # _plan and _focus must NOT have been evicted!
        plan2 = proj.feed({"sessionUpdate": "plan", "entries": [{"content": "step1", "status": "completed"}]})
        self.assertEqual([a.phase for a in plan2], ["plan", "completed"])
        self.assertEqual(proj.feed({"sessionUpdate": "tool_call", "toolCallId": "focus-2", "name": "update_focus", "rawInput": {"focus": "working"}}), [])

    def test_subagent_watch_deep_json_and_oversized_line_and_no_brain_scan_and_redact(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "transcript.jsonl"
            deep_line = ('{"a":' * 200_000 + "1" + "}" * 200_000 + "\n").encode("utf-8")
            valid_line = (json.dumps({"type": "GENERIC", "content": "ok"}) + "\n").encode("utf-8")
            p.write_bytes(deep_line + valid_line)

            new_off, rows = self.watch._read_new_jsonl(p, 0)
            self.assertEqual(new_off, len(deep_line) + len(valid_line))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["content"], "ok")

            # Oversized >4 MiB line without newline must advance offset
            big_p = Path(td) / "big.jsonl"
            big_line = b"x" * (4 * 1024 * 1024 + 100) + b"\n"
            big_p.write_bytes(big_line + valid_line)
            off1, rows1 = self.watch._read_new_jsonl(big_p, 0)
            self.assertEqual(off1, len(big_line))
            self.assertEqual(rows1, [])
            off2, rows2 = self.watch._read_new_jsonl(big_p, off1)
            self.assertEqual(rows2[0]["content"], "ok")

            # No brain/ scan when parent_sid is unknown
            brain = Path(td) / "brain"
            other = brain / "11111111-1111-1111-1111-111111111111" / ".system_generated" / "logs"
            other.mkdir(parents=True)
            (other / "transcript.jsonl").write_text('{"type":"GENERIC","content":"Created the following subagent"}\n')
            watcher = self.watch.AgySubagentWatcher(types.SimpleNamespace(session_id="h1"), parent_agy_sid="")
            watcher._brain = brain
            self.assertIsNone(watcher._ensure_parent_path())

            # Redact secrets before writing to db
            recorded = []
            fake_db = types.SimpleNamespace(append_message=lambda *a, **kw: recorded.append(kw))
            self.watch._db_append_child_message(fake_db, "c1", role="assistant", content="key=sk-abcdefghijklmnop", reasoning="https://u:pw@host/x")
            self.assertNotIn("sk-abcdefghijklmnop", recorded[0]["content"])
            self.assertNotIn(":pw@", recorded[0]["reasoning"])

    def test_subagent_watch_finish_turn_never_marks_unconfirmed_children_completed(self):
        with tempfile.TemporaryDirectory() as td:
            brain = (Path(td) / "brain").resolve()
            child_uuid = "22222222-2222-2222-2222-222222222222"
            child_dir = brain / child_uuid / ".system_generated" / "logs"
            child_dir.mkdir(parents=True)
            # In-progress transcript: interim reply only, NO send_message + DONE, NO parent completion notice
            (child_dir / "transcript.jsonl").write_text(
                json.dumps({"type": "PLANNER_RESPONSE", "content": "Still inspecting files..."}) + "\n",
                encoding="utf-8",
            )

            ended_calls = []
            emitted_events = []

            class FakeDB:
                def create_session(self, *a, **kw):
                    pass

                def append_message(self, *a, **kw):
                    pass

                def end_session(self, sid, end_reason):
                    ended_calls.append((sid, end_reason))

            agent = types.SimpleNamespace(
                session_id="parent-hermes-1",
                model="gemini-2.5-pro",
                _session_db=FakeDB(),
                tool_progress_callback=lambda ev, name, preview, args=None, **kw: emitted_events.append((ev, kw)),
            )

            # 1) Normal parent turn end (cancelled=False) with no completion evidence -> incomplete
            rec_tools = {"call-unconfirmed": {"name": "delegate_task", "result": '{"status": "dispatched"}', "error": False}}
            watcher = self.watch.AgySubagentWatcher(
                agent, parent_agy_sid="", parent_hermes_sid="parent-hermes-1", recorded_tools=rec_tools
            )
            watcher._brain = brain
            watcher.register(
                "call-unconfirmed",
                goal="inspect",
                raw_output=json.dumps({"conversationId": child_uuid, "status": "dispatched"}),
            )
            watcher.finish_turn(cancelled=False)

            entry = rec_tools["call-unconfirmed"]
            self.assertTrue(entry["error"])
            parsed = json.loads(entry["result"])
            self.assertEqual(parsed["status"], "incomplete")
            self.assertEqual(parsed["results"][0]["status"], "incomplete")
            self.assertEqual(parsed["summary"], "主回合结束时未收到子任务完成回执")
            self.assertNotIn("已完成并随主回合结束", entry["result"])
            self.assertEqual(ended_calls[-1][1], "parent_turn_ended_unconfirmed")
            comp_ev = [kw for ev, kw in emitted_events if ev == "subagent.complete"][-1]
            self.assertEqual(comp_ev["status"], "incomplete")
            self.assertEqual(comp_ev["summary"], "主回合结束时未收到子任务完成回执")

            # 2) Cancelled parent turn (cancelled=True) with no completion evidence -> interrupted
            rec_cancel = {"call-cancel": {"name": "delegate_task", "result": '{"status": "dispatched"}', "error": False}}
            w_cancel = self.watch.AgySubagentWatcher(
                agent, parent_agy_sid="", parent_hermes_sid="parent-hermes-1", recorded_tools=rec_cancel
            )
            w_cancel._brain = brain
            w_cancel.register("call-cancel", goal="cancel test")
            w_cancel.finish_turn(cancelled=True)
            cancel_entry = rec_cancel["call-cancel"]
            self.assertTrue(cancel_entry["error"])
            self.assertEqual(json.loads(cancel_entry["result"])["status"], "error")
            self.assertEqual(ended_calls[-1][1], "interrupted")

            # 3) Confirmed child (send_message + DONE) -> completed / ok
            done_uuid = "33333333-3333-3333-3333-333333333333"
            done_dir = brain / done_uuid / ".system_generated" / "logs"
            done_dir.mkdir(parents=True)
            (done_dir / "transcript.jsonl").write_text(
                json.dumps({"type": "PLANNER_RESPONSE", "tool_calls": [{"name": "send_message", "args": {"Message": "Final findings"}}]}) + "\n"
                + json.dumps({"type": "PLANNER_RESPONSE", "content": "Done.", "status": "DONE"}) + "\n",
                encoding="utf-8",
            )
            rec_done = {"call-done": {"name": "delegate_task", "result": '{"status": "dispatched"}', "error": False}}
            w_done = self.watch.AgySubagentWatcher(
                agent, parent_agy_sid="", parent_hermes_sid="parent-hermes-1", recorded_tools=rec_done
            )
            w_done._brain = brain
            w_done.register(
                "call-done",
                goal="confirmed test",
                raw_output=json.dumps({"conversationId": done_uuid, "status": "dispatched"}),
            )
            w_done.finish_turn(cancelled=False)
            done_entry = rec_done["call-done"]
            self.assertFalse(done_entry["error"])
            self.assertEqual(json.loads(done_entry["result"])["status"], "ok")
            self.assertEqual(ended_calls[-1][1], "completed")

    def test_thought_translator_redact_uri_fence_single_engine_and_fast_cancel(self):
        # Single engine by default
        with mock.patch.dict(os.environ, {"HERMES_AGY_GOOGLE_HTML_API_KEY": ""}, clear=False):
            self.assertEqual(self.tt.resolve_transport_chain(None), ("google-gtx",))
            self.assertEqual(self.tt.resolve_transport_chain("edge"), ("edge",))
            self.assertEqual(self.tt.resolve_transport_chain("edge", allow_fallback=True), ("edge", "google-gtx"))

        # URI masking beyond http/https
        masked, _ = self.tt.mask_technical_markdown("connect via ssh://host.local:22/x and ftp://files.example/a")
        self.assertNotIn("ssh://", masked)
        self.assertNotIn("ftp://", masked)

        # Unclosed code fence > 4096 chars flushes
        big_fence = "```python\n" + ("x = 1\n" * 800)
        self.assertGreater(len(big_fence), 4096)
        cut = self.tt._find_stream_split(big_fence)
        self.assertGreater(cut, 0)
        self.assertLessEqual(cut, 4096)

        # Outbound batch redacts secrets before HTTP call
        seen_outbound = []
        with mock.patch.dict(self.tt._BATCH_FNS, {"google-gtx": lambda items, _l, _t: (seen_outbound.extend(items), items)[1]}):
            self.tt.translate_batch(["Check AKIAIOSFODNN7EXAMPLE please"], engine="google-gtx")
        self.assertTrue(seen_outbound)
        self.assertNotIn("AKIAIOSFODNN7EXAMPLE", seen_outbound[0])

        # close(cancel=True) skips 1.8s wait
        emitted = []
        slow_ev = threading.Event()
        with mock.patch.object(self.tt, "translate_text", side_effect=lambda txt, **_kw: (slow_ev.wait(3), txt)[1]):
            st = self.tt.StreamingThoughtTranslator(emitted.append, engine="google-gtx")
            st.feed("First sentence should flush cleanly right now. ")
            t0 = time.monotonic()
            st.close(cancel=True)
            self.assertLess(time.monotonic() - t0, 0.4)
        slow_ev.set()


class DesktopAndMetadataTests(unittest.TestCase):
    def test_plugin_js_node_check_and_features(self):
        node_bin = shutil.which("node") or str(Path.home() / ".hermes/node/bin/node")
        js_path = PLUGIN_DIR / "desktop" / "plugin.js"
        res = subprocess.run([node_bin, "--check", str(js_path)], capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 0, msg=res.stderr)

        js = js_path.read_text(encoding="utf-8")
        for token in (
            "CacheHeatCountdown",
            "document.hidden",
            "server_now_ms",
            "refetchOnWindowFocus: true",
            "1_500, 3_000, 6_000, 12_000, 30_000",
            "AGY 额度读取失败",
            "MAX_LOGIN_POLL_ERRORS = 10",
            "rosterQueryOptions",
            "host.state?.focusedStoredSessionId?.get?.()",
            "/quota?cached=1",
            "/accounts?cached=1",
            "nextResetDelayMs",
        ):
            self.assertIn(token, js)
        # Confirm button must not bind roster.isFetching
        self.assertNotIn("roster.isFetching\n", js.split("canConfirmDefault")[1].split("const confirmLabel")[0])

    def test_version_and_docs(self):
        yaml_txt = (PLUGIN_DIR / "plugin.yaml").read_text(encoding="utf-8")
        self.assertIn("version: 0.4.5", yaml_txt)
        readme = (PLUGIN_DIR / "README.md").read_text(encoding="utf-8")
        self.assertIn("refs/tags/v0.4.5", readme)
        self.assertIn("40 位完整 commit SHA", readme)
        self.assertNotIn("--ref v0.4.5", readme)
        self.assertNotIn("cp ~/.hermes/plugins/agy-acp-spike/desktop/plugin.js", readme)
        self.assertNotIn("HERMES_AGY_DELEGATION_BRIDGE", readme)
        for env_var in (
            "HERMES_AGY_SANDBOX",
            "HERMES_AGY_PREWARM",
            "HERMES_AGY_POOL_IDLE_TTL",
            "HERMES_AGY_SESSION_POOL",
            "HERMES_AGY_IDLE_TIMEOUT",
            "HERMES_AGY_TOOL_IDLE_TIMEOUT",
            "HERMES_AGY_MAX_TURN_TIMEOUT",
            "HERMES_AGY_CLOUD_CODE_URL",
        ):
            self.assertIn(env_var, readme)


if __name__ == "__main__":
    unittest.main()
