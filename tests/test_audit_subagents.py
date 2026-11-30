"""Regression tests for Phase 2 subagents audit fixes (H2, H3, M1, M3, M5, M6, M7, Low #7-#11)."""
from __future__ import annotations

from contextlib import contextmanager
import importlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock
import urllib.error
import urllib.request

PLUGIN_DIR = Path(__file__).resolve().parents[1]
PKG_NAME = "agy_acp_spike_audit_subagents_pkg"

if PKG_NAME not in sys.modules:
    pkg = types.ModuleType(PKG_NAME)
    pkg.__path__ = [str(PLUGIN_DIR)]
    sys.modules[PKG_NAME] = pkg


def _load(mod_path: str):
    return importlib.import_module(f"{PKG_NAME}.{mod_path}")


class AuditSubagentsDelegationTests(unittest.TestCase):
    def setUp(self):
        self.db_mod = _load("subagents.delegation_bridge")
        self.ac_mod = _load("core.acp_client")

    def tearDown(self):
        self.db_mod.close_session_mcp()

    def _fake_agent(self, sid="sess-audit-1", *, toolsets=("delegation", "file")):
        return types.SimpleNamespace(
            session_id=sid,
            provider="agy-acp",
            _interrupt_requested=False,
            _parent_session_id=None,
            _delegate_depth=0,
            valid_tool_names={"delegate_task", "read_file"},
            enabled_toolsets=set(toolsets) if toolsets is not None else None,
            platform="desktop",
        )

    def _base_cfg(self, *, mode="tool_free", inherit_mcp_toolsets=True):
        return {
            "plugins": {
                "entries": {
                    "agy-acp-spike": {
                        "delegation_bridge": True,
                        "delegation_bridge_mode": mode,
                    }
                }
            },
            "delegation": {
                "backend": "default",
                "provider": "openai",
                "model": "gpt-4o-mini",
                "max_concurrent_children": 2,
                "child_timeout_seconds": 30,
                "subagent_auto_approve": None,
                "inherit_mcp_toolsets": inherit_mcp_toolsets,
            },
        }

    def test_h2_tool_free_resolves_zero_child_tools_with_real_host_toolset_resolver(self):
        from agent.subagent_lifecycle import SubagentLifecycleService
        import tools.delegate_tool as dt_host
        import tools.delegate_tool_config as dt_cfg
        from tools.delegate_tool_toolsets import _resolve_child_toolsets

        agent = self._fake_agent(toolsets=("delegation", "terminal", "file", "web"))
        captured = {}

        def fake_build_child(**kwargs):
            captured.update(kwargs)
            return types.SimpleNamespace(
                _subagent_id="sa-h2",
                provider="openai",
                model="gpt-4o-mini",
                _delegate_role="leaf",
                _delegate_depth=1,
            )

        def fake_run_child_lifecycle(*_a, **_kw):
            return {"status": "completed", "summary": "ok", "api_calls": 1, "duration_seconds": 0.1}

        cfg = self._base_cfg(mode="tool_free")
        with (
            mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
            mock.patch.object(self.db_mod, "SubagentLifecycleService", SubagentLifecycleService),
            mock.patch.object(self.db_mod, "_is_full_access", return_value=True),
            mock.patch("hermes_cli.config.load_config_readonly", return_value=cfg),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch.object(dt_cfg, "_load_config", return_value=cfg["delegation"]),
            mock.patch.object(
                dt_cfg,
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
            scope = self.db_mod._Scope(agent, "sess-audit-1")
            res = scope.call("delegate_launch", {"job_key": "h2", "goal": "summarize"})
            self.assertNotIn("error", res)
            self.assertEqual(captured.get("toolsets"), ["delegation"])
            child_ts, _child_disabled = _resolve_child_toolsets(agent, captured.get("toolsets"), "leaf")
            self.assertEqual(child_ts, [])
            scope.close()

    def test_h2_tool_free_refuses_when_parent_has_mcp_and_inherit_mcp_enabled(self):
        agent = self._fake_agent(toolsets=("delegation", "mcp-demo"))
        cfg = self._base_cfg(mode="tool_free", inherit_mcp_toolsets=True)
        with (
            mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
            mock.patch("hermes_cli.config.load_config_readonly", return_value=cfg),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch("tools.delegate_tool_config._get_inherit_mcp_toolsets", return_value=True),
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
            with self.assertRaises(self.db_mod._Refused):
                self.db_mod._Scope(agent, "sess-audit-1")

    def test_m5_smart_approval_mode_calls_request_tool_approval(self):
        agent = self._fake_agent()
        cfg = self._base_cfg(mode="full")

        class FakeLifecycle:
            def __init__(self, _resolver):
                pass

            def launch(self, _request):
                raise AssertionError("launch must not run when smart mode approval denies")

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
            mock.patch("tools.approval_context._get_approval_mode", return_value="smart"),
            mock.patch("tools.approval.request_tool_approval", return_value={"approved": False, "message": "denied"}) as gate,
        ):
            scope = self.db_mod._Scope(agent, "sess-audit-1")
            res = scope.call("delegate_launch", {"job_key": "m5", "goal": "do work"})
            self.assertEqual(res.get("error"), "NOT_APPROVED")
            gate.assert_called_once()
            scope.close()

    def test_11_approve_delegation_redacts_goal_context_and_binds_rule_digest(self):
        agent = self._fake_agent()
        cfg = self._base_cfg(mode="full")
        recorded = []

        def fake_gate(_tool, reason, *, rule_key=None, approval_callback=None):
            recorded.append((reason, rule_key))
            return {"approved": True}

        with (
            mock.patch.object(self.db_mod, "get_active_subagent_parent", lambda: agent),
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
            mock.patch("tools.approval.request_tool_approval", side_effect=fake_gate),
        ):
            scope = self.db_mod._Scope(agent, "sess-audit-1")
            ok1, _ = scope._approve_delegation(
                "delegate_run",
                "worker",
                goal="Inspect repo with sk-secret1234567890abcd\nand summarize",
                context="Authorization: Bearer tok-abcdefghij123456",
            )
            ok2, _ = scope._approve_delegation(
                "delegate_run",
                "worker",
                goal="Completely different hidden goal",
                context="Authorization: Bearer tok-abcdefghij123456",
            )
            ok3, _ = scope._approve_delegation(
                "delegate_run",
                "worker",
                goal="Inspect repo with sk-secret1234567890abcd\nand summarize",
                context="Different context payload",
            )
            self.assertTrue(ok1 and ok2 and ok3)
            self.assertEqual(len(recorded), 3)
            reason1, rule1 = recorded[0]
            _, rule2 = recorded[1]
            _, rule3 = recorded[2]
            self.assertIn("goal=", reason1)
            self.assertIn("context=", reason1)
            self.assertNotIn("\n", reason1)
            self.assertNotIn("sk-secret1234567890abcd", reason1)
            self.assertNotIn("tok-abcdefghij123456", reason1)
            self.assertTrue(rule1.startswith("agy-delegation/delegate_run/worker/"))
            self.assertEqual(len({rule1, rule2, rule3}), 3)
            scope.close()

    def test_m1_preserve_bearer_idle_401_fence_and_deferred_close(self):
        agent = self._fake_agent(sid="sess-m1")
        cfg = self._base_cfg(mode="tool_free")
        req = types.SimpleNamespace(session_id="sess-m1")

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
            with self.db_mod.delegation_mcp(agent, req, preserve_bearer=False) as d1:
                tok1 = d1[0]["headers"][0]["value"]
                url1 = d1[0]["url"]

            # Idle fence: between turns (_scope is None), even tok1 gets 401
            idle_req = urllib.request.Request(
                url1,
                data=b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
                headers={"Authorization": tok1, "Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(idle_req, timeout=3)
            self.assertEqual(ctx.exception.code, 401)

            # Pooled hit: preserve_bearer=True keeps identical descriptor + mcp_signature
            with self.db_mod.delegation_mcp(agent, req, preserve_bearer=True) as d2:
                tok2 = d2[0]["headers"][0]["value"]
                self.assertEqual(tok1, tok2)
                self.assertEqual(self.ac_mod._mcp_signature(d1), self.ac_mod._mcp_signature(d2))
                # Calling close_session_mcp mid-turn marks close_on_idle; active turn stays alive
                self.db_mod.close_session_mcp("sess-m1")
                live_req = urllib.request.Request(
                    d2[0]["url"],
                    data=b'{"jsonrpc":"2.0","id":2,"method":"tools/list"}',
                    headers={"Authorization": tok2, "Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
                    method="POST",
                )
                with urllib.request.urlopen(live_req, timeout=3) as resp:
                    self.assertEqual(resp.status, 200)

            # Once unbind() finished after mark_close_on_idle, relay is closed and removed
            self.assertEqual(self.db_mod._RELAYS, {})
            with self.assertRaises(Exception):
                urllib.request.urlopen(live_req, timeout=2)


class AuditSubagentsWorkspaceTests(unittest.TestCase):
    def setUp(self):
        self.wc_mod = _load("subagents.workspace_check")
        self.wt_mod = _load("subagents.workspace_tools")
        self.cw_mod = _load("subagents.child_worktree")

    def test_h3_child_worktree_enforces_sandbox_blocking_outside_read_and_network(self):
        if sys.platform != "darwin" or os.geteuid() == 0 or not os.access("/usr/bin/sandbox-exec", os.X_OK):
            self.skipTest("Darwin sandbox-exec required")
        with tempfile.TemporaryDirectory() as td:
            base = Path(td).resolve()
            secret = base / "outside-secret.txt"
            secret.write_text("TOP-SECRET-KEY", encoding="utf-8")
            work = base / "work"
            work.mkdir()
            (work / "check.sh").write_text(
                f"cat {secret} 2>&1 || true\n"
                "/usr/bin/python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9', timeout=1)\" 2>&1 || echo net-blocked\n",
                encoding="utf-8",
            )
            check = self.wc_mod.make_check(work, ["/bin/bash", "check.sh"], cancelled=lambda: False, sandbox=True)
            report = check()
            self.assertNotEqual(report.get("status"), "unsupported")
            self.assertNotIn("TOP-SECRET-KEY", report.get("output") or "")

        # Verify child_worktree.background_workspace passes sandbox=True to make_check
        with tempfile.TemporaryDirectory() as td:
            work = Path(td).resolve() / ".worktrees" / "subagent-sa1"
            work.mkdir(parents=True)
            agent = types.SimpleNamespace(
                _subagent_id="sa1",
                _parent_session_id="p1",
                _interrupt_requested=False,
                _delegate_parent_ref=lambda: types.SimpleNamespace(
                    session_id="p1", valid_tool_names={"read_file", "write_file", "terminal"}
                ),
                valid_tool_names={"read_file", "write_file", "terminal"},
            )
            seen = {}

            def fake_make_check(root, argv, **kw):
                seen["root"] = root
                seen["argv"] = argv
                seen["kw"] = kw
                return lambda: {"ok": True, "status": "passed", "returncode": 0, "message": "ok"}

            with (
                mock.patch.object(self.cw_mod, "granted_root", return_value=work),
                mock.patch.object(self.wc_mod, "make_check", side_effect=fake_make_check),
            ):
                with self.cw_mod.background_workspace(agent, {"child_test_argv": ["/bin/bash", "check.sh"]}):
                    pass
            self.assertTrue(seen["kw"].get("sandbox"))

    def test_m7_workspace_check_does_not_hang_on_setsid_grandchild(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            script = (
                "import os, subprocess, sys; "
                "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(10)'], start_new_session=True); "
                "print('done-ok'); sys.stdout.flush()"
            )
            orig_timeout = self.wc_mod._TIMEOUT
            self.wc_mod._TIMEOUT = 3.0
            try:
                check = self.wc_mod.make_check(root, [sys.executable, "-c", script], cancelled=lambda: False)
                t0 = time.monotonic()
                report = check()
                elapsed = time.monotonic() - t0
            finally:
                self.wc_mod._TIMEOUT = orig_timeout
            self.assertLess(elapsed, 2.5)
            self.assertTrue(report["ok"], msg=report)
            self.assertEqual(report["status"], "passed")
            self.assertIn("done-ok", report.get("output") or "")

    def test_low7_sensitive_blacklist_covers_variants_cloud_creds_keystores_and_history(self):
        for name in (
            "id_ed25519_sk",
            "id_rsa_github",
            "application_default_credentials.json",
            "service-account.json",
            ".s3cfg",
            ".boto",
            "release.keystore",
            "key.jks",
            ".bash_history",
            ".zsh_history",
        ):
            self.assertTrue(self.wt_mod._sensitive(name), msg=f"expected sensitive: {name}")
        self.assertFalse(self.wt_mod._sensitive("id_rsa.pub"))
        self.assertFalse(self.wt_mod._sensitive("README.md"))

    def test_12_tool_prefix_does_not_expose_dot_local_tree(self):
        with tempfile.TemporaryDirectory() as td:
            fake_home = (Path(td) / "home").resolve()
            local_bin = fake_home / ".local" / "bin"
            local_bin.mkdir(parents=True)
            pytest_bin = local_bin / "pytest"
            pytest_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            pytest_bin.chmod(0o755)
            with mock.patch.object(Path, "home", return_value=fake_home):
                prefix = self.wc_mod._tool_prefix(["pytest"], str(local_bin))
            self.assertEqual(prefix, str(local_bin))
            self.assertNotEqual(prefix, str(fake_home / ".local"))


class AuditSubagentsChildAndWatchTests(unittest.TestCase):
    def setUp(self):
        self.cs_mod = _load("subagents.child_sessions")
        self.ct_mod = _load("subagents.child_transport")
        self.ac_mod = _load("core.acp_client")
        self.watch_mod = _load("subagents.subagent_watch")

    def test_m3_child_sessions_incomplete_stop_reasons_and_low11_round2_fresh_session(self):
        agent = types.SimpleNamespace(
            _interrupt_requested=False,
            _session_db=None,
            _parent_session_id="parent-1",
            _subagent_id="sa-m3",
            _drain_pending_steer=lambda: None,
        )
        seen_session_ids = []

        @contextmanager
        def fake_child_workspace(**kw):
            seen_session_ids.append(("ws", kw.get("session_id")))
            yield "/tmp/isolated-cwd", object()

        def make_chat_turn(reply):
            def _chat_turn(**kw):
                seen_session_ids.append(("chat", kw.get("session_id")))
                if callable(kw.get("on_session")):
                    kw["on_session"]("acp-leaf-1")
                return dict(reply)
            return _chat_turn

        with (
            mock.patch.object(self.cs_mod, "_settings", return_value={"delegated_children": True}),
            mock.patch("gateway.hosted_room_execution_policy.current_room_execution_policy", return_value=None),
            mock.patch("tools.hosted_tool_policy.hosted_tool_refusal", return_value=None),
            mock.patch.object(self.ct_mod, "child_workspace", fake_child_workspace),
        ):
            for reason, txt, expect_sub in (
                ("max_tokens", "partial output", "max_tokens"),
                ("max_turn_requests", "", "max_turn_requests"),
                ("refusal", "", "refusal"),
            ):
                with mock.patch.object(
                    self.ac_mod,
                    "chat_turn",
                    make_chat_turn({"text": txt, "stop_reason": reason}),
                ):
                    req = types.SimpleNamespace(session_id="child-sess-m3", text="work", model="gemini-2.5-pro")
                    res = self.cs_mod.run_turn(agent, req)
                    self.assertTrue(res.get("incomplete"), msg=res)
                    self.assertIn(expect_sub, res.get("error") or "")
                    self.assertFalse(res.get("interrupted"))
                    if txt:
                        self.assertIn(txt, res.get("final_response") or "")
                    else:
                        self.assertEqual(res.get("final_response"), "")

            # Low #11: round 2 must NOT attempt session/resume with prior_sid inside disposable temp HOME
            seen_session_ids.clear()
            with mock.patch.object(
                self.ac_mod,
                "chat_turn",
                make_chat_turn({"text": "round2 ok", "stop_reason": "end_turn"}),
            ):
                req2 = types.SimpleNamespace(session_id="child-sess-m3", text="round 2", model="gemini-2.5-pro")
                seen_models = []

                @contextmanager
                def fake_child_workspace_with_model(**kw):
                    seen_models.append(kw.get("model"))
                    seen_session_ids.append(("ws", kw.get("session_id")))
                    yield "/tmp/isolated-cwd", object()

                with mock.patch.object(self.ct_mod, "child_workspace", fake_child_workspace_with_model):
                    res2 = self.cs_mod.run_turn(agent, req2)
                self.assertEqual(res2.get("final_response"), "round2 ok")
                self.assertEqual(seen_session_ids, [("ws", None), ("chat", None)])
                self.assertEqual(seen_models, ["gemini-2.5-pro"])

    def test_m6_low8_low9_subagent_watch(self):
        # Low #9: mirrored terminal output preserves real exit_code
        out_fail = json.loads(
            self.watch_mod._format_mirror_tool_output("terminal", "Command exited with code 2.\n\nCommand output:\nboom")
        )
        self.assertEqual(out_fail["exit_code"], 2)

        with tempfile.TemporaryDirectory() as td:
            brain = (Path(td) / "brain").resolve()
            parent_uuid = "11111111-1111-1111-1111-111111111111"
            child_a = "22222222-2222-2222-2222-222222222222"
            child_b = "33333333-3333-3333-3333-333333333333"
            for sid in (parent_uuid, child_a, child_b):
                (brain / sid / ".system_generated" / "logs").mkdir(parents=True)

            parent_tp = brain / parent_uuid / ".system_generated" / "logs" / "transcript.jsonl"
            child_a_tp = brain / child_a / ".system_generated" / "logs" / "transcript.jsonl"
            child_b_tp = brain / child_b / ".system_generated" / "logs" / "transcript.jsonl"
            parent_tp.write_text("", encoding="utf-8")

            agent = types.SimpleNamespace(session_id="h-parent", model="gemini-2.5-pro", _session_db=None)
            watcher = self.watch_mod.AgySubagentWatcher(agent, parent_agy_sid=parent_uuid, parent_hermes_sid="h-parent")
            watcher._brain = brain
            watcher.register("call-a", goal="alpha unique goal", role="alpha")
            watcher.register("call-b", goal="beta unique goal", role="beta")

            # Low #8: discovery before child transcripts exist must defer instead of binding child_b to unbound[0] (call-a)
            parent_tp.write_text(
                json.dumps({"type": "GENERIC", "content": f'Created the following subagent:\n{{"conversationId": "{child_b}"}}'}) + "\n"
                + json.dumps({"type": "GENERIC", "content": f'Created the following subagent:\n{{"conversationId": "{child_a}"}}'}) + "\n",
                encoding="utf-8",
            )
            watcher._poll_once()
            self.assertEqual(watcher._tracked["call-a"].child_sid, "")
            self.assertEqual(watcher._tracked["call-b"].child_sid, "")

            # Once child transcripts flush prompts, each binds to the matching role/goal
            child_b_tp.write_text(json.dumps({"type": "USER", "content": "beta unique goal"}) + "\n", encoding="utf-8")
            child_a_tp.write_text(json.dumps({"type": "USER", "content": "alpha unique goal"}) + "\n", encoding="utf-8")
            watcher._poll_once()
            self.assertEqual(watcher._tracked["call-a"].child_sid, child_a)
            self.assertEqual(watcher._tracked["call-b"].child_sid, child_b)

            # M6: mid-run SYSTEM_MESSAGE with sender=<child_a> must NOT mark child_a completed while still working
            with parent_tp.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps({
                        "type": "SYSTEM_MESSAGE",
                        "content": f"[Message] timestamp=2026-12-01 sender={child_a} priority=MESSAGE_PRIORITY_HIGH content=progress 50%",
                    })
                    + "\n"
                )
            with child_a_tp.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps({"type": "PLANNER_RESPONSE", "tool_calls": [{"name": "send_message", "args": {"Message": "progress 50%"}}]}) + "\n"
                    + json.dumps({"type": "GENERIC", "content": "Message sent to parent"}) + "\n"
                    + json.dumps({"type": "PLANNER_RESPONSE", "tool_calls": [{"name": "read_file", "args": {"Path": "a.py"}}]}) + "\n"
                )
            watcher._poll_once()
            self.assertFalse(watcher._tracked["call-a"].done)
            watcher._stop.set()

    def test_6_and_13_relay_bearer_model_pinning_and_budgets(self):
        real_key = "AIzaRealUpstreamKey1234567890"
        sse_payload = b'data: {"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}\n\n'
        seen_upstream_headers = []

        class FakeResp:
            def __init__(self, body_bytes):
                self.status = 200
                self.headers = types.SimpleNamespace(get_content_type=lambda: "text/event-stream")
                self._buf = io.BytesIO(body_bytes)

            def readline(self, limit=-1):
                return self._buf.readline(limit)

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        class FakeSock:
            def settimeout(self, _t):
                pass

            def shutdown(self, _how):
                pass

        class FakeConn:
            def __init__(self, body_bytes):
                self.body_bytes = body_bytes
                self.sock = FakeSock()

            def connect(self):
                pass

            def request(self, _method, _path, body=None, headers=None):
                seen_upstream_headers.append(dict(headers or {}))

            def getresponse(self):
                return FakeResp(self.body_bytes)

            def close(self):
                pass

        valid_req = json.dumps({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}).encode()

        def post(url, route, api_key, body=valid_req):
            req = urllib.request.Request(
                f"{url}{route}",
                data=body,
                headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
                method="POST",
            )
            return urllib.request.urlopen(req, timeout=3)

        # #6: per-launch random relay_token != real_key; real_key rejected by relay and sent only upstream
        # #13: model pinning + max_requests budget
        created_servers = []
        orig_server_cls = self.ct_mod._RelayServer

        class SpyRelayServer(orig_server_cls):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                created_servers.append(self)

        with (
            mock.patch.object(self.ct_mod, "_RelayServer", SpyRelayServer),
            mock.patch.object(self.ct_mod, "_connect_gemini", side_effect=lambda: FakeConn(sse_payload)),
        ):
            with self.ct_mod._relay(
                real_key,
                allowed_model="models/gemini-2.5-pro",
                max_requests=2,
            ) as (_port, url, relay_token):
                self.assertTrue(relay_token)
                self.assertNotEqual(relay_token, real_key)

                # Real key must be rejected with 403 at the relay
                with self.assertRaises(urllib.error.HTTPError) as ctx_real:
                    post(url, "v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse", real_key)
                self.assertEqual(ctx_real.exception.code, 403)
                ctx_real.exception.close()

                # Unpinned model must be rejected with 403 even with valid relay_token
                with self.assertRaises(urllib.error.HTTPError) as ctx_model:
                    post(url, "v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse", relay_token)
                self.assertEqual(ctx_model.exception.code, 403)
                ctx_model.exception.close()

                # Pinned model succeeds up to max_requests (2), then returns 429
                for _ in range(2):
                    with post(url, "v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse", relay_token) as resp:
                        self.assertEqual(resp.status, 200)
                        self.assertEqual(resp.read(), sse_payload)

                with self.assertRaises(urllib.error.HTTPError) as ctx_cap:
                    post(url, "v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse", relay_token)
                self.assertEqual(ctx_cap.exception.code, 429)
                ctx_cap.exception.close()

            # Teardown clears both api_key and relay_token
            srv = created_servers[-1]
            self.assertEqual(srv.api_key, "")
            self.assertEqual(srv.relay_token, "")
            self.assertTrue(srv.stopping)

            # Upstream received ONLY real_key, never relay_token
            self.assertEqual(len(seen_upstream_headers), 2)
            for hdrs in seen_upstream_headers:
                self.assertEqual(hdrs.get("x-goog-api-key"), real_key)

            # #13: max_total_bytes budget returns 429 when exceeded
            with self.ct_mod._relay(
                real_key,
                allowed_model="gemini-2.5-pro",
                max_requests=10,
                max_total_bytes=len(valid_req) + 10,
            ) as (_port2, url2, relay_token2):
                # 1st request fits body (len(valid_req)), response exceeds budget and stops stream
                with post(url2, "v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse", relay_token2) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(resp.read(), b"")
                # Subsequent request sees exhausted total_bytes and returns 429
                with self.assertRaises(urllib.error.HTTPError) as ctx_bytes:
                    post(url2, "v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse", relay_token2)
                self.assertEqual(ctx_bytes.exception.code, 429)
                ctx_bytes.exception.close()


if __name__ == "__main__":
    unittest.main()
