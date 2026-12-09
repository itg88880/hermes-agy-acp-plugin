"""Regression tests for host_shim, host_context, native_compact, native_usage, and plugin init."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
import importlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
PKG_NAME = "agy_acp_spike_unit_pkg"


def _load_plugin_submodules():
    if PKG_NAME not in sys.modules:
        pkg = types.ModuleType(PKG_NAME)
        pkg.__path__ = [str(PLUGIN_ROOT)]
        sys.modules[PKG_NAME] = pkg
    accounts_pkg_name = f"{PKG_NAME}.accounts"
    if accounts_pkg_name not in sys.modules:
        apkg = types.ModuleType(accounts_pkg_name)
        apkg.__path__ = [str(PLUGIN_ROOT / "accounts")]
        sys.modules[accounts_pkg_name] = apkg
    core_pkg_name = f"{PKG_NAME}.core"
    if core_pkg_name not in sys.modules:
        cpkg = types.ModuleType(core_pkg_name)
        cpkg.__path__ = [str(PLUGIN_ROOT / "core")]
        sys.modules[core_pkg_name] = cpkg
    sub_pkg_name = f"{PKG_NAME}.subagents"
    if sub_pkg_name not in sys.modules:
        spkg = types.ModuleType(sub_pkg_name)
        spkg.__path__ = [str(PLUGIN_ROOT / "subagents")]
        sys.modules[sub_pkg_name] = spkg

    host_shim = importlib.import_module(f"{PKG_NAME}.core.host_shim")
    host_context = importlib.import_module(f"{PKG_NAME}.core.host_context")
    native_compact = importlib.import_module(f"{PKG_NAME}.core.native_compact")
    native_usage = importlib.import_module(f"{PKG_NAME}.core.native_usage")
    adapter = importlib.import_module(f"{PKG_NAME}.core.adapter")
    return host_shim, host_context, native_compact, native_usage, adapter


@contextmanager
def _temp_hermes_home():
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp).resolve()
        prev_env = os.environ.get("HERMES_HOME")
        os.environ["HERMES_HOME"] = str(tmp_path)
        try:
            import hermes_constants

            prev_override = getattr(hermes_constants, "get_hermes_home_override", lambda: None)()
            set_ov = getattr(hermes_constants, "set_hermes_home_override", None)
            tok = set_ov(str(tmp_path)) if callable(set_ov) else None
            try:
                yield tmp_path
            finally:
                reset_ov = getattr(hermes_constants, "reset_hermes_home_override", None)
                if callable(reset_ov) and tok is not None:
                    reset_ov(tok)
                elif callable(set_ov):
                    set_ov(prev_override)
        finally:
            if prev_env is None:
                os.environ.pop("HERMES_HOME", None)
            else:
                os.environ["HERMES_HOME"] = prev_env


class _FakeDb:
    def __init__(self, configs: dict[str, dict] | None = None, *, fail_reads: bool = False):
        self.configs = configs if configs is not None else {}
        self.fail_reads = fail_reads

    def get_session_model_config_value(self, session_id: str, key: str):
        if self.fail_reads:
            raise RuntimeError("db unavailable")
        return (self.configs.get(session_id) or {}).get(key)

    def patch_session_model_config(self, session_id: str, patch_dict: dict):
        slot = self.configs.setdefault(session_id, {})
        slot.update(patch_dict)


def _create_state_db(db_path: Path, rows: list[dict]) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                id TEXT PRIMARY KEY,
                model TEXT,
                model_config TEXT,
                api_call_count INTEGER DEFAULT 0,
                input_tokens INTEGER DEFAULT 0,
                cache_read_tokens INTEGER DEFAULT 0,
                cache_write_tokens INTEGER DEFAULT 0,
                output_tokens INTEGER DEFAULT 0,
                started_at REAL DEFAULT 1000.0,
                ended_at REAL,
                last_activity_at REAL DEFAULT 1000.0,
                billing_provider TEXT,
                message_count INTEGER DEFAULT 0,
                tool_call_count INTEGER DEFAULT 0,
                rewind_count INTEGER DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT,
                role TEXT,
                content TEXT,
                active INTEGER DEFAULT 1
            )
            """
        )
        for r in rows:
            conn.execute(
                """
                INSERT INTO sessions (
                    id, model, model_config, api_call_count, input_tokens,
                    cache_read_tokens, cache_write_tokens, output_tokens,
                    started_at, ended_at, last_activity_at, billing_provider, message_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    r["id"],
                    r.get("model", "gemini-4-carbon"),
                    json.dumps(r.get("model_config") or {}),
                    r.get("api_call_count", 1),
                    r.get("input_tokens", 100),
                    r.get("cache_read_tokens", 50),
                    r.get("cache_write_tokens", 0),
                    r.get("output_tokens", 40),
                    r.get("started_at", 1000.0),
                    r.get("ended_at"),
                    r.get("last_activity_at", 1000.0),
                    r.get("billing_provider", "agy-acp"),
                    r.get("message_count", 2),
                ),
            )
        conn.commit()
    finally:
        conn.close()


class TestHostContext(unittest.TestCase):
    def setUp(self) -> None:
        _, self.hc, _, _, self.adapter = _load_plugin_submodules()
        self.hc._memory.clear()

    def test_sidecar_rule_freeze_persists_append_on_turn_2_and_recovers_missing_sidecar(self) -> None:
        with _temp_hermes_home() as home:
            db = _FakeDb()
            agent = types.SimpleNamespace(_session_db=db, skip_context_files=False, valid_tool_names={"skill_view"})
            req1 = types.SimpleNamespace(
                session_id="hs-1",
                text="hello",
                context=types.SimpleNamespace(history=(), turn_memory="", current_row_id="1", user_id="u1", profile_home=str(home)),
            )
            with patch.object(self.hc, "_global_gemini_rules", return_value=("GLOBAL RULE V1", None)), \
                 patch.object(self.hc, "_core_memory", return_value=("CORE MEM V1", None)), \
                 patch.object(self.hc, "_skills", return_value=("SKILL V1", None)):
                plan1 = self.hc.prepare(agent, req1, managed_account=True, extra_append="# Vision rule")

            self.assertIsNotNone(plan1.append)
            self.assertIn("GLOBAL RULE V1", plan1.append)
            self.assertIn("# Vision rule", plan1.append)
            sidecar = home / "cache" / "agy-acp-rules" / f"{plan1.stable_hash}.txt"
            self.assertTrue(sidecar.is_file(), "sidecar frozen rules file must exist after turn 1")
            self.assertEqual(sidecar.read_text(encoding="utf-8"), plan1.append)

            wm1 = self.hc.build_watermark(req1, plan1, applied=True, session_handle="agy-1", assistant_text="hi")

            # Mutate live rules; turn 2 must NOT drop append and must return frozen turn-1 text!
            req2 = types.SimpleNamespace(
                session_id="hs-1",
                text="second",
                context=types.SimpleNamespace(
                    history=({"role": "user", "content": "hello", "row_id": "1"}, {"role": "assistant", "content": "hi"}),
                    turn_memory="",
                    current_row_id="2",
                    user_id="u1",
                    profile_home=str(home),
                ),
            )
            with patch.object(self.hc, "_global_gemini_rules", return_value=("GLOBAL RULE V2", None)), \
                 patch.object(self.hc, "_core_memory", return_value=("CORE MEM V2", None)), \
                 patch.object(self.hc, "_skills", return_value=("SKILL V2", None)):
                plan2 = self.hc.prepare(
                    agent, req2, watermark=wm1, managed_account=True, extra_append="# Vision rule", session_handle="agy-1"
                )

            self.assertTrue(plan2.stable_delivered_before)
            self.assertEqual(plan2.stable_hash, plan1.stable_hash)
            self.assertEqual(plan2.append, plan1.append)

            # Even if peer doesn't support append capability, turn_text must NOT duplicate frozen rules on turn 2.
            rendered_t2 = self.hc.turn_text(plan2, "second", append_ok=False)
            self.assertNotIn("GLOBAL RULE V1", rendered_t2)

            # Delete sidecar while rules still match V1: turn 3 heals the same sidecar cleanly.
            sidecar.unlink()
            with patch.object(self.hc, "_global_gemini_rules", return_value=("GLOBAL RULE V1", None)), \
                 patch.object(self.hc, "_core_memory", return_value=("CORE MEM V1", None)), \
                 patch.object(self.hc, "_skills", return_value=("SKILL V1", None)):
                plan3_heal = self.hc.prepare(
                    agent, req2, watermark=wm1, managed_account=True, extra_append="# Vision rule", session_handle="agy-1"
                )
            self.assertTrue(plan3_heal.stable_delivered_before)
            self.assertEqual(plan3_heal.stable_hash, plan1.stable_hash)
            self.assertTrue(sidecar.is_file())

            # M8: Delete sidecar after live rules changed to V3: must NOT overwrite V1's sidecar hash!
            sidecar.unlink()
            with patch.object(self.hc, "_global_gemini_rules", return_value=("GLOBAL RULE V3", None)), \
                 patch.object(self.hc, "_core_memory", return_value=("", None)), \
                 patch.object(self.hc, "_skills", return_value=("", None)):
                plan3 = self.hc.prepare(
                    agent, req2, watermark=wm1, managed_account=True, extra_append="# Vision rule", session_handle="agy-1"
                )
            self.assertFalse(plan3.stable_delivered_before)
            self.assertTrue(plan3.repeat_text)
            self.assertNotEqual(plan3.stable_hash, plan1.stable_hash)
            self.assertFalse(sidecar.exists(), "must never write changed rules under old frozen hash")
            self.assertIn("GLOBAL RULE V3", plan3.append)
            new_sidecar = home / "cache" / "agy-acp-rules" / f"{plan3.stable_hash}.txt"
            self.assertTrue(new_sidecar.is_file())

            # Another session B still frozen on V1's hash must not receive A's V3 content.
            req_b = types.SimpleNamespace(
                session_id="hs-other",
                text="hello",
                context=types.SimpleNamespace(history=(), turn_memory="", current_row_id="1", user_id="u1", profile_home=str(home)),
            )
            with patch.object(self.hc, "_global_gemini_rules", return_value=("GLOBAL RULE V1", None)), \
                 patch.object(self.hc, "_core_memory", return_value=("CORE MEM V1", None)), \
                 patch.object(self.hc, "_skills", return_value=("SKILL V1", None)):
                plan_b = self.hc.prepare(
                    agent, req_b, watermark=wm1, managed_account=True, extra_append="# Vision rule", session_handle="agy-1"
                )
            self.assertIn("GLOBAL RULE V1", plan_b.append)
            self.assertNotIn("GLOBAL RULE V3", plan_b.append)

    def test_explicit_none_watermark_and_session_handle_change_ignore_old_watermark(self) -> None:
        with _temp_hermes_home() as home:
            db = _FakeDb({"hs-ws": {self.hc.CONTEXT_KEY: {"session_id": "agy-old", "last_row_id": "99", "stable_hash": "abcd1234", "stable_delivered": True}}})
            agent = types.SimpleNamespace(_session_db=db, skip_context_files=True)
            req = types.SimpleNamespace(
                session_id="hs-ws",
                text="after move",
                context=types.SimpleNamespace(history=({"role": "user", "content": "prior", "row_id": "1"},), turn_memory="", current_row_id="2", user_id="", profile_home=str(home)),
            )
            with patch.object(self.hc, "read_watermark", side_effect=AssertionError("read_watermark must not be called when watermark=None")):
                plan_none = self.hc.prepare(agent, req, watermark=None)
            self.assertEqual(plan_none.watermark, {})
            self.assertIn("prior", plan_none.preamble)

            # Session handle mismatch also resets watermark.
            plan_diff = self.hc.prepare(agent, req, session_handle="agy-new")
            self.assertEqual(plan_diff.watermark, {})
            self.assertIn("prior", plan_diff.preamble)

    def test_read_watermark_does_not_resurrect_from_memory_when_db_lacks_key_or_epoch_mismatches(self) -> None:
        with _temp_hermes_home():
            sid = "hs-ghost"
            self.hc.record_watermark_in_memory(sid, {"session_id": "agy-1", "last_row_id": "5", "binding_epoch": 1})
            healthy_empty_db = _FakeDb({sid: {}})
            agent_empty = types.SimpleNamespace(_session_db=healthy_empty_db)
            self.assertEqual(self.hc.read_watermark(agent_empty, sid), {})
            self.assertNotIn(self.hc._memory_key(sid), self.hc._memory)

            # Epoch mismatch also clears _memory and returns {}.
            self.hc.record_watermark_in_memory(sid, {"session_id": "agy-1", "last_row_id": "5", "binding_epoch": 1})
            mismatched_db = _FakeDb({
                sid: {
                    self.hc.CONTEXT_KEY: {"session_id": "agy-1", "last_row_id": "5", "binding_epoch": 1},
                    self.hc.BINDING_EPOCH_KEY: 2,
                }
            })
            agent_mismatch = types.SimpleNamespace(_session_db=mismatched_db)
            self.assertEqual(self.hc.read_watermark(agent_mismatch, sid), {})

            # Failing DB falls back to _memory.
            self.hc.record_watermark_in_memory(sid, {"session_id": "agy-mem", "last_row_id": "7"})
            failing_agent = types.SimpleNamespace(_session_db=_FakeDb(fail_reads=True))
            self.assertEqual(self.hc.read_watermark(failing_agent, sid).get("session_id"), "agy-mem")

    def test_outcome_state_unknown_and_replay_budget_with_summary_preservation(self) -> None:
        with _temp_hermes_home() as home:
            db = _FakeDb()
            agent = types.SimpleNamespace(_session_db=db, skip_context_files=True)
            req1 = types.SimpleNamespace(
                session_id="hs-unk",
                text="first\r\nquestion  ",
                context=types.SimpleNamespace(history=(), turn_memory="", current_row_id="10", user_id="", profile_home=str(home)),
            )
            plan1 = self.hc.prepare(agent, req1)
            self.hc.commit(agent, req1, plan1, session_handle="agy-u1", outcome_state="unknown")

            req2 = types.SimpleNamespace(
                session_id="hs-unk",
                text="follow-up",
                context=types.SimpleNamespace(
                    history=({"role": "user", "content": "first\nquestion", "row_id": "10"},),
                    turn_memory="",
                    current_row_id="11",
                    user_id="",
                    profile_home=str(home),
                ),
            )
            plan2 = self.hc.prepare(agent, req2, session_handle="agy-u1")
            self.assertIn("the previous turn ended before confirmation; its request may have already executed", plan2.notes)
            # Previous row was anchored, so it must NOT be replayed in preamble.
            self.assertEqual(plan2.delivered_row_keys, ())
            self.assertNotIn("first\nquestion", plan2.preamble)

            self.hc.commit(agent, req2, plan2, session_handle="agy-u1", outcome_state="delivered")
            self.assertFalse(self.hc.read_watermark(agent, "hs-unk").get("pending_unknown_row"))

            # Replay budget raised to 64/32000 and _compressed_summary at head is preserved.
            self.assertEqual(self.hc.MAX_ROWS, 64)
            self.assertEqual(self.hc.MAX_CHARS, 32000)
            summary_row = {"role": "assistant", "content": "SUMMARY_HEADER", "_compressed_summary": True, "row_id": "s0"}
            many_rows = (summary_row,) + tuple(
                {"role": "user" if i % 2 == 0 else "assistant", "content": f"row-{i}", "row_id": str(i)}
                for i in range(1, 90)
            )
            trimmed, truncated = self.hc._trim(many_rows)
            self.assertTrue(truncated)
            self.assertEqual(len(trimmed), 64)
            self.assertEqual(trimmed[0]["content"], "SUMMARY_HEADER")
            self.assertEqual(trimmed[-1]["content"], "row-89")

            # Fresh handoff head summary uses up to MAX_CHARS without 4K clipping when tail is tiny,
            # and reserves up to half MAX_CHARS for tail turns when tail is substantial.
            big_summary = {"role": "user", "content": "S" * 22000, "_compressed_summary": True, "row_id": "hs1"}
            short_ack = {"role": "assistant", "content": "Ready.", "row_id": "hs2"}
            t_fresh, trunc_fresh = self.hc._trim((big_summary, short_ack))
            self.assertFalse(trunc_fresh)
            self.assertEqual(len(t_fresh), 2)
            self.assertEqual(len(t_fresh[0]["content"]), 22000)

            heavy_tail = tuple(
                {"role": "user" if i % 2 == 0 else "assistant", "content": f"t{i}-" + ("x" * 3500), "row_id": f"ht{i}"}
                for i in range(8)
            )
            t_mixed, trunc_mixed = self.hc._trim((big_summary,) + heavy_tail)
            self.assertTrue(trunc_mixed)
            self.assertEqual(len(t_mixed[0]["content"]), self.hc.MAX_CHARS // 2)
            self.assertGreaterEqual(len(t_mixed), 5)
            self.assertEqual(t_mixed[-1]["row_id"], "ht7")

    def test_trim_budget_excludes_switch_and_failed_rows_and_preserves_summary_tail(self) -> None:
        # 1. tail_demand counts MAX_ROWS - 1 rows (not MAX_ROWS), avoiding MAX_ROW_CHARS waste.
        summary_body = "HEAD_ANCHOR\n" + ("M" * 29970) + "\nTAIL_ANCHOR"
        summary_row = {"role": "user", "content": summary_body, "_compressed_summary": True, "row_id": "s0"}
        tail_64 = tuple(
            {"role": "user" if i % 2 == 0 else "assistant", "content": "x" * 100, "row_id": f"r{i}"}
            for i in range(64)
        )
        trimmed, truncated = self.hc._trim((summary_row,) + tail_64)
        self.assertTrue(truncated)
        self.assertEqual(len(trimmed), 64)
        # 63 kept tail rows * 100 = 6300 -> head gets 32000 - 6300 = 25700 (not 25600).
        self.assertEqual(len(trimmed[0]["content"]), 25700)
        self.assertIn("HEAD_ANCHOR", trimmed[0]["content"])
        self.assertIn("TAIL_ANCHOR", trimmed[0]["content"])
        self.assertIn("… (truncated)", trimmed[0]["content"])

        # 2. _window filters runtime-switch and _turn_failed rows BEFORE _trim.
        rows = (
            summary_row,
            {"role": "assistant", "content": "[System: The active model for this chat has changed to agy]", "row_id": "sw1"},
            {"role": "assistant", "content": "The turn failed: boom", "_turn_failed": True, "row_id": "tf1"},
            {"role": "user", "content": "real-q", "row_id": "rq1"},
        )
        kept, w_trunc, anchor_lost = self.hc._window(rows, {})
        self.assertFalse(anchor_lost)
        self.assertFalse(w_trunc)
        self.assertEqual([r["row_id"] for r in kept], ["s0", "rq1"])
        # Because switch & failed rows were filtered pre-trim, summary_row was NOT clipped!
        self.assertEqual(len(kept[0]["content"]), len(summary_body))


class TestHostShimAndContracts(unittest.TestCase):
    def setUp(self) -> None:
        try:
            import hermes_bootstrap  # noqa: F401
        except Exception:
            pass
        for _mod_name in (
            "agent.transports.base",
            "agent.conversation_loop",
            "agent.turn_context_compaction",
            "hermes_cli.models_validate",
            "gateway.session_usage",
            "gateway.session_tui_reads",
            "gateway.session_mutations",
            "gateway.session_mutation_model",
            "gateway.session_mutation_compress",
        ):
            importlib.import_module(_mod_name)
        self.host_shim, self.hc, self.nc, self.nu, self.adapter = _load_plugin_submodules()
        self.host_shim.uninstall()
        self.host_shim._STATE["compress_cache"].clear()
        self.host_shim._STATE["compress_inflight"].clear()

    def tearDown(self) -> None:
        self.host_shim.uninstall()

    def test_compress_preview_never_calls_compact_session_and_formal_compress_contracts(self) -> None:
        compact_calls: list[dict] = []

        def fake_compact(owner, target_sid, request):
            compact_calls.append({"sid": target_sid, "preview": getattr(request, "preview", False)})
            return {"status": "compacted", "text": "Compacted OK"}

        self.host_shim.install()
        self.host_shim.register_native_compactor("acp_agent", fake_compact, provider="agy-acp")

        smc = sys.modules["gateway.session_mutation_compress"]
        # Ensure module is patched.
        self.host_shim.flush()

        class _FakeLive:
            source = types.SimpleNamespace(platform="desktop")
            route = "agent:main:local:1"
            running = False
            settling = {}
            compression_count = 0

            class _Stream:
                def __init__(self):
                    self.events = []

                def publish(self, sid, payload, event_type=None):
                    self.events.append((sid, payload, event_type))

            def __init__(self):
                self.event_stream = self._Stream()

        live = _FakeLive()
        row = types.SimpleNamespace(
            message_count=6,
            model="gemini-4-carbon",
            model_config={
                "provider": "agy-acp",
                "agy_acp_usage": {"provider": "agy-acp", "used": 12000, "size": 200000},
            },
        )
        store = types.SimpleNamespace(
            sessions=types.SimpleNamespace(get=lambda _sid: row),
            messages=types.SimpleNamespace(read_conversation=lambda _sid: []),
        )
        exec_state = ["idle"]

        class _Runner:
            def _resolve_session_agent_runtime(self, **_kw):
                return "gemini-4-carbon", {"api_mode": "acp_agent", "provider": "agy-acp"}

            def _cached_agent_for(self, _route):
                return None

        authority = types.SimpleNamespace(
            profile_id="default",
            runner=_Runner(),
            sessions={"s1": live},
            _handle=lambda _ref: types.SimpleNamespace(execution_state=exec_state[0]),
        )
        cfg = {"compression": {"checkpoint_required": False}}
        policy = types.SimpleNamespace(config=lambda _auth: cfg)
        prepared = {
            "snapshot": {
                "target": "s1",
                "target_revision": 3,
                "receipt": {"request_id": "req-1", "policy": policy},
            }
        }

        with patch("gateway.session_persistence.authority_persistence", return_value=store), \
             patch("gateway.session_policy.restore_policy", return_value=policy), \
             patch("gateway.session_policy.policy_scope", side_effect=lambda *_a, **_kw: contextlib.nullcontext()), \
             patch("gateway.session_usage.note_compression"), \
             patch("gateway.session_usage.snapshot_usage", return_value={"context_used": 12000}):
            import contextlib

            # 1. --preview never calls compactor!
            res_prev = asyncio.run(smc.prepare_compress(authority, live, {"focus": "--preview"}, prepared))
            self.assertEqual(res_prev["status"], "preview")
            self.assertEqual(compact_calls, [])
            self.assertEqual(res_prev["message_count"], 6)

            # 2. Running turn refuses formal compress.
            exec_state[0] = "running"
            from persistence.core.errors import AuthorityRefusal

            with self.assertRaises(AuthorityRefusal) as ctx_busy:
                asyncio.run(smc.prepare_compress(authority, live, {}, prepared))
            self.assertEqual(ctx_busy.exception.reason, "session_busy")
            self.assertEqual(compact_calls, [])

            # 3. Idle formal compress calls compactor once, returns status="noop" with summary dict, and caches idempotency.
            exec_state[0] = "idle"
            res1 = asyncio.run(smc.prepare_compress(authority, live, {}, prepared))
            res2 = asyncio.run(smc.prepare_compress(authority, live, {}, prepared))
            self.assertEqual(res1["status"], "noop")
            self.assertEqual(res1["native_status"], "compacted")
            self.assertIsInstance(res1["summary"], dict)
            self.assertIn("headline", res1["summary"])
            self.assertEqual(len(compact_calls), 1)
            self.assertEqual(res2["summary"], res1["summary"])
            self.assertTrue(any(ev[2] == "session.usage" for ev in live.event_stream.events))

            # 4. checkpoint_required=True raises AuthorityRefusal('compression_checkpoint_required').
            cfg["compression"]["checkpoint_required"] = True
            with self.assertRaises(AuthorityRefusal) as ctx_cp:
                asyncio.run(smc.prepare_compress(authority, live, {}, prepared))
            self.assertEqual(ctx_cp.exception.reason, "compression_checkpoint_required")

        # 5. Direct native_compact.compact with preview=True never calls compact_session.
        with patch.object(self.nc, "_adapter") as mock_adp:
            out = self.nc.compact(types.SimpleNamespace(), "s1", types.SimpleNamespace(preview=True))
            self.assertEqual(out["status"], "preview")
            mock_adp.assert_not_called()

    def test_rewind_rollback_no_side_effects_and_commit_preserves_usage_step_offset_and_cleans_files(self) -> None:
        with _temp_hermes_home() as home:
            self.host_shim.install()
            agy_sid = "11111111-2222-3333-4444-555555555555"
            db_path = home / "state.db"
            mc = {
                "provider": "agy-acp",
                "agy_acp_session": {
                    "session_id": agy_sid,
                    "account_id": "system",
                    "provider": "agy-acp",
                    "usage_step_offset": 42,
                    "handoff_child_sids": ["aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"],
                },
                "agy_acp_context": {"session_id": agy_sid, "last_row_id": "5"},
                "agy_acp_usage": {"provider": "agy-acp", "used": 900, "size": 100000},
            }
            _create_state_db(db_path, [{"id": "s-rew", "model_config": mc}])

            # Fake StoreHolder & rewind_in_transaction
            class _FakeHolder:
                def __init__(self, path: Path):
                    self.db_path = path

                def _execute_write(self, fn):
                    conn = sqlite3.connect(str(self.db_path))
                    try:
                        out = fn(conn)
                        conn.commit()
                        return out
                    except Exception:
                        conn.rollback()
                        raise
                    finally:
                        conn.close()

            fake_holder_mod = types.ModuleType("persistence.sqlite._holder")
            fake_holder_mod.StoreHolder = _FakeHolder
            fake_rew_mod = types.ModuleType("persistence.sqlite.conversation._store.mutation_transcript")
            attempts = [0]

            def orig_rewind(holder, conn, session_id, target_message_id, *a, **kw):
                attempts[0] += 1
                return ({"id": target_message_id}, [target_message_id], None, None)

            fake_rew_mod.rewind_in_transaction = orig_rewind

            with patch.dict(sys.modules, {
                "persistence.sqlite._holder": fake_holder_mod,
                "persistence.sqlite.conversation._store.mutation_transcript": fake_rew_mod,
            }):
                self.host_shim._PATCHED_MODULES.discard("persistence.sqlite._holder")
                self.host_shim._PATCHED_MODULES.discard("persistence.sqlite.conversation._store.mutation_transcript")
                self.host_shim.flush()

                holder = _FakeHolder(db_path)
                live_agent = types.SimpleNamespace(
                    provider="agy-acp",
                    api_mode="acp_agent",
                    session_id="s-rew",
                    _agy_acp_native_usage={"s-rew": {"used": 900, "size": 100000}},
                    _agy_live_tps=("s-rew", 55.0),
                )
                self.host_shim._track_agent(live_agent)

                snaps: list[list[dict]] = []
                evicts: list[str] = []
                cleanups: list[tuple] = []

                acp_client_mod = importlib.import_module(f"{PKG_NAME}.core.acp_client")
                account_usage_mod = importlib.import_module(f"{PKG_NAME}.accounts.account_usage")

                with patch.object(acp_client_mod, "evict_pooled_session", side_effect=lambda sid, **_kw: evicts.append(sid)), \
                     patch.object(account_usage_mod, "snapshot_sessions_before_delete", side_effect=lambda p, recs, **kw: snaps.append(recs) or 1), \
                     patch.object(account_usage_mod, "cleanup_agy_session_files", side_effect=lambda p, acct, sid: cleanups.append((acct, sid)) or {"removed_files": ["x"], "removed_brain": True}):

                    # 1. Rolled-back transaction must trigger ZERO external side effects.
                    def failing_tx(conn):
                        fake_rew_mod.rewind_in_transaction(holder, conn, "s-rew", 1)
                        raise RuntimeError("simulated SQLITE_BUSY / abort")

                    with self.assertRaises(RuntimeError):
                        holder._execute_write(failing_tx)

                    self.assertEqual(snaps, [])
                    self.assertEqual(evicts, [])
                    self.assertEqual(cleanups, [])

                    # 2. Retry + commit runs side effects ONCE after commit with full usage_step_offset & handoff_child_sids.
                    retried = [False]

                    def retry_then_commit(conn):
                        fake_rew_mod.rewind_in_transaction(holder, conn, "s-rew", 1)
                        if not retried[0]:
                            retried[0] = True
                            # Simulate internal retry re-running transaction body before commit.
                            fake_rew_mod.rewind_in_transaction(holder, conn, "s-rew", 1)
                        return "ok"

                    holder._execute_write(retry_then_commit)
                    self.assertEqual(len(snaps), 1)
                    self.assertEqual(len(snaps[0]), 1)
                    self.assertEqual(snaps[0][0]["usage_step_offset"], 42)
                    self.assertEqual(snaps[0][0]["handoff_child_sids"], ["aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"])
                    self.assertEqual(evicts, [agy_sid])
                    self.assertEqual(cleanups, [("system", agy_sid)])
                    self.assertNotIn("s-rew", live_agent._agy_acp_native_usage)
                    self.assertIsNone(live_agent._agy_live_tps)

                # Verify binding_epoch incremented and AGY keys stripped in SQLite.
                conn = sqlite3.connect(str(db_path))
                try:
                    raw_mc = json.loads(conn.execute("SELECT model_config FROM sessions WHERE id='s-rew'").fetchone()[0])
                finally:
                    conn.close()
                self.assertNotIn("agy_acp_session", raw_mc)
                self.assertEqual(raw_mc.get("agy_acp_binding_epoch"), 1)

    def test_prune_sessions_hook_snapshots_and_cleans_deleted_agy_sessions(self) -> None:
        with _temp_hermes_home() as home:
            self.host_shim.install()
            agy_sid = "22222222-3333-4444-5555-666666666666"
            db_path = home / "state.db"
            _create_state_db(db_path, [{
                "id": "s-prune",
                "ended_at": 100.0,
                "model_config": {
                    "provider": "agy-acp",
                    "agy_acp_session": {"session_id": agy_sid, "account_id": "system", "provider": "agy-acp"},
                },
            }])

            class _FakeMaint:
                def __init__(self, store):
                    self._store = store

                def prune_sessions(self, *a, **kw):
                    conn = sqlite3.connect(str(db_path))
                    conn.execute("DELETE FROM sessions WHERE id='s-prune'")
                    conn.commit()
                    conn.close()
                    return types.SimpleNamespace(count=1, deleted_ids=("s-prune",))

                def prune_empty_ghost_sessions(self, *a, **kw):
                    return ()

            fake_maint_mod = types.ModuleType("persistence.sqlite.housekeeping.maintenance")
            fake_maint_mod.SQLiteSessionMaintenance = _FakeMaint
            with patch.dict(sys.modules, {"persistence.sqlite.housekeeping.maintenance": fake_maint_mod}):
                self.host_shim._PATCHED_MODULES.discard("persistence.sqlite.housekeeping.maintenance")
                self.host_shim.flush()

                store = types.SimpleNamespace(scope=types.SimpleNamespace(profile_dir=home))
                maint = _FakeMaint(store)
                account_usage_mod = importlib.import_module(f"{PKG_NAME}.accounts.account_usage")
                snaps: list[list[dict]] = []
                cleanups: list[tuple] = []
                with patch.object(account_usage_mod, "snapshot_sessions_before_delete", side_effect=lambda p, recs, **kw: snaps.append(recs) or 1), \
                     patch.object(account_usage_mod, "cleanup_agy_session_files", side_effect=lambda p, acct, sid: cleanups.append((acct, sid)) or {"removed_files": [], "removed_brain": True}):
                    maint.prune_sessions(media_root=str(home))
                self.assertEqual(len(snaps), 1)
                self.assertEqual(snaps[0][0]["agy_sid"], agy_sid)
                self.assertEqual(cleanups, [("system", agy_sid)])

    def test_snapshot_usage_not_polluted_after_switching_to_openai_and_context_breakdown_uses_managed_home(self) -> None:
        self.host_shim.install()
        self.host_shim.flush()
        su = sys.modules["gateway.session_usage"]

        # Cold session switched to OpenAI still has stale agy_acp_usage in model_config.
        row_openai = types.SimpleNamespace(
            model="gpt-5",
            billing_provider="agy-acp",
            model_config={
                "provider": "openai",
                "agy_acp_usage": {"provider": "agy-acp", "used": 99999, "size": 200000, "avg_tps": 80.0},
            },
            as_session_row=lambda: {
                "model": "gpt-5",
                "input_tokens": 10,
                "output_tokens": 5,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "reasoning_tokens": 0,
                "api_call_count": 1,
            },
        )
        store = types.SimpleNamespace(sessions=types.SimpleNamespace(get=lambda _sid: row_openai))
        authority = types.SimpleNamespace(sessions={})
        ref = types.SimpleNamespace(session_id="s-sw")
        with patch("gateway.session_persistence.authority_persistence", return_value=store):
            snap = su.snapshot_usage(authority, ref, None)
        self.assertIsInstance(snap, dict)
        self.assertNotIn("native_context", snap)
        self.assertNotIn("context_source", snap)

        # Managed account /context resolves managed_home via route_for_turn and passes it to build_agy_context_breakdown.
        str_mod = sys.modules["gateway.session_tui_reads"]
        row_agy = types.SimpleNamespace(
            model="gemini-4-carbon",
            model_config={
                "provider": "agy-acp",
                "agy_acp_session": {"session_id": "33333333-4444-5555-6666-777777777777", "account_id": "a" * 32, "provider": "agy-acp"},
                "agy_acp_usage": {"provider": "agy-acp", "used": 500, "size": 100000},
            },
        )
        conn = types.SimpleNamespace(
            actor=types.SimpleNamespace(subject="local:owner"),
            authority=types.SimpleNamespace(
                agent=lambda _ref: None,
                authorize=lambda *_a: None,
                profile_id="default",
                sessions={"s-mg": types.SimpleNamespace(source=None)},
            ),
        )
        acct_rt = importlib.import_module(f"{PKG_NAME}.accounts.account_runtime")
        seen_homes: list = []

        def fake_breakdown(agy_sid, *, used=None, size=None, model="", managed_home=None):
            seen_homes.append(managed_home)
            return {"context_source": "native_acp", "context_used": used or 0}

        with patch("gateway.session_persistence.authority_persistence", return_value=types.SimpleNamespace(sessions=types.SimpleNamespace(get=lambda _sid: row_agy))), \
             patch.object(acct_rt, "route_for_turn", return_value=("a" * 32, Path("/tmp/managed-acct"))), \
             patch.object(self.nu, "build_agy_context_breakdown", side_effect=fake_breakdown):
            payload = asyncio.run(str_mod.context_breakdown(conn, types.SimpleNamespace(session_id="s-mg"), {}))
        self.assertEqual(payload["context_source"], "native_acp")
        self.assertEqual(seen_homes, [Path("/tmp/managed-acct")])

    def test_pre_turn_compaction_suppression_degraded_core_group_rollback_and_hot_reload_dispatch(self) -> None:
        self.host_shim.install()
        self.host_shim.flush()

        # 1. Pre-turn auto-compaction skipped for AGY whole-turn agent, kept for OpenAI.
        self.host_shim.register_whole_turn_runtime("acp_agent", lambda a, r: {}, provider="agy-acp")
        self.host_shim.register_native_compactor("acp_agent", lambda a, s, r=None: {}, provider="agy-acp")
        tcc = sys.modules["agent.turn_context_compaction"]
        agy_agent = types.SimpleNamespace(provider="agy-acp", api_mode="acp_agent", compression_enabled=True)
        msgs = [{"role": "user", "content": "hi"}]
        out_agy = tcc.run_turn_start_compaction(
            agy_agent,
            messages=msgs,
            system_message="sys",
            active_system_prompt="sys",
            conversation_history=msgs,
            current_turn_user_idx=0,
            user_message="hi",
            effective_task_id="t1",
        )
        self.assertFalse(out_agy.compressed)
        self.assertIs(out_agy.messages, msgs)

        # 2. Hot-reload updates singleton dispatch table so existing wrapper calls new host_shim implementation!
        conv = sys.modules["agent.conversation_loop"]
        wrapped_turn = conv._turn_without_loop
        reloaded = importlib.reload(self.host_shim)
        sentinel = {"final_response": "from-reloaded-impl"}
        called_new = []

        def fake_new_impl(orig_fn, agent, s, block_message="", *a, **kw):
            called_new.append(True)
            return sentinel

        sys._hermes_agy_acp_shim_state["dispatch"]["turn_without_loop"] = fake_new_impl
        self.assertEqual(wrapped_turn(agy_agent, types.SimpleNamespace(), ""), sentinel)
        self.assertEqual(called_new, [True])
        self.assertIs(sys._hermes_agy_acp_shim_state["active_module"], reloaded)

        # 3. Clean uninstall() restores originals and removes meta_path finder.
        reloaded.uninstall()
        self.assertFalse(any(getattr(f, "_agy_post_import_finder", False) for f in sys.meta_path))
        self.assertFalse(getattr(conv._turn_without_loop, "_agy_shimmed", False))

        # 4. Missing attr in core_turn group rolls back partial hooks and populates get_shim_health().
        broken_conv = types.ModuleType("agent.conversation_loop")  # missing _turn_without_loop
        fake_ai = types.ModuleType("agent.agent_init")
        fake_ai._build_client = lambda *a, **kw: None
        with patch.dict(sys.modules, {"agent.conversation_loop": broken_conv, "agent.agent_init": fake_ai}):
            reloaded.install()
            health = reloaded.get_shim_health()
            self.assertFalse(health["groups"]["core_turn"]["ok"])
            self.assertIn("agent.conversation_loop", health["degraded"])
            # agent.agent_init was rolled back as part of core_turn group so it isn't left half-patched!
            self.assertFalse(getattr(fake_ai._build_client, "_agy_shimmed", False))

    def test_models_validate_uses_picker_session_ctx_and_non_blocking_cache(self) -> None:
        self.host_shim.install()
        self.host_shim.flush()
        mv = sys.modules["hermes_cli.models_validate"]

        calls: list[tuple] = []

        class _FakeProf:
            fallback_models = ("agy",)

            def scoped_catalog(self, session_ctx=None, *, force_refresh=False, non_blocking=False):
                calls.append((session_ctx, non_blocking))
                return (["gemini-4-carbon"], {"raw_models": ["gemini-4-carbon"]})

        ctx_val = {"session_id": "s-mv", "state": {"agy_acp_session": {"session_id": "agy-m1", "account_id": "a" * 32}}}
        tok = self.host_shim._PICKER_SESSION_CTX.set(ctx_val)
        try:
            with patch("providers.get_provider_profile", return_value=_FakeProf()):
                verdict = mv.validate_requested_model("gemini-4-carbon", "agy-acp")
            self.assertTrue(verdict["accepted"])
            self.assertEqual(calls, [(ctx_val, True)])
        finally:
            self.host_shim._PICKER_SESSION_CTX.reset(tok)

    def test_native_usage_home_key_fallback_and_whole_turn_history_normalization(self) -> None:
        with _temp_hermes_home() as home:
            with patch("hermes_constants.hermes_home_key", side_effect=RuntimeError("boom")):
                hk = self.nu._home_key()
            self.assertEqual(os.path.realpath(hk), os.path.realpath(str(home)))

        msgs = [
            {"role": "assistant", "content": "Summary\r\nhead  ", "_compressed_summary": True, "_row_id": 1},
            {"role": "user", "content": [{"type": "text", "text": "Part A"}, {"type": "text", "text": "Part B "}], "_row_id": 2},
            {"role": "user", "content": "current", "_row_id": 3},
        ]
        hist = self.host_shim._build_whole_turn_history(msgs, 2)
        self.assertEqual(len(hist), 2)
        self.assertTrue(hist[0].get("_compressed_summary"))
        self.assertEqual(hist[0]["content"], "Summary\nhead")
        self.assertEqual(hist[1]["content"], "Part A\nPart B")

    def test_projected_messages_wire_valid_schema_and_name_id_coercion(self) -> None:
        step_groups = [
            {
                "reasoning": "检查配置文件",
                "commentary": "",
                "call_ids": ["agy_call:1.2/3", "agy_" + ("x" * 80)],
            },
            {
                "reasoning": "先说明进展",
                "commentary": "准备继续分析",
                "call_ids": [],
            },
        ]
        long_id = "agy_" + ("x" * 80)
        recorded = {
            "agy_call:1.2/3": {
                "call_id": "agy_call:1.2/3",
                "name": "agy/other",
                "args": {"cmd": "ls"},
                "result": '{"output": "ok"}',
                "closed": True,
            },
            long_id: {
                "call_id": long_id,
                "name": "mcp/custom.server:tool",
                "args": {"q": 1},
                "result": "done",
                "closed": True,
            },
        }
        rows = self.adapter._build_projected_step_messages(step_groups, recorded)
        self.assertEqual(len(rows), 4)
        asst_tc = rows[0]
        self.assertEqual(asst_tc["content"], "")
        self.assertEqual(asst_tc["finish_reason"], "tool_calls")
        self.assertEqual(asst_tc["reasoning"], "检查配置文件")
        self.assertEqual(asst_tc["reasoning_content"], "检查配置文件")
        for tc, trow in zip(asst_tc["tool_calls"], rows[1:3]):
            self.assertRegex(tc["id"], r"^[A-Za-z0-9_-]{1,64}$")
            self.assertEqual(tc["call_id"], tc["id"])
            self.assertEqual(trow["tool_call_id"], tc["id"])
            self.assertRegex(tc["function"]["name"], r"^[A-Za-z0-9_-]{1,64}$")
        self.assertEqual(asst_tc["tool_calls"][0]["function"]["name"], "agy_other")
        self.assertEqual(asst_tc["tool_calls"][1]["function"]["name"], "mcp_custom_server_tool")
        solo = rows[3]
        self.assertEqual(solo["finish_reason"], "stop")
        self.assertEqual(solo["reasoning_content"], "先说明进展")

    def test_foreign_model_replay_compacts_settled_agy_tools_and_keeps_prefix_stable(self) -> None:
        import copy
        import json

        fake_tc = types.ModuleType("agent.turn_context")

        def fake_orig_build(agent, messages, *args, **kwargs):
            return [copy.deepcopy(m) for m in messages], "sys"

        fake_tc.build_api_messages = fake_orig_build
        fake_tra = types.ModuleType("agent.turn_request_assembly")
        fake_tra.build_api_messages = fake_orig_build

        with patch.dict(sys.modules, {"agent.turn_context": fake_tc, "agent.turn_request_assembly": fake_tra}):
            self.host_shim.install()
            self.host_shim.flush()
            self.assertIs(fake_tra.build_api_messages, fake_tc.build_api_messages)

            big_output = json.dumps({"output": "HEAD_LINE\n" + ("middle_line\n" * 600) + "TAIL_LINE"})
            big_args = json.dumps({"command": "playwriter -e '" + ("a" * 1500) + "'"})
            durable = [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "调查问题"},
                {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [{
                        "id": "agy_call:legacy.1",
                        "type": "function",
                        "function": {"name": "agy/other", "arguments": big_args},
                    }],
                },
                {
                    "role": "tool",
                    "tool_call_id": "agy_call:legacy.1",
                    "content": big_output,
                },
                {
                    "role": "assistant",
                    "content": "根因已经查明：" + ("详细结论内容" * 20),
                },
                {"role": "user", "content": "再试试"},
                {
                    "role": "assistant",
                    "content": "This request was blocked by Gemini's filters. Please try rephrasing.",
                    "reasoning": "filter thought",
                    "reasoning_content": "filter thought",
                },
                {"role": "user", "content": "继续吧"},
            ]
            durable_snapshot = copy.deepcopy(durable)

            # AGY provider is untouched.
            agy_agent = types.SimpleNamespace(provider="agy-acp")
            agy_wire, _ = fake_tra.build_api_messages(agy_agent, durable)
            self.assertEqual(len(agy_wire[3]["content"]), len(big_output))

            # Foreign provider normalizes schema, compacts settled AGY output, rewrites Gemini refusal, and preserves durable.
            foreign_agent = types.SimpleNamespace(provider="custom")
            wire_t1, _ = fake_tra.build_api_messages(foreign_agent, durable)
            self.assertEqual(durable, durable_snapshot)
            self.assertEqual(wire_t1[2]["content"], "")
            self.assertEqual(wire_t1[2]["tool_calls"][0]["id"], "agy_call_legacy_1")
            self.assertEqual(wire_t1[2]["tool_calls"][0]["function"]["name"], "agy_other")
            self.assertEqual(wire_t1[3]["tool_call_id"], "agy_call_legacy_1")
            parsed_tool = json.loads(wire_t1[3]["content"])
            self.assertIn("HEAD_LINE", parsed_tool["output"])
            self.assertIn("TAIL_LINE", parsed_tool["output"])
            self.assertLess(len(wire_t1[3]["content"]), 800)
            self.assertEqual(wire_t1[6]["content"], "[Prior model declined this turn before model switch.]")
            self.assertEqual(wire_t1[6]["reasoning_content"], " ")
            self.assertNotIn("reasoning", wire_t1[6])

            # Turn 2 appends foreign assistant + user turns; prefix bytes must stay 100% identical!
            durable_t2 = copy.deepcopy(durable) + [
                {"role": "assistant", "content": "好的，这是切模型后的回复：" + ("结果" * 50)},
                {"role": "user", "content": "下一步"},
            ]
            wire_t2, _ = fake_tra.build_api_messages(foreign_agent, durable_t2)
            self.assertEqual(wire_t1, wire_t2[: len(wire_t1)])

    def test_switch_model_restores_full_toolsets_and_compression_enabled_across_roundtrip(self) -> None:
        load_calls: list[tuple] = []
        fake_ai = types.ModuleType("agent.agent_init")

        def fake_build_client(agent, api_key="", *_a, **_kw):
            agent.client = "openai-client"
            agent.api_key = api_key

        def fake_load_tools(agent, enabled_toolsets=None, disabled_toolsets=None, *_a, **_kw):
            load_calls.append((enabled_toolsets, disabled_toolsets))
            agent.tools = ["minimal"] if enabled_toolsets else ["full_tools_with_terminal"]

        fake_ai._build_client = fake_build_client
        fake_ai._load_tools = fake_load_tools

        fake_arh = types.ModuleType("agent.agent_runtime_helpers")
        switched_client_calls: list[str] = []

        def fake_build_switched_client(agent, new_provider, api_key, base_url, api_mode, new_norm):
            switched_client_calls.append(api_mode)
            agent.client = f"switched:{api_mode}"

        def fake_switch_model(agent, new_model, new_provider, api_key="", base_url="", api_mode="", capabilities=None):
            agent.model = new_model
            agent.provider = new_provider
            agent.api_mode = api_mode
            fake_arh._build_switched_client(agent, new_provider, api_key, base_url, api_mode, new_provider)

        fake_arh._build_switched_client = fake_build_switched_client
        fake_arh.switch_model = fake_switch_model

        fake_conv = types.ModuleType("agent.conversation_loop")
        fake_conv._turn_without_loop = lambda *_a, **_kw: None
        fake_tr = types.ModuleType("agent.transports")
        fake_tr.register_transport = lambda *_a, **_kw: None
        fake_tr.registered_api_modes = lambda: {"chat_completions"}

        with patch.dict(
            sys.modules,
            {
                "agent.agent_init": fake_ai,
                "agent.agent_runtime_helpers": fake_arh,
                "agent.conversation_loop": fake_conv,
                "agent.transports": fake_tr,
            },
        ):
            self.host_shim.install()
            self.host_shim.flush()

            # Start session on AGY: tools narrowed to minimal, compression_enabled saved then disabled.
            agent = types.SimpleNamespace(
                api_mode="acp_agent",
                provider="agy-acp",
                model="gemini-4-neon",
                compression_enabled=True,
                quiet_mode=False,
            )
            fake_ai._build_client(agent, "agy-acp")
            fake_ai._load_tools(agent, None, ["browser"])
            self.assertFalse(agent.compression_enabled)
            self.assertEqual(agent.tools, ["minimal"])

            # Switch mid-session to non-AGY: full tools + compression_enabled restored!
            fake_arh.switch_model(
                agent, "deepseek-v4.1-flash", "custom", api_key="k", base_url="https://example.com/v1", api_mode="chat_completions"
            )
            self.assertTrue(agent.compression_enabled)
            self.assertEqual(agent.tools, ["full_tools_with_terminal"])
            self.assertEqual(agent.client, "switched:chat_completions")
            self.assertFalse(agent.quiet_mode)

            # Switch back to AGY: skips OpenAI client build for process://agy-acp, disables compression, narrows tools.
            fake_arh.switch_model(
                agent, "gemini-4-hydrogen", "agy-acp", api_key="agy-acp", base_url="process://agy-acp", api_mode="acp_agent"
            )
            self.assertFalse(agent.compression_enabled)
            self.assertIsNone(agent.client)
            self.assertEqual(agent.tools, ["minimal"])
            self.assertEqual(switched_client_calls, ["chat_completions"])

    def test_context_breakdown_enforces_host_authorization_before_agy_branch(self) -> None:
        from persistence.core.errors import AuthorityRefusal

        self.host_shim.install()
        self.host_shim.flush()
        str_mod = sys.modules["gateway.session_tui_reads"]

        breakdown_calls: list[str] = []

        def fake_breakdown(agy_sid, **_kw):
            breakdown_calls.append(str(agy_sid))
            return {"context_source": "native_acp"}

        def deny_read(_actor, _ref, cap):
            if cap == "session:read":
                raise AuthorityRefusal("permission_denied")

        low_priv_conn = types.SimpleNamespace(
            actor=types.SimpleNamespace(subject="guest"),
            authority=types.SimpleNamespace(
                agent=lambda _ref: None,
                authorize=deny_read,
                profile_id="default",
                sessions={"s-1": types.SimpleNamespace(source=None)},
            ),
        )
        with patch.object(self.nu, "build_agy_context_breakdown", side_effect=fake_breakdown), \
             patch("gateway.session_persistence.authority_persistence", side_effect=AssertionError("must not read store before authorize")):
            with self.assertRaises(AuthorityRefusal) as ctx_denied:
                asyncio.run(str_mod.context_breakdown(low_priv_conn, types.SimpleNamespace(session_id="s-1"), {}))
            self.assertEqual(ctx_denied.exception.reason, "permission_denied")
            with self.assertRaises(AuthorityRefusal) as ctx_bad:
                asyncio.run(str_mod.context_breakdown(low_priv_conn, types.SimpleNamespace(session_id="s-1"), {"bogus": 1}))
            self.assertEqual(ctx_bad.exception.reason, "invalid_params")

            missing_conn = types.SimpleNamespace(
                actor=types.SimpleNamespace(subject="owner"),
                authority=types.SimpleNamespace(
                    agent=lambda _ref: None,
                    authorize=lambda *_a: None,
                    profile_id="default",
                    sessions={},
                ),
            )
            with self.assertRaises(AuthorityRefusal) as ctx_nf:
                asyncio.run(str_mod.context_breakdown(missing_conn, types.SimpleNamespace(session_id="s-1"), {}))
            self.assertEqual(ctx_nf.exception.reason, "not_found")
        self.assertEqual(breakdown_calls, [])

    def test_compress_dedup_requires_distinct_request_id_via_write_mutation_and_no_empty_id_cache(self) -> None:
        compact_calls: list[str] = []

        def fake_compact(owner, target_sid, _req):
            idx = len(compact_calls) + 1
            compact_calls.append(target_sid)
            return {"status": "compacted" if idx != 2 else "skipped", "text": f"call-{idx}"}

        self.host_shim.install()
        self.host_shim.flush()
        self.host_shim.register_native_compactor("acp_agent", fake_compact, provider="agy-acp")

        smc = sys.modules["gateway.session_mutation_compress"]
        sm = sys.modules["gateway.session_mutations"]

        class _FakeLive:
            source = types.SimpleNamespace(platform="desktop")
            route = "agent:main:local:dedup"
            running = False
            settling = {}
            compression_count = 0

            class _Stream:
                def publish(self, *_a, **_kw):
                    pass

            event_stream = _Stream()

        live = _FakeLive()
        row = types.SimpleNamespace(
            message_count=4,
            model="gemini-4-carbon",
            model_config={"provider": "agy-acp", "agy_acp_usage": {"provider": "agy-acp", "used": 800, "size": 10000}},
        )
        store = types.SimpleNamespace(
            sessions=types.SimpleNamespace(get=lambda _sid: row),
            messages=types.SimpleNamespace(read_conversation=lambda _sid: []),
        )
        policy = types.SimpleNamespace(config=lambda _auth: {"compression": {"checkpoint_required": False}})
        authority = types.SimpleNamespace(
            profile_id="default",
            runner=types.SimpleNamespace(
                _resolve_session_agent_runtime=lambda **_kw: ("gemini-4-carbon", {"api_mode": "acp_agent", "provider": "agy-acp"}),
                _cached_agent_for=lambda _r: None,
            ),
            sessions={"s-dedup": live},
            _handle=lambda _ref: types.SimpleNamespace(execution_state="idle"),
        )
        # Receipt intentionally omits request_id (matching stock host prepare_only).
        prepared = {"snapshot": {"target": "s-dedup", "target_revision": 5, "receipt": {"policy": policy}}}

        async def fake_orig_write(auth, ref, params, *_a, **_kw):
            return await smc.prepare_compress(auth, live, params.get("payload") or {}, prepared)

        with patch.object(sm, "write_mutation", wraps=fake_orig_write):
            self.host_shim._PATCHED_MODULES.discard("gateway.session_mutations")
            # Force re-hook onto wrapped fake_orig_write on module object
            sm.write_mutation = fake_orig_write
            self.host_shim.flush()

            import contextlib
            with patch("gateway.session_persistence.authority_persistence", return_value=store), \
                 patch("gateway.session_policy.restore_policy", return_value=policy), \
                 patch("gateway.session_policy.policy_scope", side_effect=lambda *_a, **_kw: contextlib.nullcontext()), \
                 patch("gateway.session_usage.note_compression"), \
                 patch("gateway.session_usage.snapshot_usage", return_value={"context_used": 800}):
                ref = types.SimpleNamespace(session_id="s-dedup")
                r_a1 = asyncio.run(sm.write_mutation(authority, ref, {"request_id": "req-A", "payload": {}}, None))
                r_a2 = asyncio.run(sm.write_mutation(authority, ref, {"request_id": "req-A", "payload": {}}, None))
                r_b = asyncio.run(sm.write_mutation(authority, ref, {"request_id": "req-B", "payload": {}}, None))
                # Empty request_id must never hit or populate cache.
                r_no_id_1 = asyncio.run(smc.prepare_compress(authority, live, {}, prepared))
                r_no_id_2 = asyncio.run(smc.prepare_compress(authority, live, {}, prepared))

            self.assertEqual(r_a1["native_status"], "compacted")
            self.assertEqual(r_a2["native_status"], "compacted")
            self.assertEqual(r_b["native_status"], "skipped")
            self.assertEqual(r_no_id_1["native_status"], "compacted")
            self.assertEqual(r_no_id_2["native_status"], "compacted")
            self.assertEqual(len(compact_calls), 4)

    def test_picker_cold_bound_drops_default_models_and_prepare_model_sets_picker_ctx(self) -> None:
        self.host_shim.install()
        self.host_shim.flush()
        mv = sys.modules["hermes_cli.models_validate"]
        smm = sys.modules["gateway.session_mutation_model"]

        # 1. D10: bound session with unreadable/cold catalog (ids=None) must NOT retain default account models.
        class _ColdBoundProf:
            fallback_models = ("agy",)

            def scoped_catalog(self, session_ctx=None, **_kw):
                return None, {"scope": "session", "account": "1111222233334444"}

        rows = [{
            "slug": "agy-acp",
            "models": ["default-acct-only-model", "gemini-4-neon"],
            "total_models": 2,
            "model_names": {"default-acct-only-model": "Default Only"},
            "model_efforts": {"default-acct-only-model": ["high"]},
        }]
        tok = self.host_shim._PICKER_SESSION_CTX.set({"session_id": "s-bound", "state": {"agy_acp_session": {"session_id": "agy-1"}}})
        try:
            with patch("providers.get_provider_profile", return_value=_ColdBoundProf()):
                self.host_shim._enrich_agy_picker_rows(rows, non_blocking=True)
        finally:
            self.host_shim._PICKER_SESSION_CTX.reset(tok)
        self.assertEqual(rows[0]["models"], ["agy"])
        self.assertEqual(rows[0]["total_models"], 1)
        self.assertNotIn("model_names", rows[0])
        self.assertNotIn("model_efforts", rows[0])
        self.assertIn("目录暂不可读", rows[0]["warning"])

        # 2. prepare_model sets _PICKER_SESSION_CTX and validate_requested_model rejects default-only model for bound catalog.
        seen_ctx: list = []

        class _BoundProf:
            fallback_models = ("agy",)

            def scoped_catalog(self, session_ctx=None, **_kw):
                seen_ctx.append(session_ctx)
                return ["bound-only-model"], {"scope": "session", "account": "bbbbccccddddeeee", "raw_models": ["bound-only-model"]}

        bound_row = types.SimpleNamespace(
            model_config={"provider": "agy-acp", "agy_acp_session": {"session_id": "agy-b1", "account_id": "b" * 32}}
        )
        store = types.SimpleNamespace(sessions=types.SimpleNamespace(get=lambda _sid: bound_row))
        authority = types.SimpleNamespace(profile_id="default", agent=lambda _ref: None, runner=types.SimpleNamespace())
        live = types.SimpleNamespace(route="agent:main:local:1")
        prepared = {"snapshot": {"target": "s-pm"}}

        async def fake_prepare_model(_auth, _live, payload, _prep):
            with patch("providers.get_provider_profile", return_value=_BoundProf()):
                v_ok = mv.validate_requested_model("bound-only-model", "agy-acp")
                v_bad = mv.validate_requested_model("default-acct-only-model", "agy-acp")
            return {"ok": v_ok, "bad": v_bad, "ctx": self.host_shim._PICKER_SESSION_CTX.get()}

        with patch.object(smm, "prepare_model", fake_prepare_model):
            self.host_shim._PATCHED_MODULES.discard("gateway.session_mutation_model")
            self.host_shim.flush()
            with patch("gateway.session_persistence.authority_persistence", return_value=store):
                out = asyncio.run(smm.prepare_model(authority, live, {"model": "bound-only-model"}, prepared))
        self.assertTrue(out["ok"]["accepted"])
        self.assertFalse(out["bad"]["accepted"])
        self.assertEqual(seen_ctx[0]["session_id"], "s-pm")
        self.assertEqual(seen_ctx[0]["state"]["agy_acp_session"]["account_id"], "b" * 32)

    def test_cold_session_stats_recovers_agy_watermark_and_ignores_switched_provider(self) -> None:
        self.host_shim.install()
        self.host_shim.flush()
        su = sys.modules["gateway.session_usage"]

        row_agy = types.SimpleNamespace(
            model="gemini-4-carbon",
            billing_provider="agy-acp",
            model_config={
                "provider": "agy-acp",
                "agy_acp_usage": {"provider": "agy-acp", "used": 4200, "size": 10000, "avg_tps": 64.5},
            },
        )
        row_openai = types.SimpleNamespace(
            model="gpt-5",
            billing_provider="agy-acp",
            model_config={
                "provider": "openai",
                "agy_acp_usage": {"provider": "agy-acp", "used": 4200, "size": 10000, "avg_tps": 64.5},
            },
        )

        async def _resolve(*_a, **_kw):
            return None

        conn_agy = types.SimpleNamespace(
            actor=types.SimpleNamespace(subject="owner"),
            authority=types.SimpleNamespace(
                resolve=_resolve,
                agent=lambda _ref: None,
                sessions={"s-cold": types.SimpleNamespace(compression_count=2)},
            ),
        )
        with patch("gateway.session_persistence.authority_persistence", return_value=types.SimpleNamespace(sessions=types.SimpleNamespace(get=lambda _sid: row_agy))):
            st_agy = asyncio.run(su.stats(conn_agy, types.SimpleNamespace(session_id="s-cold"), {"session_id": "s-cold"}))
        self.assertEqual(st_agy["context_source"], "native_acp")
        self.assertEqual(st_agy["context_tokens"], 4200)
        self.assertEqual(st_agy["last_prompt_tokens"], 4200)
        self.assertEqual(st_agy["context_length"], 10000)
        self.assertEqual(st_agy["tokens_per_s"], 64.5)
        self.assertEqual(st_agy["compression_count"], 2)

        with patch("gateway.session_persistence.authority_persistence", return_value=types.SimpleNamespace(sessions=types.SimpleNamespace(get=lambda _sid: row_openai))):
            st_openai = asyncio.run(su.stats(conn_agy, types.SimpleNamespace(session_id="s-cold"), {"session_id": "s-cold"}))
        self.assertNotIn("native_context", st_openai)
        self.assertIsNone(st_openai["context_source"])
        self.assertEqual(st_openai["context_tokens"], 0)

    def test_extract_user_turn_preserves_multimodal_parts_when_persist_override_is_string(self) -> None:
        img_part = {"type": "image_url", "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="}}
        user_msg = [{"type": "text", "text": "[synthetic prefix] describe image"}, img_part]
        text, parts = self.host_shim._extract_user_turn("describe image", user_msg)
        self.assertEqual(text, "describe image")
        self.assertEqual(parts, (img_part,))

    def test_delete_and_rewind_collect_extra_child_sids_from_subagent_rows(self) -> None:
        with _temp_hermes_home() as home:
            db_path = home / "state.db"
            parent_agy = "11111111-2222-3333-4444-555555555555"
            child_agy = "99999999-8888-7777-6666-555555555555"
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute(
                    """
                    CREATE TABLE sessions (
                        id TEXT PRIMARY KEY,
                        source TEXT,
                        parent_session_id TEXT,
                        model TEXT,
                        model_config TEXT,
                        api_call_count INTEGER DEFAULT 0,
                        input_tokens INTEGER DEFAULT 0,
                        cache_read_tokens INTEGER DEFAULT 0,
                        cache_write_tokens INTEGER DEFAULT 0,
                        output_tokens INTEGER DEFAULT 0,
                        started_at REAL DEFAULT 1000.0,
                        ended_at REAL,
                        last_activity_at REAL DEFAULT 1000.0
                    )
                    """
                )
                conn.execute(
                    "INSERT INTO sessions (id, source, model, model_config) VALUES (?, ?, ?, ?)",
                    (
                        "p-1",
                        "desktop",
                        "gemini-4-carbon",
                        json.dumps({"provider": "agy-acp", "agy_acp_session": {"session_id": parent_agy, "account_id": "system", "provider": "agy-acp"}}),
                    ),
                )
                conn.execute(
                    "INSERT INTO sessions (id, source, parent_session_id, model, model_config) VALUES (?, ?, ?, ?, ?)",
                    (
                        "sub-1",
                        "subagent",
                        "p-1",
                        "gemini-4-carbon",
                        json.dumps({"agy_child_conversation_id": child_agy}),
                    ),
                )
                conn.commit()

                pre_map = self.host_shim._read_agy_sessions_map(home)
                self.assertEqual(pre_map["p-1"]["extra_child_sids"], [child_agy])

                rec = self.host_shim._reset_agy_session_on_rewind_conn(conn, "p-1", profile_dir=home)
                self.assertIsNotNone(rec)
                self.assertEqual(rec["extra_child_sids"], [child_agy])
            finally:
                conn.close()

    def test_child_run_propagates_worktree_info_to_child_agent(self) -> None:
        wt_info = {"path": "/tmp/repo/.worktrees/subagent-t1", "branch": "hermes-subagent/subagent-t1", "repo_root": "/tmp/repo"}
        fake_mod = types.ModuleType("tools.delegate_tool_child_run")

        class _FakeChildRun:
            def __init__(self, child):
                self.child = child
                self.worktree_info = None

            def seed_workspace(self):
                self.worktree_info = dict(wt_info)

            def await_child(self):
                return {"ok": True}, None, False

        fake_mod._ChildRun = _FakeChildRun

        with patch.dict(sys.modules, {"tools.delegate_tool_child_run": fake_mod}):
            self.host_shim.install()
            self.host_shim._PATCHED_MODULES.discard("tools.delegate_tool_child_run")
            self.host_shim.flush()

            child = types.SimpleNamespace()
            run = _FakeChildRun(child)
            run.seed_workspace()
            self.assertEqual(child._delegate_worktree_info, wt_info)

            child2 = types.SimpleNamespace()
            run2 = _FakeChildRun(child2)
            run2.worktree_info = dict(wt_info)
            run2.await_child()
            self.assertEqual(child2._delegate_worktree_info, wt_info)

        # Canonical v1.0.0 module path `agent.subagents.child_run` must also patch and propagate.
        fake_v1_mod = types.ModuleType("agent.subagents.child_run")

        class _FakeV1ChildRun:
            def __init__(self, child):
                self.child = child
                self.worktree_info = None

            def seed_workspace(self):
                self.worktree_info = dict(wt_info)

            def await_child(self):
                return {"ok": True}, None, False

        fake_v1_mod._ChildRun = _FakeV1ChildRun
        with patch.dict(sys.modules, {"agent.subagents.child_run": fake_v1_mod}):
            self.host_shim._PATCHED_MODULES.discard("agent.subagents.child_run")
            self.host_shim.flush()
            child_v1 = types.SimpleNamespace()
            run_v1 = _FakeV1ChildRun(child_v1)
            run_v1.seed_workspace()
            self.assertEqual(child_v1._delegate_worktree_info, wt_info)

    def test_agy_picker_and_apply_caps_mirror_model_efforts_to_reasoning_efforts(self) -> None:
        class _ScopedProf:
            fallback_models = ("agy",)

            def scoped_catalog(self, session_ctx=None, **_kw):
                return ["gemini-4-neon", "gemini-3.5-flash-lite", "gemini-pro-orchestrator-neon"], {
                    "scope": "default-account",
                    "account": "aaaa1111bbbb2222",
                    "model_names": {"gemini-4-neon": "Gemini 4 Neon"},
                    "model_efforts": {"gemini-4-neon": ["low", "medium", "high", "xhigh"]},
                }

        rows = [{
            "slug": "agy-acp",
            "models": ["stale-model", "gemini-4-neon"],
            "total_models": 2,
            "capabilities": {
                "stale-model": {"fast": False, "reasoning": True, "reasoning_efforts": ["max"]},
                "gemini-4-neon": {"fast": False, "reasoning": True},
                "gemini-3.5-flash-lite": {"fast": False, "reasoning": False, "reasoning_efforts": ["high"]},
            },
        }]
        with patch("providers.get_provider_profile", return_value=_ScopedProf()):
            self.host_shim._enrich_agy_picker_rows(rows, non_blocking=True)

        caps = rows[0]["capabilities"]
        self.assertNotIn("stale-model", caps)
        self.assertEqual(caps["gemini-4-neon"]["reasoning_efforts"], ["low", "medium", "high", "xhigh"])
        self.assertIs(caps["gemini-4-neon"]["can_disable_reasoning"], False)
        self.assertNotIn("reasoning_efforts", caps["gemini-3.5-flash-lite"])
        # Newly surfaced fixed-tier model absent from initial capabilities must be reasoning=False.
        self.assertIn("gemini-pro-orchestrator-neon", caps)
        self.assertIs(caps["gemini-pro-orchestrator-neon"]["reasoning"], False)

        # _impl_apply_caps also enforces reasoning_efforts and can_disable_reasoning on pre-enriched rows.
        rows2 = [{
            "slug": "agy-acp",
            "models": ["gemini-4-neon"],
            "model_efforts": {"gemini-4-neon": ["medium", "high"]},
            "capabilities": {"gemini-4-neon": {"fast": False, "reasoning": True}},
        }]
        self.host_shim._impl_apply_caps(lambda _rows: None, rows2)
        self.assertEqual(rows2[0]["capabilities"]["gemini-4-neon"]["reasoning_efforts"], ["medium", "high"])
        self.assertIs(rows2[0]["capabilities"]["gemini-4-neon"]["can_disable_reasoning"], False)

    def test_verification_required_activates_fallback_or_uses_native_error_boundary(self) -> None:
        self.host_shim.install()
        self.host_shim.flush()
        conv = sys.modules["agent.conversation_loop"]

        # 1. Side-effect-free verification_required with fallback activates FailoverReason.auth,
        #    reloads tools/compression, syncs prompt, and returns None for generic-loop retry.
        activated_reasons: list = []
        reloaded: list = []

        def fake_try_activate(*, reason=None):
            activated_reasons.append(reason)
            ag.provider = "hp-wu"
            ag.model = "deepseek-v4.1-flash"
            ag.api_mode = "chat_completions"
            ag._cached_system_prompt = "fallback-prompt"
            return True

        ag = types.SimpleNamespace(
            api_mode="acp_agent",
            provider="agy-acp",
            session_id="s-verif-fb",
            model="gemini-4-neon",
            _gateway_user_id="u1",
            platform="desktop",
            compression_enabled=False,
            _agy_saved_compression_enabled=True,
            _has_pending_fallback=lambda: True,
            _try_activate_fallback=fake_try_activate,
            _buffer_diagnostic_status=lambda _msg: None,
            log_prefix="",
        )
        s = types.SimpleNamespace(
            original_user_message="hi",
            user_message="hi",
            messages=[{"role": "user", "content": "hi", "_row_id": "20"}],
            current_turn_user_idx=0,
            effective_task_id="t-fb",
            api_call_count=0,
            active_system_prompt="agy-prompt",
        )
        verif_runner = lambda _ag, _req: {
            "final_response": "",
            "error": "AGY account requires Google verification (VALIDATION_REQUIRED).",
            "error_code": "verification_required",
            "stop_reason": "error",
            "has_side_effects": False,
        }
        self.host_shim.register_whole_turn_runtime("acp_agent", verif_runner, provider="agy-acp")
        with (
            patch.object(self.host_shim, "_reload_agent_tools_for_mode", side_effect=reloaded.append),
            patch.object(conv, "_sync_failover_system_message", side_effect=lambda a, _m, _p: a._cached_system_prompt, create=True),
        ):
            out_fb = conv._turn_without_loop(ag, s, "")
        self.assertIsNone(out_fb)
        self.assertEqual(len(activated_reasons), 1)
        self.assertEqual(getattr(activated_reasons[0], "value", None), "auth")
        self.assertEqual(reloaded, [ag])
        self.assertIs(ag.compression_enabled, True)
        self.assertEqual(s.active_system_prompt, "fallback-prompt")
        self.assertEqual(s.api_call_count, 1)

        # 2. Verification failure WITH side effects must NOT replay via fallback.
        fb_called = []
        ag_se = types.SimpleNamespace(
            api_mode="acp_agent",
            provider="agy-acp",
            session_id="s-verif-se",
            model="gemini-4-neon",
            _gateway_user_id="u1",
            platform="desktop",
            _has_pending_fallback=lambda: True,
            _try_activate_fallback=lambda **kw: fb_called.append(kw) or True,
        )
        s_se = types.SimpleNamespace(
            original_user_message="hi",
            user_message="hi",
            messages=[{"role": "user", "content": "hi", "_row_id": "21"}],
            current_turn_user_idx=0,
            effective_task_id="t-se",
            api_call_count=0,
        )
        verif_se_runner = lambda _ag, _req: {
            "final_response": "",
            "error": "AGY account requires Google verification (VALIDATION_REQUIRED).",
            "error_code": "verification_required",
            "stop_reason": "error",
            "has_side_effects": True,
        }
        self.host_shim.register_whole_turn_runtime("acp_agent", verif_se_runner, provider="agy-acp")
        with patch.object(conv, "_finalize_from_state", side_effect=lambda _a, st: {
            "final_response": st.final_response, "messages": st.messages, "completed": not st.failed, "failed": st.failed,
        }):
            out_se = conv._turn_without_loop(ag_se, s_se, "")
        self.assertEqual(fb_called, [])
        self.assertEqual(out_se["final_response"], "")
        self.assertIs(out_se["completed"], False)
        self.assertIs(out_se["failed"], True)
        self.assertEqual(out_se["failure_reason"], "auth")
        self.assertEqual(out_se["error_code"], "verification_required")
        self.assertIn("VALIDATION_REQUIRED", out_se["error"])
        # Must NOT append a fake normal role="assistant" reply into messages.
        self.assertEqual([m["role"] for m in s_se.messages], ["user"])

        # 3. Verification failure with NO fallback leaves native error boundary (empty final_response, no fake assistant).
        ag_nofb = types.SimpleNamespace(
            api_mode="acp_agent",
            provider="agy-acp",
            session_id="s-verif-nofb",
            model="gemini-4-neon",
            _gateway_user_id="u1",
            platform="desktop",
            _has_pending_fallback=lambda: False,
            _try_activate_fallback=lambda **_kw: False,
        )
        s_nofb = types.SimpleNamespace(
            original_user_message="hi",
            user_message="hi",
            messages=[{"role": "user", "content": "hi", "_row_id": "22"}],
            current_turn_user_idx=0,
            effective_task_id="t-nofb",
            api_call_count=0,
        )
        self.host_shim.register_whole_turn_runtime("acp_agent", verif_runner, provider="agy-acp")
        with patch.object(conv, "_finalize_from_state", side_effect=lambda _a, st: {
            "final_response": st.final_response, "messages": st.messages, "completed": not st.failed, "failed": st.failed,
        }):
            out_nofb = conv._turn_without_loop(ag_nofb, s_nofb, "")
        self.assertEqual(out_nofb["final_response"], "")
        self.assertIs(out_nofb["completed"], False)
        self.assertEqual(out_nofb["failure_reason"], "auth")
        self.assertEqual([m["role"] for m in s_nofb.messages], ["user"])

        # 4. Cancelled turn with verification_required must NOT activate fallback.
        fb_cancel_called = []
        ag_can = types.SimpleNamespace(
            api_mode="acp_agent",
            provider="agy-acp",
            session_id="s-verif-can",
            model="gemini-4-neon",
            _gateway_user_id="u1",
            platform="desktop",
            _interrupt_requested=True,
            _has_pending_fallback=lambda: True,
            _try_activate_fallback=lambda **kw: fb_cancel_called.append(kw) or True,
        )
        s_can = types.SimpleNamespace(
            original_user_message="hi",
            user_message="hi",
            messages=[{"role": "user", "content": "hi", "_row_id": "23"}],
            current_turn_user_idx=0,
            effective_task_id="t-can",
            api_call_count=0,
        )
        with patch.object(conv, "_finalize_from_state", side_effect=lambda _a, st: {
            "final_response": st.final_response, "messages": st.messages, "completed": not st.failed, "failed": st.failed,
        }):
            conv._turn_without_loop(ag_can, s_can, "")
        self.assertEqual(fb_cancel_called, [])

        # 5. Primary route restoration back to whole-turn ACP skips OpenAI client build,
        #    clears client, disables host compression, and reloads ACP minimal tools — including
        #    after an in-place hot-reload where agent.agent_runtime_helpers was already in _PATCHED_MODULES.
        arh = importlib.import_module("agent.agent_runtime_helpers")
        orig_rpc = getattr(arh._rebuild_primary_client, "__wrapped__", arh._rebuild_primary_client)
        arh._rebuild_primary_client = orig_rpc
        self.host_shim._PATCHED_MODULES.add("agent.agent_runtime_helpers")
        self.assertFalse(getattr(arh._rebuild_primary_client, "_agy_shimmed", False))
        self.host_shim.flush()
        self.assertTrue(getattr(arh._rebuild_primary_client, "_agy_shimmed", False))
        reloaded_restore: list = []
        openai_called: list = []
        ag_rest = types.SimpleNamespace(
            api_mode="acp_agent",
            provider="agy-acp",
            model="gemini-4-neon",
            client="stale-openai-client",
            _anthropic_client="stale-anth",
            _is_anthropic_oauth=True,
            _client_kwargs={"api_key": "x"},
            compression_enabled=True,
            _create_openai_client=lambda *a, **kw: openai_called.append((a, kw)),
        )
        with patch.object(self.host_shim, "_reload_agent_tools_for_mode", side_effect=reloaded_restore.append):
            arh._rebuild_primary_client(ag_rest, {"api_mode": "acp_agent", "client_kwargs": {}}, reason="restore_primary")
        self.assertEqual(openai_called, [])
        self.assertIsNone(ag_rest.client)
        self.assertIsNone(ag_rest._anthropic_client)
        self.assertIs(ag_rest.compression_enabled, False)
        self.assertIs(ag_rest._agy_saved_compression_enabled, True)
        self.assertEqual(reloaded_restore, [ag_rest])

        # 6. Tool-tail verification_required with real turn_finalizer + _close_durable_failed_turn:
        #    keeps projected tool rows in trajectory, on_turn_complete, and durable storage,
        #    skips pending_tool_result normal assistant close, and writes native FAILED_TURN_DISPLAY_KIND.
        import agent.turn_finalizer as tf
        from agent.turn_explainers import TurnExplainersMixin
        FAILED_TURN_DISPLAY_KIND = conv.FAILED_TURN_DISPLAY_KIND
        persisted_log: list[list[dict]] = []
        trajectory_roles: list[list[str]] = []
        turn_complete_roles: list[list[str]] = []

        class _FakeDBTail:
            def __init__(self) -> None:
                self.rows: list[dict] = [{"role": "user", "content": "run tool"}]

            def latest_conversation_role(self, _sid: str) -> str:
                return self.rows[-1]["role"] if self.rows else ""

        fake_db = _FakeDBTail()

        def _flush_db(msgs: list[dict]) -> None:
            fake_db.rows = [dict(m) for m in msgs]
            persisted_log.append([dict(m) for m in msgs])

        tool_proj = (
            {"role": "assistant", "content": "", "tool_calls": [{"id": "tc1", "type": "function", "function": {"name": "terminal", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "tc1", "name": "terminal", "content": "ok"},
        )
        ag_tool = types.SimpleNamespace(
            api_mode="acp_agent",
            provider="agy-acp",
            base_url="process://agy-acp",
            session_id="s-verif-tool-tail",
            model="gemini-4-neon",
            requested_model="gemini-4-neon",
            _gateway_user_id="u1",
            platform="desktop",
            max_iterations=10,
            iteration_budget=types.SimpleNamespace(remaining=10, used=1, total=10, max_total=10),
            _session_db=fake_db,
            _persist_disabled=False,
            _flush_messages_to_session_db=_flush_db,
            _persist_session=lambda msgs, _h: _flush_db(msgs),
            _drop_trailing_empty_response_scaffolding=lambda _m: None,
            _save_trajectory=lambda msgs, *_a, **_kw: trajectory_roles.append([m.get("role", "") for m in msgs]),
            _cleanup_task_resources=lambda *_a, **_kw: None,
            _drain_pending_steer=lambda: None,
            _turn_completion_explainer_enabled=lambda: True,
            _format_turn_completion_explanation=TurnExplainersMixin._format_turn_completion_explanation,
            clear_interrupt=lambda: None,
            _tool_guardrail_halt_decision=None,
            _interrupt_message=None,
            _response_was_previewed=False,
            _reused_response_text=None,
            _current_streamed_assistant_text="",
            _has_pending_fallback=lambda: False,
            _try_activate_fallback=lambda **_kw: False,
            request_overrides={},
            context_compressor=types.SimpleNamespace(last_prompt_tokens=0, last_real_prompt_tokens=0),
            **{f"session_{k}": 0 for k in tf._SESSION_TOKEN_KEYS},
            **{f"session_{k}": (0.0 if "usd" in k else "unknown") for k in tf._SESSION_COST_KEYS},
        )
        s_tool = types.SimpleNamespace(
            original_user_message="run tool",
            user_message="run tool",
            messages=[{"role": "user", "content": "run tool", "_row_id": "30"}],
            conversation_history=[],
            current_turn_user_idx=0,
            effective_task_id="t-tool",
            turn_id="turn-tool-1",
            api_call_count=1,
            final_response="",
            interrupted=False,
            failed=False,
            vetoed=False,
            _turn_exit_reason="",
            _should_review_memory=False,
            _pending_verification_response=None,
            _pending_verification_response_previewed=False,
            preserved_verification_fallback=False,
        )
        tool_verif_runner = lambda _ag, _req: {
            "final_response": "",
            "error": "AGY account requires Google verification (VALIDATION_REQUIRED).",
            "error_code": "verification_required",
            "stop_reason": "error",
            "has_side_effects": True,
            "projected_messages": tool_proj,
        }
        self.host_shim.register_whole_turn_runtime("acp_agent", tool_verif_runner, provider="agy-acp")
        with (
            patch("agent.turn_finalizer._mirror_turn_to_memory", lambda *_a, **_kw: None),
            patch("agent.turn_finalizer._invoke_hook_safely", lambda *_a, **_kw: []),
            patch("agent.turn_finalizer.skill_review_due", lambda *_a, **_kw: False),
            patch("agent.turn_context.start_deferred_title_upgrade", lambda *_a, **_kw: None),
            patch("agent.prepared_compaction.maybe_prepare", lambda *_a, **_kw: None),
            patch("agent.agent_init_session.agent_interface", lambda _a: None),
            patch(
                "agent.conversation_loop._notify_context_engine_turn_complete",
                lambda _a, msgs, **_kw: turn_complete_roles.append([m.get("role", "") for m in msgs]),
            ),
        ):
            out_tool = conv._turn_without_loop(ag_tool, s_tool, "")
            out_tool["current_turn_user_idx"] = 0
            # Trajectory, on_turn_complete, and durable storage must ALL see the complete tool rows
            # without any sentinel or synthesized pending_tool_result normal assistant row.
            self.assertEqual(trajectory_roles, [["user", "assistant", "tool"]])
            self.assertEqual(turn_complete_roles, [["user", "assistant", "tool"]])
            self.assertEqual(fake_db.latest_conversation_role("s-verif-tool-tail"), "tool")
            self.assertEqual([m["role"] for m in out_tool["messages"]], ["user", "assistant", "tool"])
            conv._close_durable_failed_turn(ag_tool, out_tool)
        self.assertEqual(out_tool["messages"][-1]["role"], "assistant")
        self.assertEqual(out_tool["messages"][-1]["display_kind"], FAILED_TURN_DISPLAY_KIND)
        self.assertEqual(out_tool["messages"][-1]["display_metadata"]["error_surface"]["layer"], "auth")
        self.assertEqual(fake_db.rows[-1]["display_kind"], FAILED_TURN_DISPLAY_KIND)

        # 7. Reload -> uninstall -> install preserves _MISSING identity and cleanly restores/re-attaches
        #    SQLiteSessionRepository delete hooks (including upgrading from a legacy bare object() sentinel).
        sql_mod = importlib.import_module("persistence.sqlite.conversation.sessions")
        repo_cls = sql_mod.SQLiteSessionRepository
        self.host_shim.install()
        self.host_shim.flush()
        self.assertTrue(getattr(repo_cls, "_agy_delete_shimmed", False))
        # Simulate reload + legacy pre-fix bare object() sentinel on _agy_delete_shimmed.
        prev_missing = self.host_shim._MISSING
        self.host_shim = importlib.reload(self.host_shim)
        self.assertIs(self.host_shim._MISSING, prev_missing)
        self.host_shim.uninstall()
        self.assertFalse(hasattr(repo_cls, "_agy_delete_shimmed"))
        self.assertFalse(getattr(arh._rebuild_primary_client, "_agy_shimmed", False))
        orig_sql_delete = repo_cls.delete
        self.host_shim.install()
        self.host_shim.flush()
        self.assertTrue(getattr(repo_cls, "_agy_delete_shimmed", False))
        self.assertIsNot(repo_cls.delete, orig_sql_delete)
        self.assertTrue(getattr(arh._rebuild_primary_client, "_agy_shimmed", False))

    def test_host_tools_m1_bearer_preservation_idle_fencing_and_m9_one_shot_actions(self) -> None:
        from contextlib import contextmanager
        host_tools = importlib.import_module(f"{PKG_NAME}.core.host_tools")
        host_tools_transport = importlib.import_module(f"{PKG_NAME}.core.host_tools_transport")

        with _temp_hermes_home():
            providers_seen: list = []

            @contextmanager
            def fake_open_mcp(schemas, handle_call, *, name="host_tools", bearer_provider=None):
                providers_seen.append(bearer_provider)
                yield {"type": "http", "name": name, "url": "http://127.0.0.1:1/mcp",
                       "headers": [{"name": "Authorization", "value": bearer_provider() or "Bearer init"}]}

            agent = types.SimpleNamespace(session_id="h-m1", provider="agy-acp", valid_tool_names={"skill_view"})
            req = types.SimpleNamespace(session_id="h-m1")
            with patch.object(host_tools_transport, "open_host_tools_mcp", side_effect=fake_open_mcp), \
                 patch.object(host_tools, "_settings", return_value=("read", {}, False)), \
                 patch.object(host_tools, "session_refusal", return_value=None):
                host_tools.close_session_mcp()
                with host_tools.host_tools_mcp(agent, req, preserve_bearer=False) as d1:
                    b1 = d1[0]["headers"][0]["value"]
                    self.assertEqual(providers_seen[0](), b1)
                # Between turns, relay fences idle calls by returning empty bearer (HTTP 401).
                self.assertEqual(providers_seen[0](), "")
                # Pooled turn passes preserve_bearer=True -> descriptor headers stay identical!
                with host_tools.host_tools_mcp(agent, req, preserve_bearer=True) as d2:
                    b2 = d2[0]["headers"][0]["value"]
                    self.assertEqual(b1, b2)
                    self.assertEqual(providers_seen[0](), b2)
                # Non-preserved bind rotates bearer again.
                with host_tools.host_tools_mcp(agent, req, preserve_bearer=False) as d3:
                    b3 = d3[0]["headers"][0]["value"]
                    self.assertNotEqual(b2, b3)
                host_tools.close_session_mcp()

            # M9: patch/replace/edit/write_file/update must force one-shot approval, never permanent allowlist.
            scope = host_tools.Scope(agent, "h-m9", "write")
            recorded_calls: list[dict] = []

            def fake_request_tool_approval(rule, reason, *, rule_key="", approval_callback=None):
                choice = approval_callback(rule, reason) if callable(approval_callback) else "always"
                recorded_calls.append({"rule": rule, "rule_key": rule_key, "choice": choice})
                return {"approved": True}

            scope.approval = lambda *_a, **_kw: "always"
            fake_approval_mod = types.ModuleType("tools.approval")
            fake_approval_mod.request_tool_approval = fake_request_tool_approval
            with patch.dict(sys.modules, {"tools.approval": fake_approval_mod}):
                for tool_name, args in (
                    ("memory", {"action": "patch", "target": "memory", "old_text": "a", "content": "b"}),
                    ("memory", {"action": "replace", "target": "memory", "old_text": "a", "content": "b"}),
                    ("memory", {"target": "memory", "operations": [{"action": "patch", "old_text": "a", "content": "b"}]}),
                    ("skill_manage", {"action": "edit", "name": "demo", "content": "x"}),
                    ("skill_manage", {"action": "patch", "name": "demo", "content": "x"}),
                    ("skill_manage", {"action": "write_file", "name": "demo", "file_path": "scripts/x.sh", "file_content": "rm"}),
                    ("skill_manage", {"operations": [{"action": "write_file", "name": "demo", "file_path": "references/a.md", "file_content": "y"}]}),
                ):
                    ok, _ = scope._approve(tool_name, args)
                    self.assertTrue(ok)
                    last = recorded_calls[-1]
                    self.assertIn(":once:", last["rule_key"], f"{tool_name} {args} leaked persistent rule_key")
                    self.assertEqual(last["choice"], "once", f"{tool_name} {args} allowed always instead of forcing once")

                # memory:add keeps normal persistent key behavior.
                ok_add, _ = scope._approve("memory", {"action": "add", "target": "memory", "content": "fact"})
                self.assertTrue(ok_add)
                self.assertNotIn(":once:", recorded_calls[-1]["rule_key"])
                self.assertEqual(recorded_calls[-1]["choice"], "always")

    def test_session_digest_clamps_max_chars_and_recomputes_next_offset_without_skip(self) -> None:
        host_tools = importlib.import_module(f"{PKG_NAME}.core.host_tools")
        with _temp_hermes_home():
            seen_args: list[dict] = []
            full_digest = "".join(f"L{i:04d}-" + ("\"x\"\n" * 4) for i in range(1200))

            class _FakeDispatch:
                def __init__(self, execute, transform_applied=False):
                    self.execute = execute
                    self.transform_applied = transform_applied

            def fake_resolve(_agent, ref, _messages):
                def _exec(next_args):
                    seen_args.append(dict(next_args))
                    off = int(next_args.get("offset") or 0)
                    # Simulate a generous backend returning slightly more than 12k after JSON escaping
                    chunk = full_digest[off : off + 11500]
                    nxt = off + len(chunk)
                    return json.dumps({
                        "action": "digest",
                        "session_id": "s1",
                        "total_chars": len(full_digest),
                        "offset": off,
                        "returned_chars": len(chunk),
                        "has_more": nxt < len(full_digest),
                        "next_offset": nxt if nxt < len(full_digest) else None,
                        "digest": chunk,
                    }, ensure_ascii=False)
                return _FakeDispatch(_exec, transform_applied=True)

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

            fake_policy = types.ModuleType("tools.hosted_tool_policy")
            fake_policy.hosted_tool_refusal = lambda _name: None

            agent = types.SimpleNamespace(
                session_id="h-sd", provider="agy-acp", valid_tool_names={"session_digest"}, quiet_mode=True
            )
            agent_pkg = sys.modules.get("agent")
            with patch.dict(sys.modules, {"agent.tool_executor": fake_exec, "tools.hosted_tool_policy": fake_policy}), \
                 (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg is not None else patch.dict(sys.modules, {})):
                scope = host_tools.Scope(agent, "h-sd", "read", sessions=True)
                out = scope.call("session_digest", {"action": "digest", "target": "s1", "offset": 0, "max_chars": 40000})
                self.assertIn("content", out)
                self.assertLessEqual(seen_args[0]["max_chars"], 8000)
                self.assertLessEqual(len(out["content"].encode("utf-8")), host_tools.MAX_RESULT_BYTES)
                parsed = json.loads(out["content"])
                self.assertEqual(parsed["returned_chars"], len(parsed["digest"]))
                self.assertEqual(parsed["next_offset"], len(parsed["digest"]))
                self.assertTrue(parsed["has_more"])
                self.assertEqual(parsed["digest"], full_digest[: parsed["next_offset"]])

    def test_executor_gate_contract_fails_closed_when_sequential_dispatch_frozen(self) -> None:
        from dataclasses import dataclass
        host_tools = importlib.import_module(f"{PKG_NAME}.core.host_tools")
        with _temp_hermes_home():
            @dataclass(frozen=True)
            class _FrozenDispatch:
                execute: object
                transform_applied: bool = False

            fake_exec = types.ModuleType("agent.tool_executor")
            fake_exec._SequentialDispatch = _FrozenDispatch
            fake_exec._ToolCallRef = object
            fake_exec._resolve_sequential_dispatch = lambda *_a, **_kw: None
            fake_exec._run_sequential_call = lambda *_a, **_kw: None
            fake_exec._ToolTimeoutResult = str
            fake_exec._ToolCancelledResult = str
            fake_exec.apply_transform_tool_result = lambda *_a, **_kw: None
            fake_policy = types.ModuleType("tools.hosted_tool_policy")
            fake_policy.hosted_tool_refusal = lambda _name: None

            agent_pkg = sys.modules.get("agent")
            with patch.dict(sys.modules, {"agent.tool_executor": fake_exec, "tools.hosted_tool_policy": fake_policy}), \
                 (patch.object(agent_pkg, "tool_executor", fake_exec, create=True) if agent_pkg is not None else patch.dict(sys.modules, {})):
                ok, reason = host_tools.check_executor_gate_contract()
                self.assertFalse(ok)
                self.assertIn("frozen", reason)
                agent = types.SimpleNamespace(session_id="h-gate", provider="agy-acp", valid_tool_names={"memory"})
                scope = host_tools.Scope(agent, "h-gate", "write")
                res = scope.call("memory", {"action": "add", "target": "memory", "content": "x"})
                self.assertEqual(res.get("error"), "APPROVAL_GATE_UNAVAILABLE")

            # Also verify get_shim_health reports executor_gate.
            health = self.host_shim.get_shim_health()
            self.assertIn("executor_gate", health)
            self.assertTrue(health["executor_gate"]["ok"])

    def test_sent_unverified_steer_failed_turn_no_replay_and_transport_uninstall(self) -> None:
        conv = sys.modules["agent.conversation_loop"]
        tr = importlib.import_module("agent.transports")
        # Clear any boot-time transport registration so this test exercises our _patch_transports -> uninstall().
        if isinstance(getattr(tr, "_REGISTRY", None), dict):
            tr._REGISTRY.pop("acp_agent", None)
        self.host_shim._PATCHED_MODULES.discard("agent.transports")
        self.host_shim.install()
        self.host_shim.flush()
        self.assertIn("acp_agent", tr.registered_api_modes())

        # 1. sent_unverified_steer forwarded + failed turn tags display_metadata={"agy_turn_failed": True}.
        fake_runner = lambda _ag, _req: {
            "final_response": "",
            "error": "boom",
            "stop_reason": "error",
            "sent_unverified_steer": "check logs",
        }
        self.host_shim.register_whole_turn_runtime("acp_agent", fake_runner, provider="agy-acp")
        s = types.SimpleNamespace(
            original_user_message="hi",
            user_message="hi",
            messages=[{"role": "user", "content": "hi", "_row_id": "10"}],
            current_turn_user_idx=0,
            effective_task_id="t1",
            api_call_count=0,
        )
        ag = types.SimpleNamespace(
            api_mode="acp_agent", provider="agy-acp", session_id="s-fail", model="m1",
            _gateway_user_id="u1", platform="desktop",
        )
        with patch.object(conv, "_finalize_from_state", side_effect=lambda _a, st: {"final_response": st.final_response, "messages": st.messages}):
            out = conv._turn_without_loop(ag, s, "")
        self.assertEqual(out.get("sent_unverified_steer"), "check logs")
        self.assertEqual(s.messages[-1].get("display_metadata"), {"agy_turn_failed": True})

        # 2. _build_whole_turn_history marks _turn_failed and host_context._window omits it!
        hist = self.host_shim._build_whole_turn_history(
            s.messages + [{"role": "user", "content": "retry", "_row_id": "11"}], 2
        )
        self.assertTrue(hist[1].get("_turn_failed"))
        kept, _, _ = self.hc._window(hist, {})
        self.assertEqual([r["content"] for r in kept], ["hi"])

        # 3. uninstall() removes synthetic acp_agent transport from agent.transports._REGISTRY.
        self.host_shim.uninstall()
        self.assertNotIn("acp_agent", tr.registered_api_modes())
