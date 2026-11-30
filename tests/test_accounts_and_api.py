"""Regression tests for multi-account isolation, Seatbelt, usage ledger, handoff, and Dashboard/Conduit API."""
from __future__ import annotations

import contextlib
import errno
import importlib
import importlib.util
import json
import logging
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

from fastapi import FastAPI
from fastapi.testclient import TestClient

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
_TEST_PKG = "_hermes_agy_acp_spike_runtime"


def _load_plugin_module(subpkg: str, name: str):
    if _TEST_PKG not in sys.modules:
        pkg = types.ModuleType(_TEST_PKG)
        pkg.__path__ = [str(PLUGIN_ROOT)]
        pkg.__package__ = _TEST_PKG
        sys.modules[_TEST_PKG] = pkg
    sub_full = f"{_TEST_PKG}.{subpkg}"
    if sub_full not in sys.modules:
        sub_mod = types.ModuleType(sub_full)
        sub_mod.__path__ = [str(PLUGIN_ROOT / subpkg)]
        sub_mod.__package__ = sub_full
        sys.modules[sub_full] = sub_mod
    full = f"{sub_full}.{name}"
    if full in sys.modules:
        return sys.modules[full]
    path = PLUGIN_ROOT / subpkg / f"{name}.py"
    spec = importlib.util.spec_from_file_location(full, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[full] = mod
    spec.loader.exec_module(mod)
    return mod


def _init_state_db(profile_dir: Path, rows: list[dict] | None = None) -> Path:
    db_path = profile_dir / "state.db"
    con = sqlite3.connect(str(db_path))
    try:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                id TEXT PRIMARY KEY,
                source TEXT DEFAULT 'cli',
                parent_session_id TEXT,
                model TEXT,
                model_config TEXT,
                api_call_count INTEGER DEFAULT 0,
                input_tokens INTEGER DEFAULT 0,
                cache_read_tokens INTEGER DEFAULT 0,
                cache_write_tokens INTEGER DEFAULT 0,
                output_tokens INTEGER DEFAULT 0,
                started_at REAL,
                ended_at REAL,
                last_activity_at REAL
            )
            """
        )
        for r in rows or []:
            con.execute(
                """
                INSERT INTO sessions (
                    id, source, parent_session_id, model, model_config,
                    api_call_count, input_tokens, cache_read_tokens,
                    cache_write_tokens, output_tokens, started_at, ended_at, last_activity_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    r["id"],
                    r.get("source", "cli"),
                    r.get("parent_session_id"),
                    r.get("model", "gemini-4-carbon"),
                    r["model_config"],
                    r.get("api_call_count", 0),
                    r.get("input_tokens", 0),
                    r.get("cache_read_tokens", 0),
                    r.get("cache_write_tokens", 0),
                    r.get("output_tokens", 0),
                    r.get("started_at", 1700000000.0),
                    r.get("ended_at", 1700000010.0),
                    r.get("last_activity_at", 1700000010.0),
                ),
            )
        con.commit()
    finally:
        con.close()
    return db_path


def _write_transcript(base_home: Path, agy_sid: str, lines: list[dict]) -> Path:
    tpath = base_home / ".gemini" / "antigravity-cli" / "brain" / agy_sid / ".system_generated" / "logs" / "transcript.jsonl"
    tpath.parent.mkdir(parents=True, exist_ok=True)
    tpath.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")
    return tpath


def _write_conv_db(base_home: Path, agy_sid: str, table_val: str = "hello") -> Path:
    db_path = base_home / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_path))
    try:
        con.execute("CREATE TABLE IF NOT EXISTS traj (k TEXT, v TEXT)")
        con.execute("INSERT INTO traj VALUES ('msg', ?)", (table_val,))
        con.commit()
    finally:
        con.close()
    return db_path


class TestAccountUsageAndLedger(unittest.TestCase):
    def setUp(self) -> None:
        self.usage = _load_plugin_module("accounts", "account_usage")
        self.store_mod = _load_plugin_module("accounts", "account_store")
        self.handoff_mod = _load_plugin_module("accounts", "session_handoff")
        with self.usage._lock:
            self.usage._usage_cache.clear()
            self.usage._transcript_cache.clear()
            self.usage._pricing_mem.clear()
            self.usage._fx_mem.clear()
            self.usage._refresh_attempt.clear()

    def test_transcript_path_ro_fresh_subagent_and_corrupt_session_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "1" * 32
            home = store.new_home(acct)
            store.add_verified(acct, "Acct1", "a1@example.com")

            parent_sid = "11111111-1111-1111-1111-111111111111"
            billed_kid = "22222222-2222-2222-2222-222222222222"
            fresh_kid = "33333333-3333-3333-3333-333333333333"

            _write_transcript(home, parent_sid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 100, "cache_read_tokens": 50, "output_tokens": 20, "created_at": "2026-11-30T10:00:00Z"},
                {"type": "SYSTEM_MESSAGE", "content": f"sender={billed_kid} done"},
                {"type": "SYSTEM_MESSAGE", "content": f"sender={fresh_kid} done"},
            ])
            _write_transcript(home, billed_kid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 999, "output_tokens": 99, "created_at": "2026-11-30T10:01:00Z"},
            ])
            _write_transcript(home, fresh_kid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 400, "output_tokens": 40, "created_at": "2026-11-30T10:02:00Z"},
            ])

            days = self.usage._session_days_from_source(
                agy_sid=parent_sid,
                sess_model="gemini-4-carbon",
                api_calls=1,
                s_in=100,
                s_cr=50,
                s_cw=0,
                s_out=20,
                session_ts_ms=None,
                managed_home=home,
                start_step=0,
                exclude_child_sids={billed_kid},
            )
            totals = self.usage._days_totals(days)
            # Parent (100+50+20=170) + fresh_kid (400+40=440) = 610 tokens, 2 requests (billed_kid excluded)
            self.assertEqual(totals, (2, 610))

            # Verify collect_accounts_usage and snapshot_sessions_before_delete isolate per-session errors.
            _init_state_db(pdir, [
                {
                    "id": "bad_sess",
                    "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": parent_sid, "account_id": acct, "usage_step_offset": "not_an_int"}}),
                },
                {
                    "id": "good_sess",
                    "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": parent_sid, "account_id": acct, "handoff_child_sids": [billed_kid]}}),
                },
            ])
            with self.assertLogs(self.usage.logger, level="WARNING") as cm:
                bundle = self.usage.collect_accounts_usage(pdir, store=store)
            self.assertTrue(any("skipping corrupted session row" in m for m in cm.output))
            self.assertEqual(bundle["by_account"][acct]["all"]["requests"], 2)
            self.assertEqual(bundle["by_account"][acct]["all"]["total_tokens"], 610)

            with self.assertLogs(self.usage.logger, level="WARNING") as cm2:
                saved = self.usage.snapshot_sessions_before_delete(
                    pdir,
                    [
                        {"account_id": acct, "agy_sid": parent_sid, "hermes_sid": "bad", "usage_step_offset": "bad_int"},
                        {"account_id": acct, "agy_sid": parent_sid, "hermes_sid": "good", "handoff_child_sids": [billed_kid]},
                    ],
                    homes_dir=store.homes_dir,
                )
            self.assertTrue(any("skipping corrupted session record" in m for m in cm2.output))
            self.assertGreaterEqual(saved, 0)

    def test_corrupt_ledger_backup_and_write_failure_loud(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            lpath = self.usage._ledger_path(pdir)
            lpath.parent.mkdir(parents=True, exist_ok=True)
            lpath.write_text("{corrupt-json-history", encoding="utf-8")

            with self.assertLogs(self.usage.logger, level="ERROR") as cm:
                loaded = self.usage._read_ledger(pdir)
            self.assertTrue(any("Corrupt AGY usage ledger" in m for m in cm.output))
            self.assertEqual(loaded["sessions"], {})
            backups = list(lpath.parent.glob("agy-usage-ledger.corrupt.*.json"))
            self.assertEqual(len(backups), 1)
            self.assertEqual(backups[0].read_text(encoding="utf-8"), "{corrupt-json-history")

            # Refusing to wipe corrupt ledger with empty sessions
            with self.assertRaises(OSError):
                self.usage._write_ledger(pdir, {"version": 1, "sessions": {}})
            self.assertEqual(lpath.read_text(encoding="utf-8"), "{corrupt-json-history")

            # _write_ledger must propagate OSError instead of swallowing it
            with mock.patch("os.replace", side_effect=OSError(errno.EIO, "disk full")):
                with self.assertRaises(OSError):
                    self.usage._write_ledger(pdir, {"version": 1, "sessions": {"k": {"account_id": "system", "days": {"2026-11-30": {"m": [1, 1, 0, 0, 1]}}}}})

    def test_handoff_failure_no_ledger_pollution_and_no_collect_resurrection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "a" * 32
            acct_b = "b" * 32
            home_a = store.new_home(acct_a)
            home_b = store.new_home(acct_b)
            store.add_verified(acct_a, "A", "a@example.com")
            store.add_verified(acct_b, "B", "b@example.com")

            agy_sid = "44444444-4444-4444-4444-444444444444"
            _write_transcript(home_a, agy_sid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 500, "cache_read_tokens": 100, "output_tokens": 50, "created_at": "2026-11-30T10:00:00Z"},
            ])
            _init_state_db(pdir, [{
                "id": "sess_h",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": agy_sid, "account_id": acct_a}}),
            }])

            # 1. Source DB missing -> handoff fails BEFORE writing ledger
            with self.assertRaises(self.handoff_mod.HandoffError):
                self.handoff_mod.handoff_session(pdir, "sess_h", acct_b, store=store)
            self.assertFalse(self.usage._ledger_path(pdir).exists())

            # 2. Symlink or hardlink in source brain -> handoff refuses and leaves ledger empty
            _write_conv_db(home_a, agy_sid)
            evil_link = home_a / ".gemini" / "antigravity-cli" / "brain" / agy_sid / "evil"
            evil_link.symlink_to("/etc/hosts")
            with self.assertRaises(self.handoff_mod.HandoffError):
                self.handoff_mod.handoff_session(pdir, "sess_h", acct_b, store=store)
            self.assertFalse(self.usage._ledger_path(pdir).exists())
            evil_link.unlink()

            hardlink_target = Path(td) / "outside_file.txt"
            hardlink_target.write_text("secret", encoding="utf-8")
            evil_hard = home_a / ".gemini" / "antigravity-cli" / "brain" / agy_sid / "hard"
            os.link(hardlink_target, evil_hard)
            with self.assertRaises(self.handoff_mod.HandoffError):
                self.handoff_mod.handoff_session(pdir, "sess_h", acct_b, store=store)
            self.assertFalse(self.usage._ledger_path(pdir).exists())
            evil_hard.unlink()

            # 3. Successful handoff + stale concurrent collect snapshot must NOT resurrect old_acct:agy_sid
            # Simulate a concurrent collect_accounts_usage that scanned state.db BEFORE handoff, paused before _locked_ledger
            gate_entered = threading.Event()
            release_collect = threading.Event()
            orig_locked = self.usage._locked_ledger

            @contextlib.contextmanager
            def _delayed_locked(*args, **kwargs):
                gate_entered.set()
                release_collect.wait(timeout=5.0)
                with orig_locked(*args, **kwargs):
                    yield

            collect_result: dict = {}

            def _run_stale_collect():
                with mock.patch.object(self.usage, "_locked_ledger", side_effect=_delayed_locked):
                    collect_result["out"] = self.usage.collect_accounts_usage(pdir, store=store)

            t = threading.Thread(target=_run_stale_collect, daemon=True)
            t.start()
            self.assertTrue(gate_entered.wait(timeout=3.0))

            res = self.handoff_mod.handoff_session(pdir, "sess_h", acct_b, store=store)
            self.assertTrue(res["changed"])
            self.assertEqual(res["account_id"], acct_b)

            release_collect.set()
            t.join(timeout=5.0)

            ledger = self.usage._read_ledger(pdir)
            sessions = ledger["sessions"]
            self.assertNotIn(f"{acct_a}:{agy_sid}", sessions)
            handoff_keys = [k for k in sessions if k.startswith(f"{acct_a}:{agy_sid}:handoff:")]
            self.assertEqual(len(handoff_keys), 1)
            # Clear cache and recount: acct_a has exact 1 request / 650 tokens (no double-count)
            with self.usage._lock:
                self.usage._usage_cache.clear()
            final = self.usage.collect_accounts_usage(pdir, store=store)
            self.assertEqual(final["by_account"][acct_a]["all"]["requests"], 1)
            self.assertEqual(final["by_account"][acct_a]["all"]["total_tokens"], 650)

    def test_pricing_over200k_fx_opt_in_and_transcript_stamp(self) -> None:
        md = """
## Gemini 3.5 Pro
<a id="gemini-3.5-pro"></a>
{% tab title="Standard" %}
* Input price
  * $1.25, prompts <= 200k tokens
  * $2.50, prompts > 200k tokens
---
* Output price
  * $10.00, prompts <= 200k tokens
  * $15.00, prompts > 200k tokens
---
* Context caching price
  * $0.31, prompts <= 200k tokens
  * $0.625, prompts > 200k tokens
{% /tab %}
"""
        rates = self.usage.parse_official_pricing(md, date_str="2026-11-30")
        self.assertEqual(len(rates), 1)
        self.assertEqual(rates[0]["model"], "gemini-3.5-pro")
        self.assertEqual(rates[0]["input"], 1.25)
        self.assertEqual(rates[0]["over200k"]["input"], 2.50)

        cost_lo, _ = self.usage.estimate_cost_detail("gemini-3.5-pro", 100_000, 0, 0, rates=rates)
        cost_hi, _ = self.usage.estimate_cost_detail("gemini-3.5-pro", 250_000, 0, 0, rates=rates)
        self.assertAlmostEqual(cost_lo or 0.0, 0.125, places=6)
        self.assertAlmostEqual(cost_hi or 0.0, 0.625, places=6)

        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            with mock.patch.object(self.usage, "_http_get_text") as http_mock:
                http_mock.return_value = None
                fx = self.usage.load_fx_rate(pdir, allow_bg_refresh=True)
                self.assertEqual(fx["rate"], self.usage._DEFAULT_FX_CNY)
                self.usage.refresh_pricing(pdir, include_fx=True)
                for call in http_mock.call_args_list:
                    self.assertNotIn("open.er-api.com", call.args[0])

            # Invalid agy-max pricing rates (negative / >1000) must be rejected cleanly
            bad_rates = self.usage._sanitize_rates([
                {"model": "bad-neg", "input": -1.0, "output": 5.0, "cache": 0.1},
                {"model": "bad-huge", "input": 5000.0, "output": 5.0, "cache": 0.1},
                {"model": "good-one", "input": 1.0, "output": 5.0, "cache": 0.1},
            ])
            self.assertEqual([r["model"] for r in bad_rates], ["good-one"])

            # _db_stamp reflects immediate append to active transcript.jsonl
            store = self.store_mod.get_store(pdir)
            acct = "c" * 32
            home = store.new_home(acct)
            store.add_verified(acct, "C", "c@example.com")
            sid_u = "55555555-5555-5555-5555-555555555555"
            tp = _write_transcript(home, sid_u, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 100, "output_tokens": 10, "created_at": "2026-11-30T10:00:00Z"},
            ])
            _init_state_db(pdir, [{
                "id": "s_stamp",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": sid_u, "account_id": acct}}),
            }])
            u1 = self.usage.collect_accounts_usage(pdir, store=store)
            self.assertEqual(u1["by_account"][acct]["all"]["requests"], 1)
            # Append new step without touching state.db
            with tp.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 200, "output_tokens": 20, "created_at": "2026-11-30T10:01:00Z"}) + "\n")
            u2 = self.usage.collect_accounts_usage(pdir, store=store)
            self.assertEqual(u2["by_account"][acct]["all"]["requests"], 2)
            self.assertEqual(u2["by_account"][acct]["all"]["total_tokens"], 330)


class TestApiAuthAndAtomicity(unittest.TestCase):
    def setUp(self) -> None:
        self.plugin_api = _load_plugin_module("dashboard", "plugin_api")
        self.login_routes = _load_plugin_module("dashboard", "login_routes")
        self.login_mod = _load_plugin_module("accounts", "login")
        self.store_mod = _load_plugin_module("accounts", "account_store")
        self.usage_mod = _load_plugin_module("accounts", "account_usage")

    def _make_app(self, profile: Path, *, auth_required: bool = True, authed: bool = True, native_grant: dict | None = None, trusted_public_origins=(), trusted_public_hosts=None):
        app = FastAPI()
        app.state.auth_required = auth_required
        app.state.bound_port = 9119
        app.state.bound_host = "0.0.0.0"
        app.state.trusted_public_origins = trusted_public_origins
        if trusted_public_hosts is not None:
            app.state.trusted_public_hosts = trusted_public_hosts

        @app.middleware("http")
        async def _inject_state(request, call_next):
            if native_grant is not None:
                request.state.native_http_principal = native_grant
            elif authed:
                if auth_required:
                    request.state.session = types.SimpleNamespace(user="xuejian")
                else:
                    request.state.hosted_http_authenticated = True
            return await call_next(request)

        app.include_router(self.plugin_api.router)
        return app

    def test_conduit_web_and_electron_auth_matrix(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir):
                # 1. Unauthenticated -> 401 across plugin_api and login_routes
                app_unauth = self._make_app(pdir, auth_required=True, authed=False)
                client_unauth = TestClient(app_unauth)
                self.assertEqual(client_unauth.get("/quota").status_code, 401)
                self.assertEqual(client_unauth.get("/accounts").status_code, 401)
                self.assertEqual(client_unauth.get("/accounts/login/deadbeefdeadbeefdeadbeefdeadbeef").status_code, 401)
                self.assertEqual(client_unauth.post("/accounts/refresh", json={}).status_code, 401)

                # 2. Conduit Web session + same-origin Origin (matching X-Forwarded-Host / Host) -> 200
                app_conduit = self._make_app(
                    pdir,
                    auth_required=True,
                    authed=True,
                    trusted_public_origins=(),
                    trusted_public_hosts=frozenset({"conduit.xuejian.lol"}),
                )
                client_conduit = TestClient(app_conduit)
                with mock.patch.object(self.plugin_api, "_fetch", return_value=([], None)):
                    r_ok = client_conduit.get(
                        "/accounts",
                        headers={"Host": "conduit.xuejian.lol", "Origin": "https://conduit.xuejian.lol"},
                    )
                    self.assertEqual(r_ok.status_code, 200)
                    self.assertIn("server_now_ms", r_ok.json())

                    # Same-origin via X-Forwarded-Host -> 200
                    r_xfh = client_conduit.get(
                        "/accounts",
                        headers={
                            "Host": "127.0.0.1:9119",
                            "X-Forwarded-Host": "conduit.xuejian.lol",
                            "Origin": "https://conduit.xuejian.lol",
                        },
                    )
                    self.assertEqual(r_xfh.status_code, 200)

                    # Cross-origin Origin -> 403
                    r_evil = client_conduit.get(
                        "/accounts",
                        headers={"Host": "conduit.xuejian.lol", "Origin": "https://evil.example"},
                    )
                    self.assertEqual(r_evil.status_code, 403)

                    # Null Origin -> 403
                    r_null = client_conduit.get(
                        "/accounts",
                        headers={"Host": "conduit.xuejian.lol", "Origin": "null"},
                    )
                    self.assertEqual(r_null.status_code, 403)

                    # Wrong local port Origin -> 403
                    r_port = client_conduit.post(
                        "/accounts/refresh",
                        json={},
                        headers={"Host": "127.0.0.1:9119", "Origin": "http://127.0.0.1:3000"},
                    )
                    self.assertEqual(r_port.status_code, 403)

                    # Same-origin on login_routes -> not 401/403 (404 unknown_attempt)
                    r_login_ok = client_conduit.get(
                        "/accounts/login/0123456789abcdef0123456789abcdef",
                        headers={"Host": "conduit.xuejian.lol", "Origin": "https://conduit.xuejian.lol"},
                    )
                    self.assertEqual(r_login_ok.status_code, 404)

                    # Cross-origin on login_routes -> 403
                    r_login_evil = client_conduit.post(
                        "/accounts/login/start",
                        json={},
                        headers={"Host": "conduit.xuejian.lol", "Origin": "https://evil.example"},
                    )
                    self.assertEqual(r_login_evil.status_code, 403)

                # 3. Electron Native Ticket -> 200 without Origin, 401 with Origin
                grant = {
                    "profile_id": str(pdir),
                    "purpose": "native-http",
                    "capabilities": frozenset({"http:owner"}),
                    "scope": "profile",
                    "subject": f"uid:{os.getuid()}",
                }
                app_native = self._make_app(pdir, auth_required=False, native_grant=grant)
                client_native = TestClient(app_native)
                with mock.patch.object(self.plugin_api, "_fetch", return_value=([], None)):
                    self.assertEqual(client_native.get("/accounts").status_code, 200)
                    self.assertEqual(client_native.get("/accounts", headers={"Origin": "http://localhost:9119"}).status_code, 401)

                # 4. ImportError on host auth module must fail closed (401) in BOTH plugin_api and login_routes
                orig_import = __import__

                def _fail_import(name, globals=None, locals=None, fromlist=(), level=0):
                    if name == "hermes_cli.plugin_host_http_auth":
                        raise ImportError("blocked in test")
                    return orig_import(name, globals, locals, fromlist, level)

                with mock.patch("builtins.__import__", side_effect=_fail_import):
                    self.assertEqual(client_conduit.get("/accounts").status_code, 401)
                    self.assertEqual(client_conduit.get("/accounts/login/0123456789abcdef0123456789abcdef").status_code, 401)

    def test_select_handoff_atomicity_and_targeted_pool_eviction(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "1" * 32
            acct_b = "2" * 32
            home_a = store.new_home(acct_a)
            home_b = store.new_home(acct_b)
            store.add_verified(acct_a, "A", "a@example.com")
            store.add_verified(acct_b, "B", "b@example.com")
            store.select(acct_a, 0)
            _, rev1 = store.active()

            # Unbound session -> handoff fails, so /accounts/select MUST NOT switch active account
            _init_state_db(pdir, [{"id": "unbound_s", "model_config": "{}"}])
            app = self._make_app(pdir, auth_required=True, authed=True)
            client = TestClient(app)
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir):
                resp = client.post(
                    "/accounts/select",
                    json={
                        "account_id": acct_b,
                        "expected_revision": rev1,
                        "confirmed": True,
                        "handoff_session_id": "unbound_s",
                    },
                )
            self.assertEqual(resp.status_code, 409)
            self.assertEqual(store.active()[0], acct_a)

            # Targeted pool eviction on store.select: only prev_account's pooled session is evicted
            acp_client = _load_plugin_module("core", "acp_client")
            evicted: list[str] = []

            class _FakeClient:
                def alive(self):
                    return True

                def close(self):
                    pass

            class _FakeEntry:
                def __init__(self, sid, mhome):
                    self.sid = sid
                    self.managed_home = mhome
                    self.client = _FakeClient()

                def close(self, *, close_bridges=True):
                    evicted.append(self.sid)

            with acp_client._POOL._lock:
                acp_client._POOL._idle.clear()
                acp_client._POOL._idle["sid_a"] = _FakeEntry("sid_a", home_a)
                acp_client._POOL._idle["sid_b"] = _FakeEntry("sid_b", home_b)
            try:
                store.select(acct_b, rev1)
                self.assertEqual(evicted, ["sid_a"])
                self.assertIn("sid_b", acp_client._POOL._idle)
            finally:
                with acp_client._POOL._lock:
                    acp_client._POOL._idle.clear()

    def test_refresh_cooldown_private_headers_and_login_symlink_guard(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            app = self._make_app(pdir, auth_required=True, authed=True)
            client = TestClient(app)
            with self.usage_mod._lock:
                self.usage_mod._refresh_attempt.clear()
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir):
                with mock.patch.object(self.usage_mod, "refresh_pricing", return_value={}) as ref_mock:
                    r1 = client.post("/accounts/refresh", json={})
                    self.assertEqual(r1.status_code, 200)
                    self.assertEqual(r1.headers.get("cache-control"), "private, no-store")
                    self.assertIn("server_now_ms", r1.json())
                    # Give daemon thread a brief moment to run
                    for _ in range(20):
                        if ref_mock.call_count >= 1:
                            break
                        time.sleep(0.02)
                    r2 = client.post("/accounts/refresh", json={})
                    self.assertEqual(r2.status_code, 200)
                    time.sleep(0.05)
                    self.assertEqual(ref_mock.call_count, 1)

            # _error in login_routes must not leak raw path
            err_resp = self.login_routes._error(self.login_mod.Unsupported("account home failed: /Users/secret/path"))
            self.assertEqual(err_resp.status_code, 503)
            self.assertNotIn("/Users/secret", err_resp.body.decode("utf-8"))

            # _log_identity refuses symlinked log dir
            fake_home = Path(td) / "home_sym"
            real_logs = Path(td) / "real_logs"
            real_logs.mkdir(parents=True)
            (real_logs / "a.log").write_text("applyAuthResult: email=leak@example.com, authMethod=consumer\n", encoding="utf-8")
            (fake_home / ".gemini" / "antigravity-cli").mkdir(parents=True)
            (fake_home / ".gemini" / "antigravity-cli" / "log").symlink_to(real_logs)
            self.assertIsNone(self.login_mod._log_identity(fake_home))

            # Stale probe generation guard + /accounts/session server_now_ms
            with self.plugin_api._state_lock:
                self.plugin_api._cache.clear()
                self.plugin_api._inflight.clear()
                self.plugin_api._generations.clear()
            key = self.plugin_api._key(str(pdir), None)
            gen0 = self.plugin_api._generations.get(key, 0)
            with self.plugin_api._state_lock:
                self.plugin_api._generations[key] = gen0 + 1
            self.plugin_api._store_cache(key, {"status": "ok", "groups": [{"name": "old"}], "checked_at": 999}, expected_generation=gen0)
            with self.plugin_api._state_lock:
                self.assertNotIn(key, self.plugin_api._cache)

            sid_heat = "66666666-6666-6666-6666-666666666666"
            _write_transcript(Path(td) / "sys_home", sid_heat, [])
            _init_state_db(pdir, [{
                "id": "sess_heat",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": sid_heat, "account_id": "system"}}),
            }])
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir):
                sr = client.get("/accounts/session", params={"session_id": "sess_heat"})
                self.assertEqual(sr.status_code, 200)
                self.assertIn("server_now_ms", sr.json())


class TestQuotaSingleflightAndCatalogLRU(unittest.TestCase):
    def setUp(self) -> None:
        self.quota_usage = _load_plugin_module("accounts", "quota_usage")
        self.catalog = _load_plugin_module("accounts", "catalog")
        self.store_mod = _load_plugin_module("accounts", "account_store")
        self.quota_usage.invalidate()
        self.catalog.invalidate()

    def test_fetch_account_usage_6_concurrent_singleflight_and_account_switch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "a" * 32
            acct_b = "b" * 32
            home_a = store.new_home(acct_a)
            home_b = store.new_home(acct_b)
            store.add_verified(acct_a, "A", "a@example.com")
            store.add_verified(acct_b, "B", "b@example.com")
            store.select(acct_a, 0)

            probe_calls = 0
            probe_lock = threading.Lock()

            def _fake_probe(home: Path, timeout: float = 8.5):
                nonlocal probe_calls
                with probe_lock:
                    probe_calls += 1
                time.sleep(0.1)
                rem = 0.8 if Path(home) == home_a else 0.2
                return [{"name": "Gemini", "windows": [{"window": "5h", "remaining": rem, "reset_at": None}]}]

            with mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.catalog, "_resolve_binary", return_value="/usr/bin/true"), \
                 mock.patch.object(self.quota_usage, "_probe_managed_groups", side_effect=_fake_probe):
                results: list = []
                barrier = threading.Barrier(6)

                def _worker():
                    barrier.wait()
                    results.append(self.quota_usage.fetch_account_usage())

                threads = [threading.Thread(target=_worker) for _ in range(6)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=5.0)
                self.assertEqual(len(results), 6)
                self.assertEqual(probe_calls, 1)
                self.assertEqual(results[0].identity, acct_a)

                # Switch active account -> format_picker_usage_note rejects stale acct_a snapshot for default picker
                store.select(acct_b, store.active()[1])
                note = self.quota_usage.format_picker_usage_note(results[0], "新聊天默认账号")
                self.assertEqual(note, "新聊天默认账号")

                # New fetch probes acct_b immediately
                snap_b = self.quota_usage.fetch_account_usage()
                self.assertIsNotNone(snap_b)
                self.assertEqual(snap_b.identity, acct_b)
                self.assertEqual(probe_calls, 2)

    def test_catalog_lru_32_and_cross_process_revision_key(self) -> None:
        self.assertEqual(self.catalog.CACHE_LIMIT, 32)
        with self.catalog._lock:
            self.catalog._cache.clear()
            for i in range(35):
                self.catalog._remember(f"k{i}", {f"m{i}": f"M{i}"})
                if i == 0:
                    pass
            # Touch k3 so it moves to MRU and survives eviction of k4..k6
            self.catalog._cached("k3", force_refresh=False)
            self.catalog._remember("k35", {"m35": "M35"})
            self.assertEqual(len(self.catalog._cache), 32)
            self.assertIn("k3", self.catalog._cache)

        # Cross-process revision bump immediately gives distinct cache key
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "a" * 32
            acct_b = "b" * 32
            home_a = store.new_home(acct_a)
            home_b = store.new_home(acct_b)
            store.add_verified(acct_a, "A", "a@example.com")
            store.add_verified(acct_b, "B", "b@example.com")
            store.select(acct_a, 0)

            def _fake_fetch(binary, scope_home):
                if scope_home == str(home_a):
                    return {"model-a": "Model A"}
                if scope_home == str(home_b):
                    return {"model-b": "Model B"}
                return None

            with mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.catalog, "_resolve_binary", return_value="/usr/bin/true"), \
                 mock.patch.object(self.catalog, "_fetch_listing", side_effect=_fake_fetch):
                ids1, _ = self.catalog.scoped_listing(None)
                self.assertEqual(ids1, ["model-a"])
                # Simulate external process updating state.db directly (no in-process invalidate())
                con = sqlite3.connect(str(store.db_path))
                try:
                    con.execute("UPDATE active SET account_id = ?, revision = revision + 1 WHERE id = 1", (acct_b,))
                    con.commit()
                finally:
                    con.close()
                ids2, _ = self.catalog.scoped_listing(None)
                self.assertEqual(ids2, ["model-b"])


class TestSeatbeltMacOS(unittest.TestCase):
    def setUp(self) -> None:
        self.runtime = _load_plugin_module("accounts", "account_runtime")

    def test_workspace_forbidden_dirs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td).resolve()
            home = td_p / "agy-accounts" / "homes" / ("a" * 32)
            home.mkdir(parents=True, mode=0o700)
            agy_sub = td_p / "foo" / "agy-accounts" / "proj"
            agy_sub.mkdir(parents=True)
            if self.runtime.supported():
                with self.assertRaises(ValueError):
                    self.runtime.command(home, ["models"], workspace=agy_sub)
                for forbidden in (".gnupg", ".kube", ".docker", ".netrc", ".npmrc", ".pypirc"):
                    cand = Path.home() / forbidden
                    if cand.exists():
                        with self.assertRaises(ValueError):
                            self.runtime.command(home, ["models"], workspace=cand)

    def test_real_seatbelt_signal_isolation_and_agy_acp_handshake(self) -> None:
        if sys.platform != "darwin" or not self.runtime.supported():
            self.skipTest("macOS sandbox-exec + agy required")
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td).resolve()
            home = td_p / "agy-accounts" / "homes" / ("a" * 32)
            home.mkdir(parents=True, mode=0o700)
            work = td_p / "work"
            work.mkdir(mode=0o755)

            # 1. agy acp --disable-telemetry initialize handshake inside Seatbelt
            cmd, env = self.runtime.command(home, ["acp", "--disable-telemetry"], workspace=work)
            p = subprocess.Popen(
                cmd, env=env, cwd=work,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                assert p.stdin is not None and p.stdout is not None
                p.stdin.write(json.dumps({
                    "jsonrpc": "2.0", "id": 1, "method": "initialize",
                    "params": {"protocolVersion": 1, "clientCapabilities": {}},
                }) + "\n")
                p.stdin.flush()
                reply = json.loads(p.stdout.readline())
                self.assertIn("result", reply)
            finally:
                p.terminate()
                p.wait(timeout=5)

            # 2. Same-sandbox child signal succeeds; 3. Outside same-UID process kill blocked (EPERM)
            py_exe = sys.executable
            p_idx = cmd.index("-p")
            profile_str = cmd[p_idx + 1]
            outside = subprocess.Popen([py_exe, "-I", "-c", "import time; time.sleep(30)"])
            try:
                script = (
                    "import os, signal, subprocess, sys, time\n"
                    "c = subprocess.Popen([sys.executable, '-I', '-c', 'import time; time.sleep(10)'])\n"
                    "time.sleep(0.1)\n"
                    "os.kill(c.pid, signal.SIGTERM)\n"
                    "rc = c.wait(timeout=5)\n"
                    "err = None\n"
                    "try:\n"
                    f"    os.kill({outside.pid}, signal.SIGTERM)\n"
                    "except OSError as e:\n"
                    "    err = e.errno\n"
                    "print(f'{rc}:{err}')\n"
                )
                py_root = Path(py_exe).parent.parent
                sb_profile = profile_str.replace(
                    '(literal (param "EXE"))',
                    '(literal (param "EXE")) (subpath (param "ROOT2"))',
                )
                sb_cmd = [
                    "/usr/bin/sandbox-exec",
                    "-D", f"EXE={py_exe}",
                    "-D", f"ROOT0={home}",
                    "-D", f"ROOT1={work}",
                    "-D", f"ROOT2={py_root}",
                    "-p", sb_profile,
                    py_exe, "-I", "-c", script,
                ]
                res = subprocess.run(sb_cmd, env=env, cwd=work, capture_output=True, text=True, timeout=10)
                self.assertEqual(res.returncode, 0, msg=res.stderr)
                self.assertEqual(res.stdout.strip(), f"{-signal.SIGTERM}:{errno.EPERM}")
            finally:
                outside.terminate()
                outside.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
