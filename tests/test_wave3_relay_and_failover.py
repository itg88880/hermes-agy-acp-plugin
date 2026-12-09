"""Unit tests for Wave 3A: relay_telemetry, account_store v1 health/proxy, account_runtime proxy, and failover."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import types
import unittest
from unittest import mock
import urllib.parse

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
_TEST_PKG = "_hermes_agy_acp_spike_wave3_test"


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


class _RelayStubServer:
    def __init__(self) -> None:
        self.events: list[dict] = []
        self.requests: list[str] = []
        self.raw_response: bytes | None = None
        self.status_code: int = 200
        self.redirect_location: str | None = None
        self._lock = threading.Lock()
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                with parent._lock:
                    parent.requests.append(self.path)
                    status = parent.status_code
                    raw = parent.raw_response
                    redirect_loc = parent.redirect_location
                    parsed = urllib.parse.urlsplit(self.path)
                    qs = urllib.parse.parse_qs(parsed.query)
                    since = int(qs.get("since", ["0"])[0])
                    limit = int(qs.get("limit", ["50"])[0])
                    matched = [e for e in parent.events if int(e.get("seq", 0)) > since][:limit]
                    latest_seq = max((int(e.get("seq", 0)) for e in parent.events), default=0)

                if redirect_loc is not None:
                    self.send_response(status if 300 <= status < 400 else 302)
                    self.send_header("Location", redirect_loc)
                    self.end_headers()
                    return

                if raw is not None:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(raw)
                    return

                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                if status == 200:
                    body = json.dumps({"latest_seq": latest_seq, "events": matched}).encode("utf-8")
                    self.wfile.write(body)

            def log_message(self, format: str, *args) -> None:  # noqa: A002
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.port = self.server.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def push(self, event: dict) -> None:
        with self._lock:
            self.events.append(event)

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class TestRelayTelemetry(unittest.TestCase):
    def setUp(self) -> None:
        self.relay = _load_plugin_module("core", "relay_telemetry")
        self.relay._reset_cache_for_tests()

    def test_loopback_events_cursor_tps_cache_and_summary(self) -> None:
        stub = _RelayStubServer()
        try:
            stub.push({"seq": 1, "path": "/v1internal:streamGenerateContent", "conv_fp": "fp-init", "kind": "generate", "prompt_tokens": 1000, "cached_tokens": 800, "output_tokens": 100, "thoughts_tokens": 50, "ttfb_ms": 200, "first_visible_ms": 500, "total_ms": 2500})
            cursor0 = self.relay.snapshot_cursor(stub.url)
            self.assertEqual(cursor0, 1)

            # Events during a turn
            stub.push({"seq": 2, "path": "/v1internal:streamGenerateContent", "model": "gemini-4-carbon", "conv_fp": "fp-turn", "kind": "generate", "prompt_tokens": 2000, "cached_tokens": 1500, "output_tokens": 200, "thoughts_tokens": 100, "ttfb_ms": 150, "first_visible_ms": 400, "total_ms": 2400})
            stub.push({"seq": 3, "path": "/v1internal:streamGenerateContent", "model": "gemini-4-carbon", "conv_fp": "fp-turn", "kind": "error", "http_status": 429, "error_reason": "RATE_LIMITED", "retry_after_s": 45, "breaker_fired": "rate_limit_429"})

            tel = self.relay.collect_turn_telemetry(stub.url, since_seq=cursor0, model_hint="gemini-4-carbon")
            self.assertTrue(tel["correlated"])
            self.assertFalse(tel["ambiguous"])
            self.assertEqual(tel["events_count"], 2)
            self.assertEqual(tel["latest_seq"], 3)
            self.assertTrue(tel["relay_online"])
            self.assertEqual(tel["breaker_fired"], "rate_limit_429")
            self.assertEqual(tel["last_error"], {"http_status": 429, "error_reason": "RATE_LIMITED", "retry_after_s": 45.0})
            usage = tel["usage"]
            self.assertEqual(usage["prompt_tokens"], 2000)
            self.assertEqual(usage["cached_tokens"], 1500)
            self.assertEqual(usage["output_tokens"], 200)
            self.assertEqual(usage["thoughts_tokens"], 100)
            self.assertAlmostEqual(usage["cache_hit_ratio"], 0.75, places=4)
            self.assertEqual(usage["ttfb_ms"], 150.0)
            self.assertEqual(usage["first_visible_ms"], 400.0)
            # (200 + 100) / ((2400 - 400) / 1000.0) = 300 / 2.0 = 150.0
            self.assertAlmostEqual(usage["stream_tps"], 150.0, places=2)

            # Cursor advances automatically when since=None
            seq_next, ev_next = self.relay.fetch_events(stub.url)
            self.assertEqual(seq_next, 3)
            self.assertEqual(ev_next, [])

            # recent_summary reflects bounded cache
            stub.push({"seq": 4, "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            summary = self.relay.recent_summary(stub.url)
            self.assertTrue(summary["relay_online"])
            self.assertEqual(summary["latest_seq"], 4)
            self.assertAlmostEqual(summary["latest_cache_hit_ratio"], 0.75, places=4)
            self.assertEqual(summary["recent_breaker_count"], 1)
            self.assertEqual(summary["recent_429_count"], 1)
            self.assertEqual(summary["recent_403_count"], 1)
            self.assertEqual(summary["recent_error_count"], 2)

            # Cache is bounded at 64 events
            for i in range(5, 85):
                stub.push({"seq": i, "kind": "generate", "prompt_tokens": 100, "cached_tokens": 50})
            summary2 = self.relay.recent_summary(stub.url)
            self.assertEqual(summary2["events_cached"], 64)
            self.assertEqual(summary2["latest_seq"], 84)
        finally:
            stub.close()

    def test_non_loopback_rejected_and_offline_or_corrupt_fail_open(self) -> None:
        with mock.patch.object(self.relay._NO_PROXY_OPENER, "open", side_effect=AssertionError("must not connect")) as m_open:
            for bad_url in (
                None,
                "",
                "https://evil.example:8080",
                "http://192.168.1.50:8080",
                "http://user:pass@127.0.0.1:8080",
                "ftp://127.0.0.1:8080",
            ):
                seq, events = self.relay.fetch_events(bad_url, since=7)
                self.assertEqual((seq, events), (7, []))
                self.assertFalse(self.relay.recent_summary(bad_url)["relay_online"])
            m_open.assert_not_called()

        # Invalid JSON / HTTP 500 -> fail-open
        stub = _RelayStubServer()
        try:
            stub.raw_response = b"{bad json"
            self.assertEqual(self.relay.fetch_events(stub.url, since=3), (3, []))
            stub.raw_response = None
            stub.status_code = 500
            self.assertEqual(self.relay.fetch_events(stub.url, since=4), (4, []))
            self.assertFalse(self.relay.recent_summary(stub.url)["relay_online"])
        finally:
            stub.close()

        # Closed port -> fail-open
        self.assertEqual(self.relay.fetch_events(stub.url, since=9), (9, []))

    def test_redirect_blocked_fail_open(self) -> None:
        stub = _RelayStubServer()
        try:
            stub.status_code = 302
            stub.redirect_location = "https://evil.example/steal"
            seq, events = self.relay.fetch_events(stub.url, since=5)
            self.assertEqual((seq, events), (5, []))
            self.assertFalse(self.relay.recent_summary(stub.url)["relay_online"])
        finally:
            stub.close()

    def test_model_hint_min_ts_and_conv_fp_correlation(self) -> None:
        stub = _RelayStubServer()
        try:
            # Older event outside min_ts_ms - 2000, different model 429, and matching model
            stub.push({"seq": 2, "ts_ms": 10000, "path": "/v1internal:streamGenerateContent", "model": "gemini-4-carbon", "conv_fp": "fp-old", "kind": "error", "http_status": 500, "error_reason": "UPSTREAM_5XX"})
            stub.push({"seq": 3, "ts_ms": 20000, "path": "/v1internal:streamGenerateContent", "model": "claude-opus-5-5", "conv_fp": "fp-other", "kind": "error", "http_status": 429, "error_reason": "RATE_LIMITED"})
            stub.push({"seq": 4, "ts_ms": 20500, "path": "/v1internal:streamGenerateContent", "model": "models/gemini-4-carbon-high", "conv_fp": "fp-mine", "kind": "generate", "prompt_tokens": 100, "cached_tokens": 50, "output_tokens": 40, "first_visible_ms": 100, "total_ms": 500})

            tel = self.relay.collect_turn_telemetry(
                stub.url,
                since_seq=1,
                model_hint="gemini-4-carbon",
                min_ts_ms=20000,
            )
            self.assertTrue(tel["correlated"])
            self.assertFalse(tel["ambiguous"])
            self.assertEqual(tel["events_count"], 1)
            self.assertIsNone(tel["last_error"])
            self.assertEqual(tel["usage"]["stream_tps"], 100.0)

            # Concurrent turns on same model with distinct conv_fp -> correlated=False, ambiguous=True and last_error suppressed
            stub.push({"seq": 5, "ts_ms": 21000, "path": "/v1internal:streamGenerateContent", "model": "gemini-4-carbon", "conv_fp": "fp-a", "kind": "generate", "output_tokens": 20, "first_visible_ms": 100, "total_ms": 300})
            stub.push({"seq": 6, "ts_ms": 21100, "path": "/v1internal:streamGenerateContent", "model": "gemini-4-carbon", "conv_fp": "fp-b", "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            tel_ambig = self.relay.collect_turn_telemetry(
                stub.url,
                since_seq=4,
                model_hint="gemini-4-carbon",
                min_ts_ms=20000,
            )
            self.assertFalse(tel_ambig["correlated"])
            self.assertTrue(tel_ambig["ambiguous"])
            self.assertIsNone(tel_ambig["last_error"])
        finally:
            stub.close()

    def test_control_path_and_unfingerprinted_errors_never_correlate(self) -> None:
        stub = _RelayStubServer()
        try:
            # 1. Control-path 403 (:fetchAvailableModels, :loadCodeAssist, /unknown) -> correlated=False, ambiguous=True, last_error=None
            stub.push({"seq": 1, "ts_ms": 30000, "path": "/v1internal:fetchAvailableModels", "model": "gemini-4-carbon", "conv_fp": "fp-ctl", "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            stub.push({"seq": 2, "ts_ms": 30100, "path": "/v1internal:loadCodeAssist", "conv_fp": "fp-ctl", "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            stub.push({"seq": 3, "ts_ms": 30200, "path": "/unknown", "conv_fp": "fp-ctl", "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            tel_ctl = self.relay.collect_turn_telemetry(stub.url, since_seq=0, model_hint="gemini-4-carbon", min_ts_ms=29000)
            self.assertFalse(tel_ctl["correlated"])
            self.assertTrue(tel_ctl["ambiguous"])
            self.assertIsNone(tel_ctl["last_error"])
            self.assertEqual(tel_ctl["events_count"], 0)

            # 2. Un-fingerprinted generate 403 (conv_fp=None or "") -> correlated=False, ambiguous=True, last_error=None
            stub.push({"seq": 4, "ts_ms": 31000, "path": "/v1internal:streamGenerateContent", "model": "gemini-4-carbon", "conv_fp": None, "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            tel_nofp = self.relay.collect_turn_telemetry(stub.url, since_seq=3, model_hint="gemini-4-carbon", min_ts_ms=30500)
            self.assertFalse(tel_nofp["correlated"])
            self.assertTrue(tel_nofp["ambiguous"])
            self.assertIsNone(tel_nofp["last_error"])

            # 3. Fingerprinted generate mixed with un-fingerprinted error -> correlated=False, last_error=None
            stub.push({"seq": 5, "ts_ms": 32000, "path": "/v1internal:streamGenerateContent", "model": "gemini-4-carbon", "conv_fp": "fp-real", "kind": "generate", "prompt_tokens": 50})
            stub.push({"seq": 6, "ts_ms": 32100, "path": "/v1internal:generateContent", "model": "gemini-4-carbon", "conv_fp": "", "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            tel_mixed = self.relay.collect_turn_telemetry(stub.url, since_seq=4, model_hint="gemini-4-carbon", min_ts_ms=31500)
            self.assertFalse(tel_mixed["correlated"])
            self.assertTrue(tel_mixed["ambiguous"])
            self.assertIsNone(tel_mixed["last_error"])

            # 4. Model-less fingerprinted generate error MUST be rejected when model_hint is set
            stub.push({"seq": 7, "ts_ms": 33000, "path": "/v1internal:streamGenerateContent", "model": None, "conv_fp": "fp-other", "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            tel_nomodel = self.relay.collect_turn_telemetry(stub.url, since_seq=6, model_hint="gemini-4-carbon", min_ts_ms=32500)
            self.assertFalse(tel_nomodel["correlated"])
            self.assertIsNone(tel_nomodel["last_error"])

            # 5. Single non-empty conv_fp on :streamGenerateContent matching model_hint -> correlated=True & exact last_error
            stub.push({"seq": 8, "ts_ms": 34000, "path": "/v1internal:streamGenerateContent?alt=sse", "model": "gemini-4-carbon", "conv_fp": "fp-exact", "kind": "error", "http_status": 403, "error_reason": "VALIDATION_REQUIRED"})
            tel_ok = self.relay.collect_turn_telemetry(stub.url, since_seq=7, model_hint="gemini-4-carbon", min_ts_ms=33500)
            self.assertTrue(tel_ok["correlated"])
            self.assertFalse(tel_ok["ambiguous"])
            self.assertEqual(tel_ok["last_error"], {"http_status": 403, "error_reason": "VALIDATION_REQUIRED", "retry_after_s": None})
        finally:
            stub.close()

    def test_stream_tps_rejects_1ms_tail_and_accepts_real_stream(self) -> None:
        stub = _RelayStubServer()
        try:
            # 1ms tail (110 tokens / 1ms = 110,000 TPS) must be ignored
            stub.push({"seq": 2, "path": "/v1internal:streamGenerateContent", "kind": "generate", "output_tokens": 110, "first_visible_ms": 500, "total_ms": 501})
            tel_tail = self.relay.collect_turn_telemetry(stub.url, since_seq=1)
            self.assertIsNone(tel_tail["usage"]["stream_tps"])

            # Single-token stream (<2 tokens) -> None
            stub.push({"seq": 3, "path": "/v1internal:streamGenerateContent", "kind": "generate", "output_tokens": 1, "thoughts_tokens": 0, "first_visible_ms": 100, "total_ms": 500})
            tel_one = self.relay.collect_turn_telemetry(stub.url, since_seq=2)
            self.assertIsNone(tel_one["usage"]["stream_tps"])

            # Implausibly high TPS (>5000.0) -> None
            stub.push({"seq": 4, "path": "/v1internal:streamGenerateContent", "kind": "generate", "output_tokens": 2000, "first_visible_ms": 100, "total_ms": 300})
            tel_fast = self.relay.collect_turn_telemetry(stub.url, since_seq=3)
            self.assertIsNone(tel_fast["usage"]["stream_tps"])

            # Real >=200ms multi-token stream -> accurate stream_tps
            stub.push({"seq": 5, "path": "/v1internal:streamGenerateContent", "kind": "generate", "output_tokens": 40, "thoughts_tokens": 10, "first_visible_ms": 100, "total_ms": 500})
            tel_real = self.relay.collect_turn_telemetry(stub.url, since_seq=4)
            self.assertAlmostEqual(tel_real["usage"]["stream_tps"], 125.0, places=2)
        finally:
            stub.close()


class TestAccountStoreMigrationAndHealth(unittest.TestCase):
    def setUp(self) -> None:
        self.store_mod = _load_plugin_module("accounts", "account_store")

    def test_v0_to_v1_migration_preserves_data_and_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            store.root.mkdir(parents=True, exist_ok=True)
            acct = "a" * 32

            # Build a pre-migration v0 state.db manually
            con = sqlite3.connect(str(store.db_path))
            try:
                con.execute(
                    "CREATE TABLE accounts (id TEXT PRIMARY KEY, label TEXT NOT NULL, identity TEXT, created_at INTEGER NOT NULL, updated_at INTEGER)"
                )
                con.execute(
                    "CREATE TABLE active (id INTEGER PRIMARY KEY CHECK (id = 1), account_id TEXT REFERENCES accounts(id), revision INTEGER NOT NULL)"
                )
                con.execute("INSERT INTO accounts(id, label, identity, created_at, updated_at) VALUES (?, 'Legacy', 'leg@example.com', 100, 100)", (acct,))
                con.execute("INSERT INTO active(id, account_id, revision) VALUES (1, ?, 3)", (acct,))
                con.execute("PRAGMA user_version = 0")
                con.commit()
            finally:
                con.close()

            # Read-only inspection stays inert on v0
            self.assertEqual(store.active(), (acct, 3))
            self.assertTrue(store.is_account_available(acct, "gemini"))
            self.assertIsNone(store.get_account_proxy(acct))
            con_ro = sqlite3.connect(str(store.db_path))
            try:
                self.assertEqual(con_ro.execute("PRAGMA user_version").fetchone()[0], 0)
            finally:
                con_ro.close()

            # First write triggers v0 -> v1 migration atomically
            store.set_account_priority(acct, 10)
            con_v1 = sqlite3.connect(str(store.db_path))
            try:
                self.assertEqual(con_v1.execute("PRAGMA user_version").fetchone()[0], 1)
                cols = {r[1] for r in con_v1.execute("PRAGMA table_info(accounts)").fetchall()}
                self.assertTrue({"proxy_url", "priority", "enabled"}.issubset(cols))
                tbl = con_v1.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='account_health'").fetchone()
                self.assertIsNotNone(tbl)
            finally:
                con_v1.close()

            # Second write is idempotent
            store.set_account_enabled(acct, True)
            self.assertEqual(store.accounts(), [{"id": acct, "label": "Legacy"}])

    def test_health_cooldown_verification_proxy_and_delete_cascade(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "b" * 32
            store.new_home(acct)
            store.add_verified(acct, "Bravo", "bravo@example.com")

            # Cooldown clamping: <5 -> 5, >86400 -> 86400, per-family scoped
            h1 = store.mark_cooldown(acct, "gemini", seconds=1.0, reason="429", error_code="RATE_LIMITED", now=1000.0)
            self.assertFalse(h1["available"])
            self.assertAlmostEqual(h1["cooldown_remaining_s"], 5.0, places=3)
            self.assertEqual(h1["consecutive_errors"], 1)
            self.assertTrue(store.is_account_available(acct, "claude", now=1001.0))
            self.assertFalse(store.is_account_available(acct, "gemini", now=1004.0))
            self.assertTrue(store.is_account_available(acct, "gemini", now=1006.0))

            h2 = store.mark_cooldown(acct, "claude", seconds=999999.0, reason="quota", now=2000.0)
            self.assertAlmostEqual(h2["cooldown_remaining_s"], 86400.0, places=3)

            store.clear_cooldown(acct, "claude")
            self.assertTrue(store.is_account_available(acct, "claude", now=2001.0))

            # Verification required under '*'
            hv = store.mark_verification_required(acct, now=3000.0)
            self.assertTrue(hv["needs_verification"])
            self.assertFalse(store.is_account_available(acct, "gemini", now=3001.0))
            self.assertFalse(store.is_account_available(acct, "claude", now=3001.0))

            # record_success clears verification_at, cooldown, consecutive_errors
            store.record_success(acct, "gemini")
            hg = store.get_health(acct, "gemini", now=3002.0)
            self.assertTrue(hg["available"])
            self.assertFalse(hg["needs_verification"])
            self.assertEqual(hg["consecutive_errors"], 0)

            # all_health & enabled flag
            all_h = store.all_health(now=3002.0)
            self.assertIn(acct, all_h)
            store.set_account_enabled(acct, False)
            self.assertFalse(store.is_account_available(acct, "gemini", now=3002.0))
            store.set_account_enabled(acct, True)

            # Proxy validation & credential safety
            for good_proxy in ("http://127.0.0.1:7890", "https://proxy.local:8443", "socks5://127.0.0.1:1080", "socks5h://u:s3cr3t@127.0.0.1:1080"):
                store.set_account_proxy(acct, good_proxy)
                self.assertEqual(store.get_account_proxy(acct), good_proxy)
            store.set_account_proxy(acct, "")
            self.assertIsNone(store.get_account_proxy(acct))
            for bad_proxy in (
                "ftp://user:secret@host:21",
                "javascript:alert(1)",
                "http://127.0.0.1:80\r\nInjected: 1",
                "socks5://",
                "http://127.0.0.1:0",
                "http://127.0.0.1:99999",
                "http://user:secret@127.0.0.1:abc",
            ):
                with self.assertRaises(ValueError) as ctx:
                    store.set_account_proxy(acct, bad_proxy)
                self.assertNotIn("secret", str(ctx.exception))

            # Corrupt DB proxy value fails closed to None
            con_bad = sqlite3.connect(str(store.db_path))
            try:
                con_bad.execute("UPDATE accounts SET proxy_url = ? WHERE id = ?", ("http://127.0.0.1:0", acct))
                con_bad.commit()
            finally:
                con_bad.close()
            self.assertIsNone(store.get_account_proxy(acct))

            # delete_account cleans up account_health + active + home
            store.select(acct, 0)
            store.mark_cooldown(acct, "gemini", seconds=60, reason="429", now=4000.0)
            self.assertTrue(store.delete_account(acct))
            self.assertEqual(store.accounts(), [])
            self.assertEqual(store.active()[0], None)
            con = sqlite3.connect(str(store.db_path))
            try:
                cnt = con.execute("SELECT COUNT(*) FROM account_health WHERE account_id = ?", (acct,)).fetchone()[0]
                self.assertEqual(cnt, 0)
            finally:
                con.close()


class TestAccountRuntimeProxy(unittest.TestCase):
    def setUp(self) -> None:
        self.runtime = _load_plugin_module("accounts", "account_runtime")

    def test_command_proxy_override_and_lowercase_inheritance(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td).resolve() / "homes" / ("c" * 32)
            home.mkdir(parents=True)
            os.chmod(home, 0o700)

            with (
                mock.patch.object(self.runtime, "supported", return_value=True),
                mock.patch.object(Path, "resolve", autospec=True, side_effect=lambda p, strict=False: Path(os.path.realpath(p))),
                mock.patch.dict(os.environ, {
                    "HTTP_PROXY": "http://env-upper:8080",
                    "https_proxy": "http://env-lower:8080",
                    "ALL_PROXY": "socks5://env-all:1080",
                }, clear=False),
            ):
                # 1. proxy_url=None preserves Wave 0 inheritance
                _argv1, env1 = self.runtime.command(home, ["acp"])
                self.assertEqual(env1["HTTP_PROXY"], "http://env-upper:8080")
                self.assertEqual(env1["https_proxy"], "http://env-lower:8080")
                self.assertEqual(env1["ALL_PROXY"], "socks5://env-all:1080")

                # 2. proxy_url set overrides both upper & lower and protects loopback NO_PROXY
                _argv2, env2 = self.runtime.command(home, ["acp"], proxy_url="socks5h://127.0.0.1:9050")
                for k in ("HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"):
                    self.assertEqual(env2[k], "socks5h://127.0.0.1:9050")
                self.assertNotIn("ALL_PROXY", env2)
                self.assertIn("127.0.0.1", env2["NO_PROXY"])
                self.assertIn("localhost", env2["NO_PROXY"])

                # 3. invalid proxy_url rejected (including invalid ports)
                for bad in ("ftp://bad:21", "http://127.0.0.1:0", "http://127.0.0.1:99999", "http://127.0.0.1:abc"):
                    with self.assertRaises(ValueError):
                        self.runtime.command(home, ["acp"], proxy_url=bad)

    def test_independent_no_proxy_and_read_quota_uses_account_proxy(self) -> None:
        store_mod = _load_plugin_module("accounts", "account_store")
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = store_mod.get_store(pdir)
            acct = "d" * 32
            home = store.new_home(acct)
            store.add_verified(acct, "Delta", "delta@example.com")
            store.set_account_proxy(acct, "socks5h://127.0.0.1:9050")

            with (
                mock.patch.object(self.runtime, "supported", return_value=True),
                mock.patch.object(Path, "resolve", autospec=True, side_effect=lambda p, strict=False: Path(os.path.realpath(p))),
                mock.patch.dict(os.environ, {"NO_PROXY": "corp.local", "no_proxy": "*"}, clear=False),
            ):
                _argv, env = self.runtime.command(home, ["acp"], proxy_url="socks5h://127.0.0.1:9050")
                upper_parts = [p.strip() for p in env["NO_PROXY"].split(",")]
                lower_parts = [p.strip() for p in env["no_proxy"].split(",")]
                self.assertIn("corp.local", upper_parts)
                self.assertNotIn("*", upper_parts)
                self.assertIn("*", lower_parts)
                self.assertNotIn("corp.local", lower_parts)
                for lb in ("localhost", "127.0.0.1", "::1"):
                    self.assertIn(lb, upper_parts)
                    self.assertIn(lb, lower_parts)

                # read_quota passes account's stored proxy_url down to command()
                fake_receipt = json.dumps({
                    "status": "SUCCESS",
                    "num_turns": 0,
                    "command": {
                        "name": "usage",
                        "data": {"groups": [{"name": "Gemini", "buckets": [{"window": "5h", "remaining_fraction": 0.9}]}]},
                    },
                }).encode("utf-8")
                seen_proxies: list[str | None] = []

                def _fake_command(h, argv, *, workspace=None, restrict_workspace=True, path_env=None, proxy_url=None):
                    seen_proxies.append(proxy_url)
                    return (["echo", "ok"], {})

                fake_proc = types.SimpleNamespace(
                    returncode=0,
                    pid=12345,
                    communicate=lambda timeout=None: (fake_receipt, b""),
                )
                with (
                    mock.patch.object(self.runtime, "command", side_effect=_fake_command),
                    mock.patch.object(self.runtime.subprocess, "Popen", return_value=fake_proc),
                ):
                    groups = self.runtime.read_quota(acct, store)
                self.assertEqual(seen_proxies, ["socks5h://127.0.0.1:9050"])
                self.assertEqual(len(groups), 1)

    def test_read_quota_validation_required_stderr_vs_proxy_prose(self) -> None:
        store_mod = _load_plugin_module("accounts", "account_store")
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = store_mod.get_store(pdir)
            acct = "f" * 32
            store.new_home(acct)
            store.add_verified(acct, "Foxtrot", "foxtrot@example.com")

            with mock.patch.object(self.runtime, "command", return_value=(["echo", "err"], {})):
                # 1. Non-zero exit with VALIDATION_REQUIRED + secret URL/plt= in stderr -> probe_reason="VALIDATION_REQUIRED", zero leakage
                val_proc = types.SimpleNamespace(
                    returncode=1,
                    pid=23456,
                    communicate=lambda timeout=None: (
                        b"",
                        b"Error: VALIDATION_REQUIRED https://accounts.google.com/v3/signin?plt=secret_plt_tok_999",
                    ),
                )
                with mock.patch.object(self.runtime.subprocess, "Popen", return_value=val_proc):
                    with self.assertRaises(self.runtime.QuotaProbeError) as ctx_val:
                        self.runtime.read_quota(acct, store)
                self.assertEqual(ctx_val.exception.probe_reason, "VALIDATION_REQUIRED")
                self.assertNotIn("https://", str(ctx_val.exception))
                self.assertNotIn("plt=", str(ctx_val.exception))
                self.assertNotIn("secret_plt_tok_999", str(ctx_val.exception))

                # 2. Non-zero exit with loose proxy prose ("HTTP 407 Proxy verification required") -> NOT VALIDATION_REQUIRED
                proxy_proc = types.SimpleNamespace(
                    returncode=1,
                    pid=23457,
                    communicate=lambda timeout=None: (b"", b"HTTP 407 Proxy verification required"),
                )
                with mock.patch.object(self.runtime.subprocess, "Popen", return_value=proxy_proc):
                    with self.assertRaises(self.runtime.QuotaProbeError) as ctx_proxy:
                        self.runtime.read_quota(acct, store)
                self.assertNotEqual(ctx_proxy.exception.probe_reason, "VALIDATION_REQUIRED")
                self.assertEqual(ctx_proxy.exception.probe_reason, "PROBE_UNAVAILABLE")

                # 3. Streaming _BoundedTokenScanner rejects VALIDATION_REQUIRED_SUFFIX split at 4096B boundary,
                # accepts exact VALIDATION_REQUIRED at true EOF, and stays O(1) memory across >128 KiB stderr.
                sc_suffix = self.runtime._BoundedTokenScanner()
                sc_suffix.feed(b"A" * 4090 + b" VALIDATION_REQUIRED")
                sc_suffix.feed(b"_SUFFIX\n")
                self.assertFalse(sc_suffix.finish())

                sc_eof = self.runtime._BoundedTokenScanner()
                sc_eof.feed(b"A" * 4090 + b" VALIDATION_REQUIRED")
                self.assertTrue(sc_eof.finish())

                # Exact leading '_' across EVERY possible tail/chunk alignment MUST return False!
                for pad in range(0, 96):
                    sc_pref = self.runtime._BoundedTokenScanner()
                    payload = (b" " * (4096 - 20 - pad)) + b"_VALIDATION_REQUIRED" + (b" " * pad)
                    sc_pref.feed(payload)
                    self.assertFalse(sc_pref.finish(), f"false positive at pad={pad}")
                sc_lead_eof = self.runtime._BoundedTokenScanner()
                sc_lead_eof.feed(b"X" * 4076 + b"_VALIDATION_REQUIRED")
                self.assertFalse(sc_lead_eof.finish())

                with mock.patch.object(
                    self.runtime,
                    "command",
                    return_value=(
                        [
                            sys.executable,
                            "-c",
                            "import sys; sys.stderr.write('X'*4090 + 'VALIDATION_REQUIRED_SUFFIX' + 'Y'*131072); sys.exit(1)",
                        ],
                        dict(os.environ),
                    ),
                ):
                    with self.assertRaises(self.runtime.QuotaProbeError) as ctx_sub_suf:
                        self.runtime.read_quota(acct, store)
                self.assertEqual(ctx_sub_suf.exception.probe_reason, "PROBE_UNAVAILABLE")

                with mock.patch.object(
                    self.runtime,
                    "command",
                    return_value=(
                        [
                            sys.executable,
                            "-c",
                            "import sys; sys.stderr.write('X'*131072 + ' VALIDATION_REQUIRED https://secret?plt=abc'); sys.exit(1)",
                        ],
                        dict(os.environ),
                    ),
                ):
                    with self.assertRaises(self.runtime.QuotaProbeError) as ctx_sub_exact:
                        self.runtime.read_quota(acct, store)
                self.assertEqual(ctx_sub_exact.exception.probe_reason, "VALIDATION_REQUIRED")
                self.assertNotIn("plt=", str(ctx_sub_exact.exception))


class TestFailoverEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.store_mod = _load_plugin_module("accounts", "account_store")
        self.failover = _load_plugin_module("accounts", "failover")
        self.failover._reset_notify_cooldowns_for_tests()

    def test_model_family_and_classify_failure(self) -> None:
        self.assertEqual(self.failover.model_family_for("gemini-4-carbon"), "gemini")
        self.assertEqual(self.failover.model_family_for("claude-opus-5-5"), "claude")
        self.assertEqual(self.failover.model_family_for("gpt-oss-120b"), "claude")
        self.assertEqual(self.failover.model_family_for("gemini-4-argon"), "argon")
        self.assertEqual(self.failover.model_family_for("gemini-orchestrator"), "*")
        self.assertEqual(self.failover.model_family_for(None), "*")

        c429 = self.failover.classify_failure(
            error_text="something",
            relay_telemetry={"correlated": True, "last_error": {"http_status": 429, "error_reason": "RATE_LIMITED", "retry_after_s": 42}},
        )
        self.assertEqual(c429["category"], "rate_limited")
        self.assertEqual(c429["error_code"], "rate_limited")
        self.assertEqual(c429["cooldown_seconds"], 42.0)
        self.assertTrue(c429["retryable_on_peer"])
        self.assertFalse(c429["mark_verification"])

        c429_exhausted = self.failover.classify_failure(
            relay_telemetry={"correlated": True, "last_error": {"http_status": 429, "error_reason": "RESOURCE_EXHAUSTED"}},
        )
        self.assertEqual(c429_exhausted["category"], "quota_exhausted")
        self.assertEqual(c429_exhausted["error_code"], "quota_exhausted")
        self.assertEqual(c429_exhausted["cooldown_seconds"], 900)
        self.assertTrue(c429_exhausted["retryable_on_peer"])

        c403 = self.failover.classify_failure(
            relay_telemetry={"correlated": True, "last_error": {"http_status": 403, "error_reason": "VALIDATION_REQUIRED"}},
        )
        self.assertEqual(c403["category"], "verification_required")
        self.assertEqual(c403["error_code"], "verification_required")
        self.assertTrue(c403["mark_verification"])
        self.assertTrue(c403["retryable_on_peer"])
        self.assertEqual(c403["cooldown_seconds"], 0)

        c5xx = self.failover.classify_failure(
            relay_telemetry={"correlated": True, "last_error": {"http_status": 503, "error_reason": "UPSTREAM_5XX"}},
        )
        self.assertEqual(c5xx["category"], "transient_network")
        self.assertEqual(c5xx["error_code"], "transient_network")
        self.assertEqual(c5xx["cooldown_seconds"], 30)
        self.assertFalse(c5xx["retryable_on_peer"])

        # Missing explicit correlated=True MUST ignore relay error; local proxy 407 / timeout MUST NOT be overridden by relay 401/429
        c_missing_corr = self.failover.classify_failure(
            error_text="generic fail",
            relay_telemetry={"last_error": {"http_status": 403, "error_reason": "VALIDATION_REQUIRED"}},
        )
        self.assertFalse(c_missing_corr["mark_verification"])
        c_407_vs_401 = self.failover.classify_failure(
            error_text="HTTP 407 Proxy Authentication Required",
            relay_telemetry={"correlated": True, "last_error": {"http_status": 401, "error_reason": "UNAUTHENTICATED"}},
        )
        self.assertEqual(c_407_vs_401["category"], "transient_network")
        self.assertFalse(c_407_vs_401["retryable_on_peer"])
        c_to_vs_429 = self.failover.classify_failure(
            error_text="request timed out",
            relay_telemetry={"correlated": True, "last_error": {"http_status": 429, "error_reason": "RATE_LIMITED"}},
        )
        self.assertEqual(c_to_vs_429["category"], "transient_network")
        self.assertFalse(c_to_vs_429["retryable_on_peer"])

        c_quota = self.failover.classify_failure(error_code="RESOURCE_EXHAUSTED", error_text="quota exhausted")
        self.assertEqual(c_quota["category"], "quota_exhausted")
        self.assertEqual(c_quota["error_code"], "quota_exhausted")
        self.assertEqual(c_quota["cooldown_seconds"], 900)
        self.assertTrue(c_quota["retryable_on_peer"])

        c_auth = self.failover.classify_failure(error_code="UNAUTHENTICATED")
        self.assertEqual(c_auth["category"], "auth")
        self.assertEqual(c_auth["error_code"], "auth")

        c_unk = self.failover.classify_failure(error_text="weird unrecognized glitch")
        self.assertEqual(c_unk["category"], "unknown")
        self.assertEqual(c_unk["error_code"], "unknown")

        # Uncorrelated / ambiguous relay telemetry MUST be ignored even if last_error says VALIDATION_REQUIRED
        c_uncorr = self.failover.classify_failure(
            error_code="",
            error_text="Request failed",
            relay_telemetry={
                "correlated": False,
                "ambiguous": True,
                "last_error": {"http_status": 403, "error_reason": "VALIDATION_REQUIRED"},
            },
        )
        self.assertNotEqual(c_uncorr["category"], "verification_required")
        self.assertFalse(c_uncorr["mark_verification"])

        # Correlated relay VALIDATION_REQUIRED MUST still be rejected when turn's own error is local/proxy/timeout
        c_proxy = self.failover.classify_failure(
            error_code="",
            error_text="HTTP 407 Proxy verification required",
            relay_telemetry={
                "correlated": True,
                "ambiguous": False,
                "last_error": {"http_status": 403, "error_reason": "VALIDATION_REQUIRED"},
            },
        )
        self.assertNotEqual(c_proxy["category"], "verification_required")
        self.assertFalse(c_proxy["mark_verification"])

        c_to = self.failover.classify_failure(
            error_code="timeout",
            error_text="connection timed out",
            relay_telemetry={
                "correlated": True,
                "ambiguous": False,
                "last_error": {"http_status": 403, "error_reason": "VALIDATION_REQUIRED"},
            },
        )
        self.assertEqual(c_to["category"], "transient_network")
        self.assertFalse(c_to["mark_verification"])

        # Correlated relay VALIDATION_REQUIRED with empty/generic turn failure IS accepted
        c_corr_ok = self.failover.classify_failure(
            error_code="internal_error",
            error_text="ACP turn failed",
            relay_telemetry={
                "correlated": True,
                "ambiguous": False,
                "last_error": {"http_status": 403, "error_reason": "VALIDATION_REQUIRED"},
            },
        )
        self.assertEqual(c_corr_ok["category"], "verification_required")
        self.assertTrue(c_corr_ok["mark_verification"])

    def test_predictive_pre_handoff_and_managed_only(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            a1 = "1" * 32
            a2 = "2" * 32
            a3 = "3" * 32
            for aid, lbl in ((a1, "One"), (a2, "Two"), (a3, "Three")):
                store.new_home(aid)
                store.add_verified(aid, lbl, f"{lbl.lower()}@example.com")
            store.set_account_priority(a2, 5)
            store.set_account_priority(a3, 1)

            quotas = {
                a1: {"gemini": 60.0},
                a2: {"gemini": 80.0},
                a3: {"gemini": 95.0},
            }
            # Healthy current -> skip
            r_skip = self.failover.maybe_predictive_pre_handoff(
                store=store,
                hermes_session_id="hs1",
                agy_session_id="agy-1",
                current_account_id=a1,
                model="gemini-4-carbon",
                quota_by_account=quotas,
                now=1000.0,
            )
            self.assertFalse(r_skip["switched"])

            # Low <5% -> switches to highest priority healthy >=20% peer (a2)
            quotas[a1]["gemini"] = 3.0
            handoff_calls: list[tuple] = []

            def _fake_handoff(prof, hsid, dst, *, store=None):
                handoff_calls.append((prof, hsid, dst))
                return {"changed": True, "account_id": dst}

            r_sw = self.failover.maybe_predictive_pre_handoff(
                store=store,
                hermes_session_id="hs1",
                agy_session_id="agy-1",
                current_account_id=a1,
                model="gemini-4-carbon",
                quota_by_account=quotas,
                handoff_fn=_fake_handoff,
                now=1000.0,
            )
            self.assertTrue(r_sw["switched"])
            self.assertEqual(r_sw["target_account_id"], a2)
            self.assertEqual(len(handoff_calls), 1)

            # Respects managed_only (never picks 'system' when managed_only=True)
            store.mark_managed_only()
            store.mark_cooldown(a2, "gemini", seconds=60, reason="429", now=1000.0)
            store.mark_cooldown(a3, "gemini", seconds=60, reason="429", now=1000.0)
            cand = self.failover.pick_failover_candidate(
                store, current_account_id=a1, model_family="gemini", quota_by_account=quotas, now=1001.0
            )
            self.assertIsNone(cand)

            # If handoff_fn raises, fails open cleanly
            store.clear_cooldown(a2, "gemini")
            r_err = self.failover.maybe_predictive_pre_handoff(
                store=store,
                hermes_session_id="hs1",
                agy_session_id="agy-1",
                current_account_id=a1,
                model="gemini-4-carbon",
                quota_by_account=quotas,
                handoff_fn=mock.Mock(side_effect=RuntimeError("lock busy")),
                now=1002.0,
            )
            self.assertFalse(r_err["switched"])
            self.assertIn("handoff_failed", r_err["reason"])

    def test_try_peer_failover_and_notify_rate_limit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            a1 = "4" * 32
            a2 = "5" * 32
            store.new_home(a1)
            store.new_home(a2)
            store.add_verified(a1, "Four", "four@example.com")
            store.add_verified(a2, "Five", "five@example.com")
            store.mark_managed_only()

            # 1st switch on retryable 429 -> records cooldown on a1 and switches fresh route to a2
            f429 = self.failover.classify_failure(
                relay_telemetry={"correlated": True, "last_error": {"http_status": 429, "error_reason": "RATE_LIMITED", "retry_after_s": 60}},
            )
            res1 = self.failover.try_peer_failover(
                store=store,
                hermes_session_id="hs2",
                agy_session_id=None,
                failed_account_id=a1,
                model="gemini-4-carbon",
                failure_info=f429,
                already_switched=False,
                now=2000.0,
            )
            self.assertTrue(res1["switched"])
            self.assertEqual(res1["target_account_id"], a2)
            self.assertFalse(store.is_account_available(a1, "gemini", now=2001.0))

            # 2nd switch refused when already_switched=True (still records health on a2)
            f403 = self.failover.classify_failure(
                relay_telemetry={"correlated": True, "last_error": {"http_status": 403, "error_reason": "VALIDATION_REQUIRED"}},
            )
            res2 = self.failover.try_peer_failover(
                store=store,
                hermes_session_id="hs2",
                agy_session_id=None,
                failed_account_id=a2,
                model="gemini-4-carbon",
                failure_info=f403,
                already_switched=True,
                now=2002.0,
            )
            self.assertFalse(res2["switched"])
            self.assertEqual(res2["reason"], "already_switched")
            self.assertTrue(store.get_health(a2, now=2002.0)["needs_verification"])

            # All accounts cooled/flagged -> falls through cleanly
            store.clear_cooldown(a1, "gemini")
            res3 = self.failover.try_peer_failover(
                store=store,
                hermes_session_id="hs2",
                agy_session_id=None,
                failed_account_id=a1,
                model="gemini-4-carbon",
                failure_info=f429,
                already_switched=False,
                now=2003.0,
            )
            self.assertFalse(res3["switched"])
            self.assertEqual(res3["reason"], "no_healthy_candidate")

            # notify_verification_required: rate limit + secret stripping
            dispatched: list[tuple] = []
            fake_registry = types.SimpleNamespace(
                dispatch=lambda name, args, **kw: dispatched.append((name, args, kw)) or json.dumps({"ok": True})
            )
            fake_tools_registry_mod = types.ModuleType("tools.registry")
            fake_tools_registry_mod.registry = fake_registry
            fake_tools_pkg = types.ModuleType("tools")
            fake_tools_pkg.registry = fake_tools_registry_mod
            with mock.patch.dict(sys.modules, {"tools": fake_tools_pkg, "tools.registry": fake_tools_registry_mod}):
                ok1 = self.failover.notify_verification_required(
                    a2, "Work https://secret.example/token Bearer ya29.secret_tok", session_id="hs2", now=5000.0
                )
                ok2 = self.failover.notify_verification_required(
                    a2, "Work", session_id="hs2", now=5100.0
                )
                ok3 = self.failover.notify_verification_required(
                    a2, "Work", session_id="hs2", now=5901.0
                )
            self.assertTrue(ok1)
            self.assertFalse(ok2)
            self.assertTrue(ok3)
            self.assertEqual(len(dispatched), 2)
            body = dispatched[0][1]["body"]
            self.assertNotIn("Work", body)
            self.assertNotIn("https://", body)
            self.assertNotIn("ya29.", body)
            self.assertIn(a2[:8], body)
            self.assertIn("Verification Required", body)
            self.assertIn("暂无可用备用 AGY 账号", body)

            # switched=True includes backup short ID, omits free-text label
            self.failover._reset_notify_cooldowns_for_tests()
            dispatched.clear()
            with mock.patch.dict(sys.modules, {"tools": fake_tools_pkg, "tools.registry": fake_tools_registry_mod}):
                ok_sw = self.failover.notify_verification_required(
                    a1, "SecretLabelXYZ", switched=True, target_account_id=a2, session_id="hs2", now=5000.0
                )
            self.assertTrue(ok_sw)
            sw_body = dispatched[0][1]["body"]
            self.assertNotIn("SecretLabelXYZ", sw_body)
            self.assertIn(a1[:8], sw_body)
            self.assertIn(a2[:8], sw_body)
            self.assertIn("已切换至备用 AGY 账号", sw_body)

            # Concurrent 4-thread invocation dispatches EXACTLY once
            self.failover._reset_notify_cooldowns_for_tests()
            dispatched.clear()
            barrier = threading.Barrier(4)
            results: list[bool] = []
            res_lock = threading.Lock()

            def _worker() -> None:
                barrier.wait()
                r = self.failover.notify_verification_required(
                    a1, "PrivateAlias", switched=False, session_id="hs2", now=7000.0
                )
                with res_lock:
                    results.append(r)

            with mock.patch.dict(sys.modules, {"tools": fake_tools_pkg, "tools.registry": fake_tools_registry_mod}):
                threads = [threading.Thread(target=_worker) for _ in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=5)
            self.assertEqual(len(results), 4)
            self.assertEqual(results.count(True), 1)
            self.assertEqual(results.count(False), 3)
            self.assertEqual(len(dispatched), 1)

    def test_end_to_end_adapter_layer1_peer_failover_and_host_shim_layer2_fallback(self):
        account_store = _load_plugin_module("accounts", "account_store")
        adapter = _load_plugin_module("core", "adapter")
        host_shim = _load_plugin_module("core", "host_shim")

        with tempfile.TemporaryDirectory() as tmp:
            pdir = Path(tmp).resolve()
            store = account_store.get_store(pdir)
            self.assertFalse(store.exists)
            a1 = "a" * 32
            a2 = "b" * 32
            store.new_home(a1)
            store.new_home(a2)
            store.add_verified(a1, "Primary", "primary@example.com")
            store.add_verified(a2, "Backup", "backup@example.com")
            self.assertTrue(store.exists)
            self.assertEqual(
                store.accounts(),
                [{"id": a1, "label": "Primary"}, {"id": a2, "label": "Backup"}],
            )
            _, rev = store.active()
            store.select(a1, rev)

            calls: list[tuple] = []
            lease_depth = [0]

            from contextlib import contextmanager

            @contextmanager
            def _fake_lease(_agent, _req):
                lease_depth[0] += 1
                try:
                    yield
                finally:
                    lease_depth[0] -= 1

            def _fake_inner(agent, req, *, route_override=None, failover_out=None):
                calls.append((route_override, lease_depth[0]))
                if len(calls) == 1:
                    if isinstance(failover_out, dict):
                        failover_out.update({
                            "eligible": True,
                            "account_id": a1,
                            "model": "gemini-4-neon",
                            "agy_session_id": "",
                            "error_code": "rate_limited",
                            "error_text": "429 Too Many Requests",
                            "relay_telemetry": {"correlated": True, "last_error": {"http_status": 429, "error_reason": "RATE_LIMITED", "retry_after_s": 120}},
                        })
                    return {"final_response": "", "error": "429 Too Many Requests", "error_code": "rate_limited", "has_side_effects": False, "interrupted": False}
                return {"final_response": "recovered on peer", "stop_reason": "end_turn", "interrupted": False}

            def _assert_lease_released_on_peer_failover(*args, **kwargs):
                self.assertEqual(lease_depth[0], 0, "try_peer_failover MUST run outside _turn_lease_ctx!")
                return orig_try_peer(*args, **kwargs)

            orig_try_peer = self.failover.try_peer_failover
            agent = types.SimpleNamespace(session_id="hs-e2e", platform="cli", _interrupt_requested=False)
            req = types.SimpleNamespace(session_id="hs-e2e", model="gemini-4-neon", context=types.SimpleNamespace(profile_home=pdir))

            with mock.patch.object(adapter, "_turn_lease_ctx", _fake_lease), \
                 mock.patch.object(adapter, "_run_turn_inner", side_effect=_fake_inner), \
                 mock.patch.object(self.failover, "try_peer_failover", side_effect=_assert_lease_released_on_peer_failover):
                out = adapter.run_turn(agent, req)

            self.assertEqual(out["final_response"], "recovered on peer")
            self.assertEqual(len(calls), 2)
            self.assertIsNone(calls[0][0])
            self.assertEqual(calls[1][0][0], a2)
            self.assertFalse(store.is_account_available(a1, "gemini"))

            # Verify Layer 2 host_shim fallback accepts quota_exhausted / rate_limited
            self.assertIn("quota_exhausted", host_shim._FALLBACK_ERROR_CODES)
            self.assertIn("rate_limited", host_shim._FALLBACK_ERROR_CODES)
            self.assertIn("verification_required", host_shim._FALLBACK_ERROR_CODES)


class TestDashboardRecheck(unittest.TestCase):
    def setUp(self) -> None:
        self.plugin_api = _load_plugin_module("dashboard", "plugin_api")
        self.store_mod = _load_plugin_module("accounts", "account_store")
        self.runtime_mod = _load_plugin_module("accounts", "account_runtime")
        with self.plugin_api._state_lock:
            self.plugin_api._cache.clear()
            self.plugin_api._system_recent.clear()
            self.plugin_api._inflight.clear()
            self.plugin_api._generations.clear()

    def _make_client(self, pdir: Path):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        app = FastAPI()
        app.state.auth_required = False
        app.state.bound_port = 9119
        app.state.bound_host = "127.0.0.1"
        grant = {
            "profile_id": str(pdir),
            "purpose": "native-http",
            "capabilities": frozenset({"http:owner"}),
            "scope": "profile",
            "subject": f"uid:{os.getuid()}",
        }

        @app.middleware("http")
        async def _inject_state(request, call_next):
            request.state.native_http_principal = grant
            return await call_next(request)

        app.include_router(self.plugin_api.router)
        return TestClient(app)

    def test_recheck_timeout_does_not_mark_verification_and_clear_error_fails_honestly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "e" * 32
            store.new_home(acct)
            store.add_verified(acct, "Echo", "echo@example.com")
            client = self._make_client(pdir)

            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir):
                # 1. Timeout on managed account must NOT mark needs_verification
                with mock.patch.object(self.runtime_mod, "read_quota", side_effect=TimeoutError("quota command timed out")):
                    r_timeout = client.post("/accounts/recheck", json={"account_id": acct})
                self.assertEqual(r_timeout.status_code, 200)
                body_to = r_timeout.json()
                self.assertFalse(body_to["verified"])
                self.assertEqual(body_to["reason"], "PROBE_TIMEOUT")
                self.assertFalse(store.get_health(acct)["needs_verification"])

                # 2. Timeout on system account must NOT mark needs_verification
                with mock.patch.object(self.plugin_api, "_fetch", side_effect=TimeoutError("quota command timed out")):
                    r_sys_to = client.post("/accounts/recheck", json={"account_id": "system"})
                self.assertEqual(r_sys_to.status_code, 200)
                self.assertEqual(r_sys_to.json()["reason"], "PROBE_TIMEOUT")
                self.assertFalse(store.get_health("system")["needs_verification"])

                # 3. Explicit VALIDATION_REQUIRED DOES mark needs_verification
                with mock.patch.object(self.runtime_mod, "read_quota", side_effect=RuntimeError("VALIDATION_REQUIRED: verify your account")):
                    r_val = client.post("/accounts/recheck", json={"account_id": acct})
                self.assertEqual(r_val.status_code, 200)
                body_val = r_val.json()
                self.assertFalse(body_val["verified"])
                self.assertEqual(body_val["reason"], "VALIDATION_REQUIRED")
                self.assertTrue(store.get_health(acct)["needs_verification"])

                # 4. DB failure during clear_verification_required must NOT return verified=True
                with (
                    mock.patch.object(self.runtime_mod, "read_quota", return_value=[{"name": "Gemini", "windows": []}]),
                    mock.patch.object(store, "clear_verification_required", side_effect=sqlite3.OperationalError("database is locked")),
                ):
                    r_err = client.post("/accounts/recheck", json={"account_id": acct})
                self.assertEqual(r_err.status_code, 500)
                body_err = r_err.json()
                self.assertFalse(body_err["ok"])
                self.assertFalse(body_err["verified"])
                self.assertEqual(body_err["reason"], "health_clear_failed")

                # 5. Clean success clears verification & cooldown
                store.mark_cooldown(acct, "gemini", seconds=120, reason="429")
                with mock.patch.object(self.runtime_mod, "read_quota", return_value=[{"name": "Gemini", "windows": []}]):
                    r_ok = client.post("/accounts/recheck", json={"account_id": acct})
                self.assertEqual(r_ok.status_code, 200)
                body_ok = r_ok.json()
                self.assertTrue(body_ok["ok"])
                self.assertTrue(body_ok["verified"])
                self.assertFalse(body_ok["health"]["needs_verification"])
                self.assertTrue(body_ok["health"]["available"])

                # 6. Proxy prose ("HTTP 407 Proxy verification required") MUST NOT mark needs_verification
                with mock.patch.object(
                    self.runtime_mod,
                    "read_quota",
                    side_effect=RuntimeError("HTTP 407 Proxy verification required"),
                ):
                    r_proxy = client.post("/accounts/recheck", json={"account_id": acct})
                self.assertEqual(r_proxy.status_code, 200)
                body_proxy = r_proxy.json()
                self.assertFalse(body_proxy["verified"])
                self.assertNotEqual(body_proxy["reason"], "VALIDATION_REQUIRED")
                self.assertFalse(store.get_health(acct)["needs_verification"])

                # 7. Real subprocess-style non-zero exit with VALIDATION_REQUIRED in stderr propagates via QuotaProbeError without URL/token leak
                real_proc = types.SimpleNamespace(
                    returncode=1,
                    pid=34567,
                    communicate=lambda timeout=None: (
                        b"",
                        b"VALIDATION_REQUIRED https://accounts.google.com/signin?plt=secret_xyz",
                    ),
                )
                with (
                    mock.patch.object(self.runtime_mod, "command", return_value=(["echo", "fail"], {})),
                    mock.patch.object(self.runtime_mod.subprocess, "Popen", return_value=real_proc),
                ):
                    r_sub = client.post("/accounts/recheck", json={"account_id": acct})
                self.assertEqual(r_sub.status_code, 200)
                body_sub = r_sub.json()
                self.assertFalse(body_sub["verified"])
                self.assertEqual(body_sub["reason"], "VALIDATION_REQUIRED")
                self.assertTrue(store.get_health(acct)["needs_verification"])
                self.assertNotIn("secret_xyz", json.dumps(body_sub))
                self.assertNotIn("https://", json.dumps(body_sub))

    def test_system_fetch_subprocess_validation_required_vs_proxy_prose(self) -> None:
        import subprocess as real_subprocess

        def _spawn_with_script(script_code: str):
            orig_popen = real_subprocess.Popen

            def _fake_popen(_args, **kwargs):
                return orig_popen(
                    [sys.executable, "-I", "-c", script_code],
                    cwd=os.getcwd(),
                    stdin=kwargs.get("stdin"),
                    stdout=kwargs.get("stdout"),
                    stderr=kwargs.get("stderr"),
                    start_new_session=kwargs.get("start_new_session", True),
                    pass_fds=kwargs.get("pass_fds", ()),
                )

            return _fake_popen

        # 1. Real subprocess exiting 1 with VALIDATION_REQUIRED + secret URL in stderr
        script_val = (
            "import sys; "
            "sys.stderr.write('VALIDATION_REQUIRED https://accounts.google.com/?plt=sys_tok_123\\n' + 'x'*5000); "
            "sys.exit(1)"
        )
        with mock.patch.object(real_subprocess, "Popen", side_effect=_spawn_with_script(script_val)):
            with self.assertRaises(self.runtime_mod.QuotaProbeError) as ctx_sys_val:
                self.plugin_api._fetch()
        self.assertEqual(ctx_sys_val.exception.probe_reason, "VALIDATION_REQUIRED")
        self.assertNotIn("https://", str(ctx_sys_val.exception))
        self.assertNotIn("sys_tok_123", str(ctx_sys_val.exception))

        # 2. Real subprocess exiting 1 with loose proxy prose ("HTTP 407 Proxy verification required")
        script_proxy = "import sys; sys.stderr.write('HTTP 407 Proxy verification required\\n'); sys.exit(1)"
        with mock.patch.object(real_subprocess, "Popen", side_effect=_spawn_with_script(script_proxy)):
            with self.assertRaises(self.runtime_mod.QuotaProbeError) as ctx_sys_proxy:
                self.plugin_api._fetch()
        self.assertEqual(ctx_sys_proxy.exception.probe_reason, "PROBE_UNAVAILABLE")
        self.assertEqual(self.plugin_api._recheck_error_reason(ctx_sys_proxy.exception), "PROBE_UNAVAILABLE")


class TestHandoffAppliedErrorTruthfulness(unittest.TestCase):
    def setUp(self) -> None:
        self.store_mod = _load_plugin_module("accounts", "account_store")
        self.failover = _load_plugin_module("accounts", "failover")
        self.handoff_mod = _load_plugin_module("accounts", "session_handoff")

    def test_handoff_error_applied_true_returns_switched_true_and_applied_false_returns_false(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            a1 = "1" * 32
            a2 = "2" * 32
            store.new_home(a1)
            store.new_home(a2)
            store.add_verified(a1, "One", "one@example.com")
            store.add_verified(a2, "Two", "two@example.com")
            store.mark_managed_only()

            def _raise_applied(*_args, **_kwargs):
                raise self.handoff_mod.HandoffError(
                    "ledger failed",
                    status_code=503,
                    applied=True,
                    ledger_pending=True,
                )

            def _raise_unapplied(*_args, **_kwargs):
                raise self.handoff_mod.HandoffError(
                    "pre-commit failed",
                    status_code=409,
                    applied=False,
                    ledger_pending=False,
                )

            # 1. try_peer_failover with HandoffError(applied=True) -> switched=True with target_account_id & target_home
            f429 = self.failover.classify_failure(
                relay_telemetry={"correlated": True, "last_error": {"http_status": 429, "error_reason": "RATE_LIMITED"}},
            )
            res_applied = self.failover.try_peer_failover(
                store=store,
                hermes_session_id="hs-applied-1",
                agy_session_id="agy-1",
                failed_account_id=a1,
                model="gemini-4-carbon",
                failure_info=f429,
                handoff_fn=_raise_applied,
                now=1000.0,
            )
            self.assertTrue(res_applied["switched"])
            self.assertEqual(res_applied["mode"], "handoff")
            self.assertEqual(res_applied["from_account_id"], a1)
            self.assertEqual(res_applied["target_account_id"], a2)
            self.assertEqual(res_applied["target_home"], store.account_home(a2))
            self.assertEqual(res_applied["handoff_warning"], "post_commit_cleanup_failed")
            self.assertTrue(res_applied["ledger_pending"])

            # 2. maybe_predictive_pre_handoff with HandoffError(applied=True) -> switched=True
            store.clear_cooldown(a1, "gemini")
            res_pre_applied = self.failover.maybe_predictive_pre_handoff(
                store=store,
                hermes_session_id="hs-applied-2",
                agy_session_id="agy-2",
                current_account_id=a1,
                model="gemini-4-carbon",
                quota_by_account={a1: {"gemini": 2.0}, a2: {"gemini": 90.0}},
                handoff_fn=_raise_applied,
                now=1100.0,
            )
            self.assertTrue(res_pre_applied["switched"])
            self.assertEqual(res_pre_applied["mode"], "handoff")
            self.assertEqual(res_pre_applied["target_account_id"], a2)
            self.assertEqual(res_pre_applied["target_home"], store.account_home(a2))
            self.assertEqual(res_pre_applied["handoff_warning"], "post_commit_cleanup_failed")

            # 3. Bilateral: HandoffError(applied=False) -> switched=False
            res_unapplied = self.failover.try_peer_failover(
                store=store,
                hermes_session_id="hs-unapplied",
                agy_session_id="agy-3",
                failed_account_id=a1,
                model="gemini-4-carbon",
                failure_info=f429,
                handoff_fn=_raise_unapplied,
                now=1200.0,
            )
            self.assertFalse(res_unapplied["switched"])
            self.assertEqual(res_unapplied["reason"], "handoff_failed:HandoffError")


if __name__ == "__main__":
    unittest.main()
