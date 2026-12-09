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

    def test_current_reset_cycle_window_per_pool_and_legacy_fallback(self) -> None:
        from datetime import datetime, timezone

        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "d" * 32
            home = store.new_home(acct)
            store.add_verified(acct, "D", "d@example.com")

            # Freeze now at 2026-12-03T00:00:00Z
            now_ms = int(datetime(2026, 12, 3, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
            # Gemini weekly reset at 2026-12-08T13:09:47Z -> cycle start 2026-12-01T13:09:47Z
            # Claude weekly is full (remaining=1.0) checked at 2026-12-02T16:00:00Z
            quota_snap = {
                "checked_at": int(datetime(2026, 12, 2, 16, 0, 0, tzinfo=timezone.utc).timestamp()),
                "groups": [
                    {
                        "name": "Gemini Models",
                        "windows": [
                            {"window": "weekly", "remaining": 0.9, "reset_at": "2026-12-08T13:09:47Z"},
                            {"window": "5h", "remaining": 0.7, "reset_at": "2026-12-03T03:00:00Z"},
                        ],
                    },
                    {
                        "name": "Claude and GPT models",
                        "windows": [
                            {"window": "weekly", "remaining": 1.0, "reset_at": "2026-12-09T16:00:00Z"},
                        ],
                    },
                ],
            }

            sid = "66666666-6666-6666-6666-666666666666"
            _write_transcript(home, sid, [
                # 1) Gemini request BEFORE cycle start (still inside 7d) -> excluded from cycle
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-neon", "input_tokens": 1000, "output_tokens": 100, "created_at": "2026-12-01T10:00:00Z"},
                # 2) Gemini request AT exact cycle-start minute (2s before server recorded reset_at-7d) -> included
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-neon", "input_tokens": 2000, "output_tokens": 200, "created_at": "2026-12-01T13:09:45Z"},
                # 3) Gemini request well inside cycle -> included
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-hydrogen", "input_tokens": 3000, "output_tokens": 300, "created_at": "2026-12-02T12:00:00Z"},
                # 4) Claude request BEFORE checked_at while Claude pool is full -> excluded from cycle
                {"type": "PLANNER_RESPONSE", "model": "claude-opus-5-5", "input_tokens": 4000, "output_tokens": 400, "created_at": "2026-12-02T10:00:00Z"},
                # 5) Claude request AFTER checked_at -> included in cycle
                {"type": "PLANNER_RESPONSE", "model": "claude-opus-5-5", "input_tokens": 5000, "output_tokens": 500, "created_at": "2026-12-02T17:00:00Z"},
            ])
            _init_state_db(pdir, [{
                "id": "s_cycle",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": sid, "account_id": acct}}),
            }])

            res = self.usage.collect_accounts_usage(
                pdir,
                store=store,
                quota_snapshots={acct: quota_snap},
                now_ms=now_ms,
            )
            u = res["by_account"][acct]
            self.assertEqual(u["all"]["requests"], 5)
            self.assertEqual(u["week"]["requests"], 5)
            self.assertEqual(u["cycle"]["requests"], 3)
            self.assertEqual(u["cycle"]["total_tokens"], (2000 + 200) + (3000 + 300) + (5000 + 500))
            self.assertEqual(u["cycle"]["cycle_status"], "active")
            self.assertFalse(u["cycle"]["cycle_approximate"])
            self.assertEqual(
                u["cycle"]["cycle_reset_ms"],
                int(datetime(2026, 12, 8, 13, 9, 47, tzinfo=timezone.utc).timestamp() * 1000),
            )

            # Fallback when no quota snapshot is available -> 7d window, status == fallback
            res_fb = self.usage.collect_accounts_usage(pdir, store=store, quota_snapshots={}, now_ms=now_ms)
            self.assertEqual(res_fb["by_account"][acct]["cycle"]["cycle_status"], "fallback")
            self.assertEqual(res_fb["by_account"][acct]["cycle"]["requests"], 5)

            # Expired snapshot (reset_at <= now within 7d) -> cycle starts at reset_at
            expired_snap = {
                "checked_at": int(datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp()),
                "groups": [
                    {
                        "name": "Gemini Models",
                        "windows": [{"window": "weekly", "remaining": 0.4, "reset_at": "2026-12-02T00:00:00Z"}],
                    },
                ],
            }
            res_exp = self.usage.collect_accounts_usage(
                pdir,
                store=store,
                quota_snapshots={acct: expired_snap},
                now_ms=now_ms,
            )
            self.assertEqual(res_exp["by_account"][acct]["cycle"]["cycle_status"], "expired")
            # Events on 2026-12-02 (12:00, 10:00, 17:00) >= 2026-12-02T00:00:00Z
            self.assertEqual(res_exp["by_account"][acct]["cycle"]["requests"], 3)

            # Legacy deleted ledger entry (no slices) on boundary day uses updated_at heuristic
            with self.usage._locked_ledger(pdir, create=True):
                ledger = self.usage._read_ledger(pdir)
                cycle_start_s = int(datetime(2026, 12, 1, 13, 9, 47, tzinfo=timezone.utc).timestamp())
                local_bday = datetime.fromtimestamp(cycle_start_s).astimezone().strftime("%Y-%m-%d")
                ledger["sessions"][f"{acct}:legacy-before"] = {
                    "account_id": acct,
                    "agy_sid": "77777777-7777-7777-7777-777777777777",
                    "hermes_sid": "old-before",
                    "deleted": True,
                    "updated_at": cycle_start_s - 3600,
                    "days": {local_bday: {"gemini-4-neon": [2, 100, 0, 0, 10]}},
                    "buckets": {local_bday: {f"2026-12-01|gemini-4-neon|0": [2, 100, 0, 0, 10]}},
                }
                ledger["sessions"][f"{acct}:legacy-after"] = {
                    "account_id": acct,
                    "agy_sid": "88888888-8888-8888-8888-888888888888",
                    "hermes_sid": "old-after",
                    "deleted": True,
                    "updated_at": cycle_start_s + 3600,
                    "days": {local_bday: {"gemini-4-neon": [4, 200, 0, 0, 20]}},
                    "buckets": {local_bday: {f"2026-12-01|gemini-4-neon|0": [4, 200, 0, 0, 20]}},
                }
                self.usage._write_ledger(pdir, ledger)

            res_leg = self.usage.collect_accounts_usage(
                pdir,
                store=store,
                quota_snapshots={acct: quota_snap},
                now_ms=now_ms,
            )
            self.assertEqual(res_leg["by_account"][acct]["cycle"]["requests"], 3 + 4)
            self.assertTrue(res_leg["by_account"][acct]["cycle"]["cycle_approximate"])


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

    def test_identity_only_mode_allows_home_and_pty_while_blocking_credentials(self) -> None:
        if sys.platform != "darwin" or not self.runtime.supported():
            self.skipTest("macOS sandbox-exec + agy required")
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td).resolve()
            accounts_root = td_p / "agy-accounts"
            home = accounts_root / "homes" / ("a" * 32)
            other = accounts_root / "homes" / ("b" * 32)
            home.mkdir(parents=True, mode=0o700)
            other.mkdir(parents=True, mode=0o700)
            other_secret = other / "token.json"
            other_secret.write_text("secret", encoding="utf-8")
            outside_file = td_p / "capture.json"
            outside_file.write_text('{"ok": true}', encoding="utf-8")

            # Identity-only mode allows Home (~) as cwd, while still rejecting agy-accounts & ~/.gemini
            cmd, env = self.runtime.command(
                home,
                ["acp", "--disable-telemetry"],
                workspace=Path.home(),
                restrict_workspace=False,
                path_env="/opt/homebrew/bin:/usr/bin:/bin",
            )
            self.assertIn("/opt/homebrew/bin", env["PATH"])
            with self.assertRaises(ValueError):
                self.runtime.command(home, ["models"], workspace=accounts_root, restrict_workspace=False)
            with self.assertRaises(ValueError):
                self.runtime.command(home, ["models"], workspace=Path.home() / ".gemini", restrict_workspace=False)

            p_idx = cmd.index("-p")
            sb_prefix = cmd[: p_idx + 2]
            py_exe = sys.executable
            outside = subprocess.Popen([py_exe, "-I", "-c", "import time; time.sleep(15)"])
            try:
                script = (
                    "import errno, os, pty, signal\n"
                    "m, s = pty.openpty(); os.close(m); os.close(s)\n"
                    f"data = open({str(outside_file)!r}).read()\n"
                    "blocked = []\n"
                    f"for p in ({str(other_secret)!r}, {str(Path.home() / '.gemini' / 'GEMINI.md')!r}):\n"
                    "    try:\n"
                    "        open(p, 'rb').read(1)\n"
                    "        blocked.append('EXPOSED')\n"
                    "    except PermissionError:\n"
                    "        blocked.append('EPERM')\n"
                    "    except FileNotFoundError:\n"
                    "        blocked.append('ENOENT')\n"
                    "sig_err = None\n"
                    "try:\n"
                    f"    os.kill({outside.pid}, signal.SIGTERM)\n"
                    "except OSError as e:\n"
                    "    sig_err = e.errno\n"
                    "print(data.strip(), '|', ','.join(blocked), '|', sig_err)\n"
                )
                res = subprocess.run(
                    [*sb_prefix, py_exe, "-I", "-c", script],
                    env=env,
                    cwd=str(Path.home()),
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(res.returncode, 0, msg=res.stderr)
                parts = [x.strip() for x in res.stdout.strip().split("|")]
                self.assertEqual(parts[0], '{"ok": true}')
                self.assertNotIn("EXPOSED", parts[1])
                self.assertTrue(parts[1].startswith("EPERM"))
                self.assertEqual(parts[2], str(errno.EPERM))
            finally:
                outside.terminate()
                outside.wait(timeout=5)

    def test_identity_only_mode_blocks_keychain_write_without_prompt(self) -> None:
        if sys.platform != "darwin" or not self.runtime.supported() or not os.access("/usr/bin/security", os.X_OK):
            self.skipTest("macOS sandbox-exec, agy, and /usr/bin/security required")
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td).resolve()
            home = td_p / "agy-accounts" / "homes" / ("c" * 32)
            home.mkdir(parents=True, mode=0o700)

            cmd, env = self.runtime.command(
                home,
                ["acp", "--disable-telemetry"],
                workspace=Path.home(),
                restrict_workspace=False,
            )
            p_idx = cmd.index("-p")
            profile = cmd[p_idx + 1]
            self.assertIn('(global-name "com.apple.authd")', profile)
            self.assertIn('(global-name-prefix "com.apple.CoreAuthentication.")', profile)
            self.assertIn('(global-name-prefix "com.apple.LocalAuthentication.")', profile)

            sb_prefix = cmd[: p_idx + 2]
            t0 = time.monotonic()
            res = subprocess.run(
                [*sb_prefix, "/usr/bin/security", "-i"],
                input="add-generic-password -U -s antigravity-sandbox-regression -a probe -w dummy\n",
                env=env,
                cwd=str(Path.home()),
                capture_output=True,
                text=True,
                timeout=3,
            )
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 2.0, msg=f"security write stalled ({elapsed:.2f}s): {res.stderr}")
            self.assertEqual(res.returncode, 152, msg=f"unexpected rc={res.returncode}: {res.stderr}")

    def test_sandbox_mode_parser_and_fail_closed_resolution(self) -> None:
        from _hermes_agy_acp_spike_runtime.accounts import session_handoff

        norm = self.runtime.normalize_sandbox_mode
        res = self.runtime.resolve_sandbox_mode
        self.assertEqual(norm(None), "strict")
        self.assertEqual(norm(True), "strict")
        self.assertEqual(norm(1), "strict")
        self.assertEqual(norm("strict"), "strict")
        self.assertEqual(norm("TRUE"), "strict")
        self.assertEqual(norm("identity"), "identity")
        self.assertEqual(norm("identity-only"), "identity")
        self.assertEqual(norm("identity_only"), "identity")
        self.assertEqual(norm(False), "off")
        self.assertEqual(norm(0), "off")
        self.assertEqual(norm("off"), "off")
        self.assertEqual(norm("false"), "off")
        self.assertEqual(norm("disabled"), "off")
        # Unknown/typo/YAML-1.1 shorthand values must fail closed to strict
        self.assertEqual(norm("n"), "strict")
        self.assertEqual(norm("y"), "strict")
        self.assertEqual(norm("stict"), "strict")
        self.assertEqual(norm(123), "strict")
        # Env typo must NOT fall through to config sandbox: false
        self.assertEqual(res("stict", False), "strict")
        self.assertEqual(res("  ", "identity"), "identity")
        self.assertEqual(res(None, "identiy"), "strict")
        self.assertEqual(res("off", True), "off")
        self.assertEqual(res(None, False), "off")

        # Raw YAML scalar parsing: startup and handoff must agree on every case including YAML 1.1 `n`,
        # unquoted `0`/`1`, and malformed YAML.
        with tempfile.TemporaryDirectory() as td:
            prof = Path(td)
            cases = (
                ("sandbox: n", "strict", True),
                ("sandbox: y", "strict", True),
                ("sandbox: 0", "off", False),
                ("sandbox: 1", "strict", True),
                ("sandbox: false", "off", False),
                ("sandbox: off", "off", False),
                ("sandbox: identity", "identity", False),
                ("sandbox: strict", "strict", True),
                ("sandbox: [not, scalar]", "strict", True),
                ("sandbox: !custom off", "strict", True),
                ("sandbox: {{{broken", "strict", True),
            )
            for snippet, expected_mode, expected_strict in cases:
                if "broken" in snippet:
                    (prof / "config.yaml").write_text("plugins:\n  entries: {{{broken\n", encoding="utf-8")
                else:
                    (prof / "config.yaml").write_text(
                        f"plugins:\n  entries:\n    agy-acp-spike:\n      {snippet}\n",
                        encoding="utf-8",
                    )
                with mock.patch.dict(os.environ, {}, clear=False):
                    os.environ.pop("HERMES_AGY_SANDBOX", None)
                    got_mode = self.runtime.resolve_profile_sandbox_mode(profile_path=prof)
                    self.assertEqual(got_mode, expected_mode, msg=f"snippet={snippet!r}")
                    self.assertIs(session_handoff._profile_sandbox_enabled(prof), expected_strict, msg=f"snippet={snippet!r}")
            # Invalid UTF-8 bytes must fail closed cleanly (never raise UnicodeDecodeError)
            (prof / "config.yaml").write_bytes(b"\xff\xfe\x00invalid-utf8")
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("HERMES_AGY_SANDBOX", None)
                self.assertEqual(self.runtime.resolve_profile_sandbox_mode(profile_path=prof), "strict")
                self.assertIs(session_handoff._profile_sandbox_enabled(prof), True)

            # YAML `<<` merge key inheriting `sandbox: n` must fail closed to strict (NOT slip past raw scan)
            (prof / "config.yaml").write_text(
                "_base: &base\n  sandbox: n\nplugins:\n  entries:\n    agy-acp-spike:\n      <<: *base\n",
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("HERMES_AGY_SANDBOX", None)
                self.assertEqual(self.runtime.resolve_profile_sandbox_mode(profile_path=prof), "strict")
                self.assertIs(session_handoff._profile_sandbox_enabled(prof), True)

    def test_identity_mode_blocks_all_host_homes_and_has_no_unsandboxed_exec(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td).resolve()
            home = td_p / "agy-accounts" / "homes" / ("d" * 32)
            home.mkdir(parents=True, mode=0o700)
            os.chmod(home, 0o700)
            alt_home = td_p / "alt-home"
            alt_gemini = alt_home / ".gemini"
            alt_bin = alt_gemini / "bin"
            alt_bin.mkdir(parents=True)
            alt_agy = alt_bin / "agy"
            alt_agy.write_bytes(b"#!/bin/sh\nexit 0\n")
            os.chmod(alt_agy, 0o755)
            alt_secret = alt_gemini / "secret.txt"
            alt_secret.write_text("host-gemini-secret", encoding="utf-8")
            work = td_p / "work"
            work.mkdir()

            with mock.patch.dict(os.environ, {"HOME": str(alt_home), "PATH": "/usr/bin:/bin"}, clear=True), \
                 mock.patch.object(self.runtime, "supported", return_value=True):
                cmd, env = self.runtime.command(
                    home,
                    ["acp", "--disable-telemetry"],
                    workspace=work,
                    sandbox_mode="identity",
                )
            self.assertEqual(cmd[0], "/usr/bin/sandbox-exec")
            self.assertNotIn("AGY_CLI_FORCE_FILE_TOKEN_STORAGE", env)
            p_idx = cmd.index("-p")
            profile = cmd[p_idx + 1]
            # Zero `(with no-sandbox)` escapes and NO EXE_DIR widening in identity Seatbelt
            self.assertNotIn("no-sandbox", profile)
            self.assertNotIn("EXE_DIR", profile)
            self.assertNotIn('"/usr/bin/top"', profile)
            self.assertNotIn('"/bin/ps"', profile)
            # Cross-profile agy-accounts regex deny must be present
            self.assertIn('[Aa][Gg][Yy]-[Aa][Cc][Cc][Oo][Uu][Nn][Tt][Ss]', profile)
            # Both inherited HOME and pwd home .gemini + Keychains must be parameterized and denied
            d_params = {cmd[i + 1].split("=", 1)[0]: cmd[i + 1].split("=", 1)[1] for i in range(len(cmd) - 1) if cmd[i] == "-D"}
            denied_paths = [v for k, v in d_params.items() if k.startswith("DENY_PATH_")]
            self.assertIn(str(alt_gemini.resolve()), denied_paths)
            self.assertIn(str(alt_home / "Library" / "Keychains"), denied_paths)
            import pwd
            real_pw_home = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
            self.assertIn(str(real_pw_home / ".gemini"), denied_paths)

            # Live macOS Seatbelt enforcement check: blocks inherited HOME/.gemini AND other-profile agy-accounts
            other_prof_acc = td_p / "other-profile" / "agy-accounts" / "homes" / ("c" * 32)
            other_prof_acc.mkdir(parents=True, mode=0o700)
            other_prof_tok = other_prof_acc / "token.json"
            other_prof_tok.write_text("other-profile-secret", encoding="utf-8")
            if sys.platform == "darwin" and self.runtime.supported():
                sb_prefix = cmd[: p_idx + 2]
                for target_secret in (alt_secret, other_prof_tok):
                    res = subprocess.run(
                        [*sb_prefix, sys.executable, "-I", "-c", f"open({str(target_secret)!r}, 'rb').read(1)"],
                        env=env,
                        cwd=str(work),
                        capture_output=True,
                        text=True,
                        timeout=5,
                    )
                    self.assertNotEqual(res.returncode, 0)
                    self.assertIn("PermissionError", res.stderr)

    def test_off_mode_pins_0500_binary_guards_symlinks_and_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td).resolve()
            accounts_root = td_p / "agy-accounts"
            home = accounts_root / "homes" / ("e" * 32)
            sibling = accounts_root / "homes" / ("f" * 32)
            home.mkdir(parents=True, mode=0o700)
            sibling.mkdir(parents=True, mode=0o700)
            os.chmod(home, 0o700)
            os.chmod(sibling, 0o700)
            work = td_p / "work"
            work.mkdir()
            fake_userhome = td_p / "userhome"
            fake_agy = fake_userhome / ".gemini" / "bin" / "agy"
            fake_agy.parent.mkdir(parents=True)
            marked_payload = b"#!/bin/sh\n# AGY_CLI_FORCE_FILE_TOKEN_STORAGE\nexit 0\n"
            fake_agy.write_bytes(marked_payload)
            os.chmod(fake_agy, 0o755)
            orig_st = fake_agy.stat()
            fake_env = {
                "HOME": str(fake_userhome),
                "PATH": "/opt/homebrew/bin:/usr/bin:/bin",
                "AGY_CLI_FORCE_FILE_TOKEN_STORAGE": "false",
            }
            with mock.patch.dict(os.environ, fake_env, clear=True), \
                 mock.patch.object(self.runtime, "supported", return_value=True):
                # 0. Unsigned script with marker comment MUST be rejected when signature check is active
                unsigned_cmd, unsigned_env = self.runtime.command(
                    home,
                    ["acp", "--disable-telemetry"],
                    workspace=work,
                    sandbox_mode="off",
                )
                self.assertEqual(unsigned_cmd[0], "/usr/bin/sandbox-exec")
                self.assertNotIn("AGY_CLI_FORCE_FILE_TOKEN_STORAGE", unsigned_env)

            with mock.patch.dict(os.environ, fake_env, clear=True), \
                 mock.patch.object(self.runtime, "supported", return_value=True), \
                 mock.patch.object(self.runtime, "_verify_official_binary_signature", return_value=True):
                # 1. Verified official binary -> executes immutable 0500 pinned clone in launcher-only
                #    `accounts_root/.verified-bins` (OUTSIDE worker ROOT0!), env forced to 'true'
                cmd, env, actual_mode, actual_fp = self.runtime.resolve_command(
                    home,
                    ["acp", "--disable-telemetry"],
                    workspace=work,
                    sandbox_mode="off",
                    path_env="/opt/homebrew/bin:/usr/bin:/bin",
                )
                self.assertEqual(actual_mode, "off")
                self.assertTrue(bool(actual_fp))
                self.assertNotEqual(cmd[0], "/usr/bin/sandbox-exec")
                self.assertNotEqual(cmd[0], str(fake_agy.resolve()))
                pinned_path = Path(cmd[0])
                self.assertEqual(pinned_path.parent, (accounts_root / ".verified-bins").resolve())
                self.assertNotIn(home.resolve(), pinned_path.parents)
                self.assertEqual(pinned_path.stat().st_mode & 0o777, 0o500)
                self.assertEqual(cmd[1:], ["acp", "--disable-telemetry"])
                self.assertEqual(env["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"], "true")
                self.assertEqual(env["HOME"], str(home))
                self.assertEqual(env["CFFIXED_USER_HOME"], str(home))
                self.assertIn("/opt/homebrew/bin", env["PATH"])

                # 2. Replacing source in-place with SAME SIZE & RESTORED MTIME cannot alter pinned binary
                #    and invalidates cache via st_ctime_ns -> next call fails closed to identity Seatbelt!
                unmarked_same_len = b"#!/bin/sh\n# XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX\nexit 0\n"
                self.assertEqual(len(unmarked_same_len), len(marked_payload))
                with open(fake_agy, "r+b") as fh:
                    fh.seek(0)
                    fh.write(unmarked_same_len)
                os.utime(fake_agy, ns=(orig_st.st_atime_ns, orig_st.st_mtime_ns))
                self.assertEqual(pinned_path.read_bytes(), marked_payload)
                self.assertFalse(self.runtime.supports_force_file_token_storage(fake_agy))

                fb_cmd, fb_env, fb_mode, _ = self.runtime.resolve_command(
                    home,
                    ["acp", "--disable-telemetry"],
                    workspace=work,
                    sandbox_mode="off",
                )
                self.assertEqual(fb_mode, "identity")
                self.assertEqual(fb_cmd[0], "/usr/bin/sandbox-exec")
                self.assertIn("(allow default)", fb_cmd[fb_cmd.index("-p") + 1])
                self.assertNotIn("no-sandbox", fb_cmd[fb_cmd.index("-p") + 1])
                self.assertNotIn("AGY_CLI_FORCE_FILE_TOKEN_STORAGE", fb_env)

                # 3. Restore valid marker -> off works again
                fake_agy.write_bytes(marked_payload)
                os.chmod(fake_agy, 0o755)
                self.assertTrue(self.runtime.supports_force_file_token_storage(fake_agy))

                # 4. Credential directories (including uppercase APFS spelling on macOS) rejected in off mode
                with self.assertRaises(ValueError):
                    self.runtime.command(home, ["acp"], workspace=accounts_root, sandbox_mode="off")
                with self.assertRaises(ValueError):
                    self.runtime.command(home, ["acp"], workspace=fake_userhome / ".gemini", sandbox_mode="off")
                if sys.platform == "darwin":
                    with self.assertRaises(ValueError):
                        self.runtime.command(home, ["acp"], workspace=fake_userhome / ".GEMINI", sandbox_mode="off")

                # 5. Probes without workspace MUST remain strict Seatbelt even if sandbox_mode='off',
                #    and strict Seatbelt denies cross-profile agy-accounts inside workspaces
                probe_cmd, probe_env = self.runtime.command(home, ["models"], workspace=None, sandbox_mode="off")
                self.assertEqual(probe_cmd[0], "/usr/bin/sandbox-exec")
                strict_prof = probe_cmd[probe_cmd.index("-p") + 1]
                self.assertIn("(deny default)", strict_prof)
                self.assertIn('[Aa][Gg][Yy]-[Aa][Cc][Cc][Oo][Uu][Nn][Tt][Ss]', strict_prof)
                self.assertNotIn("AGY_CLI_FORCE_FILE_TOKEN_STORAGE", probe_env)

                # 6. Symlink OR hardlink inside managed credential path -> MUST refuse launch with ValueError
                #    (even identity/strict ROOT0 must never read a hardlinked sibling token!)
                sib_token = sibling / "stolen-token"
                sib_token.write_text('{"access_token":"secret"}', encoding="utf-8")
                os.chmod(sib_token, 0o600)
                cli_dir = home / ".gemini" / "antigravity-cli"
                cli_dir.mkdir(parents=True, mode=0o700)
                tok_target = cli_dir / "antigravity-oauth-token"
                tok_target.symlink_to(sib_token)
                with self.assertRaises(ValueError):
                    self.runtime.command(home, ["acp"], workspace=work, sandbox_mode="off")
                with self.assertRaises(ValueError):
                    self.runtime.command(home, ["acp"], workspace=work, sandbox_mode="identity")
                tok_target.unlink()

                # Hardlink (st_nlink == 2) MUST also refuse launch!
                os.link(sib_token, tok_target)
                with self.assertRaises(ValueError):
                    self.runtime.command(home, ["acp"], workspace=work, sandbox_mode="off")
                with self.assertRaises(ValueError):
                    self.runtime.command(home, ["acp"], workspace=work, sandbox_mode="identity")
                # effective_sandbox_state MUST also raise ValueError across ALL managed modes
                # rather than downgrading off -> identity on credential compromise
                for compromised_mode in ("off", "identity", "strict"):
                    with self.assertRaises(ValueError):
                        self.runtime.effective_sandbox_state(
                            compromised_mode, managed_home=home, workspace=work, exe=fake_agy
                        )
                tok_target.unlink()

                # 7. Loose (0755) OR inaccessible (0000) .verified-bins MUST fail closed to identity AND
                #    match effective_sandbox_state prediction cleanly (not raise)
                pin_dir = accounts_root / ".verified-bins"
                for bad_mode in (0o755, 0o000):
                    os.chmod(pin_dir, bad_mode)
                    try:
                        pred_mode, _ = self.runtime.effective_sandbox_state("off", managed_home=home, workspace=work, exe=fake_agy)
                        self.assertEqual(pred_mode, "identity")
                        bad_perm_cmd, bad_perm_env, bad_perm_mode, _ = self.runtime.resolve_command(
                            home, ["acp"], workspace=work, sandbox_mode="off"
                        )
                        self.assertEqual(bad_perm_mode, "identity")
                        self.assertEqual(bad_perm_cmd[0], "/usr/bin/sandbox-exec")
                        self.assertNotIn("AGY_CLI_FORCE_FILE_TOKEN_STORAGE", bad_perm_env)
                    finally:
                        os.chmod(pin_dir, 0o700)

                # Restoring valid perms re-enables off mode + hold_pin_lease returns open LOCK_SH fd
                ok_cmd, ok_env, ok_mode, _fp, lease_fd = self.runtime.resolve_command(
                    home, ["acp"], workspace=work, sandbox_mode="off", hold_pin_lease=True
                )
                try:
                    self.assertEqual(ok_mode, "off")
                    self.assertNotEqual(ok_cmd[0], "/usr/bin/sandbox-exec")
                    self.assertEqual(ok_env["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"], "true")
                    self.assertIsNotNone(lease_fd)
                finally:
                    if lease_fd is not None:
                        os.close(lease_fd)

                # 8. If credential tree is compromised DURING failed binary pinning, resolve_command
                #    MUST raise ValueError instead of downgrading to identity Seatbelt
                def _pin_fail_while_tampering(_aroot, _exe, *, hold_lease=False):
                    os.link(sib_token, tok_target)
                    return None

                try:
                    with mock.patch.object(self.runtime, "_pin_verified_off_binary", side_effect=_pin_fail_while_tampering):
                        with self.assertRaises(ValueError):
                            self.runtime.resolve_command(home, ["acp"], workspace=work, sandbox_mode="off")
                finally:
                    if tok_target.exists():
                        tok_target.unlink()

                # 9. If validation raises AFTER _pin_verified_off_binary acquired a lease_fd
                #    (e.g. bad proxy_url), resolve_command MUST close lease_fd (zero FD leak)
                import errno as _errno
                captured_lease_fds = []
                real_pin = self.runtime._pin_verified_off_binary

                def _capture_pin(*a, **kw):
                    res = real_pin(*a, **kw)
                    if res is not None and res[2] is not None:
                        captured_lease_fds.append(res[2])
                    return res

                with mock.patch.object(self.runtime, "_pin_verified_off_binary", side_effect=_capture_pin):
                    with self.assertRaises(ValueError):
                        self.runtime.resolve_command(
                            home, ["acp"], workspace=work, sandbox_mode="off",
                            proxy_url="http://127.0.0.1:999999", hold_pin_lease=True,
                        )
                self.assertEqual(len(captured_lease_fds), 1)
                with self.assertRaises(OSError) as fd_exc:
                    os.fstat(captured_lease_fds[0])
                self.assertEqual(fd_exc.exception.errno, _errno.EBADF)

                # 10. BaseException (KeyboardInterrupt) during old-clone retention pruning MUST
                #     close lease_fd inside _pin_verified_off_binary's finally (zero FD leak)
                fresh_aroot = Path(td) / "fresh-accounts-ki"
                fresh_aroot.mkdir(mode=0o700)
                ki_fds = []
                real_os_open = os.open

                def _track_pin_open(path, *a, **kw):
                    fd = real_os_open(path, *a, **kw)
                    if str(path).startswith(".agy-pin-"):
                        ki_fds.append(fd)
                    return fd

                with mock.patch.object(self.runtime.os, "open", side_effect=_track_pin_open), \
                     mock.patch.object(self.runtime.os, "scandir", side_effect=KeyboardInterrupt("prune interrupted")):
                    with self.assertRaises(KeyboardInterrupt):
                        self.runtime._pin_verified_off_binary(fresh_aroot, fake_agy, hold_lease=True)
                self.assertGreaterEqual(len(ki_fds), 1)
                for leaked_fd in ki_fds:
                    with self.assertRaises(OSError) as ki_fd_exc:
                        os.fstat(leaked_fd)
                    self.assertEqual(ki_fd_exc.exception.errno, _errno.EBADF)


class TestAuditRegressionFixes(unittest.TestCase):
    def setUp(self) -> None:
        self.store_mod = _load_plugin_module("accounts", "account_store")
        self.login_mod = _load_plugin_module("accounts", "login")
        self.handoff_mod = _load_plugin_module("accounts", "session_handoff")
        self.usage_mod = _load_plugin_module("accounts", "account_usage")
        self.quota_usage = _load_plugin_module("accounts", "quota_usage")
        self.catalog = _load_plugin_module("accounts", "catalog")
        self.plugin_api = _load_plugin_module("dashboard", "plugin_api")
        with self.usage_mod._lock:
            self.usage_mod._usage_cache.clear()
            self.usage_mod._transcript_cache.clear()
            self.usage_mod._pricing_mem.clear()
            self.usage_mod._fx_mem.clear()
            self.usage_mod._refresh_attempt.clear()
        self.quota_usage.invalidate()
        self.catalog.invalidate()
        with self.plugin_api._state_lock:
            self.plugin_api._cache.clear()
            self.plugin_api._system_recent.clear()
            self.plugin_api._inflight.clear()
            self.plugin_api._generations.clear()

    def _make_authed_client(self, pdir: Path) -> TestClient:
        app = FastAPI()
        app.state.auth_required = True
        app.state.bound_port = 9119
        app.state.bound_host = "127.0.0.1"

        @app.middleware("http")
        async def _inject_state(request, call_next):
            request.state.session = types.SimpleNamespace(user="xuejian")
            return await call_next(request)

        app.include_router(self.plugin_api.router)
        return TestClient(app)

    def test_a01_interrupted_db_init_self_heals(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            store.root.mkdir(parents=True, exist_ok=True)
            # Simulate interrupted init: 0-byte state.db file without tables
            store.db_path.write_bytes(b"")
            self.assertEqual(store.active(), (None, 0))
            self.assertEqual(store.accounts(), [])

            acct = "1" * 32
            self.assertEqual(store.add_verified(acct, "First", "first@example.com"), acct)
            self.assertEqual([a["id"] for a in store.accounts()], [acct])
            rev = store.select(acct, 0)
            self.assertEqual(rev, 1)
            self.assertEqual(store.active(), (acct, 1))

    def test_a02_duplicate_identity_adopts_new_home_preserving_id_and_sessions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_old = "a" * 32
            acct_new = "b" * 32
            home_old = store.new_home(acct_old)
            (home_old / ".gemini").mkdir(parents=True, exist_ok=True)
            (home_old / ".gemini" / "oauth_creds.json").write_text('{"token":"expired"}', encoding="utf-8")
            old_sid = "11111111-1111-1111-1111-111111111111"
            _write_conv_db(home_old, old_sid, "keep_me")
            _write_transcript(home_old, old_sid, [{"type": "PLANNER_RESPONSE", "input_tokens": 10, "output_tokens": 5}])
            self.assertEqual(store.add_verified(acct_old, "OldLabel", "same@example.com"), acct_old)

            home_new = store.new_home(acct_new)
            (home_new / ".gemini").mkdir(parents=True, exist_ok=True)
            (home_new / ".gemini" / "oauth_creds.json").write_text('{"token":"fresh"}', encoding="utf-8")
            adopted = store.add_verified(acct_new, "NewLabel", "SAME@example.com")

            self.assertEqual(adopted, acct_old)
            self.assertFalse(home_new.exists())
            self.assertEqual(
                json.loads((home_old / ".gemini" / "oauth_creds.json").read_text(encoding="utf-8"))["token"],
                "fresh",
            )
            self.assertTrue((home_old / ".gemini" / "antigravity-cli" / "conversations" / f"{old_sid}.db").is_file())
            self.assertEqual(store.label(acct_old), "NewLabel")
            conn = store._connect(create=False)
            assert conn is not None
            try:
                row = conn.execute("SELECT updated_at FROM accounts WHERE id = ?", (acct_old,)).fetchone()
                self.assertIsNotNone(row["updated_at"])
            finally:
                conn.close()

    def test_a03_verifying_recovery_after_meta_write_failure_and_cancel(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            aid = "c" * 32
            home = store.new_home(aid)
            (home / ".gemini").mkdir(parents=True, exist_ok=True)
            (home / ".gemini" / "google_accounts.json").write_text(
                json.dumps({"active": "u@example.com"}), encoding="utf-8",
            )
            attempt_dir = store.root / "login" / aid
            attempt_dir.mkdir(parents=True, exist_ok=True)
            nonce = "n1234567"
            now = int(time.time())
            (attempt_dir / "meta.json").write_text(json.dumps({
                "id": aid, "status": "running", "nonce": nonce,
                "home": str(home), "label": "U", "created_at": now, "expires_at": now + 600,
            }), encoding="utf-8")
            (attempt_dir / "result.json").write_text(json.dumps({
                "state": "exited", "exit": 0, "at": now, "nonce": nonce,
            }), encoding="utf-8")

            orig_set_status = self.login_mod._set_status
            quota_calls = 0

            def _fake_quota(h):
                nonlocal quota_calls
                quota_calls += 1
                return {"status": "SUCCESS", "num_turns": 0, "command": {"name": "usage"}}

            def _fail_verified(at, meta, status_val, **kw):
                if status_val == "verified":
                    raise OSError(errno.ENOSPC, "disk full")
                return orig_set_status(at, meta, status_val, **kw)

            fake_rt = types.SimpleNamespace(quota_payload=_fake_quota)
            with mock.patch.object(self.login_mod, "_runtime", return_value=fake_rt), \
                 mock.patch.object(self.login_mod, "_set_status", side_effect=_fail_verified):
                with self.assertRaises(OSError):
                    self.login_mod.status(store, aid)
            self.assertEqual(quota_calls, 1)
            self.assertEqual([a["id"] for a in store.accounts()], [aid])

            # After disk recovers: settle_completed & status converge to verified with 0 extra quota calls
            with mock.patch.object(self.login_mod, "_runtime", return_value=fake_rt):
                settled = self.login_mod.settle_completed(store)
            self.assertEqual(len(settled), 1)
            self.assertEqual(settled[0]["status"], "verified")
            self.assertEqual(quota_calls, 1)

            # Unregistered stuck verifying attempt -> cancel() converges straight to cancelled
            aid2 = "d" * 32
            d2 = store.root / "login" / aid2
            d2.mkdir(parents=True, exist_ok=True)
            (d2 / "meta.json").write_text(json.dumps({
                "id": aid2, "status": "verifying", "nonce": "n9",
                "home": str(store.new_home(aid2)), "label": "U2", "created_at": now, "expires_at": now + 600,
            }), encoding="utf-8")
            c_view = self.login_mod.cancel(store, aid2)
            self.assertEqual(c_view["status"], "cancelled")

    def test_a04_a05_a06_a08_a09_handoff_safety_and_atomicity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "1" * 32
            acct_b = "2" * 32
            acct_c = "3" * 32
            home_a = store.new_home(acct_a)
            home_b = store.new_home(acct_b)
            store.new_home(acct_c)
            store.add_verified(acct_a, "A", "a@example.com")
            store.add_verified(acct_b, "B", "b@example.com")
            store.add_verified(acct_c, "C", "c@example.com")
            store.select(acct_a, 0)

            work_dir = pdir / "project_ok"
            work_dir.mkdir()
            agy_sid = "12345678-1234-1234-1234-1234567890ab"
            _write_conv_db(home_a, agy_sid, "turn1")
            _write_transcript(home_a, agy_sid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 200, "output_tokens": 50, "created_at": "2026-11-30T10:00:00Z"},
            ])
            _init_state_db(pdir, [{
                "id": "s_main",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": agy_sid, "account_id": acct_a, "cwd": str(work_dir)}}),
            }])

            # A04: brain stage failure leaves zero target DB in dst_base
            with mock.patch.object(self.handoff_mod, "_copy_fd_tree", side_effect=OSError(errno.EIO, "brain EIO")):
                with self.assertRaises(OSError):
                    self.handoff_mod.handoff_session(pdir, "s_main", acct_b, store=store)
            self.assertFalse((home_b / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").exists())
            self.assertTrue((home_a / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").is_file())

            # A06: concurrent window bumps active revision before store.select -> 409, NO state.db move, NO source delete
            client = self._make_authed_client(pdir)
            _, rev1 = store.active()
            orig_select = store.select
            raced = False

            def _raced_select(account_id, expected_rev):
                nonlocal raced
                if not raced and account_id == acct_b:
                    raced = True
                    orig_select(acct_c, expected_rev)
                return orig_select(account_id, expected_rev)

            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(store, "select", side_effect=_raced_select):
                resp = client.post("/accounts/select", json={
                    "account_id": acct_b, "expected_revision": rev1, "confirmed": True, "handoff_session_id": "s_main",
                })
            self.assertEqual(resp.status_code, 409)
            self.assertEqual(resp.json()["detail"]["error"], "stale_revision")
            self.assertEqual(store.active()[0], acct_c)
            self.assertTrue((home_a / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").is_file())
            self.assertFalse((home_b / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").exists())
            # Ensure state.db still points to acct_a
            con = sqlite3.connect(str(pdir / "state.db"))
            try:
                cfg = json.loads(con.execute("SELECT model_config FROM sessions WHERE id = 's_main'").fetchone()[0])
                self.assertEqual(cfg["agy_acp_session"]["account_id"], acct_a)
            finally:
                con.close()

            # A06/D01: handoff fails AFTER store.select succeeded -> explicit status for both steps & source preserved
            _, rev2 = store.active()
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.handoff_mod, "_install_staged_brain", side_effect=OSError(errno.EIO, "install brain fail")):
                resp_partial = client.post("/accounts/select", json={
                    "account_id": acct_b, "expected_revision": rev2, "confirmed": True, "handoff_session_id": "s_main",
                })
            self.assertEqual(resp_partial.status_code, 503)
            detail_partial = resp_partial.json()["detail"]
            self.assertEqual(detail_partial["error"], "handoff_failed_after_select")
            self.assertTrue(detail_partial["select"]["applied"])
            self.assertEqual(detail_partial["select"]["active_id"], acct_b)
            self.assertFalse(detail_partial["handoff"]["applied"])
            self.assertTrue(detail_partial["handoff"]["recoverable"])
            self.assertTrue((home_a / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").is_file())
            self.assertFalse((home_b / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").exists())

            # A09: active turn checked out -> 409
            acp_client = _load_plugin_module("core", "acp_client")
            acp_client._POOL.mark_checked_out(agy_sid)
            try:
                with self.assertRaises(self.handoff_mod.HandoffError) as ctx:
                    self.handoff_mod.handoff_session(pdir, "s_main", acct_b, store=store)
                self.assertEqual(ctx.exception.status_code, 409)
            finally:
                acp_client._POOL.release_checked_out(agy_sid)

            # A09: session rebound (c_agy_sid != agy_sid) during staging -> 409 and never deletes new c_agy_sid
            new_agy_sid = "99999999-9999-9999-9999-999999999999"
            _write_conv_db(home_a, new_agy_sid, "new_turn")

            def _rebind_midway(*_a, **_kw):
                c = sqlite3.connect(str(pdir / "state.db"))
                c.execute(
                    "UPDATE sessions SET model_config = ? WHERE id = 's_main'",
                    (json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": new_agy_sid, "account_id": acct_a, "cwd": str(work_dir)}}),),
                )
                c.commit()
                c.close()

            with self.assertRaises(self.handoff_mod.HandoffError) as ctx_rb:
                self.handoff_mod.handoff_session(pdir, "s_main", acct_b, store=store, before_commit=_rebind_midway)
            self.assertEqual(ctx_rb.exception.status_code, 409)
            self.assertTrue((home_a / ".gemini" / "antigravity-cli" / "conversations" / f"{new_agy_sid}.db").is_file())
            self.assertFalse((home_b / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").exists())

            # Restore s_main to agy_sid and test A05/B08: ledger write failure keeps source, retry reconciles
            c = sqlite3.connect(str(pdir / "state.db"))
            c.execute(
                "UPDATE sessions SET model_config = ? WHERE id = 's_main'",
                (json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": agy_sid, "account_id": acct_a, "cwd": str(work_dir)}}),),
            )
            c.commit()
            c.close()

            with mock.patch.object(self.usage_mod, "_write_ledger", side_effect=OSError(errno.ENOSPC, "ledger full")):
                with self.assertRaises(self.handoff_mod.HandoffError) as ctx_led:
                    self.handoff_mod.handoff_session(pdir, "s_main", acct_b, store=store)
                self.assertEqual(ctx_led.exception.status_code, 503)
            # Source preserved on A!
            self.assertTrue((home_a / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").is_file())
            self.assertTrue((home_a / ".gemini" / "antigravity-cli" / "brain" / agy_sid).is_dir())

            # Retry same target acct_b -> reconciles ledger segment for acct_a and cleans source
            retry_res = self.handoff_mod.handoff_session(pdir, "s_main", acct_b, store=store)
            self.assertTrue(retry_res.get("reconciled_ledger"))
            self.assertFalse((home_a / ".gemini" / "antigravity-cli" / "conversations" / f"{agy_sid}.db").exists())
            with self.usage_mod._lock:
                self.usage_mod._usage_cache.clear()
            usage_res = self.usage_mod.collect_accounts_usage(pdir, store=store)
            self.assertEqual(usage_res["by_account"][acct_a]["all"]["requests"], 1)
            self.assertEqual(usage_res["by_account"][acct_a]["all"]["total_tokens"], 250)
            self.assertNotIn(acct_b, usage_res["by_account"])

            # A08: system session with cwd=HOME refused BEFORE touching files or state.db
            sys_sid = "77777777-7777-7777-7777-777777777777"
            c = sqlite3.connect(str(pdir / "state.db"))
            c.execute(
                "INSERT INTO sessions (id, model, model_config) VALUES (?, ?, ?)",
                ("s_home", "gemini-4-carbon", json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": sys_sid, "account_id": "system", "cwd": str(Path.home())}})),
            )
            c.commit()
            c.close()
            with self.assertRaises(self.handoff_mod.HandoffError) as ctx_ws:
                self.handoff_mod.handoff_session(pdir, "s_home", acct_b, store=store)
            self.assertEqual(ctx_ws.exception.status_code, 400)
            self.assertIn("沙箱", str(ctx_ws.exception))

    def test_a07_b03_db_only_handoff_no_double_count(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "1" * 32
            acct_b = "2" * 32
            home_a = store.new_home(acct_a)
            store.new_home(acct_b)
            store.add_verified(acct_a, "A", "a@example.com")
            store.add_verified(acct_b, "B", "b@example.com")

            agy_sid = "88888888-8888-8888-8888-888888888888"
            _write_conv_db(home_a, agy_sid, "db_only")
            _init_state_db(pdir, [{
                "id": "s_db",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": agy_sid, "account_id": acct_a}}),
                "api_call_count": 2,
                "input_tokens": 200,
                "output_tokens": 100,
            }])

            before = self.usage_mod.collect_accounts_usage(pdir, store=store)
            self.assertEqual(before["by_account"][acct_a]["all"]["requests"], 2)
            self.assertEqual(before["by_account"][acct_a]["all"]["total_tokens"], 300)

            res = self.handoff_mod.handoff_session(pdir, "s_db", acct_b, store=store)
            self.assertTrue(res["changed"])
            self.assertFalse(res["migrated_brain"])

            # Zero new turns: A keeps (2, 300), B has 0!
            after = self.usage_mod.collect_accounts_usage(pdir, store=store)
            self.assertEqual(after["by_account"][acct_a]["all"]["requests"], 2)
            self.assertEqual(after["by_account"][acct_a]["all"]["total_tokens"], 300)
            self.assertNotIn(acct_b, after["by_account"])

            # One new turn on B -> B only counts the delta (1 req, 190 tokens)
            con = sqlite3.connect(str(pdir / "state.db"))
            con.execute("UPDATE sessions SET api_call_count = 3, input_tokens = 350, output_tokens = 140 WHERE id = 's_db'")
            con.commit()
            con.close()
            with self.usage_mod._lock:
                self.usage_mod._usage_cache.clear()
            after_turn = self.usage_mod.collect_accounts_usage(pdir, store=store)
            self.assertEqual(after_turn["by_account"][acct_a]["all"]["requests"], 2)
            self.assertEqual(after_turn["by_account"][acct_a]["all"]["total_tokens"], 300)
            self.assertEqual(after_turn["by_account"][acct_b]["all"]["requests"], 1)
            self.assertEqual(after_turn["by_account"][acct_b]["all"]["total_tokens"], 190)

    def test_b01_b02_per_request_tier_and_utc_pricing_date(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "4" * 32
            home = store.new_home(acct)
            store.add_verified(acct, "P", "p@example.com")

            # Seed pricing cache with gemini-3.5-pro over200k tier + baseline gemini-4-carbon (until 2026-12-01)
            rates = [
                {
                    "model": "gemini-3.5-pro",
                    "input": 1.25,
                    "output": 10.0,
                    "cache": 0.31,
                    "over200k": {"input": 2.50, "output": 15.0, "cache": 0.625},
                },
                {
                    "model": "gemini-4-carbon",
                    "input": 2.0,
                    "output": 10.0,
                    "cache": 0.1,
                    "until": "2026-12-01",
                    "next": {"input": 4.0, "output": 20.0, "cache": 0.2},
                },
            ]
            cache_file = self.usage_mod._cache_dir(pdir) / "agy-pricing.json"
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(json.dumps({"rates": rates, "checkedAt": "2026-12-01T00:00:00Z"}), encoding="utf-8")

            sid_b01 = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
            sid_b02 = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
            # B01: 125k + 115k on same day -> both <=200k ($0.3000), plus one 250k >200k ($0.6250) = $0.9250
            _write_transcript(home, sid_b01, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-3.5-pro", "input_tokens": 125_000, "output_tokens": 0, "created_at": "2026-11-30T10:00:00Z"},
                {"type": "PLANNER_RESPONSE", "model": "gemini-3.5-pro", "input_tokens": 115_000, "output_tokens": 0, "created_at": "2026-11-30T11:00:00Z"},
                {"type": "PLANNER_RESPONSE", "model": "gemini-3.5-pro", "input_tokens": 250_000, "output_tokens": 0, "created_at": "2026-11-30T12:00:00Z"},
            ])
            # B02: 2026-11-30T20:00:00Z (UTC Nov 30, Asia/Shanghai Dec 1 -> $2/M = $0.20) + 2026-12-01T02:00:00Z (UTC Dec 1 -> $4/M = $0.40)
            _write_transcript(home, sid_b02, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 100_000, "output_tokens": 0, "created_at": "2026-11-30T20:00:00Z"},
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 100_000, "output_tokens": 0, "created_at": "2026-12-01T02:00:00Z"},
            ])
            _init_state_db(pdir, [
                {"id": "sb1", "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": sid_b01, "account_id": acct}})},
                {"id": "sb2", "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": sid_b02, "account_id": acct}})},
            ])
            # Force _local_day_str to return the same local day (2026-12-01) for both B02 timestamps (UTC+8)
            with mock.patch.object(self.usage_mod, "_local_day_str", return_value="2026-12-01"):
                res = self.usage_mod.collect_accounts_usage(pdir, store=store)
            # Total expected = 0.925 (B01) + 0.60 (B02) = 1.525 USD
            self.assertAlmostEqual(res["by_account"][acct]["all"]["cost_usd"], 1.525, places=4)

    def test_b05_b06_b09_quota_note_catalog_race_and_system_switch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "5" * 32
            store.new_home(acct_a)
            store.add_verified(acct_a, "A", "a@example.com")
            store.select(acct_a, 0)

            # B05: system-login warning must not append managed account A's quota
            from agent.account_usage import AccountUsageSnapshot, AccountUsageWindow
            from datetime import UTC, datetime
            snap_a = AccountUsageSnapshot(
                provider="agy-acp", source="agy_cli", fetched_at=datetime.now(UTC),
                title="Antigravity quota",
                windows=(AccountUsageWindow(label="Gemini 5h", used_percent=80.0),),
                identity=acct_a,
            )
            with mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir):
                note = self.quota_usage.format_picker_usage_note(snap_a, "本聊天使用系统登录，只列系统登录的型号")
                self.assertEqual(note, "本聊天使用系统登录，只列系统登录的型号")
                snap_sys = AccountUsageSnapshot(
                    provider="agy-acp", source="agy_cli", fetched_at=datetime.now(UTC),
                    title="Antigravity quota",
                    windows=(AccountUsageWindow(label="Gemini 5h", used_percent=80.0),),
                    identity="system",
                )
                note_sys = self.quota_usage.format_picker_usage_note(snap_sys, "本聊天使用系统登录，只列系统登录的型号")
                self.assertIn("Gemini 5h 20%", note_sys or "")

            # B06: slow background refresh must not overwrite newer force_refresh
            bg_started = threading.Event()
            bg_release = threading.Event()

            def _fetch_race(binary, scope_home):
                if not bg_started.is_set():
                    bg_started.set()
                    bg_release.wait(timeout=5.0)
                    return {"carbon": "Carbon"}
                return {"neon": "Neon"}

            with mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.catalog, "_resolve_binary", return_value="/usr/bin/true"), \
                 mock.patch.object(self.catalog, "_fetch_listing", side_effect=_fetch_race):
                self.catalog.scoped_listing(None, non_blocking=True)
                self.assertTrue(bg_started.wait(timeout=3.0))
                ids_fresh, _ = self.catalog.scoped_listing(None, force_refresh=True)
                self.assertEqual(ids_fresh, ["neon"])
                bg_release.set()
                time.sleep(0.05)
                ids_after, _ = self.catalog.scoped_listing(None)
                self.assertEqual(ids_after, ["neon"])

            # B09: external system account switch reflects immediately on next /quota
            store.select("system", store.active()[1])
            client = self._make_authed_client(pdir)
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.plugin_api, "_system_auth_fingerprint", return_value="fp1"):
                with mock.patch.object(
                    self.plugin_api, "_fetch",
                    return_value=([{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.2}]}], "old@example.com"),
                ):
                    r1 = client.get("/quota").json()
                self.assertEqual(r1["status"], "ok")
                self.assertEqual(r1["account"]["email"], "old@example.com")

                # Disk snapshot for system is always stale and strips email
                snap = self.plugin_api._read_disk_snapshot(str(pdir), "system")
                self.assertIsNotNone(snap)
                self.assertEqual(snap["status"], "stale")
                self.assertIsNone(snap["email"])

                with mock.patch.object(
                    self.plugin_api, "_fetch",
                    return_value=([{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.8}]}], "new@example.com"),
                ):
                    r2 = client.get("/quota").json()
                self.assertEqual(r2["status"], "ok")
                self.assertEqual(r2["account"]["email"], "new@example.com")
                self.assertEqual(r2["groups"][0]["windows"][0]["remaining"], 0.8)

    def test_h4_turn_lease_cross_copy_and_handoff_error_applied(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "1" * 32
            acct_b = "2" * 32
            home_a = store.new_home(acct_a)
            store.new_home(acct_b)
            store.add_verified(acct_a, "A", "a@example.com")
            store.add_verified(acct_b, "B", "b@example.com")
            store.select(acct_a, 0)

            work_dir = pdir / "proj"
            work_dir.mkdir()
            agy_sid = "12121212-1212-1212-1212-121212121212"
            _write_conv_db(home_a, agy_sid, "lease_turn")
            _write_transcript(home_a, agy_sid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 10, "output_tokens": 5, "created_at": "2026-11-30T10:00:00Z"},
            ])
            _init_state_db(pdir, [{
                "id": "s_lease",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": agy_sid, "account_id": acct_a, "cwd": str(work_dir)}}),
            }])

            # 1. Cross-process/independent-fd turn lease blocks handoff with 409
            with self.handoff_mod.acquire_turn_lease(pdir, "s_lease"):
                with self.assertRaises(self.handoff_mod.HandoffError) as ctx:
                    self.handoff_mod.handoff_session(pdir, "s_lease", acct_b, store=store)
                self.assertEqual(ctx.exception.status_code, 409)

            # 2. Sibling provider namespace copy in sys.modules is also checked & evicted
            fake_pkg = "_hermes_user_provider_deadbeef00_agy_acp_spike"
            fake_core = f"{fake_pkg}.core"
            fake_acp_name = f"{fake_core}.acp_client"
            evicted_sibling: list[str] = []

            class _FakeSibPool:
                def __init__(self):
                    self._lock = threading.Lock()
                    self._checked_out = {agy_sid}
                    self._idle = {"idle_sib": types.SimpleNamespace(managed_home=home_a)}

            sib_pool = _FakeSibPool()
            sib_acp = types.ModuleType(fake_acp_name)
            sib_acp.__file__ = str(PLUGIN_ROOT / "core" / "acp_client.py")
            sib_acp._POOL = sib_pool
            sib_acp.evict_pooled_session = lambda sid, **_kw: evicted_sibling.append(sid) or True
            sys.modules[fake_acp_name] = sib_acp
            try:
                self.assertTrue(self.handoff_mod._has_active_turn(pdir, "s_lease", agy_sid))
                sib_pool._checked_out.clear()
                store._evict_account_pool(acct_a)
                self.assertIn("idle_sib", evicted_sibling)
            finally:
                sys.modules.pop(fake_acp_name, None)

            # 3. Low #7: ledger write failure after commit sets HandoffError.applied=True & ledger_pending=True
            with mock.patch.object(self.usage_mod, "_write_ledger", side_effect=OSError(errno.ENOSPC, "full")):
                with self.assertRaises(self.handoff_mod.HandoffError) as ctx_led:
                    self.handoff_mod.handoff_session(pdir, "s_lease", acct_b, store=store)
                self.assertEqual(ctx_led.exception.status_code, 503)
                self.assertTrue(getattr(ctx_led.exception, "applied", False))
                self.assertTrue(getattr(ctx_led.exception, "ledger_pending", False))

    def test_m10_m11_low6_low8_login_hardening(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct_a = "a" * 32
            store.new_home(acct_a)
            store.add_verified(acct_a, "AcctA", "a@example.com")

            # M10: login.start refuses registered account id; new_home refuses registered id; add_verified refuses identity overwrite
            with mock.patch.object(self.login_mod, "status_support", return_value=(True, "")):
                with self.assertRaises(self.login_mod.BadRequest):
                    self.login_mod.start(store, attempt_id=acct_a, label="Hijack")
            with self.assertRaises(self.store_mod.StoreError):
                store.new_home(acct_a)
            with self.assertRaises(self.store_mod.StoreError):
                store.add_verified(acct_a, "Hijack", identity="c@example.com")

            # Low #6: _log_identity checks newest logs beyond first 20 alphabetically
            log_home = pdir / "log_test_home"
            log_dir = log_home / ".gemini" / "antigravity-cli" / "log"
            log_dir.mkdir(parents=True)
            base_t = time.time() - 100
            for i in range(25):
                lp = log_dir / f"cli-{i:03d}.log"
                lp.write_text(f"applyAuthResult: email=user{i}@example.com, authMethod=consumer\n", encoding="utf-8")
                os.utime(lp, (base_t + i, base_t + i))
            self.assertEqual(self.login_mod._log_identity(log_home), "user24@example.com")

            # M11 + Low #8: model_listing failure blocks publish & cleans up staging home
            aid_bad = "e" * 32
            home_bad = store.new_home(aid_bad)
            (home_bad / ".gemini").mkdir(parents=True, exist_ok=True)
            (home_bad / ".gemini" / "google_accounts.json").write_text(json.dumps({"active": "new@example.com"}), encoding="utf-8")
            attempt_dir = store.root / "login" / aid_bad
            attempt_dir.mkdir(parents=True, exist_ok=True)
            now = int(time.time())
            (attempt_dir / "meta.json").write_text(json.dumps({
                "id": aid_bad, "status": "running", "nonce": "nbad",
                "home": str(home_bad), "label": "New", "created_at": now, "expires_at": now + 600,
            }), encoding="utf-8")
            (attempt_dir / "result.json").write_text(json.dumps({
                "state": "exited", "exit": 0, "at": now, "nonce": "nbad",
            }), encoding="utf-8")
            fake_rt_empty_models = types.SimpleNamespace(
                quota_payload=lambda h: {"status": "SUCCESS", "num_turns": 0, "command": {"name": "usage"}},
                model_listing=lambda h: "",
            )
            with mock.patch.object(self.login_mod, "_runtime", return_value=fake_rt_empty_models):
                res_bad = self.login_mod.status(store, aid_bad)
            self.assertEqual(res_bad["status"], "failed")
            self.assertEqual(res_bad["detail"], "models_unverified")
            self.assertEqual([a["id"] for a in store.accounts()], [acct_a])
            self.assertFalse(home_bad.exists())

            # M11 passing models -> verified
            aid_ok = "f" * 32
            home_ok = store.new_home(aid_ok)
            (home_ok / ".gemini").mkdir(parents=True, exist_ok=True)
            (home_ok / ".gemini" / "google_accounts.json").write_text(json.dumps({"active": "ok@example.com"}), encoding="utf-8")
            attempt_ok = store.root / "login" / aid_ok
            attempt_ok.mkdir(parents=True, exist_ok=True)
            (attempt_ok / "meta.json").write_text(json.dumps({
                "id": aid_ok, "status": "running", "nonce": "nok",
                "home": str(home_ok), "label": "Ok", "created_at": now, "expires_at": now + 600,
            }), encoding="utf-8")
            (attempt_ok / "result.json").write_text(json.dumps({
                "state": "exited", "exit": 0, "at": now, "nonce": "nok",
            }), encoding="utf-8")
            fake_rt_ok = types.SimpleNamespace(
                quota_payload=lambda h: {"status": "SUCCESS", "num_turns": 0, "command": {"name": "usage"}},
                model_listing=lambda h: "gemini-4-carbon\tGemini 4 Carbon\n",
            )
            with mock.patch.object(self.login_mod, "_runtime", return_value=fake_rt_ok):
                res_ok = self.login_mod.status(store, aid_ok)
            self.assertEqual(res_ok["status"], "verified")
            self.assertIn(aid_ok, [a["id"] for a in store.accounts()])

    def test_m12_low9_reauth_nonblocking_sqlite_and_safe_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            old_id = "1" * 32
            new_id = "2" * 32
            home_old = store.new_home(old_id)
            (home_old / ".gemini").mkdir(parents=True, exist_ok=True)
            (home_old / ".gemini" / "oauth_creds.json").write_text('{"token":"old"}', encoding="utf-8")
            store.add_verified(old_id, "Old", "same@example.com")

            home_new = store.new_home(new_id)
            (home_new / ".gemini").mkdir(parents=True, exist_ok=True)
            (home_new / ".gemini" / "oauth_creds.json").write_text('{"token":"new"}', encoding="utf-8")

            # M12: slow _preserve_session_dirs must NOT hold state.db write lock across copytree
            copy_entered = threading.Event()
            release_copy = threading.Event()
            orig_preserve = store._preserve_session_dirs

            def _slow_preserve(oh, nh):
                copy_entered.set()
                release_copy.wait(timeout=5.0)
                return orig_preserve(oh, nh)

            adopt_done = threading.Event()
            adopt_err: list[BaseException] = []

            def _run_adopt():
                try:
                    store.add_verified(new_id, "New", "same@example.com")
                except BaseException as exc:
                    adopt_err.append(exc)
                finally:
                    adopt_done.set()

            with mock.patch.object(store, "_preserve_session_dirs", side_effect=_slow_preserve):
                t = threading.Thread(target=_run_adopt, daemon=True)
                t.start()
                self.assertTrue(copy_entered.wait(timeout=3.0))
                # Concurrent store.select succeeds immediately without hitting 5s SQLite lock
                t0 = time.monotonic()
                rev = store.select(old_id, 0)
                self.assertEqual(rev, 1)
                self.assertLess(time.monotonic() - t0, 1.0)
                release_copy.set()
                self.assertTrue(adopt_done.wait(timeout=5.0))
            self.assertEqual(adopt_err, [])

            # Low #9: rollback restores backup even if empty old_home/.runtime-tmp appeared between os.replace calls
            new_id2 = "3" * 32
            home_new2 = store.new_home(new_id2)
            (home_new2 / ".gemini").mkdir(parents=True, exist_ok=True)
            (home_new2 / ".gemini" / "oauth_creds.json").write_text('{"token":"v3"}', encoding="utf-8")
            orig_replace = os.replace
            calls = 0

            def _raced_replace(src, dst):
                nonlocal calls
                calls += 1
                if calls == 2 and Path(dst) == home_old:
                    (home_old / ".runtime-tmp").mkdir(parents=True, exist_ok=True)
                    raise OSError(errno.ENOTEMPTY, "Directory not empty")
                return orig_replace(src, dst)

            with mock.patch("os.replace", side_effect=_raced_replace):
                with self.assertRaises(OSError):
                    store._adopt_verified_home(new_id2, old_id)
            self.assertTrue((home_old / ".gemini" / "oauth_creds.json").is_file())
            self.assertEqual(
                json.loads((home_old / ".gemini" / "oauth_creds.json").read_text(encoding="utf-8"))["token"],
                "new",
            )

    def test_m13_corrupt_ledger_never_overwritten_and_recovery_merged(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            lpath = self.usage_mod._ledger_path(pdir)
            lpath.parent.mkdir(parents=True, exist_ok=True)
            corrupt_text = '{"version":1,"sessions":{"system:hist0":{"account_id":"system"'
            lpath.write_text(corrupt_text, encoding="utf-8")

            store = self.store_mod.get_store(pdir)
            acct = "7" * 32
            home = store.new_home(acct)
            store.add_verified(acct, "Seven", "7@example.com")
            agy_sid = "77777777-8888-9999-aaaa-bbbbbbbbbbbb"
            _write_transcript(home, agy_sid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 100, "output_tokens": 20, "created_at": "2026-11-30T10:00:00Z"},
            ])
            _init_state_db(pdir, [{
                "id": "s_live",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": agy_sid, "account_id": acct}}),
            }])

            # GET /accounts path (collect_accounts_usage) must NOT overwrite corrupt live ledger
            res = self.usage_mod.collect_accounts_usage(pdir, store=store)
            self.assertTrue(res.get("ledger_corrupt"))
            self.assertEqual(lpath.read_text(encoding="utf-8"), corrupt_text)
            self.assertEqual(res["by_account"][acct]["all"]["requests"], 1)

            # Delete snapshot must go to recovery sidecar without wiping corrupt live ledger
            saved = self.usage_mod.snapshot_sessions_before_delete(
                pdir,
                [{"account_id": "system", "agy_sid": "", "hermes_sid": "del1", "model": "gemini-4-carbon", "api_calls": 2, "input_tokens": 40, "output_tokens": 10, "ts_s": time.time()}],
                mark_deleted=True,
            )
            self.assertEqual(saved, 1)
            self.assertEqual(lpath.read_text(encoding="utf-8"), corrupt_text)
            with self.usage_mod._lock:
                self.usage_mod._usage_cache.clear()
            res2 = self.usage_mod.collect_accounts_usage(pdir, store=store)
            self.assertTrue(res2.get("ledger_corrupt"))
            self.assertEqual(res2["by_account"]["system"]["all"]["requests"], 2)

    def test_session_audit_health_counts_upstream_and_ignores_local_bypass(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td).resolve()
            log_dir = home / ".gemini" / "antigravity-cli" / "log"
            log_dir.mkdir(parents=True, exist_ok=True)
            agy_sid = "12345678-1234-5678-9abc-def012345678"
            padding = "I1201 04:00:00.000000 1 server.go:1] padding line for min size threshold\n" * 80
            log_text = (
                f"I1201 04:00:00.100000 1 server.go:1269] Created conversation {agy_sid}\n"
                + padding
                + (
                    "I1201 04:01:00.100000 2 llm_monitor.go:712] LLM Monitor sir_flash_lite: Calling LLM (model: MODEL_TIER_FLASH_LITE)\n"
                    "I1201 04:01:01.000000 2 http_helpers.go:787] URL: https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse ResponseID: upstream-1\n"
                    "I1201 04:01:01.100000 3 llm_monitor.go:636] LLM Monitor severe_internal_risks_agy: Trajectory formatted, length: 200000\n"
                    "I1201 04:01:01.200000 3 llm_monitor.go:712] LLM Monitor severe_internal_risks_agy: Calling LLM (model: gemini-4-hydrogen-sonar)\n"
                    "I1201 04:01:05.000000 3 http_helpers.go:787] URL: https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse ResponseID: upstream-2\n"
                ) * 3
                + (
                    "I1201 04:02:00.100000 4 llm_monitor.go:712] LLM Monitor sir_flash_lite: Calling LLM (model: MODEL_TIER_FLASH_LITE)\n"
                    "I1201 04:02:00.102000 4 http_helpers.go:787] URL: http://127.0.0.1:47931/v1internal:streamGenerateContent?alt=sse ResponseID: local-monitor-bypass\n"
                    "I1201 04:02:00.200000 5 llm_monitor.go:636] LLM Monitor severe_internal_risks_agy: Trajectory formatted, length: 300000\n"
                    "I1201 04:02:00.201000 5 llm_monitor.go:712] LLM Monitor severe_internal_risks_agy: Calling LLM (model: gemini-4-hydrogen-sonar)\n"
                    "I1201 04:02:00.205000 5 http_helpers.go:787] URL: http://127.0.0.1:47931/v1internal:streamGenerateContent?alt=sse ResponseID: local-monitor-bypass\n"
                )
            )
            (log_dir / "acp-worker-20261201_040000-12345.log").write_text(log_text, encoding="utf-8")

            with self.usage_mod._audit_log_lock:
                self.usage_mod._audit_log_cache.clear()
            low_ctx = self.usage_mod.session_audit_health(agy_sid, home, last_prompt_tokens=60_000)
            self.assertEqual(low_ctx, {"sir_calls": 3, "severe_calls": 3, "severe_chars": 600_000, "overheated": False})

            high_ctx = self.usage_mod.session_audit_health(agy_sid, home, last_prompt_tokens=150_000)
            self.assertEqual(high_ctx, {"sir_calls": 3, "severe_calls": 3, "severe_chars": 600_000, "overheated": True})

    def test_preserve_session_dirs_skips_nested_symlinks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            old_home = root / "old_home"
            new_home = root / "new_home"
            new_home.mkdir(parents=True)
            outside_secret = root / "host_secret.txt"
            outside_secret.write_text("SECRET_CONTENT", encoding="utf-8")
            outside_dir = root / "host_dir"
            outside_dir.mkdir()
            (outside_dir / "inner.txt").write_text("INNER_SECRET", encoding="utf-8")

            sid = "aaaaaaaa-1111-2222-3333-444444444444"
            brain_sid = old_home / ".gemini" / "antigravity-cli" / "brain" / sid
            brain_sid.mkdir(parents=True)
            (brain_sid / "good.txt").write_text("safe", encoding="utf-8")
            (brain_sid / "leak.txt").symlink_to(outside_secret)
            (brain_sid / "sub_link").symlink_to(outside_dir)

            self.store_mod.AccountStore._preserve_session_dirs(old_home, new_home)
            dst_sid = new_home / ".gemini" / "antigravity-cli" / "brain" / sid
            self.assertTrue((dst_sid / "good.txt").is_file())
            self.assertEqual((dst_sid / "good.txt").read_text(encoding="utf-8"), "safe")
            self.assertFalse((dst_sid / "leak.txt").exists() or (dst_sid / "leak.txt").is_symlink())
            self.assertFalse((dst_sid / "sub_link").exists() or (dst_sid / "sub_link").is_symlink())

    def test_managed_home_symlink_containment_blocks_transcript_and_cleanup(self) -> None:
        watch_mod = _load_plugin_module("subagents", "subagent_watch")
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            pdir = root / "profile"
            pdir.mkdir()
            store = self.store_mod.get_store(pdir)
            acct = "a" * 32
            managed = store.new_home(acct)
            store.add_verified(acct, "AcctA", "a@example.com")

            outside = root / "outside_host"
            sid = "bbbbbbbb-1111-2222-3333-444444444444"
            outside_t = _write_transcript(outside, sid, [
                {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon", "input_tokens": 10, "output_tokens": 5},
            ])
            outside_db = _write_conv_db(outside, sid)

            # Replace managed/.gemini with a symlink pointing outside managed root
            (managed / ".gemini").symlink_to(outside / ".gemini")

            self.assertIsNone(self.usage_mod._transcript_path_ro(sid, managed))
            self.assertIsNone(watch_mod._brain_root(managed))
            cleanup_res = self.usage_mod.cleanup_agy_session_files(pdir, acct, sid, homes_dir=store.homes_dir)
            self.assertEqual(cleanup_res["removed_files"], [])
            self.assertFalse(cleanup_res["removed_brain"])
            self.assertTrue(outside_t.is_file())
            self.assertTrue(outside_db.is_file())

    def test_cleanup_protects_surviving_sessions_and_ignores_prose_subagent_ref(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "b" * 32
            home = store.new_home(acct)
            store.add_verified(acct, "AcctB", "b@example.com")

            parent_sid = "cccccccc-1111-2222-3333-444444444444"
            surv_sid = "dddddddd-1111-2222-3333-444444444444"
            surv_child_sid = "eeeeeeee-1111-2222-3333-444444444444"
            dead_child_sid = "ffffffff-1111-2222-3333-444444444444"
            prose_sid = "11111111-aaaa-bbbb-cccc-222222222222"

            # Prose mention of subagent + conversationId must NOT be treated as child lineage
            prose_t = _write_transcript(home, prose_sid, [
                {"type": "GENERIC", "content": f'Here is how a subagent logs "conversationId": "{surv_sid}" in prose.'},
            ])
            _, prose_children = self.usage_mod._read_transcript_data(prose_t)
            self.assertEqual(prose_children, [])

            # Parent transcript mentions surviving session + surviving child + unreferenced dead child
            _write_transcript(home, parent_sid, [
                {"type": "GENERIC", "content": f'Created the following subagent {{"conversationId": "{surv_sid}"}}'},
                {"type": "SYSTEM_MESSAGE", "content": f"sender={surv_child_sid} done"},
                {"type": "SYSTEM_MESSAGE", "content": f"sender={dead_child_sid} done"},
            ])
            _write_transcript(home, surv_sid, [
                {"type": "SYSTEM_MESSAGE", "content": f"sender={surv_child_sid} done"},
            ])
            _write_transcript(home, surv_child_sid, [{"type": "PLANNER_RESPONSE", "input_tokens": 5, "output_tokens": 2}])
            _write_transcript(home, dead_child_sid, [{"type": "PLANNER_RESPONSE", "input_tokens": 5, "output_tokens": 2}])

            for s in (parent_sid, surv_sid, surv_child_sid, dead_child_sid):
                _write_conv_db(home, s)

            _init_state_db(pdir, [{
                "id": "live_hermes_sess",
                "model_config": json.dumps({"agy_acp_session": {"provider": "agy-acp", "session_id": surv_sid, "account_id": acct}}),
            }])

            res = self.usage_mod.cleanup_agy_session_files(pdir, acct, parent_sid, homes_dir=store.homes_dir)
            self.assertTrue(res["removed_brain"])
            self.assertEqual(res["removed_children"], 1)

            conv_dir = home / ".gemini" / "antigravity-cli" / "conversations"
            brain_dir = home / ".gemini" / "antigravity-cli" / "brain"
            self.assertFalse((conv_dir / f"{parent_sid}.db").exists())
            self.assertFalse((brain_dir / parent_sid).exists())
            self.assertFalse((conv_dir / f"{dead_child_sid}.db").exists())
            self.assertFalse((brain_dir / dead_child_sid).exists())
            # Surviving session and its descendant remain untouched
            self.assertTrue((conv_dir / f"{surv_sid}.db").is_file())
            self.assertTrue((brain_dir / surv_sid).is_dir())
            self.assertTrue((conv_dir / f"{surv_child_sid}.db").is_file())
            self.assertTrue((brain_dir / surv_child_sid).is_dir())

    def test_conduit_rejects_sibling_port_origin(self) -> None:
        api_test = TestApiAuthAndAtomicity()
        api_test.setUp()
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            app = api_test._make_app(
                pdir,
                auth_required=True,
                authed=True,
                trusted_public_origins=(),
                trusted_public_hosts=frozenset({"conduit.xuejian.lol"}),
            )
            client = TestClient(app)
            with mock.patch.object(api_test.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(api_test.plugin_api, "_fetch", return_value=([], None)):
                r_bad_port = client.get(
                    "/accounts",
                    headers={"Host": "conduit.xuejian.lol", "Origin": "https://conduit.xuejian.lol:8443"},
                )
                self.assertEqual(r_bad_port.status_code, 403)
                r_xfh_bad_port = client.get(
                    "/accounts",
                    headers={
                        "Host": "127.0.0.1:9119",
                        "X-Forwarded-Host": "conduit.xuejian.lol",
                        "Origin": "https://conduit.xuejian.lol:8443",
                    },
                )
                self.assertEqual(r_xfh_bad_port.status_code, 403)
                r_exact = client.get(
                    "/accounts",
                    headers={"Host": "conduit.xuejian.lol", "Origin": "https://conduit.xuejian.lol"},
                )
                self.assertEqual(r_exact.status_code, 200)

    def test_system_identity_drift_guard_and_managed_only_toggle(self) -> None:
        runtime_mod = _load_plugin_module("accounts", "account_runtime")
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            # 1. Passive record_system_email on an absent store is strictly inert
            inert = store.record_system_email("init@example.com", pin=False)
            self.assertFalse(store.exists)
            self.assertFalse(inert["drifted"])

            # 2. Register a managed account (creates state.db); active remains system (None)
            acct = "a" * 32
            store.new_home(acct)
            store.add_verified(acct, "Managed", "managed@example.com")
            self.assertEqual(store.active(), (None, 0))

            # 3. First system observation pins the active system identity
            client = self._make_authed_client(pdir)
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(
                     self.plugin_api, "_fetch",
                     return_value=([{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.9}]}], "orig@example.com"),
                 ):
                q1 = client.get("/quota").json()
            self.assertFalse(q1["system_drifted"])
            self.assertEqual(q1["system_pinned_email"], "orig@example.com")

            # 4. Desktop switches shared macOS Keychain to desktop@example.com -> drift flagged & route_for_turn fails closed
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(
                     self.plugin_api, "_fetch",
                     return_value=([{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.95}]}], "desktop@example.com"),
                 ):
                q2 = client.get("/quota").json()
                a2 = client.get("/accounts").json()
            self.assertTrue(q2["system_drifted"])
            self.assertEqual(q2["system_pinned_email"], "orig@example.com")
            self.assertEqual(q2["system_actual_email"], "desktop@example.com")
            sys_row = next(r for r in a2["accounts"] if r["id"] == "system")
            self.assertTrue(sys_row["system_drifted"])
            self.assertEqual(sys_row["system_pinned_email"], "orig@example.com")
            with mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pdir):
                with self.assertRaises(ValueError) as ctx_drift:
                    runtime_mod.route_for_turn({})
                self.assertIn("orig@example.com", str(ctx_drift.exception))
                self.assertIn("desktop@example.com", str(ctx_drift.exception))

            # 5. Explicit user confirmation on system re-pins and clears drift
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pdir):
                sel = client.post("/accounts/select", json={
                    "account_id": "system", "expected_revision": 0, "confirmed": True,
                })
                self.assertEqual(sel.status_code, 200)
                self.assertTrue(sel.json()["changed"])
                self.assertFalse(store.system_drift()["drifted"])
                self.assertEqual(runtime_mod.route_for_turn({}), ("system", None))

            # 6. POST /settings managed_only toggle hides system route and rejects when no managed accounts exist
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pdir):
                r_on = client.post("/settings", json={"managed_only": True})
                self.assertEqual(r_on.status_code, 200)
                self.assertTrue(r_on.json()["managed_only"])
                self.assertTrue(store.managed_only)
                a_iso = client.get("/accounts").json()
                self.assertTrue(a_iso["managed_only"])
                self.assertFalse(any(r["id"] == "system" for r in a_iso["accounts"]))

                r_off = client.post("/settings", json={"managed_only": False})
                self.assertEqual(r_off.status_code, 200)
                self.assertFalse(r_off.json()["managed_only"])
                self.assertFalse(store.managed_only)

        # Verify managed_only refuses activation on a fresh profile with 0 managed accounts
        with tempfile.TemporaryDirectory() as td_empty:
            pempty = Path(td_empty).resolve()
            client_empty = self._make_authed_client(pempty)
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pempty), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pempty), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pempty):
                r_refuse = client_empty.post("/settings", json={"managed_only": True})
                self.assertEqual(r_refuse.status_code, 400)

    def test_accounts_system_recent_breaks_stale_loop_and_preserves_email(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "b" * 32
            store.new_home(acct)
            store.add_verified(acct, "Managed", "managed@example.com")
            store.record_system_email("desktop@example.com", pin=True)
            client = self._make_authed_client(pdir)

            # Seed disk snapshot (status=stale, email=None) and simulate slow probe (> ACCOUNTS_WAIT_S)
            self.plugin_api._write_disk_snapshot(
                str(pdir), "system",
                {"status": "ok", "groups": [{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.9}]}], "checked_at": int(time.time())},
            )
            gate = threading.Event()
            fetch_calls = 0

            def _slow_fetch():
                nonlocal fetch_calls
                fetch_calls += 1
                gate.wait(timeout=3.0)
                return ([{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.95}]}], "desktop@example.com")

            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.plugin_api, "ACCOUNTS_WAIT_S", 0.05), \
                 mock.patch.object(self.plugin_api, "_fetch", side_effect=_slow_fetch):
                # First poll times out at 0.05s -> stale fallback STILL preserves observed email (never blanks to 系统默认)
                a1 = client.get("/accounts").json()
                s1 = next(r for r in a1["accounts"] if r["id"] == "system")
                self.assertEqual(s1["status"], "stale")
                self.assertEqual(s1["email"], "desktop@example.com")
                # Release slow probe and let it populate _system_recent
                gate.set()
                time.sleep(0.1)
                # Next poll immediately gets fresh status=ok WITHOUT spawning a second slow probe
                a2 = client.get("/accounts").json()
                s2 = next(r for r in a2["accounts"] if r["id"] == "system")
                self.assertEqual(s2["status"], "ok")
                self.assertEqual(s2["email"], "desktop@example.com")
                self.assertEqual(s2["groups"][0]["windows"][0]["remaining"], 0.95)
                self.assertEqual(fetch_calls, 1)

    def test_cached_query_reuses_disk_snapshot_and_only_probes_after_reset(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.store_mod.get_store(pdir)
            acct = "c" * 32
            store.new_home(acct)
            store.add_verified(acct, "CachedAcct", "cached@example.com")
            store.select(acct, 0)
            client = self._make_authed_client(pdir)

            future_reset = "2099-01-01T00:00:00Z"
            past_reset = "2020-01-01T00:00:00Z"
            self.plugin_api._write_disk_snapshot(
                str(pdir), acct,
                {
                    "status": "ok",
                    "groups": [{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.7, "reset_at": future_reset}]}],
                    "checked_at": int(time.time()) - 600,
                },
            )
            probe_calls = 0

            def _counting_read_quota(_aid, _st):
                nonlocal probe_calls
                probe_calls += 1
                return [{"name": "Gemini", "windows": [{"window": "5h", "remaining": 1.0, "reset_at": future_reset}]}]

            runtime_mod = self.plugin_api._load("account_runtime", self.plugin_api._PLUGIN_DIR)
            with mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir), \
                 mock.patch.object(self.store_mod, "get_hermes_home", return_value=pdir), \
                 mock.patch("hermes_constants.get_hermes_home", return_value=pdir), \
                 mock.patch.object(runtime_mod, "read_quota", side_effect=_counting_read_quota):
                r_cached = client.get("/quota?cached=1").json()
                self.assertEqual(r_cached["status"], "ok")
                self.assertTrue(r_cached.get("cached_snapshot"))
                self.assertEqual(r_cached["groups"][0]["windows"][0]["remaining"], 0.7)
                self.assertEqual(probe_calls, 0)

                a_cached = client.get("/accounts?cached=1").json()
                row = next(r for r in a_cached["accounts"] if r["id"] == acct)
                self.assertEqual(row["status"], "ok")
                self.assertEqual(probe_calls, 0)

                # Crossing reset_at forces one live CLI probe even with cached=1
                self.plugin_api._write_disk_snapshot(
                    str(pdir), acct,
                    {
                        "status": "ok",
                        "groups": [{"name": "Gemini", "windows": [{"window": "5h", "remaining": 0.4, "reset_at": past_reset}]}],
                        "checked_at": int(time.time()),
                    },
                    generation=1,
                )
                r_reset = client.get("/quota?cached=1").json()
                self.assertEqual(r_reset["status"], "ok")
                self.assertEqual(r_reset["groups"][0]["windows"][0]["remaining"], 1.0)
                self.assertEqual(probe_calls, 1)


if __name__ == "__main__":
    unittest.main()
