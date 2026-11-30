"""Regression tests for surface Phase 1 audit fixes (H4, M14, CSRF/cache, redaction, fallback, media, README)."""
from __future__ import annotations

import importlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

from fastapi import FastAPI
from fastapi.testclient import TestClient

PLUGIN_ROOT = Path(__file__).resolve().parent.parent


def _load_fresh_plugin_api(mod_name: str = "agy_audit_surface_plugin_api"):
    path = PLUGIN_ROOT / "dashboard" / "plugin_api.py"
    spec = importlib.util.spec_from_file_location(mod_name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    except Exception:
        sys.modules.pop(mod_name, None)
        raise
    return mod


class H4RuntimeModuleSharingTests(unittest.TestCase):
    def _cleanup_prefix(self, prefixes: tuple[str, ...]) -> None:
        for name in list(sys.modules):
            if any(name == p or name.startswith(p + ".") for p in prefixes):
                sys.modules.pop(name, None)

    def test_plugin_api_shares_live_hermes_plugins_package(self):
        pkg_name = "hermes_plugins.agy_acp_spike"
        api_name = "agy_audit_surf_api_1"
        saved_ns = sys.modules.get("hermes_plugins")
        saved_providers = sys.modules.pop("providers", None)
        saved_user_mods = {
            k: sys.modules.pop(k)
            for k in list(sys.modules)
            if k.startswith("_hermes_user_provider_") and "_agy_acp_spike" in k
        }
        self._cleanup_prefix((pkg_name, api_name))
        try:
            if "hermes_plugins" not in sys.modules:
                ns = types.ModuleType("hermes_plugins")
                ns.__path__ = []
                sys.modules["hermes_plugins"] = ns
            pkg = types.ModuleType(pkg_name)
            pkg.__path__ = [str(PLUGIN_ROOT)]
            pkg.__package__ = pkg_name
            sys.modules[pkg_name] = pkg

            prov_acp = importlib.import_module(f"{pkg_name}.core.acp_client")
            prov_cat = importlib.import_module(f"{pkg_name}.accounts.catalog")
            prov_sh = importlib.import_module(f"{pkg_name}.accounts.session_handoff")

            api = _load_fresh_plugin_api(api_name)
            dash_acp = api._load("acp_client", api._PLUGIN_DIR)
            dash_cat = api._load("catalog", api._PLUGIN_DIR)
            dash_sh = api._load("session_handoff", api._PLUGIN_DIR)

            self.assertIs(dash_acp, prov_acp)
            self.assertIs(dash_acp._POOL, prov_acp._POOL)
            self.assertIs(dash_cat, prov_cat)
            self.assertIs(dash_sh, prov_sh)

            with tempfile.TemporaryDirectory() as td:
                prov_acp._POOL.mark_checked_out("AGY-SID-H4")
                try:
                    self.assertTrue(dash_sh._has_active_turn(Path(td), "H1", "AGY-SID-H4"))
                finally:
                    prov_acp._POOL.release_checked_out("AGY-SID-H4")
        finally:
            self._cleanup_prefix((pkg_name, api_name))
            if saved_ns is None:
                sys.modules.pop("hermes_plugins", None)
            else:
                sys.modules["hermes_plugins"] = saved_ns
            if saved_providers is not None:
                sys.modules["providers"] = saved_providers
            sys.modules.update(saved_user_mods)

    def test_plugin_api_shares_live_providers_user_module_including_reload_snapshot(self):
        pkg_name = "_hermes_user_provider_deadbeef00_agy_acp_spike_abc123"
        api_name = "agy_audit_surf_api_2"
        self._cleanup_prefix((pkg_name, api_name))
        fake_providers = sys.modules.get("providers")
        saved_user_mods = {
            k: sys.modules.pop(k)
            for k in list(sys.modules)
            if k.startswith("_hermes_user_provider_") and "_agy_acp_spike" in k
        }
        try:
            with tempfile.TemporaryDirectory() as td:
                snap = Path(td) / "agy-acp-spike"
                shutil.copytree(
                    PLUGIN_ROOT,
                    snap,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "tests", ".venv"),
                )
                pkg = types.ModuleType(pkg_name)
                pkg.__path__ = [str(snap)]
                pkg.__package__ = pkg_name
                pkg.__file__ = str(snap / "__init__.py")
                sys.modules[pkg_name] = pkg

                prov_acp = importlib.import_module(f"{pkg_name}.core.acp_client")
                prof_cls = type("AgyAcpProfile", (), {})
                prof_cls.__module__ = pkg_name
                prof = prof_cls()

                stub_providers = types.ModuleType("providers")
                stub_providers._HOME_LAYERS = {}
                stub_providers._HOME_LAYERS_LOCK = None
                stub_providers._REGISTRY = {"agy-acp": prof}
                sys.modules["providers"] = stub_providers

                api = _load_fresh_plugin_api(api_name)
                dash_acp = api._load("acp_client", api._PLUGIN_DIR)
                self.assertIs(dash_acp, prov_acp)
                self.assertIs(dash_acp._POOL, prov_acp._POOL)

                login_mod = api._load("login_routes", api._HERE).login_module()
                self.assertTrue(login_mod.__name__.startswith(pkg_name + "."))
        finally:
            self._cleanup_prefix((pkg_name, api_name))
            if fake_providers is None:
                sys.modules.pop("providers", None)
            else:
                sys.modules["providers"] = fake_providers
            sys.modules.update(saved_user_mods)


class PluginApiSecurityAndHandoffTests(unittest.TestCase):
    def setUp(self):
        self.api_mod_name = "agy_audit_surf_web_api"
        sys.modules.pop(self.api_mod_name, None)
        self.plugin_api = _load_fresh_plugin_api(self.api_mod_name)
        self.app = FastAPI()
        self.app.include_router(self.plugin_api.router, prefix="/api/plugins/agy-acp-spike")
        self.client = TestClient(self.app)

    def tearDown(self):
        sys.modules.pop(self.api_mod_name, None)

    def test_web_get_rejects_cross_site_sec_fetch_site_and_cross_origin_referer(self):
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            with (
                mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir),
                mock.patch("hermes_cli.plugin_host_http_auth.admitted_for_sensitive_route", return_value=True),
                mock.patch.object(self.plugin_api, "_accounts_usage_bundle", return_value={"by_account": {}, "pricing": {}, "fx_cny": 6.7}),
                mock.patch.object(self.plugin_api, "_start_probe", side_effect=AssertionError("must not probe on rejected origin")),
            ):
                r1 = self.client.get(
                    "/api/plugins/agy-acp-spike/accounts",
                    headers={"Host": "127.0.0.1:8642", "Sec-Fetch-Site": "cross-site"},
                )
                self.assertEqual(r1.status_code, 403)

                r2 = self.client.get(
                    "/api/plugins/agy-acp-spike/accounts",
                    headers={"Host": "127.0.0.1:8642", "Referer": "https://evil.example/page"},
                )
                self.assertEqual(r2.status_code, 403)

                r3 = self.client.get(
                    "/api/plugins/agy-acp-spike/catalog?refresh=true",
                    headers={"Host": "127.0.0.1:8642", "Sec-Fetch-Site": "cross-site"},
                )
                self.assertEqual(r3.status_code, 403)

    def test_session_and_catalog_and_login_set_private_no_store(self):
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            with (
                mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir),
                mock.patch("hermes_cli.plugin_host_http_auth.admitted_for_sensitive_route", return_value=True),
            ):
                r_sess = self.client.get(
                    "/api/plugins/agy-acp-spike/accounts/session?session_id=s1",
                    headers={"Host": "127.0.0.1:8642", "Sec-Fetch-Site": "same-origin"},
                )
                self.assertEqual(r_sess.status_code, 200)
                self.assertEqual(r_sess.headers.get("cache-control"), "private, no-store")

                cat_mod = self.plugin_api._load("catalog", self.plugin_api._PLUGIN_DIR)
                with mock.patch.object(cat_mod, "scoped_listing", return_value=(["agy"], {"scope": "default", "note": "ok"})):
                    r_cat = self.client.get(
                        "/api/plugins/agy-acp-spike/catalog",
                        headers={"Host": "127.0.0.1:8642", "Referer": "http://127.0.0.1:8642/"},
                    )
                self.assertEqual(r_cat.status_code, 200)
                self.assertEqual(r_cat.headers.get("cache-control"), "private, no-store")

                r_login = self.client.get(
                    f"/api/plugins/agy-acp-spike/accounts/login/{'0' * 32}",
                    headers={"Host": "127.0.0.1:8642", "Sec-Fetch-Site": "same-origin"},
                )
                self.assertEqual(r_login.status_code, 404)
                self.assertEqual(r_login.headers.get("cache-control"), "private, no-store")

    def test_thought_translator_outbound_redacts_new_secret_formats(self):
        tt = self.plugin_api._load("thought_translator", self.plugin_api._PLUGIN_DIR)
        seen_outbound: list[str] = []
        with mock.patch.dict(
            tt._BATCH_FNS,
            {"google-gtx": lambda items, _l, _t: (seen_outbound.extend(items), items)[1]},
        ):
            tt.translate_batch(
                [
                    "Check --api-key abcdefghijklmnopqrstuv and hf_abcdefghijklmnopqrstuvwxyz and GOCSPX-abcdefghijklmnopqrstu and export DB_PASS=Sup3rS3cret!"
                ],
                engine="google-gtx",
            )
        self.assertTrue(seen_outbound)
        for secret in (
            "abcdefghijklmnopqrstuv",
            "hf_abcdefghijklmnopqrstuvwxyz",
            "GOCSPX-abcdefghijklmnopqrstu",
            "Sup3rS3cret!",
        ):
            self.assertNotIn(secret, seen_outbound[0])

    def test_sqlite_operational_error_returns_503_and_handoff_applied_honored(self):
        with tempfile.TemporaryDirectory() as td:
            pdir = Path(td).resolve()
            store = self.plugin_api.get_store(pdir)
            aid = "a" * 32
            sh_mod = self.plugin_api._load("session_handoff", self.plugin_api._PLUGIN_DIR)

            with (
                mock.patch.object(self.plugin_api, "get_hermes_home", return_value=pdir),
                mock.patch("hermes_cli.plugin_host_http_auth.admitted_for_sensitive_route", return_value=True),
            ):
                with mock.patch.object(store, "active", side_effect=sqlite3.OperationalError("database is locked")):
                    r_q = self.client.get("/api/plugins/agy-acp-spike/quota")
                    self.assertEqual(r_q.status_code, 503)

                exc = sh_mod.HandoffError("ledger write failed", status_code=503)
                exc.applied = True  # type: ignore[attr-defined]
                exc.ledger_pending = True  # type: ignore[attr-defined]
                with (
                    mock.patch.object(sh_mod, "handoff_session", side_effect=exc),
                    mock.patch.object(self.plugin_api, "_invalidate_catalog") as inv_mock,
                ):
                    r_h = self.client.post(
                        "/api/plugins/agy-acp-spike/accounts/handoff",
                        json={"session_id": "s1", "account_id": aid},
                    )
                self.assertEqual(r_h.status_code, 503)
                detail = r_h.json()["detail"]
                self.assertTrue(detail["applied"])
                self.assertTrue(detail["ledger_pending"])
                self.assertTrue(inv_mock.called)


class DesktopAndDocsAuditTests(unittest.TestCase):
    def test_desktop_plugin_js_m14_and_system_label_and_node_check(self):
        node_bin = shutil.which("node") or str(Path.home() / ".hermes/node/bin/node")
        js_path = PLUGIN_ROOT / "desktop" / "plugin.js"
        res = subprocess.run([node_bin, "--check", str(js_path)], capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 0, msg=res.stderr)

        js = js_path.read_text(encoding="utf-8")
        self.assertIn("parseErrorDetail", js)
        self.assertIn("handoff_failed_after_select", js)
        self.assertIn("系统默认（agy）", js)

        # Verify parseErrorDetail + shortAccountTag behavior directly via node
        script = f"""
        const fs = require('fs');
        const src = fs.readFileSync({json.dumps(str(js_path))}, 'utf8');
        const fnSrc = src.match(/const parseErrorDetail = [\\s\\S]*?\\n\\}}/)?.[0];
        const tagSrc = src.match(/const shortAccountTag = [\\s\\S]*?\\n\\}}/)?.[0];
        if (!fnSrc || !tagSrc) throw new Error('helpers not found');
        const MISSING_LABEL = '账号已移除';
        const parseErrorDetail = eval('(' + fnSrc.replace(/^const parseErrorDetail = /, '') + ')');
        const shortAccountTag = eval('(' + tagSrc.replace(/^const shortAccountTag = /, '') + ')');
        const parsed = parseErrorDetail({{
          status: 503,
          message: 'install brain fail',
          body: JSON.stringify({{detail: {{error: 'handoff_failed_after_select', select: {{applied: true, changed: true}}, message: 'install brain fail'}}}})
        }});
        if (!parsed || parsed.error !== 'handoff_failed_after_select' || parsed.select?.applied !== true) {{
          throw new Error('unexpected parsed detail: ' + JSON.stringify(parsed));
        }}
        const electronErr = new Error(
          "Error invoking remote method 'hermes:api': Error: 503: " +
          JSON.stringify({{detail: {{error: 'handoff_failed_after_select', select: {{applied: true, changed: true, active_id: 'b'.repeat(32), revision: 2}}, handoff: {{applied: false}}, message: 'install brain fail'}}}})
        );
        const parsedElectron = parseErrorDetail(electronErr);
        if (!parsedElectron || parsedElectron.error !== 'handoff_failed_after_select' || parsedElectron.select?.applied !== true || parsedElectron.message !== 'install brain fail') {{
          throw new Error('unexpected electron parsed detail: ' + JSON.stringify(parsedElectron));
        }}
        if (shortAccountTag('', '系统默认（agy）') !== '') {{
          throw new Error('full-width system label not hidden');
        }}
        """
        node_eval = subprocess.run([node_bin, "-e", script], capture_output=True, text=True, check=False)
        self.assertEqual(node_eval.returncode, 0, msg=node_eval.stderr)

    def test_readme_accurate_no_source_patch_wording(self):
        readme = (PLUGIN_ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn("不改宿主源码", readme)
        self.assertIn("hermes plugins validate", readme)
        self.assertNotIn("运行时无侵入挂载", readme)
        self.assertNotIn("上游 `git pull` 升级无冲突", readme)


if __name__ == "__main__":
    unittest.main()
