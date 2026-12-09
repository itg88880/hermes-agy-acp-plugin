"""Unit tests for the agy-fast stdio MCP whitelist in agy-acp-spike."""

from __future__ import annotations

import importlib
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
_PKG_NAME = "agy_acp_spike_fast_wl_pkg"


def _load_plugin_pkg():
    if _PKG_NAME not in sys.modules:
        pkg = types.ModuleType(_PKG_NAME)
        pkg.__path__ = [str(PLUGIN_ROOT)]
        pkg.__package__ = _PKG_NAME
        sys.modules[_PKG_NAME] = pkg
    return sys.modules[_PKG_NAME]


_load_plugin_pkg()
acp_client = importlib.import_module(f"{_PKG_NAME}.core.acp_client")
adapter = importlib.import_module(f"{_PKG_NAME}.core.adapter")


class TestAgyFastWhitelist(unittest.TestCase):
    def test_runtime_settings_default_config_and_env_override(self):
        fake_cfg = {"plugins": {"entries": {"agy-acp-spike": {}}}}
        with mock.patch("hermes_cli.config.load_config_readonly", return_value=fake_cfg), mock.patch.dict(
            os.environ, {}, clear=False
        ):
            os.environ.pop("HERMES_AGY_FAST_MCP", None)
            self.assertFalse(acp_client.runtime_settings()["agy_fast_mcp"])

        fake_cfg_on = {"plugins": {"entries": {"agy-acp-spike": {"agy_fast_mcp": True}}}}
        with mock.patch("hermes_cli.config.load_config_readonly", return_value=fake_cfg_on), mock.patch.dict(
            os.environ, {}, clear=False
        ):
            os.environ.pop("HERMES_AGY_FAST_MCP", None)
            self.assertTrue(acp_client.runtime_settings()["agy_fast_mcp"])

        with mock.patch("hermes_cli.config.load_config_readonly", return_value=fake_cfg_on), mock.patch.dict(
            os.environ, {"HERMES_AGY_FAST_MCP": "false"}, clear=False
        ):
            self.assertFalse(acp_client.runtime_settings()["agy_fast_mcp"])

    def test_descriptor_resolves_and_validates(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "agy-fast"
            script = root / "dist" / "mcp-server.mjs"
            script.parent.mkdir(parents=True)
            script.write_text("// stub\n", encoding="utf-8")
            fake_node = Path(td) / "node"
            fake_node.write_text("#!/bin/sh\n", encoding="utf-8")

            self.assertIsNone(
                acp_client.agy_fast_mcp_descriptor(enabled=False, plugin_root=root, node_bin=str(fake_node))
            )
            self.assertIsNone(
                acp_client.agy_fast_mcp_descriptor(
                    enabled=True, plugin_root=Path(td) / "missing", node_bin=str(fake_node)
                )
            )
            desc = acp_client.agy_fast_mcp_descriptor(enabled=True, plugin_root=root, node_bin=str(fake_node))
            self.assertEqual(
                desc,
                {
                    "name": "agy-fast_fast",
                    "command": str(fake_node.resolve()),
                    "args": [str(script.resolve())],
                    "env": [],
                },
            )

    def test_managed_entry_is_local_and_tracks_plugin_updates(self):
        with tempfile.TemporaryDirectory() as td:
            root, home = Path(td) / 'agy-fast', Path(td) / 'account'
            (root / 'dist').mkdir(parents=True)
            home.mkdir(mode=0o700)
            source = root / 'dist' / 'mcp-server.mjs'
            source.write_text('first')
            (root / 'dist' / 'updater.mjs').write_text('not a server')
            kwargs = dict(plugin_root=root, node_bin=sys.executable, managed_home=home)
            self.assertIsNone(acp_client.agy_fast_mcp_descriptor(enabled=False, **kwargs))
            self.assertFalse(list(home.iterdir()))
            def entry():
                return Path(acp_client.agy_fast_mcp_descriptor(enabled=True, **kwargs)['args'][0])
            local = entry()
            self.assertEqual(local.parent, home)
            self.assertEqual(local.read_text(), 'first')
            self.assertEqual(list(home.iterdir()), [local])
            ino = local.stat().st_ino
            self.assertEqual(entry().stat().st_ino, ino)
            source.write_text('second')
            self.assertEqual(entry().read_text(), 'second')
            local.unlink()
            other = Path(td) / 'unrelated'
            other.write_text('unchanged')
            local.symlink_to(other)
            self.assertEqual(entry().read_text(), 'second')
            self.assertEqual(other.read_text(), 'unchanged')
            self.assertFalse(local.is_symlink())

    def test_needs_http_vs_needs_mcp_worker(self):
        stdio_srv = [{"name": "agy-fast_fast", "command": "/bin/node", "args": ["m.mjs"], "env": []}]
        http_srv = [{"type": "http", "name": "host_tools", "url": "http://127.0.0.1:9999/mcp"}]
        self.assertFalse(acp_client._needs_http([]))
        self.assertFalse(acp_client._needs_http(stdio_srv))
        self.assertTrue(acp_client._needs_http(http_srv))
        self.assertFalse(acp_client._needs_mcp_worker([]))
        self.assertTrue(acp_client._needs_mcp_worker(stdio_srv))
        self.assertTrue(acp_client._needs_mcp_worker(http_srv))

    def test_adapter_permission_does_not_auto_approve_agy_fast(self):
        call = {
            "kind": "other",
            "name": "mcp_agy-fast_fast_run_checks",
            "title": "Run mcp_agy-fast_fast_run_checks",
        }
        self.assertFalse(adapter._is_host_bridge_mcp_call(call, frozenset({"host_tools", "hermes_delegate"})))
        self.assertTrue(
            adapter._is_host_bridge_mcp_call(
                {"kind": "other", "name": "mcp_host_tools_foo", "title": "Run mcp_host_tools_foo"},
                frozenset({"host_tools"}),
            )
        )


if __name__ == "__main__":
    unittest.main()
