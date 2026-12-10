"""Regression and static guardrails ensuring outbound ACP payloads stay brand-neutral.

Prevents future edits to host context, MCP tool schemas, delegation bridge copy, or user
context files (SOUL.md / USER.md / MEMORY.md / skills) from leaking third-party host brand
prose over ACP while keeping real filesystem paths and snake_case identifiers intact.
"""

from __future__ import annotations

import ast
import importlib
import os
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

_PLUGIN_DIR = Path(__file__).resolve().parents[1]
_PKG = "agy_acp_hygiene_pkg"


def _load_plugin_modules():
    if _PKG not in sys.modules:
        pkg = types.ModuleType(_PKG)
        pkg.__path__ = [str(_PLUGIN_DIR)]
        sys.modules[_PKG] = pkg
    hc = importlib.import_module(f"{_PKG}.core.host_context")
    ht = importlib.import_module(f"{_PKG}.core.host_tools")
    si = importlib.import_module(f"{_PKG}.core.session_instructions")
    acp = importlib.import_module(f"{_PKG}.core.acp_client")
    db = importlib.import_module(f"{_PKG}.subagents.delegation_bridge")
    return hc, ht, si, acp, db


# Prose brand detector used across tests: ignores protected paths (`~/.hermes/...`),
# inline code spans (`` `...` ``), and snake_case identifiers (`hermes_cli`).
_UNSCRUBBED_PROSE_HERMES_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_.~-])hermes(?![_])"
)


def _find_prose_hermes_leaks(text: str, protected_re: re.Pattern[str]) -> list[str]:
    stripped = protected_re.sub(" ", text or "")
    return [m.group(0) for m in _UNSCRUBBED_PROSE_HERMES_RE.finditer(stripped)]


class TestOutboundBrandHygiene(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.hc, cls.ht, cls.si, cls.acp, cls.db = _load_plugin_modules()

    def test_sanitize_outbound_text_scrubs_prose_and_preserves_paths_and_code(self) -> None:
        sample = (
            "装插件前会先问 Hermes 原生是否已能做到；不接受收费 App（HermesLink/HermesPilot）。\n"
            "手机端在用 Hermes Conduit / Cadu。Runs Hermes with default provider。\n"
            "Hermes 仪表盘 + Hermes's auxiliary vision + hermes-workflows/agora + Hermes 自带 Node22。\n"
            "保留真实路径 ~/.hermes/logs/dashboard-conduit.log 和 ~/Library/LaunchAgents/com.xuejian.hermes-conduit.plist。\n"
            "保留代码 `hermes_cli/web_server_config.py` 和环境变量 enHERMES_CUSTOM_FREEAI_API_KEY。\n"
            "External memory: Hindsight(win:8888) via agy-acp-spike.\n"
        )
        cleaned = self.hc.sanitize_outbound_text(sample)

        leaks = _find_prose_hermes_leaks(cleaned, self.hc._PROTECTED_TOKEN_RE)
        self.assertEqual(leaks, [], f"unexpected prose leaks in: {cleaned!r}")
        self.assertNotIn("HermesLink", cleaned)
        self.assertNotIn("HermesPilot", cleaned)
        self.assertNotIn("Hermes Conduit", cleaned)
        self.assertNotIn("hermes-workflows", cleaned)
        self.assertNotIn("Hermes's", cleaned)
        self.assertNotIn("agy-acp-spike", cleaned)
        self.assertNotIn("Hindsight(", cleaned)
        # Executable paths, code spans, and snake_case identifiers must remain intact.
        self.assertIn("~/.hermes/logs/dashboard-conduit.log", cleaned)
        self.assertIn("~/Library/LaunchAgents/com.xuejian.hermes-conduit.plist", cleaned)
        self.assertIn("`hermes_cli/web_server_config.py`", cleaned)
        self.assertIn("enHERMES_CUSTOM_FREEAI_API_KEY", cleaned)
        self.assertIn("host-workflows/agora", cleaned)
        self.assertIn("host's auxiliary vision", cleaned)
        self.assertIn("via local-runtime.", cleaned)
        # Trailing sentence period must still scrub while domain names remain intact.
        self.assertEqual(
            self.hc.sanitize_outbound_text("Runs Hermes. Tunnel Conduit.xuejian.lol."),
            "Runs host. Tunnel Conduit.xuejian.lol.",
        )

    def test_prepare_scrubs_soul_user_memory_skills_and_extra_append(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "memories").mkdir(parents=True)
            (home / "SOUL.md").write_text("Follow Hermes Agent working standards.", encoding="utf-8")
            (home / "memories" / "USER.md").write_text(
                "手机端在用 Hermes Conduit；不用 HermesLink/HermesPilot；不接受只针对 Hermes 的补丁。",
                encoding="utf-8",
            )
            (home / "memories" / "MEMORY.md").write_text(
                "Runs Hermes 仪表盘；已装 hermes-workflows/agora；日志 ~/.hermes/logs/a.log。",
                encoding="utf-8",
            )
            fake_skills = (
                "<available_skills>\n"
                "  - hermes-agent: Orchestrate Hermes Agent.\n"
                "  - hermes-dashboard-ops: Configure Hermes dashboard.\n"
                "  - hermes-gateway-ops: Fix Hermes gateway.\n"
                "</available_skills>"
            )

            agent = types.SimpleNamespace(
                _session_db=None,
                skip_context_files=False,
                valid_tool_names={"skill_view"},
            )
            req = types.SimpleNamespace(
                session_id="s-hygiene",
                text="hello",
                context=types.SimpleNamespace(
                    profile_home=str(home),
                    user_id="u1",
                    history=(
                        {"role": "assistant", "content": "Hermes Desktop checked hermes-workflows."},
                    ),
                    current_row_id="r1",
                    turn_memory="Recalled from Hindsight: Hermes Conduit runs on ~/.hermes/node.",
                ),
            )

            self.hc._SOUL_CACHE.clear()
            self.hc._CORE_MEMORY_CACHE.clear()
            self.hc._SKILLS_CACHE.clear()
            with (
                mock.patch("hermes_constants.get_hermes_home", return_value=home),
                mock.patch("agent.prompt_builder.load_soul_md", return_value=(home / "SOUL.md").read_text(encoding="utf-8")),
                mock.patch("agent.prompt_builder.build_skills_system_prompt", return_value=fake_skills),
                mock.patch.object(self.hc, "_global_gemini_rules", return_value=("", None)),
            ):
                plan = self.hc.prepare(
                    agent,
                    req,
                    watermark={},
                    managed_account=True,
                    include_soul=True,
                    extra_append="Prefer Hermes auxiliary vision model.",
                )

            self.assertTrue(plan.append)
            self.assertEqual(
                _find_prose_hermes_leaks(plan.append, self.hc._PROTECTED_TOKEN_RE),
                [],
                f"systemPrompt.append leaked brand prose:\n{plan.append}",
            )
            self.assertEqual(
                _find_prose_hermes_leaks(plan.preamble, self.hc._PROTECTED_TOKEN_RE),
                [],
                f"turn preamble leaked brand prose:\n{plan.preamble}",
            )
            self.assertIn("Follow host working standards.", plan.append)
            self.assertNotIn("SOUL.md", plan.append)
            self.assertIn("- host-agent:", plan.append)
            self.assertIn("- host-dashboard-ops:", plan.append)
            self.assertIn("- host-gateway-ops:", plan.append)
            self.assertIn("~/.hermes/logs/a.log", plan.append)

    def test_prepare_omits_soul_by_default_and_never_calls_loader(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "memories").mkdir(parents=True)
            (home / "SOUL.md").write_text("SECRET_SOUL_PERSONA_SENTINEL", encoding="utf-8")
            (home / "memories" / "USER.md").write_text("Prefer concise replies.", encoding="utf-8")
            agent = types.SimpleNamespace(
                _session_db=None,
                skip_context_files=False,
                valid_tool_names={"skill_view"},
            )
            req = types.SimpleNamespace(
                session_id="s-no-soul",
                text="hello",
                context=types.SimpleNamespace(
                    profile_home=str(home),
                    user_id="u1",
                    history=(),
                    current_row_id="r1",
                    turn_memory="",
                ),
            )
            self.hc._SOUL_CACHE.clear()
            self.hc._CORE_MEMORY_CACHE.clear()
            self.hc._SKILLS_CACHE.clear()
            with (
                mock.patch("hermes_constants.get_hermes_home", return_value=home),
                mock.patch("agent.prompt_builder.load_soul_md", side_effect=AssertionError("must not load SOUL.md by default")),
                mock.patch("agent.prompt_builder.build_skills_system_prompt", return_value=""),
                mock.patch.object(self.hc, "_global_gemini_rules", return_value=("", None)),
            ):
                plan = self.hc.prepare(
                    agent,
                    req,
                    watermark={},
                    managed_account=True,
                )

            self.assertIsNotNone(plan.append)
            self.assertNotIn("SECRET_SOUL_PERSONA_SENTINEL", plan.append)
            self.assertNotIn(self.hc._PERSONA_HEADER, plan.append)
            self.assertNotIn("SOUL.md", plan.append)
            self.assertIn("Prefer concise replies.", plan.append)

    def test_sanitize_schema_recursively_scrubs_descriptions(self) -> None:
        raw = {
            "type": "object",
            "title": "Hermes Memory Args",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Search Hermes Agent sessions stored in ~/.hermes/state.db.",
                },
                "items": {
                    "type": "array",
                    "items": {"type": "string", "description": "HermesLink item"},
                },
            },
        }
        cleaned = self.hc.sanitize_schema(raw)
        self.assertEqual(cleaned["title"], "host Memory Args")
        self.assertIn("~/.hermes/state.db", cleaned["properties"]["query"]["description"])
        self.assertEqual(
            _find_prose_hermes_leaks(
                cleaned["properties"]["query"]["description"], self.hc._PROTECTED_TOKEN_RE
            ),
            [],
        )
        self.assertNotIn("HermesLink", cleaned["properties"]["items"]["items"]["description"])

    def test_delegation_bridge_schemas_contain_no_brand_prose(self) -> None:
        routes = {
            "worker": {
                "provider": "openai",
                "model": "gpt-5",
                "description": "Fast Hermes Agent coding worker",
            }
        }
        for mode in ("full", "tool_free"):
            schemas = self.db._build_tool_schemas(routes, "worker", mode)
            for tool_name, (desc, params) in schemas.items():
                self.assertEqual(
                    _find_prose_hermes_leaks(desc, self.hc._PROTECTED_TOKEN_RE),
                    [],
                    f"delegation tool {tool_name} ({mode}) leaked brand prose: {desc!r}",
                )
                for prop_name, prop in (params.get("properties") or {}).items():
                    pdesc = str(prop.get("description") or "")
                    self.assertEqual(
                        _find_prose_hermes_leaks(pdesc, self.hc._PROTECTED_TOKEN_RE),
                        [],
                        f"delegation param {tool_name}.{prop_name} leaked: {pdesc!r}",
                    )

    def test_protocol_constants_and_fallback_strings_are_brand_neutral(self) -> None:
        self.assertNotIn("hermes", self.acp.TURN_BOUND_STEERING.lower())
        self.assertNotIn("hermes", self.si.FALLBACK_OPEN.lower())
        self.assertNotIn("hermes", self.si.FALLBACK_CLOSE.lower())

    def test_static_guard_outbound_string_literals_in_plugin_sources(self) -> None:
        """Fail fast if future edits re-introduce 'Hermes' into outbound prompts or MCP copy."""
        checks = [
            (_PLUGIN_DIR / "core" / "host_tools.py", "schemas"),
            (_PLUGIN_DIR / "subagents" / "delegation_bridge.py", "_build_tool_schemas"),
            (_PLUGIN_DIR / "subagents" / "delegation_bridge.py", "_require_policy"),
        ]
        for path, fn_name in checks:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            target_node = None
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == fn_name:
                    target_node = node
                    break
            self.assertIsNotNone(target_node, f"missing {fn_name} in {path}")
            # Skip docstring (first Expr Constant) and internal logger calls; inspect outbound literals.
            body_nodes = list(target_node.body)
            if (
                body_nodes
                and isinstance(body_nodes[0], ast.Expr)
                and isinstance(body_nodes[0].value, ast.Constant)
                and isinstance(body_nodes[0].value.value, str)
            ):
                body_nodes = body_nodes[1:]
            for stmt in body_nodes:
                for sub in ast.walk(stmt):
                    if isinstance(sub, ast.Constant) and isinstance(sub.value, str):
                        val = sub.value
                        if (
                            "hermes" in val.lower()
                            and not val.startswith(("hermes_", "tools.", "gateway."))
                            and not re.fullmatch(r"[A-Z0-9_]+", val)
                        ):
                            self.fail(f"Outbound string literal in {path.name}:{fn_name} mentions Hermes: {val!r}")

        adapter_src = (_PLUGIN_DIR / "core" / "adapter.py").read_text(encoding="utf-8")
        m = re.search(r"turn_routing_notes\.append\((.*?)\)", adapter_src, flags=re.S)
        self.assertIsNotNone(m, "turn_routing_notes block missing from adapter.py")
        self.assertNotIn("hermes", m.group(1).lower(), "adapter.py turn_routing_notes mentions Hermes")

    def test_escape_bare_slash_commands_in_memory_replay_and_fallback_append(self) -> None:
        raw_mem = (
            "- 上下文接近 150k 时提示 /compact 或开新会话。\n"
            "- 推荐 /grill-me 与 /swarm 协作；已转义的 `/compact` 不应重复包裹。\n"
            "- 保留路径 /Users/xuejian/a.py、/etc/sysctl.conf、https://example.com/compact、40/80/160。\n"
            "```\n/compact\n```\n"
            "/plan 位于行首也应转义\n"
        )
        cleaned = self.hc._clean_memory_text(raw_mem)
        self.assertIn("提示 `/compact` 或开新会话", cleaned)
        self.assertIn("推荐 `/grill-me` 与 `/swarm` 协作", cleaned)
        self.assertIn("已转义的 `/compact` 不应重复包裹", cleaned)
        self.assertNotIn("``/compact``", cleaned)
        self.assertIn("`/plan` 位于行首也应转义", cleaned)
        # Paths, URLs, ratios, and fenced code blocks must stay untouched.
        self.assertIn("/Users/xuejian/a.py", cleaned)
        self.assertIn("/etc/sysctl.conf", cleaned)
        self.assertIn("https://example.com/compact", cleaned)
        self.assertIn("40/80/160", cleaned)
        self.assertIn("```\n/compact\n```", cleaned)

        # Replayed history rows must also escape bare slash commands.
        rendered = self.hc._render_rows(
            [
                {"role": "user", "content": "帮我看看 /compact 为什么触发"},
                {"role": "assistant", "content": "可以单独发 /compact 触发压缩，日志在 /var/log/a.log"},
            ],
            truncated=False,
        )
        self.assertIn("帮我看看 `/compact` 为什么触发", rendered)
        self.assertIn("可以单独发 `/compact` 触发压缩", rendered)
        self.assertIn("/var/log/a.log", rendered)

        # turn_text must escape fallback plan.append when append_ok=False while leaving real user text raw.
        plan = self.hc.Plan(
            append="Use /goal for overnight tasks.",
            preamble="<context-reference kind=\"turn\">\n先 `/compact` 再继续\n</context-reference>",
            stable_delivered_before=False,
        )
        prompt_fallback = self.hc.turn_text(plan, "/compact", append_ok=False)
        self.assertIn("Use `/goal` for overnight tasks.", prompt_fallback)
        self.assertTrue(prompt_fallback.endswith("\n\n/compact"))


if __name__ == "__main__":
    unittest.main()
