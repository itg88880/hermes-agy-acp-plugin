"""Repository-wide static AST, packaging, JS syntax, and Hermes host-symbol contract checks."""
from __future__ import annotations

import ast
import builtins
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import types
import unittest

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
HERMES_CANDIDATES = (
    Path(os.environ["HERMES_AGENT_ROOT"]) if os.environ.get("HERMES_AGENT_ROOT") else None,
    Path.home() / ".hermes" / "hermes-agent",
)


def _ensure_pkg_loaded() -> types.ModuleType:
    pkg_name = "agy_acp_spike_testpkg"
    if pkg_name not in sys.modules:
        pkg = types.ModuleType(pkg_name)
        pkg.__path__ = [str(PLUGIN_ROOT)]
        sys.modules[pkg_name] = pkg
    return sys.modules[pkg_name]


def _collect_undefined_names(py_path: Path) -> list[tuple[int, str]]:
    """Lightweight lexical scope checker to catch undefined global/local identifiers."""
    source = py_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(py_path))
    builtin_names = set(dir(builtins)) | {"__file__", "__name__", "__package__", "__doc__", "__spec__", "__path__", "__all__", "__annotations__"}

    def _bound_in_target(target: ast.AST, out: set[str]) -> None:
        if isinstance(target, ast.Name):
            out.add(target.id)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for elt in target.elts:
                _bound_in_target(elt, out)
        elif isinstance(target, ast.Starred):
            _bound_in_target(target.value, out)

    def _scan_scope(node: ast.AST, enclosing: set[str], is_class: bool = False) -> list[tuple[int, str]]:
        local_defs: set[str] = set()
        child_scopes: list[tuple[ast.AST, bool]] = []

        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            args = node.args
            for a in (*args.posonlyargs, *args.args, *args.kwonlyargs):
                local_defs.add(a.arg)
            if args.vararg:
                local_defs.add(args.vararg.arg)
            if args.kwarg:
                local_defs.add(args.kwarg.arg)
        if hasattr(node, "type_params"):
            for tp in getattr(node, "type_params", ()) or ():
                if hasattr(tp, "name"):
                    local_defs.add(tp.name)

        class DefCollector(ast.NodeVisitor):
            def visit_Name(self, n: ast.Name) -> None:
                if isinstance(n.ctx, (ast.Store, ast.Del)):
                    local_defs.add(n.id)

            def visit_Import(self, n: ast.Import) -> None:
                for alias in n.names:
                    local_defs.add((alias.asname or alias.name.split(".")[0]))

            def visit_ImportFrom(self, n: ast.ImportFrom) -> None:
                for alias in n.names:
                    if alias.name == "*":
                        local_defs.add("*")
                    else:
                        local_defs.add(alias.asname or alias.name)

            def visit_ExceptHandler(self, n: ast.ExceptHandler) -> None:
                if n.name:
                    local_defs.add(n.name)
                self.generic_visit(n)

            def visit_NamedExpr(self, n: ast.NamedExpr) -> None:
                _bound_in_target(n.target, local_defs)
                self.generic_visit(n)

            def visit_MatchAs(self, n: ast.MatchAs) -> None:
                if n.name:
                    local_defs.add(n.name)
                self.generic_visit(n)

            def visit_MatchStar(self, n: ast.MatchStar) -> None:
                if n.name:
                    local_defs.add(n.name)

            def visit_MatchMapping(self, n: ast.MatchMapping) -> None:
                if n.rest:
                    local_defs.add(n.rest)
                self.generic_visit(n)

            def visit_FunctionDef(self, n: ast.FunctionDef) -> None:
                local_defs.add(n.name)
                child_scopes.append((n, False))

            def visit_AsyncFunctionDef(self, n: ast.AsyncFunctionDef) -> None:
                local_defs.add(n.name)
                child_scopes.append((n, False))

            def visit_Lambda(self, n: ast.Lambda) -> None:
                child_scopes.append((n, False))

            def visit_ClassDef(self, n: ast.ClassDef) -> None:
                local_defs.add(n.name)
                child_scopes.append((n, True))

            def visit_ListComp(self, n: ast.ListComp) -> None:
                child_scopes.append((n, False))

            def visit_SetComp(self, n: ast.SetComp) -> None:
                child_scopes.append((n, False))

            def visit_DictComp(self, n: ast.DictComp) -> None:
                child_scopes.append((n, False))

            def visit_GeneratorExp(self, n: ast.GeneratorExp) -> None:
                child_scopes.append((n, False))

        collector = DefCollector()
        body = getattr(node, "body", None)
        if isinstance(body, list):
            for stmt in body:
                collector.visit(stmt)
        elif body is not None:
            collector.visit(body)

        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            comp_defs = set(enclosing)
            missing: list[tuple[int, str]] = []

            def _collect_walrus(expr: ast.AST) -> None:
                for sub in ast.walk(expr):
                    if isinstance(sub, ast.NamedExpr):
                        _bound_in_target(sub.target, comp_defs)

            for gen in node.generators:
                missing.extend(_check_expr(gen.iter, comp_defs))
                _collect_walrus(gen.iter)
                _bound_in_target(gen.target, comp_defs)
                for if_clause in gen.ifs:
                    missing.extend(_check_expr(if_clause, comp_defs))
                    _collect_walrus(if_clause)
            if isinstance(node, ast.DictComp):
                missing.extend(_check_expr(node.key, comp_defs))
                missing.extend(_check_expr(node.value, comp_defs))
            else:
                missing.extend(_check_expr(node.elt, comp_defs))
            return missing

        if "*" in local_defs:
            return []

        visible_here = enclosing | local_defs | builtin_names
        visible_for_children = enclosing | builtin_names if is_class else visible_here

        missing_here: list[tuple[int, str]] = []

        class LoadChecker(ast.NodeVisitor):
            def visit_Name(self, n: ast.Name) -> None:
                if isinstance(n.ctx, ast.Load) and n.id not in visible_here:
                    missing_here.append((n.lineno, n.id))

            def visit_FunctionDef(self, n: ast.FunctionDef) -> None:
                for dec in n.decorator_list:
                    self.visit(dec)
                for d in (*n.args.defaults, *(x for x in n.args.kw_defaults if x is not None)):
                    self.visit(d)

            def visit_AsyncFunctionDef(self, n: ast.AsyncFunctionDef) -> None:
                self.visit_FunctionDef(n)  # type: ignore[arg-type]

            def visit_Lambda(self, n: ast.Lambda) -> None:
                for d in (*n.args.defaults, *(x for x in n.args.kw_defaults if x is not None)):
                    self.visit(d)

            def visit_ClassDef(self, n: ast.ClassDef) -> None:
                for dec in n.decorator_list:
                    self.visit(dec)
                for b in n.bases:
                    self.visit(b)
                for kw in n.keywords:
                    self.visit(kw.value)

            def visit_Annotation(self, n: ast.AST) -> None:
                return

            def visit_arg(self, n: ast.arg) -> None:
                return

            def visit_AnnAssign(self, n: ast.AnnAssign) -> None:
                if n.value is not None:
                    self.visit(n.value)

            def visit_ListComp(self, n: ast.ListComp) -> None:
                return

            def visit_SetComp(self, n: ast.SetComp) -> None:
                return

            def visit_DictComp(self, n: ast.DictComp) -> None:
                return

            def visit_GeneratorExp(self, n: ast.GeneratorExp) -> None:
                return

        checker = LoadChecker()
        if isinstance(body, list):
            for stmt in body:
                checker.visit(stmt)
        elif body is not None:
            checker.visit(body)

        for child, child_is_cls in child_scopes:
            missing_here.extend(_scan_scope(child, visible_for_children, is_class=child_is_cls))
        return missing_here

    def _check_expr(expr: ast.AST, scope_names: set[str]) -> list[tuple[int, str]]:
        wrapper = ast.Module(body=[ast.Expr(value=expr)], type_ignores=[])
        return _scan_scope(wrapper, scope_names, is_class=False)

    return _scan_scope(tree, set(), is_class=False)


class TestStaticAndContractGates(unittest.TestCase):
    def test_no_undefined_python_symbols(self) -> None:
        failures: dict[str, list[tuple[int, str]]] = {}
        for py_file in sorted(PLUGIN_ROOT.rglob("*.py")):
            if ".git" in py_file.parts or "__pycache__" in py_file.parts:
                continue
            undef = _collect_undefined_names(py_file)
            if undef:
                failures[str(py_file.relative_to(PLUGIN_ROOT))] = undef
        self.assertEqual(failures, {}, f"Undefined symbols detected: {failures}")

    def test_manifest_and_plugin_yaml_alignment(self) -> None:
        manifest = json.loads((PLUGIN_ROOT / "dashboard" / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest.get("name"), "agy-acp-spike")
        self.assertEqual(manifest.get("api"), "plugin_api.py")
        yaml_lines = {}
        for line in (PLUGIN_ROOT / "plugin.yaml").read_text(encoding="utf-8").splitlines():
            if ":" in line and not line.lstrip().startswith("#"):
                k, v = line.split(":", 1)
                yaml_lines[k.strip()] = v.strip()
        self.assertEqual(yaml_lines.get("name"), "agy-acp-spike")
        self.assertEqual(yaml_lines.get("kind"), "model-provider")
        self.assertRegex(yaml_lines.get("version", ""), r"^\d+\.\d+\.\d+$")

    def test_desktop_plugin_js_syntax(self) -> None:
        node = shutil.which("node") or str(Path.home() / ".hermes" / "node" / "bin" / "node")
        if not Path(node).is_file():
            self.skipTest("node binary not available")
        proc = subprocess.run(
            [node, "--check", str(PLUGIN_ROOT / "desktop" / "plugin.js")],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_hermes_host_target_specs_contract(self) -> None:
        hermes_root = next((p for p in HERMES_CANDIDATES if p is not None and (p / "hermes_cli").is_dir()), None)
        if hermes_root is None:
            self.skipTest("Local hermes-agent checkout not present")
        if str(hermes_root) not in sys.path:
            sys.path.insert(0, str(hermes_root))
        try:
            import hermes_bootstrap  # noqa: F401
        except Exception:
            pass
        _ensure_pkg_loaded()
        import importlib
        host_shim = importlib.import_module("agy_acp_spike_testpkg.core.host_shim")
        specs = getattr(host_shim, "_TARGET_SPECS", {})
        self.assertGreaterEqual(len(specs), 18)
        missing: dict[str, list[str]] = {}
        for mod_name, (req_attrs, _hook) in specs.items():
            mod = importlib.import_module(mod_name)
            absent = [attr for attr in req_attrs if not hasattr(mod, attr)]
            if absent:
                missing[mod_name] = absent
        self.assertEqual(missing, {}, f"Host target spec drift detected: {missing}")

    def test_executor_gate_contract_matches_live_hermes_tool_executor(self) -> None:
        hermes_root = next((p for p in HERMES_CANDIDATES if p is not None and (p / "hermes_cli").is_dir()), None)
        if hermes_root is None:
            self.skipTest("Local hermes-agent checkout not present")
        if str(hermes_root) not in sys.path:
            sys.path.insert(0, str(hermes_root))
        import importlib
        importlib.import_module("agent.tool_executor")
        _ensure_pkg_loaded()
        host_tools = importlib.import_module("agy_acp_spike_testpkg.core.host_tools")
        ok, reason = host_tools.check_executor_gate_contract()
        self.assertTrue(ok, f"Executor gate contract drift: {reason}")

    def test_hermes_mcp_store_and_elicitation_contract(self) -> None:
        hermes_root = next((p for p in HERMES_CANDIDATES if p is not None and (p / "hermes_cli").is_dir()), None)
        if hermes_root is None:
            self.skipTest("Local hermes-agent checkout not present")
        if str(hermes_root) not in sys.path:
            sys.path.insert(0, str(hermes_root))
        import importlib
        mcp_models = importlib.import_module("tools.mcp.models")
        mcp_schema = importlib.import_module("tools.mcp.schema")
        mcp_elicitation = importlib.import_module("tools.mcp.elicitation")
        store = mcp_models.get_runtime_store()
        for attr in ("lock", "tool_server_names", "tool_read_only_hints", "trust_levels"):
            self.assertTrue(hasattr(store, attr), f"MCP runtime store missing {attr}")
        self.assertTrue(callable(getattr(mcp_models, "_resolve_server_key", None)))
        self.assertTrue(callable(getattr(mcp_schema, "mcp_prefixed_tool_name", None)))
        self.assertTrue(callable(getattr(mcp_elicitation, "ask_form", None)))


if __name__ == "__main__":
    unittest.main()
