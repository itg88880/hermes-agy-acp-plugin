"""Private MCP Streamable HTTP transport; no Hermes tools are registered globally."""

from __future__ import annotations

from collections.abc import Callable
from threading import Event, Thread

from ..core.host_tools_transport import open_loopback_mcp
from ..core.result_budget import result_json, utf8_size

_MAX_TOOL_DESC_BYTES = 1350


def _cap_desc(text: str, max_bytes: int = _MAX_TOOL_DESC_BYTES) -> str:
    if utf8_size(text) <= max_bytes:
        return text
    suffix = "…"
    budget = max(0, max_bytes - utf8_size(suffix))
    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if utf8_size(text[:mid]) <= budget:
            lo = mid
        else:
            hi = mid - 1
    return text[:lo] + suffix if budget > 0 else ""


def _tool_entries(schemas) -> list[dict]:
    current = schemas() if callable(schemas) else schemas
    return [
        {
            "name": tool_name,
            "description": _cap_desc(str(description or "")),
            "inputSchema": schema,
            "annotations": {
                "readOnlyHint": tool_name in {"delegate_result", "workspace_list", "workspace_read"},
                "destructiveHint": tool_name == "workspace_write",
                "idempotentHint": tool_name not in {"workspace_write", "workspace_test"},
            },
        }
        for tool_name, (description, schema) in current.items()
    ]


def open_mcp(schemas, handle_call, *, name="delegation_bridge", auth_token: Callable[[], str] | None = None):
    """Serve delegation tools over Streamable HTTP on loopback; yields the ACP MCP descriptor."""
    return open_loopback_mcp(
        lambda: _tool_entries(schemas),
        handle_call,
        name=name,
        bearer_provider=auth_token if callable(auth_token) else None,
        max_body=131_072,
        limit_concurrency=16,
        thread_name="hermes-agy-mcp",
        start_error="ACP delegation bridge could not start its local MCP server.",
        format_result=result_json,
        thread_cls=Thread,
        event_cls=Event,
    )
