"""Private MCP Streamable HTTP transport; no Hermes tools are registered globally."""

from __future__ import annotations

from collections.abc import Callable
import json
from threading import Event, Thread

from ..core.host_tools_transport import open_loopback_mcp


def _tool_entries(schemas) -> list[dict]:
    current = schemas() if callable(schemas) else schemas
    return [
        {
            "name": tool_name,
            "description": description,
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
        format_result=lambda data: json.dumps(data, ensure_ascii=False),
        thread_cls=Thread,
        event_cls=Event,
    )
