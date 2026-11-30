"""Private MCP Streamable HTTP transport; no Hermes tools are registered globally."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import asynccontextmanager, contextmanager
import hmac
import json
import secrets
import socket
from threading import Event, Thread


@contextmanager
def open_mcp(schemas, handle_call, *, name='delegation_bridge', auth_token: Callable[[], str] | None = None):
    import anyio
    from mcp import types
    from mcp.server.lowlevel import Server
    from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import Response
    from starlette.routing import Mount
    import uvicorn

    async def list_tools(_ctx, _params):
        current = schemas() if callable(schemas) else schemas
        return types.ListToolsResult(tools=[
            types.Tool.model_validate({"name": tool_name, "description": description, "inputSchema": schema,
                                       "annotations": {"readOnlyHint": tool_name in {'delegate_result', 'workspace_list', 'workspace_read'},
                                                       "destructiveHint": tool_name == 'workspace_write',
                                                       "idempotentHint": tool_name not in {'workspace_write', 'workspace_test'}}})
            for tool_name, (description, schema) in current.items()
        ])

    async def call_tool(_ctx, params):
        data = await anyio.to_thread.run_sync(handle_call, params.name,
                                              {} if params.arguments is None else params.arguments)
        return types.CallToolResult.model_validate({
            "content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}],
            "isError": "error" in data,
        })

    mcp = Server(name, version="0.1", on_list_tools=list_tools, on_call_tool=call_tool)
    manager = StreamableHTTPSessionManager(mcp, stateless=True, json_response=True, max_request_body_size=131_072)
    started = Event()

    @asynccontextmanager
    async def lifespan(_app):
        async with manager.run():
            started.set()
            yield

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    thread = None
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        authority = f"127.0.0.1:{listener.getsockname()[1]}"
        origin = f"http://{authority}"
        default_bearer = "Bearer " + secrets.token_urlsafe(32)
        expected_bearer = auth_token if callable(auth_token) else (lambda: default_bearer)

        async def serve(scope, receive, send):
            request = Request(scope, receive)
            expected = expected_bearer()
            if scope.get("path") != "/mcp":
                response = Response(status_code=404)
            elif (request.headers.getlist("host") != [authority]
                  or request.headers.getlist("origin") not in ([], [origin])):
                response = Response(status_code=403)
            elif (not isinstance(expected, str) or not expected
                  or len(auth := request.headers.getlist("authorization")) != 1
                  or not hmac.compare_digest(auth[0].encode("latin-1"), expected.encode("ascii"))):
                response = Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
            else:
                await manager.handle_request(scope, receive, send)
                return
            await response(scope, receive, send)

        app = Starlette(routes=[Mount("/", app=serve)], lifespan=lifespan)
        server = uvicorn.Server(uvicorn.Config(
            app, log_level="error", access_log=False, log_config=None, lifespan="on", ws="none",
            proxy_headers=False, timeout_keep_alive=2, timeout_graceful_shutdown=3, limit_concurrency=16,
        ))
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, name="hermes-agy-mcp", daemon=True)
        thread.start()
        if not started.wait(4) or not thread.is_alive():
            raise RuntimeError("ACP delegation bridge could not start its local MCP server.")
        yield {"type": "http", "name": name, "url": f"{origin}/mcp",
               "headers": [{"name": "Authorization", "value": expected_bearer()}]}
    finally:
        if thread is not None:
            server.should_exit = True
            thread.join(5)
        if thread is None or not thread.is_alive():
            try:
                listener.close()
            except OSError:
                pass
