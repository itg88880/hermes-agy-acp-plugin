"""Private loopback MCP server for one turn's host-tool scope.

A near-copy of ``delegation_transport`` on purpose, not a shared one: that module serves a static
schema dict and derives its annotations from a name table, while this one serves a list computed
per request from the live turn (``Scope.schemas``), and the two bridges must be able to differ
without either editing the other. Same hardening: loopback only, exact ``Host``, an optional exact
``Origin``, one random bearer, stateless JSON responses, bounded body, bounded concurrency, and a
private daemon thread that never outlives the ``with`` block.

Nothing is registered in Hermes' tool registry: the MCP session lives exactly as long as the turn
that asked for it.
"""

from __future__ import annotations

from contextlib import asynccontextmanager, contextmanager, suppress
import hmac
import logging
import secrets
import socket
from threading import Event, Thread

logger = logging.getLogger(__name__)

#: One request body (tool name + arguments). Generous for a skill name or a search query, far
#: below anything an ACP frame would carry.
_MAX_BODY = 32_768


@contextmanager
def open_host_tools_mcp(schemas, handle_call, *, name: str = "host_tools", bearer_provider=None):
    """Serve *handle_call* over Streamable HTTP on loopback; yields the ACP MCP descriptor.

    ``schemas()`` is called on every ``tools/list`` so a revocation or a toolset change is visible
    without a new handshake. ``handle_call(name, arguments)`` returns the dict from
    ``Scope.call``: ``{"error": ...}`` sets ``isError``.
    """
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
        tools = await anyio.to_thread.run_sync(schemas)
        return types.ListToolsResult(tools=[types.Tool.model_validate(tool) for tool in tools or ()])

    async def call_tool(_ctx, params):
        data = await anyio.to_thread.run_sync(handle_call, params.name,
                                              {} if params.arguments is None else params.arguments)
        # A plain result crosses as its own text, not as a JSON wrapper around one key: the model
        # on the other side reads prose. Refusals keep the code so a caller can branch on it.
        text = data.get("content") if "content" in data else f"{data.get('error', 'ERROR')}: {data.get('message', '')}".strip()
        return types.CallToolResult.model_validate({
            "content": [{"type": "text", "text": str(text)}],
            "isError": "error" in data,
        })

    mcp = Server(name, version="0.1", on_list_tools=list_tools, on_call_tool=call_tool)
    manager = StreamableHTTPSessionManager(mcp, stateless=True, json_response=True,
                                           max_request_body_size=_MAX_BODY)
    started = Event()

    @asynccontextmanager
    async def lifespan(_app):
        async with manager.run():
            started.set()
            yield

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    close_listener = True
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        authority = f"127.0.0.1:{listener.getsockname()[1]}"
        origin = f"http://{authority}"
        static_bearer = "Bearer " + secrets.token_urlsafe(32)

        async def serve(scope, receive, send):
            request = Request(scope, receive)
            expected = bearer_provider() if bearer_provider is not None else static_bearer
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
            proxy_headers=False, timeout_keep_alive=2, timeout_graceful_shutdown=3, limit_concurrency=8,
        ))
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, name="hermes-agy-hosttools", daemon=True)
        thread.start()
        try:
            if not started.wait(4) or not thread.is_alive():
                raise RuntimeError("The host tool bridge could not start its local MCP server.")
            initial_bearer = bearer_provider() if bearer_provider is not None else static_bearer
            if not isinstance(initial_bearer, str) or not initial_bearer:
                initial_bearer = static_bearer
            yield {"type": "http", "name": name, "url": f"{origin}/mcp",
                   "headers": [{"name": "Authorization", "value": initial_bearer}]}
        finally:
            server.should_exit = True
            thread.join(5)
            if thread.is_alive():
                close_listener = False
                logger.warning("host tool MCP server thread did not exit within 5s; leaving socket for daemon shutdown")
    finally:
        if close_listener:
            with suppress(OSError):
                listener.close()
