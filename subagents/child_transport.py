"""One disposable, text-only ACP connection to the reviewed official macOS CLI."""

from contextlib import ExitStack, contextmanager
import hmac
import http.client
import http.server
import io
import json
import logging
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
from typing import cast

logger = logging.getLogger(__name__)

try:
    from agent import secret_scope
except ImportError as _exc:
    secret_scope = None  # type: ignore[assignment]
    _SECRET_SCOPE_IMPORT_ERROR: ImportError | None = _exc
    logger.warning("agy acp: agent.secret_scope unavailable (%s); isolated child workspace disabled", _exc)
else:
    _SECRET_SCOPE_IMPORT_ERROR = None

from ..core.acp_client import Connection, RpcFailure


class ChildSetupError(RuntimeError):
    """An operator-actionable local failure whose message contains no upstream data."""


_SECRET = 'AGY_CHILD_GEMINI_API_KEY'
_SANDBOX = '/usr/bin/sandbox-exec'
_OFFICIAL_BINARY = '.gemini/bin/agy'  # relative to the OS account's home, never PATH/HOME
# Official Google-signed AGY CLI builds (Team ID EQHXZ8M8AV, identifier "cli").
_REQUIREMENT = ('anchor apple generic and certificate leaf[subject.OU] = "EQHXZ8M8AV" '
                'and identifier "cli"')
_AGENT = 'hermes-child-text'
_MCP_AGENT = 'hermes-child-workspace'
_WORKSPACE_OPERATIONS = ('list', 'read', 'write', 'test')
_WORKSPACE_TOOLS = frozenset(f'mcp_hermes_workspace_workspace_{name}' for name in _WORKSPACE_OPERATIONS)
_WORKSPACE_URL = re.compile(r'http://127\.0\.0\.1:([1-9][0-9]{3,4})/mcp\Z')
_ACP_ARGS = ('acp', f'--agent={_AGENT}', '--include-default-customizations=false',
             '--disable-telemetry')
_ALLOWED_PROMPT_META_KEYS = frozenset({'antigravity', 'hermes.agent/turnBoundSteering'})
_CONFIG_ID_RE = re.compile(r'[A-Za-z0-9_.-]{1,64}\Z')
_AGENT_CONFIG = f'''---
name: {_AGENT}
description: Plain text only
mainAgent: true
subagent: false
excludeDefaultComponents: true
inheritMcp: false
inheritCustomizations: false
commandExecutionPolicy: 'off'
tools: []
mcpServers: []
---
Answer the request with text only. Do not call tools.
'''
_SETTINGS = {
    'modelProvider': 'gemini',
    'agentMode': '',
    'allowNonWorkspaceAccess': False,
    'disableSlashCommands': True,
    'permissions': {'deny': [f'{action}(*)' for action in
                             ('command', 'unsandboxed', 'mcp', 'read_file', 'write_file', 'read_url', 'execute_url')]},
}
_PROFILE = '''(version 1)
(deny default)
(allow sysctl-read)
(allow process-exec (literal (param "EXE")))
(allow file-read* file-map-executable (literal (param "EXE"))
    (subpath "/System/Library/Frameworks") (subpath "/System/Library/dyld") (subpath "/usr/lib"))
(allow file-read-data (literal "/"))
(allow file-read* (literal "/dev/null") (literal "/dev/random") (literal "/dev/urandom")
    (literal "/private/etc/hosts"))
(allow file-read* file-write* (subpath (param "ROOT")))
'''
_NETWORK = '''(allow network-bind network-inbound (local ip "localhost:*"))
(allow network-outbound (remote ip (param "RELAY")))
'''
# The official ACP front forks its pinned worker. The separate process-exec
# allowlist is unchanged; neither process may execute a shell or another binary.
_WORKSPACE_NETWORK = '''(allow process-fork)
(allow network-outbound (remote ip (param "MCP")))
'''
_MODEL_REQUEST = re.compile(r'/v1beta/models/([a-z0-9][a-z0-9.-]{0,100}):streamGenerateContent\?alt=sse\Z')
_LIMIT = 16 * 1024 * 1024


_VERIFIED_EXE_CACHE: tuple[str, str, int, int] | None = None


def _verified_executable():
    global _VERIFIED_EXE_CACHE
    if sys.platform != 'darwin' or not os.access(_SANDBOX, os.X_OK):
        raise ChildSetupError('AGY children require the macOS sandbox-exec runtime.')
    import pwd

    try:
        account = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve(strict=True)
        path = account / _OFFICIAL_BINARY
        st = path.stat()
        if path.resolve(strict=True) != path or not stat.S_ISREG(st.st_mode) or not os.access(path, os.X_OK):
            raise OSError
    except (OSError, KeyError, ValueError):
        raise ChildSetupError('Install a reviewed official AGY child build at ~/.gemini/bin/agy.') from None
    cache_key = (str(path), _REQUIREMENT, st.st_mtime_ns, st.st_size)
    if _VERIFIED_EXE_CACHE == cache_key:
        return path
    try:
        signed = subprocess.run(['/usr/bin/codesign', '--verify', '--strict', '-R=' + _REQUIREMENT, str(path)],
                                env={}, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=10, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise ChildSetupError('Could not verify the official AGY child executable.') from None
    if signed.returncode:
        raise ChildSetupError('The installed AGY is not a reviewed, signed child build.')
    _VERIFIED_EXE_CACHE = cache_key
    return path


def _workspace_descriptor(server):
    if server is None:
        return None, None
    invalid = 'AGY requires the host’s private hermes_workspace MCP descriptor.'
    if (type(server) is not dict or set(server) != {'type', 'name', 'url', 'headers'}
            or server['type'] != 'http' or server['name'] != 'hermes_workspace'
            or not isinstance(server['url'], str)):
        raise ChildSetupError(invalid)
    port = _WORKSPACE_URL.fullmatch(server['url'])
    headers = server['headers']
    if (not port or not 1024 <= int(port[1]) <= 65535 or type(headers) is not list or len(headers) != 1
            or type(headers[0]) is not dict or set(headers[0]) != {'name', 'value'}
            or headers[0]['name'] != 'Authorization' or not isinstance(headers[0]['value'], str)
            or not re.fullmatch(r'Bearer [A-Za-z0-9_-]{32,128}', headers[0]['value'])):
        raise ChildSetupError(invalid)
    return dict(server, headers=[dict(headers[0])]), int(port[1])


def _sandbox_argv(root, exe, *, relay_port=None, workspace_port=None, offline=False):
    argv = [_SANDBOX, '-D', f'ROOT={root}', '-D', f'EXE={exe}']
    if offline:
        return [*argv, '-p', _PROFILE, str(exe)]
    if type(relay_port) is not int or not 0 < relay_port <= 65535:
        raise ChildSetupError('The private AGY model relay is unavailable.')
    argv += ['-D', f'RELAY=localhost:{relay_port}']
    profile = _PROFILE + _NETWORK
    if workspace_port is not None:
        argv += ['-D', f'MCP=localhost:{workspace_port}']
        profile += _WORKSPACE_NETWORK
    return [*argv, '-p', profile, str(exe)]


def _private_state(root, workspace=False):
    root = root.resolve(strict=True)
    home, work, temp = (root / name for name in ('home', 'workspace', 'tmp'))
    for path in (home, work, temp):
        path.mkdir(mode=0o700)
    agent_config = home / f'.gemini/config/agents/{_MCP_AGENT if workspace else _AGENT}.md'
    settings = home / '.gemini/antigravity-cli/settings.json'
    config, prefs = _AGENT_CONFIG, _SETTINGS
    if workspace:
        config = (config.replace(_AGENT, _MCP_AGENT).replace('inheritMcp: false', 'inheritMcp: true')
                  .replace('Answer the request with text only. Do not call tools.',
                           'Use only the provided private workspace tools as needed.'))
        prefs = dict(_SETTINGS, permissions={
            'deny': [rule for rule in _SETTINGS['permissions']['deny'] if rule != 'mcp(*)'],
            'ask': [f'mcp(hermes_workspace/workspace_{name})' for name in _WORKSPACE_OPERATIONS],
        })
    for path, content in ((agent_config, config), (settings, json.dumps(prefs))):
        path.parent.mkdir(mode=0o700, parents=True)
        with path.open('x', encoding='utf-8') as file:
            file.write(content)
        path.chmod(0o600)
    return home, work, temp


def _connect_gemini():
    # The relay never uses a parent proxy, caller-selected host, redirect, or custom model URL.
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_verify_locations(cafile='/etc/ssl/cert.pem')  # no ambient CA or SSLKEYLOGFILE
    return http.client.HTTPSConnection('generativelanguage.googleapis.com', context=tls, timeout=10)


def _has_tool_result(value, tools=frozenset(), *, response=False):
    if isinstance(value, dict):
        for key, item in value.items():
            normalized = key.replace('_', '').lower()
            if normalized in ('executablecode', 'codeexecutionresult'):
                return True
            if normalized in ('functioncall', 'functionresponse'):
                if ((response and normalized != 'functioncall')
                        or not isinstance(item, dict) or not isinstance(item.get('name'), str)
                        or item['name'] not in tools):
                    return True
            if _has_tool_result(item, tools, response=response):
                return True
    return isinstance(value, list) and any(_has_tool_result(item, tools, response=response) for item in value)


def _text_request(raw, allowed=frozenset()):
    request = json.loads(raw)
    if not isinstance(request, dict):
        raise ValueError
    tools = request.pop('tools', [])
    # The actual pinned ACP CLI still injects its process-local manage_task even with a
    # selected empty agent; MCP adds its native resource tools. Strip those pinned
    # defaults; reject any other unexpected declaration before model inference.
    if not isinstance(tools, list):
        raise ValueError
    permitted = {}
    for group in tools:
        if (not isinstance(group, dict) or set(group) != {'functionDeclarations'}
                or not isinstance(group['functionDeclarations'], list)):
            raise ValueError
        for schema in group['functionDeclarations']:
            name = schema.get('name') if isinstance(schema, dict) else None
            if name == 'manage_task' or (allowed and name in ('list_resources', 'read_resource')):
                continue
            if not isinstance(name, str) or name not in allowed or name in permitted:
                raise ValueError
            permitted[name] = schema
    request.pop('toolConfig', None)
    if (set(request) - {'contents', 'generationConfig', 'systemInstruction', 'safetySettings'}
            or _has_tool_result(request, allowed)):
        raise ValueError
    if permitted:
        if frozenset(permitted) != allowed:
            raise ValueError
        request['tools'] = [{'functionDeclarations': list(permitted.values())}]
    return json.dumps(request).encode(), frozenset(permitted)


class _RelayServer(http.server.ThreadingHTTPServer):
    """A task-private URL; shutdown also interrupts any active Gemini stream."""

    def __init__(
        self,
        api_key,
        allowed,
        catalog_checked,
        *,
        allowed_model=None,
        max_requests=128,
        max_concurrency=8,
        max_total_bytes=64 * 1024 * 1024,
    ):
        self.api_key = api_key
        self.relay_token = secrets.token_hex(32)
        self.allowed = allowed
        self.catalog_checked = catalog_checked
        norm_model = allowed_model.strip() if isinstance(allowed_model, str) else ''
        if norm_model.startswith('models/'):
            norm_model = norm_model[len('models/'):]
        self.allowed_model = norm_model or None
        self.max_requests = int(max_requests)
        self.max_total_bytes = int(max_total_bytes)
        self.request_count = 0
        self.total_bytes = 0
        self.semaphore = threading.BoundedSemaphore(max(1, int(max_concurrency)))
        self.prefix = '/' + secrets.token_hex(32)
        self.lock = threading.Lock()
        self.upstreams: set[socket.socket] = set()
        self.stopping = False
        super().__init__(('127.0.0.1', 0), _RelayHandler)

    def handle_error(self, request, client_address):
        # No stdlib traceback with request data or authentication headers.
        pass

    def stop_streams(self):
        with self.lock:
            self.stopping = True
            self.api_key = ''
            self.relay_token = ''
            for sock in self.upstreams:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


class _RelayHandler(http.server.BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(10)
        super().setup()

    def log_message(self, format, *args):
        pass

    def do_POST(self):
        server = cast(_RelayServer, self.server)
        prefix, _, route = self.path[1:].partition('/')
        supplied = self.headers.get('x-goog-api-key', '').encode('latin-1')
        with server.lock:
            stopping = server.stopping
            relay_token = server.relay_token
            allowed_model = server.allowed_model
        m_route = _MODEL_REQUEST.fullmatch('/' + route)
        if (stopping
                or not relay_token
                or not hmac.compare_digest(('/' + prefix).encode('latin-1'), server.prefix.encode())
                or not hmac.compare_digest(supplied, relay_token.encode('latin-1'))
                or m_route is None
                or (allowed_model is not None and m_route.group(1) != allowed_model)):
            self.send_error(403)
            return
        if not server.semaphore.acquire(blocking=False):
            self.send_error(429)
            return
        conn = upstream = None
        try:
            with server.lock:
                if server.stopping:
                    self.send_error(403)
                    return
                if server.request_count >= server.max_requests or server.total_bytes >= server.max_total_bytes:
                    self.send_error(429)
                    return
                server.request_count += 1
            try:
                length = int(self.headers.get('Content-Length', ''))
                if not 0 < length <= _LIMIT or self.headers.get('Transfer-Encoding'):
                    raise ValueError
                raw = self.rfile.read(length)
                if len(raw) != length:
                    raise ValueError
                with server.lock:
                    if server.total_bytes + length > server.max_total_bytes:
                        self.send_error(429)
                        return
                    server.total_bytes += length
                body, declared = _text_request(raw, server.allowed)
                if declared and server.catalog_checked is not None:
                    server.catalog_checked.set()
            except (OSError, ValueError, RecursionError):
                self.send_error(400)
                return
            try:
                with server.lock:
                    if server.stopping or not server.api_key:
                        return
                    upstream_key = server.api_key
                conn = _connect_gemini()
                conn.connect()
                upstream = conn.sock
                assert upstream is not None
                with server.lock:
                    if server.stopping or not server.api_key:
                        return
                    upstream_key = server.api_key
                    # HTTPConnection can clear its sock on a close-delimited stream.
                    # Keep the actual socket so teardown can still interrupt the reader.
                    server.upstreams.add(upstream)
                upstream.settimeout(90)
                conn.request('POST', '/' + route, body=body,
                             headers={'Content-Type': 'application/json', 'x-goog-api-key': upstream_key})
                with conn.getresponse() as response:
                    if response.status != 200 or response.headers.get_content_type() != 'text/event-stream':
                        # Do not expose upstream error bodies, headers, redirects or credentials to ACP.
                        self.send_error(response.status if 400 <= response.status <= 599 else 502)
                        return
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/event-stream')
                    self.end_headers()
                    self._stream(response, declared, server)
            except (OSError, http.client.HTTPException, ValueError, RecursionError):
                # Closing a broken stream cannot supply additional input to the agent.
                return
            finally:
                if upstream is not None:
                    with server.lock:
                        server.upstreams.discard(upstream)
                if conn is not None:
                    conn.close()
        finally:
            server.semaphore.release()

    def _stream(self, response: io.BufferedIOBase, declared, server: _RelayServer):
        # Forward only complete independently validated Gemini SSE events. In this
        # pinned API dialect an event is a single data line followed by a blank line.
        event = None
        while line := response.readline(_LIMIT + 1):
            with server.lock:
                if server.stopping:
                    return
                if server.total_bytes + len(line) > server.max_total_bytes:
                    server.total_bytes = server.max_total_bytes
                    return
                server.total_bytes += len(line)
            if not line.strip():
                if event is not None:
                    self.wfile.write(event + b'\n')
                    event = None
            elif (event is None and line.startswith(b'data: ') and len(line) <= _LIMIT
                  and line.endswith(b'\n') and not _has_tool_result(json.loads(line[6:]), declared, response=True)):
                event = line
            else:
                return  # invalid event or unsolicited tool call; close the stream


@contextmanager
def _relay(
    api_key,
    allowed=frozenset(),
    catalog_checked=None,
    *,
    allowed_model=None,
    max_requests=128,
    max_concurrency=8,
    max_total_bytes=64 * 1024 * 1024,
):
    try:
        server = _RelayServer(
            api_key,
            allowed,
            catalog_checked,
            allowed_model=allowed_model,
            max_requests=max_requests,
            max_concurrency=max_concurrency,
            max_total_bytes=max_total_bytes,
        )
    except OSError:
        raise ChildSetupError('Could not open the private AGY model relay.') from None
    with server:
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        try:
            thread.start()
        except RuntimeError:
            raise ChildSetupError('Could not start the private AGY model relay.') from None
        try:
            yield server.server_port, f'http://127.0.0.1:{server.server_port}{server.prefix}/', server.relay_token
        finally:
            server.stop_streams()
            server.shutdown()
            thread.join()


def _valid_prompt_meta(meta):
    if not isinstance(meta, dict) or not meta or not set(meta).issubset(_ALLOWED_PROMPT_META_KEYS):
        return False
    for key, val in meta.items():
        if not isinstance(val, dict):
            return False
        if key == 'hermes.agent/turnBoundSteering':
            if set(val) != {'promptRequestId'} or type(val.get('promptRequestId')) is not int:
                return False
    return True


def _valid_resume_meta(meta):
    return isinstance(meta, dict) and bool(meta) and set(meta).issubset({'antigravity'}) and all(
        isinstance(v, dict) for v in meta.values()
    )


class _ChildConnection(Connection):
    def __init__(self, cwd, workspace_server, catalog_checked, *, expected_session_id=None):
        super().__init__(cwd)
        self._workspace = workspace_server
        self._catalog_checked = catalog_checked
        self._expected_session_id = expected_session_id
        self._session_id = None
        self._tools = {}
        self._session_started = False
        self._prompt_active = False
        self._prompt_finished = False
        self._closed = False

    def __enter__(self):
        # Spawn and cleanup are owned by the factory's context, not the general-purpose
        # Connection.__enter__ (which would use the daily login and optional MCP).
        return self

    def __exit__(self, *_):
        self._close_process()

    def _close_process(self):
        if self._closed:
            return
        self._closed = True
        process = self.proc
        assert process.stdin is not None and process.stdout is not None
        try:
            try:
                process.stdin.close()
            except OSError:
                pass
            try:
                process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                self._kill_group()
                process.wait(timeout=2)
        finally:
            if self._workspace:
                self._kill_group()  # the official front may have exited before its worker
            process.stdout.close()

    def _kill_group(self):
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def initialize(self):
        try:
            hello = super().initialize()
        except (OSError, EOFError):
            raise ChildSetupError('The official AGY could not start in its macOS sandbox.') from None
        if not isinstance(hello, dict) or hello.get('protocolVersion') != 1:
            raise ChildSetupError('The confined AGY did not negotiate ACP version 1.')
        return hello

    def request(self, method, params, **kwargs):
        if method == 'session/prompt':
            if self._prompt_active or self._prompt_finished:
                raise ValueError('The isolated ACP child has already received its root prompt')
            self._prompt_active = True
        try:
            reply = super().request(method, params, **kwargs)
            if method == 'session/new':
                self._session_id = reply['sessionId']
            elif method == 'session/resume':
                req_sid = params.get('sessionId') if isinstance(params, dict) else None
                resumed_sid = reply.get('sessionId', req_sid) if isinstance(reply, dict) else req_sid
                if not isinstance(resumed_sid, str) or resumed_sid != req_sid:
                    raise ValueError('The isolated ACP child resumed an unexpected session')
                self._session_id = resumed_sid
            if (method == 'session/prompt' and self._catalog_checked is not None
                    and reply.get('stopReason') != 'cancelled' and not self._catalog_checked.is_set()):
                raise ChildSetupError('AGY did not expose the four authorized workspace tools.')
            return reply
        except RpcFailure as exc:
            if method == 'session/new' and exc.code == -32000:
                raise ChildSetupError('AGY did not accept this profile’s dedicated Gemini API key.') from None
            raise
        finally:
            if method == 'session/prompt':
                self._prompt_active = False
                self._prompt_finished = True

    def send(self, obj):
        method, params = obj.get('method'), obj.get('params', {})
        servers = [self._workspace] if self._workspace else []
        if method == 'session/new':
            if self._session_started or params != {'cwd': self.cwd, 'mcpServers': servers}:
                raise ValueError('Invalid workspace or MCP for isolated ACP child')
            self._session_started = True
        elif method == 'session/resume':
            if not isinstance(params, dict) or self._session_started:
                raise ValueError('Invalid workspace or MCP for isolated ACP child')
            extra_keys = set(params) - {'cwd', 'mcpServers', 'sessionId'}
            if not {'cwd', 'mcpServers', 'sessionId'}.issubset(params) or (extra_keys and extra_keys != {'_meta'}):
                raise ValueError('Invalid session/resume parameters for isolated ACP child')
            if '_meta' in params and not _valid_resume_meta(params['_meta']):
                raise ValueError('Invalid session/resume metadata for isolated ACP child')
            if params.get('cwd') != self.cwd or params.get('mcpServers') != servers:
                raise ValueError('Invalid workspace or MCP for isolated ACP child')
            sid = params.get('sessionId')
            if (not isinstance(sid, str) or not sid or len(sid) > 512
                    or any(ch.isspace() for ch in sid)
                    or (self._expected_session_id is not None and sid != self._expected_session_id)
                    or (self._session_id is not None and sid != self._session_id)):
                raise ValueError('Invalid sessionId for isolated ACP child resume')
            self._session_started = True
            self._session_id = sid
        elif method == 'session/set_config_option':
            if (not self._session_started or not isinstance(params, dict)
                    or set(params) != {'sessionId', 'configId', 'value'}
                    or params.get('sessionId') != self._session_id
                    or not isinstance(params.get('configId'), str)
                    or not _CONFIG_ID_RE.fullmatch(params['configId'])
                    or not isinstance(params.get('value'), str)
                    or not params['value']
                    or len(params['value']) > 256):
                raise ValueError('Invalid session/set_config_option for isolated ACP child')
        elif method == 'session/prompt':
            if not isinstance(params, dict):
                raise ValueError('The isolated ACP child accepts only plain-text prompts without slash commands')
            extra_keys = set(params) - {'sessionId', 'prompt'}
            items = params.get('prompt')
            if (not self._session_started or not self._prompt_active
                    or not {'sessionId', 'prompt'}.issubset(params)
                    or (extra_keys and extra_keys != {'_meta'})
                    or (self._session_id is not None and params.get('sessionId') != self._session_id)
                    or ('_meta' in params and not _valid_prompt_meta(params['_meta']))
                    or not isinstance(items, list) or len(items) != 1
                    or not isinstance(items[0], dict) or set(items[0]) != {'type', 'text'}
                    or items[0]['type'] != 'text' or not isinstance(items[0]['text'], str)
                    or items[0]['text'].lstrip().startswith('/')):
                raise ValueError('The isolated ACP child accepts only plain-text prompts without slash commands')
        elif method in ('session/set_model', 'session/cancel'):
            if (self._session_id is not None and isinstance(params, dict)
                    and 'sessionId' in params and params.get('sessionId') != self._session_id):
                raise ValueError('Mismatched sessionId for isolated ACP child')
        elif method not in (None, 'initialize'):
            raise ValueError('Unsupported isolated ACP child method')
        super().send(obj)

    def receive(self):
        while msg := super().receive():
            method = msg.get('method')
            if not method:
                return msg  # response to a client-initiated request
            params = msg.get('params') or {}
            owned = self._prompt_active and self._session_id is not None and params.get('sessionId') == self._session_id
            if 'id' not in msg and method == 'session/update':
                update = params.get('update') or {}
                if update.get('sessionUpdate') in ('tool_call', 'tool_call_update') and not (owned and self._allowed_call(update)):
                    raise RuntimeError('Unexpected AGY child tool activity')
                return msg
            if method == 'session/request_permission' and 'id' in msg:
                options = [opt for opt in params.get('options') or [] if isinstance(opt, dict)
                           and opt.get('kind') in ('allow_once', 'reject_once') and isinstance(opt.get('optionId'), str)]
                if (owned and any(opt['kind'] == 'allow_once' for opt in options)
                        and len({opt['optionId'] for opt in options}) == len(options)
                        and self._allowed_call(params.get('toolCall') or {})):
                    params['options'] = options
                    return msg  # the host owns permission for this exact workspace tool
                super().send({'id': msg['id'], 'result': {'outcome': {'outcome': 'cancelled'}}})
            elif 'id' in msg:
                super().send({'id': msg['id'], 'error': {'code': -32601, 'message': 'Unavailable in isolated ACP'}})
        return None

    def _allowed_call(self, call):
        if not isinstance(call, dict):
            return False
        call_id, name = call.get('toolCallId'), call.get('name')
        if not self._workspace or not isinstance(call_id, str) or not call_id:
            return False
        previous = self._tools.get(call_id)
        if name is None:
            if previous is None:
                return False
            call['name'] = previous
            return True
        canonical = name
        if name == 'mcp_tool':
            raw = call.get('rawInput')
            if raw is None:
                raw = call.get('args')
            if raw is None:
                raw = call.get('arguments')
            if isinstance(raw, str):
                try:
                    raw = json.loads(raw)
                except ValueError:
                    raw = None
            if not isinstance(raw, dict) or raw.get('serverName') != 'hermes_workspace':
                return False
            tname = raw.get('toolName') or raw.get('ToolName') or raw.get('name') or raw.get('tool')
            if not isinstance(tname, str):
                return False
            canonical = 'mcp_hermes_workspace_' + tname
        if not isinstance(canonical, str) or canonical not in _WORKSPACE_TOOLS or (previous is not None and previous != canonical):
            return False
        if previous is None:
            if len(self._tools) >= 2048:
                return False
            self._tools[call_id] = canonical
        return True


@contextmanager
def child_workspace(*, workspace_server=None, workspace_names=None, session_id=None, model=None):
    """Yield the isolated cwd and single-use ``acp_client.chat_turn`` factory.

    In workspace mode the host holds the MCP service open for this context,
    passes its original descriptor as the sole ``mcp_servers`` entry, and owns
    the ``on_permission`` callback for the four authorized workspace tools.
    """
    workspace_server, workspace_port = _workspace_descriptor(workspace_server)
    workspace = workspace_server is not None
    allowed = _WORKSPACE_TOOLS if workspace else frozenset()
    if workspace_names is not None:
        if not workspace or not isinstance(workspace_names, frozenset):
            raise ChildSetupError('Invalid task workspace grant.')
        selected = frozenset('mcp_hermes_workspace_' + name for name in workspace_names)
        if not selected or not selected.issubset(allowed):
            raise ChildSetupError('Invalid task workspace tool names.')
        allowed = selected
    if secret_scope is None:
        logger.warning("agy acp: agent.secret_scope unavailable (%s); refusing isolated child workspace",
                       _SECRET_SCOPE_IMPORT_ERROR)
        raise ChildSetupError("Host secret_scope API is unavailable; isolated AGY child workspace is disabled.")
    scope = secret_scope.current_secret_scope()
    scoped_value = scope.get(_SECRET) if scope is not None else None
    api_key = secret_scope.get_secret(_SECRET) if isinstance(scoped_value, str) else None
    if api_key != scoped_value:
        api_key = None
    if not isinstance(api_key, str) or not api_key.isascii() or not api_key or not all('!' <= c <= '~' for c in api_key):
        raise ChildSetupError(f'Configure {_SECRET} in the current Hermes profile.')
    exe = _verified_executable()
    with ExitStack() as task:
        try:
            root = Path(task.enter_context(tempfile.TemporaryDirectory(prefix='hermes-agy-child-')))
            home, work, temp = _private_state(root, workspace)
        except OSError:
            raise ChildSetupError('Could not create a private HOME and workspace for the AGY child.') from None
        cwd = str(work)
        active, opened = True, False

        @contextmanager
        def launch():
            nonlocal api_key
            if not active:
                raise ChildSetupError('The isolated AGY child workspace is closed.')
            with ExitStack() as lifetime:
                checked = threading.Event() if workspace else None
                port, url, relay_token = lifetime.enter_context(
                    _relay(api_key, allowed, checked, allowed_model=model)
                )
                args = [*_sandbox_argv(home.parent, exe, relay_port=port, workspace_port=workspace_port), *_ACP_ARGS]
                if workspace:
                    args[args.index(f'--agent={_AGENT}')] = f'--agent={_MCP_AGENT}'
                    args.append('--process-per-session')
                env = {'HOME': str(home), 'CFFIXED_USER_HOME': str(home), 'TMPDIR': str(temp),
                       'PATH': '', 'GODEBUG': 'netdns=go', 'GEMINI_API_KEY': relay_token, 'GOOGLE_GEMINI_BASE_URL': url}
                client = _ChildConnection(cwd, workspace_server, checked, expected_session_id=session_id)
                try:
                    client.proc = subprocess.Popen(args, cwd=cwd, env=env, stdin=subprocess.PIPE,
                                                   stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                                   close_fds=True, start_new_session=True)
                except (OSError, ValueError):
                    raise ChildSetupError('Could not launch the official AGY inside its macOS sandbox.') from None
                finally:
                    api_key = None
                    env.clear()
                lifetime.callback(client._close_process)
                task.callback(lifetime.close)
                yield client

        def connect(path, *, full_access=False, managed_home=None, http_mcp=False):
            nonlocal opened
            if not active:
                raise ChildSetupError('The isolated AGY child workspace is closed.')
            if path != cwd or full_access or managed_home is not None or http_mcp is not workspace:
                raise ValueError('Invalid isolated ACP child workspace or host capabilities')
            if opened:
                raise ChildSetupError('The isolated AGY child connection is single-use.')
            opened = True
            return launch()

        try:
            yield cwd, connect
        finally:
            active = False
            api_key = None
