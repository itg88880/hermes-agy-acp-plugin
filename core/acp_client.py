"""Bounded stdio ACP client for the local, interactive Desktop spike (POSIX)."""
import atexit
import errno
import functools
import hashlib
from collections.abc import Mapping, Sequence
import importlib
import inspect
import json
import logging
import math
import os
import re
from pathlib import Path
import selectors
import shutil
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
import uuid
from urllib.parse import urlsplit


# Lab extension: reject a steer unless this exact prompt is still active. A bare
# concurrent session/prompt can become a new turn in an upstream completion race.
TURN_BOUND_STEERING = 'acp.ext/turnBoundSteering'
_STEER_NOT_ACTIVE = -32061
# The one client method a foreground human answers; its wait is not upstream work (_permission_wait).
logger = logging.getLogger(__name__)
_PERMISSION = 'session/request_permission'
_ELICITATION = 'elicitation/create'

DEFAULT_IDLE_TIMEOUT = None
DEFAULT_TOOL_IDLE_TIMEOUT = None
DEFAULT_TURN_TIMEOUT = None
DEFAULT_POOL_IDLE_TTL = 300.0
CANCEL_GRACE = 8.0
_MAX_POOL_ENTRIES = 8
_REAPER_POLL_S = 15.0

# Exact full-reply failure notices returned by Antigravity ACP dialect.
_VERIFICATION_NOTICE_RE = re.compile(
    r'\A(?:'
    r'\u26a0 Verification Required(?:: [^\n]*|\nVerify your account to continue\.?)?'
    r'|\u26a0 Verify your account to continue\.?'
    r'|Verify your account to continue\.'
    r')\Z'
)
_OFFICIAL_FAILURE_NOTICE_RE = re.compile(
    r'\A(?:'
    r'(?:\u26a0\s*)?UNAUTHENTICATED\s*(?:\(code\s*\d+\))?:[^\n]*'
    r'|\u26a0\s*agent executor error:[^\n]*'
    r'|\u26a0\s*Verification Required(?::[^\n]*|\nVerify your account to continue\.?)?'
    r'|\u26a0\s*Verify your account to continue\.?'
    r'|Verify your account to continue\.'
    r'|API key not valid\. Please pass a valid API key\.'
    r'|Agent execution error: failed to create Gemini client: [^\n]*'
    r'|Agent connection was lost and could not be re-established: Failed to rebuild agent: [\s\S]*'
    r'|\u26a0\s*RESOURCE_EXHAUSTED[^\n]*'
    r'|(?:Error:\s*)?RESOURCE_EXHAUSTED(?::[^\n]*|\s*\((?:code\s*)?\d+\)[^\n]*)'
    r'|(?:\u26a0\s*|Error:\s*)Quota exceeded[^\n]*'
    r'|Quota exceeded(?::[^\n]*|\s+for\s+this\s+model\.?)'
    r'|\u26a0\s*High traffic[^\n]*'
    r'|(?:\u26a0\s*|HTTP\s+)429(?:\s*(?::|Too Many Requests|Rate limit|RESOURCE_EXHAUSTED)[^\n]*)?'
    r'|429\s*(?::|Too Many Requests|Rate limit|RESOURCE_EXHAUSTED)[^\n]*'
    r'|(?:\u26a0\s*|Error:\s*)Rate limit[^\n]*'
    r'|Rate limit(?:\s*(?:exceeded|reached|hit|error)(?:\s*[:.!(\[]|\s*$)|:[^\n]*)'
    r'|(?:\u26a0\s*|Error:\s*)Too Many Requests[^\n]*'
    r'|Too Many Requests(?:\s*[:.!(\[][^\n]*|\s*$)'
    r'|\u26a0\s*Network(?:\s*(?:error|issue|connection|timeout|unavailable)[^\n]*|[:.][^\n]*)'
    r'|(?:\u26a0\s*|Error:\s*)?API error \(attempt \d+\)(?:\s*:[^\n]*|\s*$)'
    r'|(?:\u26a0\s*|Error:\s*)[Cc]onnection lost(?:\s*[:.!(\[][^\n]*|\s*$)'
    r'|[Cc]onnection lost(?::[^\n]*|\s*[.!(\[][^\n]*)'
    r')\Z'
)
# Exact prefixes held across chunk splits until they either complete a known official notice
# or diverge (at which point normal prose flushes immediately).
_OFFICIAL_SINGLE_LINE_PREFIXES = (
    '\u26a0 UNAUTHENTICATED (code 401):',
    'UNAUTHENTICATED (code 401):',
    'UNAUTHENTICATED:',
    '\u26a0 agent executor error:',
    '\u26a0 Verification Required:',
    'Agent execution error: failed to create Gemini client: ',
    '\u26a0 RESOURCE_EXHAUSTED',
    'Error: RESOURCE_EXHAUSTED',
    'RESOURCE_EXHAUSTED:',
    '\u26a0 Quota exceeded',
    'Error: Quota exceeded',
    'Quota exceeded:',
    'Quota exceeded for this model',
    '\u26a0 High traffic',
    '\u26a0 429',
    'HTTP 429',
    '429:',
    '429 Too Many Requests',
    '429 Rate limit',
    '429 RESOURCE_EXHAUSTED',
    '\u26a0 Rate limit',
    'Error: Rate limit',
    'Rate limit:',
    'Rate limit exceeded:',
    'Rate limit exceeded.',
    'Rate limit exceeded!',
    'Rate limit exceeded(',
    'Rate limit reached:',
    'Rate limit hit:',
    'Rate limit error:',
    '\u26a0 Too Many Requests',
    'Error: Too Many Requests',
    'Too Many Requests:',
    'Too Many Requests.',
    'Too Many Requests!',
    '\u26a0 Network error',
    '\u26a0 Network issue',
    '\u26a0 Network connection',
    '\u26a0 Network timeout',
    '\u26a0 Network unavailable',
    '\u26a0 Network:',
    '\u26a0 Connection lost',
    '\u26a0 connection lost',
    'Error: Connection lost',
    'Error: connection lost',
    'Connection lost:',
    'Connection lost.',
    'connection lost:',
    'connection lost.',
)
_OFFICIAL_MULTILINE_PREFIXES = (
    'Agent connection was lost and could not be re-established: Failed to rebuild agent: ',
)
_OFFICIAL_HOLD_PREFIXES = (
    '\u26a0 UNAUTHENTICATED (code 401): ',
    'UNAUTHENTICATED (code 401): ',
    'UNAUTHENTICATED: ',
    '\u26a0 agent executor error: ',
    '\u26a0 Verification Required\nVerify your account to continue.',
    '\u26a0 Verification Required: ',
    '\u26a0 Verify your account to continue.',
    'Verify your account to continue.',
    'API key not valid. Please pass a valid API key.',
    'Agent execution error: failed to create Gemini client: ',
    'Agent connection was lost and could not be re-established: Failed to rebuild agent: ',
    '\u26a0 RESOURCE_EXHAUSTED',
    'Error: RESOURCE_EXHAUSTED',
    'RESOURCE_EXHAUSTED:',
    'RESOURCE_EXHAUSTED (code ',
    '\u26a0 Quota exceeded',
    'Error: Quota exceeded',
    'Quota exceeded:',
    'Quota exceeded for this model.',
    '\u26a0 High traffic',
    '\u26a0 429',
    'HTTP 429',
    '429:',
    '429 Too Many Requests',
    '429 Rate limit',
    '429 RESOURCE_EXHAUSTED',
    '\u26a0 Rate limit',
    'Error: Rate limit',
    'Rate limit exceeded',
    'Rate limit reached',
    'Rate limit hit',
    'Rate limit error',
    'Rate limit:',
    '\u26a0 Too Many Requests',
    'Error: Too Many Requests',
    'Too Many Requests',
    '\u26a0 Network error',
    '\u26a0 Network issue',
    '\u26a0 Network connection',
    '\u26a0 Network timeout',
    '\u26a0 Network unavailable',
    '\u26a0 Network:',
    '\u26a0 API error (attempt ',
    'Error: API error (attempt ',
    'API error (attempt ',
    '\u26a0 Connection lost',
    '\u26a0 connection lost',
    'Error: Connection lost',
    'Error: connection lost',
    'Connection lost:',
    'Connection lost.',
    'connection lost:',
    'connection lost.',
)
_OFFICIAL_NOTICE_PREFIXES = _OFFICIAL_HOLD_PREFIXES
_VERIFICATION_REQUIRED_DIAG = (
    'Verification Required: AGY account requires Google verification (VALIDATION_REQUIRED).'
)
_OFFICIAL_NOTICE_DIAG_BY_CODE = {
    'verification_required': _VERIFICATION_REQUIRED_DIAG,
    'auth': 'AGY authentication failed (UNAUTHENTICATED / invalid API key).',
    'quota_exhausted': 'AGY quota exhausted (RESOURCE_EXHAUSTED).',
    'rate_limited': 'AGY rate limit / high traffic reached (HTTP 429).',
    'transient_network': 'AGY transient upstream/network error (connection lost or API retry failed).',
    'agent_error': 'AGY agent executor error.',
}


def _sanitize_official_notice_error(notice: str | None, err_code: str | None = None) -> str:
    """Map a matched official CLI error notice to a fixed, sanitized diagnostic message."""
    code = str(err_code or _classify_official_notice(notice) or 'agent_error').strip().lower()
    return _OFFICIAL_NOTICE_DIAG_BY_CODE.get(code, _OFFICIAL_NOTICE_DIAG_BY_CODE['agent_error'])


def _classify_official_notice(notice: str | None) -> str | None:
    """Classify a confirmed official ACP failure notice into a Stage-2 failover error_code."""
    s = str(notice or '').replace('\r\n', '\n').strip()
    if not s:
        return None
    low = s.lower()
    # Local HTTP proxy 407 ("Proxy verification required") must never be misclassified as account verification.
    if 'proxy' in low or re.search(r'(?<!\d)407(?!\d)', low):
        return 'transient_network'
    if _VERIFICATION_NOTICE_RE.fullmatch(s) or 'verification required' in low or 'verify your account' in low:
        return 'verification_required'
    if 'unauthenticated' in low or 'api key not valid' in low:
        return 'auth'
    if 'resource_exhausted' in low or 'quota exceeded' in low:
        return 'quota_exhausted'
    if 'high traffic' in low or 'rate limit' in low or 'too many requests' in low or re.search(r'(?<!\d)429(?!\d)', low):
        return 'rate_limited'
    if ('network' in low and s.startswith('\u26a0')) or 'api error (attempt' in low or 'connection lost' in low or 'connection was lost' in low:
        return 'transient_network'
    return 'agent_error'


classify_official_notice = _classify_official_notice


_ATTEMPT_PREFIX_HOLD_RE = re.compile(
    r'(?:\u26a0\s*|Error:\s*)?API error \(attempt (?:\d*(?:\)(?::[^\n]*)?)?)?'
)
_RESOURCE_CODE_HOLD_RE = re.compile(
    r'(?:Error:\s*)?RESOURCE_EXHAUSTED \((?:c(?:o(?:d(?:e(?:\s+\d*\)?)?)?)?)?|\d+\)?)(?:[^\n]*)?'
)


def _may_complete_official_notice(candidate: str) -> bool:
    """True while *candidate* is still a valid prefix or complete match of a known official notice."""
    s = candidate.replace('\r\n', '\n').lstrip()
    if not s:
        return True
    if any(p.startswith(s) for p in _OFFICIAL_HOLD_PREFIXES):
        return True
    if any(s.startswith(p) for p in _OFFICIAL_MULTILINE_PREFIXES):
        return True
    if '\n' not in s.rstrip('\r\n \t'):
        if _ATTEMPT_PREFIX_HOLD_RE.fullmatch(s) or _RESOURCE_CODE_HOLD_RE.fullmatch(s):
            return True
        if any(s.startswith(p) for p in _OFFICIAL_SINGLE_LINE_PREFIXES):
            return True
    stripped = s.strip()
    return bool(stripped and _OFFICIAL_FAILURE_NOTICE_RE.fullmatch(stripped))


def _refused_option(params):
    """The reject this card offers, or ``None`` (the answer then becomes ``cancelled``).

    A withheld approval is written as a refusal, never as silence: the agent keeps its own receipt.
    """
    return next((o.get('optionId') for o in params.get('options', [])
                 if isinstance(o, dict) and o.get('kind') == 'reject_once'), None)


def _select_option_items(opt):
    if not isinstance(opt, dict):
        return
    for entry in opt.get('options') or ():
        if not isinstance(entry, dict):
            continue
        val = entry.get('value')
        if isinstance(val, str) and val.strip():
            yield entry
        elif isinstance(entry.get('options'), list):
            yield from _select_option_items(entry)


def _select_option_values(opt):
    return [item['value'] for item in _select_option_items(opt)]


def _model_config_option(config_options):
    for opt in config_options or ():
        if isinstance(opt, dict) and opt.get('type', 'select') == 'select' and (
            opt.get('id') == 'model' or opt.get('category') == 'model'
        ):
            return opt
    return None


def _thought_config_option(config_options):
    for opt in config_options or ():
        if isinstance(opt, dict) and opt.get('type', 'select') == 'select' and (
            opt.get('category') == 'thought_level'
            or (opt.get('category') is None and opt.get('id') == 'thought_level')
        ):
            return opt
    return None


_EFFORT_LADDER = ('none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max')


def _match_declared_thought_level(requested, allowed):
    if not requested or not allowed:
        return None
    req = str(requested).strip()
    if not req:
        return None
    if req in allowed:
        return req
    folded = req.casefold()
    hits = [v for v in allowed if v.casefold() == folded]
    if len(hits) == 1:
        return hits[0]
    if folded in ('none', 'off', 'disabled'):
        for candidate in ('none', 'off', 'disabled'):
            hits = [v for v in allowed if v.casefold() == candidate]
            if len(hits) == 1:
                return hits[0]
    # Map generic Hermes effort settings (e.g. 'medium', 'xhigh', 'ultra') to the closest
    # tier this AGY model actually declares (e.g. ['low', 'high']) instead of failing the turn.
    alias = 'max' if folded == 'ultra' else ('none' if folded in ('off', 'disabled') else folded)
    if alias in _EFFORT_LADDER:
        req_idx = _EFFORT_LADDER.index(alias)
        ranked = []
        for v in allowed:
            vf = v.casefold()
            v_norm = 'none' if vf in ('off', 'disabled') else vf
            if v_norm in _EFFORT_LADDER:
                dist = abs(_EFFORT_LADDER.index(v_norm) - req_idx)
                # On ties (e.g. 'medium' between 'low' and 'high'), prefer higher capability.
                ranked.append((dist, -_EFFORT_LADDER.index(v_norm), v))
        if ranked:
            ranked.sort()
            return ranked[0][2]
    return None


_MODEL_TIER_SUFFIX = re.compile(r'^(.+)-(none|minimal|low|medium|high|xhigh|max)$')


def _explicit_model_tier(model, model_opt, listed_models, models_state):
    """Decode a selected full ID, not a guess for an unselected model."""
    match = _MODEL_TIER_SUFFIX.fullmatch(model or '')
    if match is None:
        return None, None
    family, tier = match.groups()
    if family in listed_models and model not in listed_models:
        return family, tier  # newer peers publish the family separately
    legacy = (models_state or {}).get('availableModels') or ()
    for entry in (*_select_option_items(model_opt), *legacy):
        if isinstance(entry, dict) and (entry.get('value') or entry.get('modelId')) == model:
            name = entry.get('name')
            label = re.search(r'\(([^()]+)\)$', name.strip()) if isinstance(name, str) else None
            if label is not None and label[1].casefold() == tier:
                return family, tier
    return None, None


def _explicit_thought_value(tier, thought_opt):
    options = list(_select_option_items(thought_opt))
    target = _match_declared_thought_level(tier, [item['value'] for item in options])
    if target is not None:
        return target
    # Some peers use an opaque option value. A unique official option name may map the
    # catalog suffix to it; always send the original value and the peer's own config ID.
    matches = {item['value'] for item in options if str(item.get('name') or '').strip().casefold() == tier}
    return next(iter(matches)) if len(matches) == 1 else None


_SIBLING_SUBPKG = {
    'account_runtime': 'accounts',
    'account_store': 'accounts',
    'account_usage': 'accounts',
    'catalog': 'accounts',
    'login': 'accounts',
    'quota_usage': 'accounts',
    'quota_windows': 'accounts',
    'activity': 'features',
    'media': 'features',
    'subagent_watch': 'subagents',
    'delegation_bridge': 'subagents',
    'relay_telemetry': 'core',
    'failover': 'accounts',
}


def _sibling(name):
    """Import sibling plugin module ``name`` across subpackages."""
    subpkg = _SIBLING_SUBPKG.get(name, 'core')
    if __package__:
        root_pkg = __package__.rsplit('.', 1)[0] if '.' in __package__ else __package__
        try:
            return importlib.import_module(f'{root_pkg}.{subpkg}.{name}')
        except ImportError:
            pass
    return importlib.import_module(f'{subpkg}.{name}')


def _optional_timeout(raw, default, *, floor=1.0):
    """Parse an optional timeout in seconds; ``0``, negative, ``inf``, or ``none``/``off`` disables the cap."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        return None if raw is False else default
    if isinstance(raw, str):
        folded = raw.strip().lower()
        if not folded:
            return default
        if folded in ('0', 'none', 'off', 'false', 'unlimited', 'inf', 'infinite'):
            return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(val) or val <= 0:
        return None
    return max(float(floor), val)


def _positive_float(raw, default, *, floor=1.0):
    if raw is None or isinstance(raw, bool):
        return float(default)
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return float(default)
    return max(float(floor), val) if val > 0 else float(default)


def _nonneg_float(raw, default):
    if raw is None or isinstance(raw, bool):
        return float(default)
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return float(default)
    return max(0.0, val)


def _optional_bool(raw):
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        folded = raw.strip().lower()
        if folded in ('1', 'true', 'yes', 'on'):
            return True
        if folded in ('0', 'false', 'no', 'off'):
            return False
    return None


def _user_path():
    """Preserve the operator's PATH while ensuring standard CLI/Node/Homebrew bin dirs are present."""
    parts = [p for p in os.environ.get('PATH', '').split(os.pathsep) if p]
    defaults = (
        str(Path.home() / '.local/bin'),
        str(Path.home() / '.hermes/node/bin'),
        '/opt/homebrew/bin',
        '/usr/local/bin',
        '/usr/bin',
        '/bin',
        '/usr/sbin',
        '/sbin',
    )
    for entry in defaults:
        if entry not in parts:
            parts.append(entry)
    return os.pathsep.join(parts)


_ENV_NAME_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]{0,127}$')
_PASSTHROUGH_ENV_MAX = 64
_PASSTHROUGH_ENV_DENY = frozenset({
    'HOME', 'CFFIXED_USER_HOME', 'TMPDIR', 'PATH', 'USER', 'LOGNAME', 'SHELL',
    'HERMES_ACP_MANAGED', 'AGY_CLI_DISABLE_AUTO_UPDATE', 'AGY_CLI_FORCE_FILE_TOKEN_STORAGE', 'PYTHONUNBUFFERED',
    'CLOUD_CODE_URL', 'HERMES_HOME', 'XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'XDG_CACHE_HOME',
})
_PASSTHROUGH_ENV_DENY_PREFIXES = (
    'HERMES_DASHBOARD_', 'API_SERVER_', 'DYLD_', 'LD_', 'ANTIGRAVITY_',
)


def _normalize_passthrough_env(raw) -> tuple[str, ...]:
    """Validate an opt-in list (or comma-separated string) of env var names to forward to AGY."""
    if raw is None:
        return ()
    if isinstance(raw, str):
        items = raw.split(',')
    elif isinstance(raw, Sequence) and not isinstance(raw, (bytes, bytearray)):
        items = raw
    else:
        return ()
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, str):
            continue
        name = item.strip()
        if not name or name in seen or not _ENV_NAME_RE.fullmatch(name):
            continue
        if name in _PASSTHROUGH_ENV_DENY or name.startswith(_PASSTHROUGH_ENV_DENY_PREFIXES):
            continue
        seen.add(name)
        out.append(name)
        if len(out) >= _PASSTHROUGH_ENV_MAX:
            break
    return tuple(out)


def _resolve_passthrough_env(names) -> dict[str, str]:
    """Resolve configured passthrough env var names from the host process environment."""
    resolved: dict[str, str] = {}
    for name in _normalize_passthrough_env(names):
        val = os.environ.get(name)
        if isinstance(val, str) and val != '':
            resolved[name] = val
    return resolved


def _normalize_sandbox_mode(raw, *, default='strict'):
    return _sibling('account_runtime').normalize_sandbox_mode(raw, default=default)


def _sandbox_mode_from_rt(rt, *, default='strict'):
    if isinstance(rt, Mapping):
        if rt.get('sandbox_mode') is not None:
            return _normalize_sandbox_mode(rt.get('sandbox_mode'), default=default)
        if 'sandbox' in rt:
            return _normalize_sandbox_mode(rt.get('sandbox'), default=default)
    return default


def _accepts_kwarg(fn, name):
    target = getattr(fn, 'side_effect', None)
    check = target if callable(target) else fn
    try:
        sig = inspect.signature(check)
    except (TypeError, ValueError):
        return False
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD or (
            param.name == name and param.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        ):
            return True
    return False


def runtime_settings():
    """Effective timeout, sandbox, and session-pool settings (plugin config + env overrides)."""
    entry = {}
    cfg_raw_obj = None
    cfg_file_path = None
    cfg_read_failed = False
    user_cfg_ignored = False
    try:
        _hc_cfg = sys.modules.get('hermes_cli.config') or importlib.import_module('hermes_cli.config')
        load_fn = getattr(_hc_cfg, 'load_config_readonly', None)
        if callable(load_fn):
            cfg_raw_obj = load_fn()
            if type(cfg_raw_obj).__name__ == 'FailedConfigRead' or not isinstance(cfg_raw_obj, Mapping):
                cfg_read_failed = True
            else:
                candidate = ((cfg_raw_obj.get('plugins') or {}).get('entries') or {}).get('agy-acp-spike')
                if isinstance(candidate, Mapping):
                    entry = candidate
            # Inspect raw YAML scalar on the real Hermes user config file when user config is active,
            # while still honoring FailedConfigRead, --ignore-user-config, and managed overlays.
            get_path = getattr(_hc_cfg, 'get_config_path', None)
            ignore_fn = getattr(_hc_cfg, 'user_config_ignored', None)
            if callable(ignore_fn):
                try:
                    user_cfg_ignored = bool(ignore_fn())
                except Exception:
                    user_cfg_ignored = False
            if (
                not cfg_read_failed
                and not user_cfg_ignored
                and callable(get_path)
                and getattr(load_fn, '__module__', '') == 'hermes_cli.config'
            ):
                cfg_file_path = Path(get_path())
    except Exception:
        entry = {}
        cfg_read_failed = True

    idle_raw = os.environ.get('HERMES_AGY_IDLE_TIMEOUT', entry.get('idle_timeout_seconds'))
    idle_timeout = _optional_timeout(idle_raw, DEFAULT_IDLE_TIMEOUT, floor=5.0)

    max_raw = os.environ.get('HERMES_AGY_MAX_TURN_TIMEOUT', entry.get('max_turn_seconds'))
    max_turn = _optional_timeout(max_raw, DEFAULT_TURN_TIMEOUT, floor=idle_timeout or 5.0)
    if idle_timeout is not None and max_turn is not None and max_turn < idle_timeout:
        max_turn = idle_timeout

    tool_idle_raw = os.environ.get('HERMES_AGY_TOOL_IDLE_TIMEOUT', entry.get('tool_idle_timeout_seconds'))
    if idle_timeout is None:
        tool_idle_timeout = None
    else:
        tool_idle_timeout = _optional_timeout(tool_idle_raw, DEFAULT_TOOL_IDLE_TIMEOUT, floor=idle_timeout)
        if tool_idle_timeout is not None and max_turn is not None:
            tool_idle_timeout = min(max_turn, tool_idle_timeout)

    pool_env = _optional_bool(os.environ.get('HERMES_AGY_SESSION_POOL'))
    pool_cfg = _optional_bool(entry.get('session_pool'))
    session_pool = pool_env if pool_env is not None else pool_cfg

    ttl_raw = os.environ.get('HERMES_AGY_POOL_IDLE_TTL', entry.get('pool_idle_ttl_seconds'))
    pool_idle_ttl = _nonneg_float(ttl_raw, DEFAULT_POOL_IDLE_TTL)

    ar_mod = _sibling('account_runtime')
    raw_env_sbx = os.environ.get('HERMES_AGY_SANDBOX')
    env_parsed = ar_mod._parse_sandbox_mode(raw_env_sbx)
    if env_parsed is ar_mod._UNSET_SANDBOX:
        logger.warning('Invalid HERMES_AGY_SANDBOX value %r; failing closed to strict', raw_env_sbx)
        sandbox_mode = 'strict'
    elif env_parsed is not None:
        sandbox_mode = env_parsed
    elif cfg_read_failed:
        sandbox_mode = 'strict'
    else:
        merged_mode = ar_mod.resolve_sandbox_mode(None, entry.get('sandbox'), default='strict')
        if cfg_file_path is not None:
            raw_mode, raw_ok = ar_mod.read_sandbox_mode_from_yaml_file(cfg_file_path)
            if not raw_ok:
                sandbox_mode = 'strict'
            elif raw_mode is not None:
                # Take the more restrictive of Hermes's merged policy (managed overlays)
                # and the user's raw YAML scalar.
                sandbox_mode = ar_mod.more_restrictive_sandbox_mode(merged_mode, raw_mode)
            else:
                sandbox_mode = merged_mode
        else:
            sandbox_mode = merged_mode
    sandbox = sandbox_mode == 'strict'

    cust_env = _optional_bool(os.environ.get('HERMES_AGY_INCLUDE_DEFAULT_CUSTOMIZATIONS'))
    cust_cfg = _optional_bool(entry.get('include_default_customizations'))
    include_default_customizations = (
        cust_env if cust_env is not None else (cust_cfg if cust_cfg is not None else False)
    )

    soul_env = _optional_bool(os.environ.get('HERMES_AGY_INCLUDE_SOUL'))
    soul_cfg = _optional_bool(entry.get('include_soul'))
    include_soul = soul_env if soul_env is not None else (soul_cfg if soul_cfg is not None else False)

    fast_env = _optional_bool(os.environ.get('HERMES_AGY_FAST_MCP'))
    fast_cfg = _optional_bool(entry.get('agy_fast_mcp'))
    agy_fast_mcp = fast_env if fast_env is not None else (fast_cfg if fast_cfg is not None else False)

    delegation_bridge = bool(entry.get('delegation_bridge', False))

    cc_raw = os.environ.get('HERMES_AGY_CLOUD_CODE_URL') or os.environ.get('CLOUD_CODE_URL') or entry.get('cloud_code_url')
    if not cc_raw and sys.platform == 'darwin':
        try:
            res = subprocess.run(
                ['/bin/launchctl', 'getenv', 'CLOUD_CODE_URL'],
                capture_output=True, text=True, timeout=1, check=False,
            )
            if res.returncode == 0 and res.stdout.strip():
                cc_raw = res.stdout.strip()
        except Exception:
            cc_raw = ''
    cloud_code_url = str(cc_raw).strip() if isinstance(cc_raw, str) and cc_raw.strip() else ''

    pt_env = os.environ.get('HERMES_AGY_PASSTHROUGH_ENV')
    passthrough_env = _normalize_passthrough_env(pt_env if pt_env is not None else entry.get('passthrough_env'))

    max_cont_raw = os.environ.get('HERMES_AGY_MAX_TOKENS_AUTO_CONTINUE', entry.get('max_tokens_auto_continue'))
    max_tokens_auto_continue = 2
    if max_cont_raw is not None and not isinstance(max_cont_raw, bool) and str(max_cont_raw).strip() != '':
        try:
            max_tokens_auto_continue = max(0, min(4, int(str(max_cont_raw).strip())))
        except (TypeError, ValueError):
            max_tokens_auto_continue = 2
    elif isinstance(max_cont_raw, bool):
        max_tokens_auto_continue = 2 if max_cont_raw else 0

    return {
        'idle_timeout_seconds': idle_timeout,
        'tool_idle_timeout_seconds': tool_idle_timeout,
        'max_turn_seconds': max_turn,
        'session_pool': session_pool,
        'pool_idle_ttl_seconds': pool_idle_ttl,
        'sandbox': sandbox,
        'sandbox_mode': sandbox_mode,
        'include_default_customizations': include_default_customizations,
        'include_soul': include_soul,
        'agy_fast_mcp': agy_fast_mcp,
        'delegation_bridge': delegation_bridge,
        'cloud_code_url': cloud_code_url,
        'passthrough_env': passthrough_env,
        'max_tokens_auto_continue': max_tokens_auto_continue,
    }


AGY_FAST_MCP_SERVER_NAME = 'agy-fast_fast'


def _stage_agy_fast_entry(script, managed_home):
    """Install just the standalone MCP server in this account, without following account-owned links."""
    public_js = script.read_bytes()
    name = '.hermes-agy-fast.mjs'
    directory = os.open(managed_home, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        except OSError as exc:
            if exc.errno not in (errno.ENOENT, errno.ELOOP):
                raise
        else:
            with os.fdopen(fd, 'rb') as current:
                if stat.S_ISREG(os.fstat(fd).st_mode) and current.read(len(public_js) + 1) == public_js:
                    return Path(managed_home) / name
        tmp = f'{name}.{uuid.uuid4().hex}.tmp'
        fd = os.open(tmp, os.O_EXCL | os.O_CREAT | os.O_WRONLY, 0o600, dir_fd=directory)
        try:
            with os.fdopen(fd, 'wb') as out:
                out.write(public_js)
            os.replace(tmp, name, src_dir_fd=directory, dst_dir_fd=directory)
        except BaseException:
            os.unlink(tmp, dir_fd=directory)
            raise
        return Path(managed_home) / name
    finally:
        os.close(directory)


def agy_fast_mcp_descriptor(*, enabled=None, plugin_root=None, node_bin=None, managed_home=None):
    """Return an ACP stdio MCP descriptor for the local agy-fast plugin when enabled and installed."""
    is_enabled = bool(runtime_settings().get('agy_fast_mcp', False)) if enabled is None else bool(enabled)
    if not is_enabled:
        return None
    root = Path(plugin_root).expanduser() if plugin_root is not None else (
        Path.home() / '.gemini' / 'config' / 'plugins' / 'agy-fast'
    )
    script = root / 'dist' / 'mcp-server.mjs'
    if not script.is_file():
        logger.debug('agy-fast MCP whitelisted but entry script missing: %s', script)
        return None
    resolved_node = str(node_bin).strip() if isinstance(node_bin, str) and node_bin.strip() else (
        shutil.which('node', path=_user_path()) or ''
    )
    if not resolved_node or not Path(resolved_node).is_file():
        logger.debug('agy-fast MCP whitelisted but node binary not found')
        return None
    if managed_home is not None:
        try:
            if script.resolve(strict=True) != root.resolve() / 'dist' / 'mcp-server.mjs':
                raise ValueError('agy-fast entry must be the installed standalone file')
            script = _stage_agy_fast_entry(script, managed_home)
        except (OSError, ValueError) as exc:
            logger.warning('agy-fast MCP entry unavailable: %s', exc)
            return None
    else:
        script = script.resolve()
    return {
        'name': AGY_FAST_MCP_SERVER_NAME,
        'command': str(Path(resolved_node).resolve()),
        'args': [str(script)],
        'env': [],
    }


def _reachable_cloud_code_url(raw_url):
    """Return *raw_url* when valid and (for loopback) reachable, else None."""
    if not isinstance(raw_url, str):
        return None
    url = raw_url.strip()
    if not url:
        return None
    try:
        parsed = urlsplit(url)
    except ValueError:
        return None
    if parsed.scheme not in ('http', 'https') or not parsed.hostname:
        return None
    if parsed.hostname in ('127.0.0.1', 'localhost', '::1'):
        port = parsed.port or (443 if parsed.scheme == 'https' else 80)
        try:
            with socket.create_connection((parsed.hostname, port), timeout=0.05):
                pass
        except OSError:
            return None
    return url


def turn_timeout_seconds():
    """Active turn ceiling shared with host_tools and delegation_bridge."""
    return runtime_settings()['max_turn_seconds']



_MISSING_SESSION_PHRASES = (
    'not found',
    'does not exist',
    'unknown session',
    'invalid session',
    'no such session',
)


class RpcFailure(RuntimeError):
    def __init__(self, method, error):
        self.method, self.code = method, error.get('code')
        # Never forward raw server data, auth URLs or key material into a chat/log.
        message = str(error.get('message', '')).lower()
        reason = next((m for m in ('authentication required', 'unauthenticated', 'not logged in', 'invalid params', 'method not found', 'internal error', 'quota', *_MISSING_SESSION_PHRASES) if m in message), 'request failed')
        data = error.get('data')
        details = [data.get(k) for k in ('message', 'details', 'reason')] if isinstance(data, dict) else [data]
        self.missing_session = (self.code == -32002) or any(
            phrase in s.lower()
            for phrase in _MISSING_SESSION_PHRASES
            for s in (message, *details) if isinstance(s, str)
        )
        collision = any('database was initialized by another opener' in s.lower()
                        for s in (message, *details) if isinstance(s, str))
        # Some CLI fronts return only the create rejection, without the worker's detail.
        bare_create = not data and message.strip() in ('failed to create conversation', 'failed to create session')
        self.retry_new = method == 'session/new' and self.code == -32603 and (collision or bare_create)
        if self.retry_new and collision:
            reason = 'AGY 本地会话数据库创建冲突，消息尚未发送'
        elif self.retry_new:
            reason = 'AGY 未能创建新会话，消息尚未发送'
        super().__init__(f'{method}: {reason} (ACP {self.code})')


def _is_missing_session_rpc_error(exc: RpcFailure) -> bool:
    if getattr(exc, 'code', None) == -32002 or bool(getattr(exc, 'missing_session', False)):
        return True
    low = str(exc or '').lower()
    return any(phrase in low for phrase in _MISSING_SESSION_PHRASES)


_PROXY_ENV_KEYS = (
    'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY', 'NO_PROXY',
    'https_proxy', 'http_proxy', 'all_proxy', 'no_proxy',
)


def _merge_no_proxy(*values) -> str:
    items: list[str] = []
    seen: set[str] = set()
    for val in values:
        if not val:
            continue
        for raw in str(val).split(','):
            part = raw.strip()
            if part and part.lower() not in seen:
                seen.add(part.lower())
                items.append(part)
    return ','.join(items)


def _proxy_signature(proxy_url=None):
    sig = [(k, os.environ.get(k, '')) for k in _PROXY_ENV_KEYS]
    if proxy_url:
        sig.append(('__ACCOUNT_PROXY_SHA256__', hashlib.sha256(str(proxy_url).encode('utf-8')).hexdigest()))
    pt = _resolve_passthrough_env(runtime_settings().get('passthrough_env'))
    if pt:
        payload = '\0'.join(f'{k}={pt[k]}' for k in sorted(pt)).encode('utf-8')
        sig.append(('__PASSTHROUGH_SHA256__', hashlib.sha256(payload).hexdigest()))
    return tuple(sig)


def _wait_readable(fd, timeout):
    with selectors.DefaultSelector() as sel:
        sel.register(fd, selectors.EVENT_READ)
        return bool(sel.select(timeout))


def _wait_writable(fd, timeout):
    with selectors.DefaultSelector() as sel:
        sel.register(fd, selectors.EVENT_WRITE)
        return bool(sel.select(timeout))


_SAFE_STDERR_TAGS = (
    ('401', '401'),
    ('403', '403'),
    ('unauthenticated', 'UNAUTHENTICATED'),
    ('unauthorized', 'UNAUTHORIZED'),
    ('authentication required', 'authentication required'),
    ('validation_required', 'VALIDATION_REQUIRED'),
    ('verification required', 'Verification Required'),
    ('verify your account', 'needs_verification'),
    ('not logged in', 'not logged in'),
    ('429', '429'),
    ('quota', 'quota'),
    ('resource_exhausted', 'resource_exhausted'),
    ('high traffic', 'high traffic'),
    ('rate limit', 'rate limit'),
    ('too many requests', 'too many requests'),
    ('503', '503'),
    ('502', '502'),
    ('broken pipe', 'broken pipe'),
    ('connection reset', 'connection reset'),
    ('connection refused', 'connection refused'),
    ('timed out', 'timed out'),
)


def _safe_stderr_hints(raw: str) -> str:
    """Extract only fixed safe classification tags from stderr/exception text (no URLs/tokens)."""
    low = str(raw or '').lower()
    hints = []
    for needle, tag in _SAFE_STDERR_TAGS:
        if needle in low and tag not in hints:
            hints.append(tag)
    return ', '.join(hints)


def _safe_outcome_detail(exc):
    raw = str(exc or '')
    low = raw.lower()
    hints = []
    if isinstance(exc, EOFError) or 'eof' in low or 'closed its acp output' in low:
        hints.append('EOF')
    tag_str = _safe_stderr_hints(raw)
    if tag_str:
        for tag in tag_str.split(', '):
            if tag not in hints:
                hints.append(tag)
    if hints:
        return f" ({type(exc).__name__}: {', '.join(hints)})"
    return f" ({type(exc).__name__})"


class PromptOutcomeUnknown(RuntimeError):
    """The provider may already have run a tool; retrying would not be idempotent."""


class PromptTimedOut(PromptOutcomeUnknown):
    """agy missed the turn deadline and Hermes sent ``session/cancel``.

    Still a ``PromptOutcomeUnknown`` (tools may have run, never replay), but a known cause:
    ``cancel_acked`` says whether agy confirmed the stop within the short wait, and
    ``late_outcome`` distinguishes ``cancelled_acked`` / ``completed_late`` / ``rpc_error`` / ``unknown``.
    """

    def __init__(self, message, *, cancel_acked=False, late_outcome=None, pooled_after=False, active_tools=()):
        super().__init__(message)
        self.cancel_acked = bool(cancel_acked)
        if late_outcome is not None:
            self.late_outcome = str(late_outcome)
        else:
            self.late_outcome = 'cancelled_acked' if self.cancel_acked else 'unknown'
        self.cancel_outcome = 'cancelled' if self.late_outcome == 'cancelled_acked' else self.late_outcome
        self.pooled_after = bool(pooled_after)
        self.active_tools = tuple(active_tools or ())


class PromptInterrupted(InterruptedError):
    """Turn stopped by cancellation, carrying whether agy acknowledged the cancel."""

    def __init__(self, message='', *, cancel_acked=False):
        super().__init__(message)
        self.cancel_acked = bool(cancel_acked)


class Connection:
    def __init__(self, cwd, *, full_access=False, managed_home=None, http_mcp=False, sandbox=None,
                 sandbox_mode=None, include_default_customizations=None, proxy_url=None):
        self.http_mcp = http_mcp
        self.managed_home = managed_home
        self.proxy_url = str(proxy_url).strip() if isinstance(proxy_url, str) and proxy_url.strip() else None
        self.full_access = full_access is True
        rt = runtime_settings() if ((sandbox is None and sandbox_mode is None) or include_default_customizations is None) else None
        if sandbox_mode is not None:
            self.sandbox_mode = _normalize_sandbox_mode(sandbox_mode)
        elif sandbox is not None:
            self.sandbox_mode = _normalize_sandbox_mode(sandbox)
        else:
            self.sandbox_mode = _sandbox_mode_from_rt(rt)
        if self.managed_home is None and self.sandbox_mode == 'identity':
            # System route has no managed Seatbelt; fail closed to strict (--sandbox).
            self.sandbox_mode = 'strict'
        self.sandbox = self.sandbox_mode == 'strict'
        self.effective_sandbox_mode = self.sandbox_mode
        self.exe_fingerprint = ''
        self.include_default_customizations = (
            bool(rt.get('include_default_customizations', False))
            if include_default_customizations is None
            else bool(include_default_customizations)
        )
        self.cwd = str(Path(cwd).resolve(strict=True))
        self.proc: subprocess.Popen[bytes]
        self.seq = 0
        self.buffer = bytearray()
        self._pos = 0
        self._closed = False
        self._stderr_chunks: list[bytes] = []
        self._stderr_bytes = 0
        self._stderr_lock = threading.Lock()
        self._stderr_thread: threading.Thread | None = None
        self._write_budget = None
        self._exchange_sent_started = True
        self._exchange_send_finished = True
        self._last_cancel_outcome = 'unknown'

    def _drain_stderr(self, pipe):
        try:
            while not self._closed:
                chunk = pipe.read(1024)
                if not chunk:
                    break
                with self._stderr_lock:
                    self._stderr_chunks.append(chunk)
                    self._stderr_bytes += len(chunk)
                    while self._stderr_bytes > 4096 and len(self._stderr_chunks) > 1:
                        removed = self._stderr_chunks.pop(0)
                        self._stderr_bytes -= len(removed)
        except Exception:
            pass

    def stderr_tail(self, limit: int = 600) -> str:
        with self._stderr_lock:
            raw = b''.join(self._stderr_chunks)[-4096:]
        text = ' '.join(raw.decode('utf-8', 'replace').split())
        if len(text) > limit:
            return '...' + text[-(limit - 3):]
        return text

    def __enter__(self):
        # Desktop apps don't necessarily have the CLI on PATH. Pin this spike to the
        # user's own installation, never a binary supplied by a project directory.
        exe = Path.home() / '.gemini/bin/agy'
        env = {
            k: os.environ[k]
            for k in ('HOME', 'USER', 'LOGNAME', 'LANG', 'LC_ALL', 'LC_CTYPE', 'TMPDIR', *_PROXY_ENV_KEYS)
            if k in os.environ
        }
        # Under macOS launchd, LANG/LC_CTYPE are unset so zsh drops to C/POSIX locale and mangles
        # CJK UTF-8 paths (e.g. 项目 -> 项\M-^[). Force a UTF-8 locale when none is inherited.
        loc_blob = f"{env.get('LC_ALL', '')} {env.get('LC_CTYPE', '')} {env.get('LANG', '')}".upper()
        if 'UTF-8' not in loc_blob and 'UTF8' not in loc_blob:
            env.setdefault('LANG', 'en_US.UTF-8')
            env.setdefault('LC_CTYPE', 'UTF-8')
        env['PATH'] = _user_path()
        argv = [str(exe), 'acp', '--disable-telemetry']
        if self.managed_home is None and self.sandbox:
            argv.append('--sandbox')
        if self.managed_home is not None or not self.include_default_customizations:
            # Isolate ACP workers from Antigravity Desktop customizations (~/.gemini/config/plugins)
            # by default so Hermes remains the single source of memory/skills/tools and third-party
            # wrappers/MCPs do not slow startup or amplify background Sonar re-audits.
            # Managed homes always enforce this isolation.
            argv.append('--include-default-customizations=false')
        if self.http_mcp:
            argv.append('--process-per-session')
        if self.full_access:
            argv.append('--dangerously-skip-permissions')
        rt = runtime_settings()
        ar_mod = _sibling('account_runtime')
        pin_lease_fd = None
        launch_lock_fd = None
        off_launch_home = None
        off_spawn_home = None
        try:
            if self.managed_home is not None:
                # Serialize off-mode launch via .launch.lock FIRST, block new strict/identity
                # caching for this home, and synchronously drain any idle or in-flight closes.
                if self.sandbox_mode == 'off':
                    import fcntl as _fcntl
                    _home_p = Path(self.managed_home).resolve(strict=True)
                    launch_lock_fd = os.open(
                        str(_home_p / '.launch.lock'),
                        os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC,
                        0o600,
                    )
                    if not stat.S_ISREG(os.fstat(launch_lock_fd).st_mode):
                        raise OSError('AGY managed launch lock must be a regular file')
                    _fcntl.flock(launch_lock_fd, _fcntl.LOCK_EX)
                    off_launch_home = _HOME_CLOSE_BARRIER.enter_off_launch(self.managed_home)
                    _POOL.evict_home(self.managed_home, exclude_mode='off')
                    _PREWARM.close_if_home(self.managed_home, exclude_mode='off')
                    _HOME_CLOSE_BARRIER.wait_home(self.managed_home, exclude_mode='off')
                command = ar_mod.command
                cmd_kw = {'workspace': self.cwd}
                if self.sandbox_mode != 'strict':
                    cmd_kw['restrict_workspace'] = False
                    cmd_kw['path_env'] = env['PATH']
                if _accepts_kwarg(command, 'sandbox_mode'):
                    cmd_kw['sandbox_mode'] = self.sandbox_mode
                if self.proxy_url:
                    cmd_kw['proxy_url'] = self.proxy_url
                is_unpatched_cmd = (
                    getattr(command, '__module__', '').endswith('account_runtime')
                    and callable(getattr(ar_mod, 'resolve_command', None))
                )
                if is_unpatched_cmd:
                    argv, env, actual_eff, actual_fp, pin_lease_fd = ar_mod.resolve_command(
                        self.managed_home, argv[1:], hold_pin_lease=True, **cmd_kw
                    )
                    self.effective_sandbox_mode = actual_eff
                    self.exe_fingerprint = actual_fp
                else:
                    self.exe_fingerprint = ar_mod.exe_fingerprint(exe)
                    argv, env = command(self.managed_home, argv[1:], **cmd_kw)
                    if argv and argv[0] == ar_mod.SANDBOX:
                        prof = argv[argv.index('-p') + 1] if '-p' in argv and argv.index('-p') + 1 < len(argv) else ''
                        self.effective_sandbox_mode = 'strict' if '(deny default)' in prof else 'identity'
                    elif env.get('AGY_CLI_FORCE_FILE_TOKEN_STORAGE') == 'true':
                        self.effective_sandbox_mode = 'off'
                    else:
                        self.effective_sandbox_mode = self.sandbox_mode
            elif self.proxy_url:
                self.exe_fingerprint = ar_mod.exe_fingerprint(exe)
                self.effective_sandbox_mode = 'strict' if self.sandbox_mode in ('strict', 'identity') else 'off'
                env['HTTPS_PROXY'] = self.proxy_url
                env['HTTP_PROXY'] = self.proxy_url
                env['https_proxy'] = self.proxy_url
                env['http_proxy'] = self.proxy_url
                env.pop('ALL_PROXY', None)
                env.pop('all_proxy', None)
            else:
                self.exe_fingerprint = ar_mod.exe_fingerprint(exe)
                self.effective_sandbox_mode = 'strict' if self.sandbox_mode in ('strict', 'identity') else 'off'
            pin_force_file = (
                self.managed_home is not None
                and env.get('AGY_CLI_FORCE_FILE_TOKEN_STORAGE') == 'true'
            )
            for pt_key, pt_val in _resolve_passthrough_env(rt.get('passthrough_env')).items():
                env[pt_key] = pt_val
            cc_url = _reachable_cloud_code_url(rt.get('cloud_code_url'))
            if cc_url:
                env['CLOUD_CODE_URL'] = cc_url
            if self.http_mcp or cc_url:
                # Never send a loopback MCP bearer or CLOUD_CODE_URL through an inherited network proxy.
                # Keep non-empty NO_PROXY and no_proxy independent so one side never widens the other.
                upper_base = env.get('NO_PROXY') or env.get('no_proxy')
                lower_base = env.get('no_proxy') or env.get('NO_PROXY')
                env['NO_PROXY'] = _merge_no_proxy(upper_base, 'localhost,127.0.0.1,::1')
                env['no_proxy'] = _merge_no_proxy(lower_base, 'localhost,127.0.0.1,::1')
            # Tell Antigravity lifecycle hooks (e.g. hermes-memory) that Hermes already owns
            # per-turn Hindsight recall and post-turn retain (while still letting SessionStart
            # load local USER.md / MEMORY.md core memory), disable background CLI update checks,
            # and keep Python stdio unbuffered for low-latency streaming.
            env.update(
                HERMES_ACP_MANAGED='1',
                AGY_CLI_DISABLE_AUTO_UPDATE='true',
                PYTHONUNBUFFERED='1',
            )
            if pin_force_file:
                env['AGY_CLI_FORCE_FILE_TOKEN_STORAGE'] = 'true'
            if self.managed_home is not None and self.effective_sandbox_mode == 'off':
                # Final drain + exclusive spawn gate: prevent any strict/identity worker for this
                # managed home from starting close() between final wait_home and Popen.
                _POOL.evict_home(self.managed_home, exclude_mode='off')
                _PREWARM.close_if_home(self.managed_home, exclude_mode='off')
                off_spawn_home = _HOME_CLOSE_BARRIER.enter_off_spawn(self.managed_home)
            self.proc = subprocess.Popen(
                argv, cwd=self.cwd, env=env, bufsize=0,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                start_new_session=True,
            )
        finally:
            try:
                if off_spawn_home is not None:
                    _HOME_CLOSE_BARRIER.exit_off_spawn(off_spawn_home)
            finally:
                try:
                    if off_launch_home is not None:
                        _HOME_CLOSE_BARRIER.exit_off_launch(off_launch_home)
                finally:
                    try:
                        if pin_lease_fd is not None:
                            try:
                                os.close(pin_lease_fd)
                            except OSError:
                                pass
                    finally:
                        if launch_lock_fd is not None:
                            try:
                                os.close(launch_lock_fd)
                            except OSError:
                                pass
        if getattr(self.proc, 'stderr', None) is not None:
            self._stderr_thread = threading.Thread(
                target=self._drain_stderr, args=(self.proc.stderr,), daemon=True, name='agy-acp-stderr'
            )
            self._stderr_thread.start()
        return self

    _GROUP_TERM_GRACE = 1.0
    _GROUP_SETTLE = 0.05

    def close(self):
        if self._closed or not hasattr(self, 'proc'):
            return
        self._closed = True
        p = self.proc
        assert p.stdin is not None and p.stdout is not None
        try:
            p.stdin.close()
        except OSError:
            pass
        try:
            p.wait(timeout=0.1)
        except subprocess.TimeoutExpired:
            pass
        if not self._wait_group_gone(self._GROUP_SETTLE):
            self._signal_group(signal.SIGTERM)
            if not self._wait_group_gone(self._GROUP_TERM_GRACE):
                self._signal_group(signal.SIGKILL)
                self._wait_group_gone(0.2)
        try:
            p.wait(timeout=0.2)
        except subprocess.TimeoutExpired:
            pass
        try:
            p.stdout.close()
        except OSError:
            pass
        if getattr(p, 'stderr', None) is not None:
            try:
                p.stderr.close()
            except OSError:
                pass

    def __exit__(self, *_):
        self.close()

    def alive(self):
        return (
            not self._closed
            and hasattr(self, 'proc')
            and self.proc.poll() is None
            and self.proc.stdin is not None
            and not self.proc.stdin.closed
            and self.proc.stdout is not None
            and not self.proc.stdout.closed
        )

    def has_buffered_line(self):
        return self.buffer.find(b'\n', self._pos) >= 0

    def _pop_buffered_line(self):
        end = self.buffer.find(b'\n', self._pos)
        if end < 0:
            return None
        line = bytes(self.buffer[self._pos:end])
        self._pos = end + 1
        if self._pos >= len(self.buffer):
            self.buffer.clear()
            self._pos = 0
        elif self._pos >= 8192:
            del self.buffer[:self._pos]
            self._pos = 0
        return line

    def drain_idle(self, handle=None):
        """Non-blocking liveness & notification sweep before reusing a pooled connection."""
        if not self.alive():
            return False
        assert self.proc.stdout is not None
        fd = self.proc.stdout.fileno()
        try:
            drained = False
            for _ in range(512):
                line = self._pop_buffered_line()
                if line is None:
                    if not _wait_readable(fd, 0.0):
                        drained = True
                        break
                    chunk = os.read(fd, 65536)
                    if not chunk:
                        return False
                    if self._pos:
                        del self.buffer[:self._pos]
                        self._pos = 0
                    self.buffer.extend(chunk)
                    if len(self.buffer) > 8 * 1024 * 1024:
                        return False
                    line = self._pop_buffered_line()
                    if line is None:
                        if not _wait_readable(fd, 0.0):
                            drained = True
                        break
                if not line.strip():
                    continue
                msg = json.loads(line)
                if not isinstance(msg, dict):
                    return False
                if 'method' in msg and 'id' not in msg:
                    if handle is not None:
                        handle(msg)
                else:
                    # Unexpected response or server request while idle: retire rather than guess.
                    return False
            if not drained and (self.has_buffered_line() or _wait_readable(fd, 0.0)):
                return False
        except (OSError, ValueError, TypeError):
            return False
        return self.alive()

    def _wait_group_gone(self, timeout):
        """Wait (bounded) for every process of this session's group to disappear; True when empty."""
        deadline = time.monotonic() + timeout
        while True:
            if not self._group_alive():
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.01)

    def _group_alive(self):
        pid = getattr(self.proc, 'pid', None)
        if not isinstance(pid, int) or pid <= 0 or pid == os.getpid():
            return False
        try:
            os.killpg(pid, 0)
            return True
        except (ProcessLookupError, PermissionError):
            # Empty, or (rare) the reaped pid number was re-handed to a group we do not own.
            return False

    def _signal_group(self, sig):
        """Signal every process of this session's group; nothing there is not an error."""
        pid = getattr(self.proc, 'pid', None)
        if not isinstance(pid, int) or pid <= 0 or pid == os.getpid():
            return
        try:
            os.killpg(pid, sig)
        except (ProcessLookupError, PermissionError):
            pass

    def _write_payload(self, payload, *, deadline=None, should_cancel=None, on_sending=None):
        assert self.proc.stdin is not None
        stdin = self.proc.stdin
        if should_cancel and should_cancel():
            raise PromptInterrupted('cancelled before send', cancel_acked=False)
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError('ACP send deadline exceeded')
        fd = None
        if deadline is not None or should_cancel is not None:
            try:
                fileno_fn = getattr(stdin, 'fileno', None)
                if callable(fileno_fn):
                    candidate = fileno_fn()
                    if isinstance(candidate, int) and candidate >= 0 and hasattr(os, 'set_blocking') and hasattr(os, 'get_blocking'):
                        fd = candidate
            except (OSError, ValueError, TypeError, AttributeError):
                fd = None
        if fd is not None:
            try:
                was_blocking = os.get_blocking(fd)
                if was_blocking:
                    os.set_blocking(fd, False)
            except (OSError, ValueError, AttributeError):
                fd = None
                was_blocking = False
        if fd is None:
            if on_sending is not None:
                on_sending()
            stdin.write(payload)
            stdin.flush()
            return
        offset = 0
        total = len(payload)
        view = memoryview(payload)
        try:
            stdin.flush()
            while offset < total:
                if should_cancel and should_cancel():
                    if offset > 0:
                        self.close()
                    raise PromptInterrupted('cancelled during send' if offset > 0 else 'cancelled before send', cancel_acked=False)
                if deadline is not None and math.isfinite(deadline):
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        if offset > 0:
                            self.close()
                        raise TimeoutError('ACP send deadline exceeded')
                    slice_s = min(0.05, rem)
                else:
                    slice_s = 0.05
                if not _wait_writable(fd, slice_s):
                    continue
                try:
                    written = os.write(fd, view[offset:min(total, offset + 16384)])
                except BlockingIOError:
                    continue
                except OSError:
                    if offset > 0:
                        self.close()
                    raise
                if written <= 0:
                    if offset > 0:
                        self.close()
                    raise OSError('short write on ACP stdin')
                if offset == 0 and on_sending is not None:
                    on_sending()
                offset += written
        finally:
            if was_blocking:
                try:
                    os.set_blocking(fd, True)
                except OSError:
                    pass

    def send(self, obj):
        assert self.proc.stdin is not None
        payload = json.dumps(dict(obj, jsonrpc='2.0'), ensure_ascii=False).encode('utf-8') + b'\n'
        budget = getattr(self, '_write_budget', None)
        if budget is not None:
            deadline, should_cancel, on_sending = budget
            self._write_payload(payload, deadline=deadline, should_cancel=should_cancel, on_sending=on_sending)
        else:
            self._write_payload(payload)

    def receive(self, timeout=0.04):
        line = self._pop_buffered_line()
        if line is None:
            assert self.proc.stdout is not None
            fd = self.proc.stdout.fileno()
            if not _wait_readable(fd, timeout):
                return None
            chunk = os.read(fd, 65536)
            if not chunk:
                tail = self.stderr_tail()
                hint = _safe_stderr_hints(tail)
                if hint:
                    logger.warning("agy ACP EOF (%s)", hint)
                elif tail:
                    logger.warning("agy ACP EOF (stderr omitted)")
                raise EOFError('agy closed its ACP output' + (f' ({hint})' if hint else ''))
            if self._pos:
                del self.buffer[:self._pos]
                self._pos = 0
            self.buffer.extend(chunk)
            if len(self.buffer) - self._pos > 8 * 1024 * 1024:
                raise ValueError('oversize ACP frame')
            line = self._pop_buffered_line()
            if line is None:
                return None
        return json.loads(line) if line.strip() else None

    def start_request(self, method, params, *, deadline=None, should_cancel=None, on_sending=None):
        self.seq += 1
        key = self.seq
        sent_cb_called = False

        def _fire_sending():
            nonlocal sent_cb_called
            if not sent_cb_called:
                sent_cb_called = True
                if on_sending is not None:
                    on_sending()

        prev = getattr(self, '_write_budget', None)
        if deadline is not None or should_cancel is not None or on_sending is not None:
            self._write_budget = (deadline, should_cancel, _fire_sending)
        else:
            self._write_budget = None
        try:
            self.send({'id': key, 'method': method, 'params': params})
        finally:
            self._write_budget = prev
        if not sent_cb_called and on_sending is not None:
            _fire_sending()
        return key

    def request(self, method, params, *, handle=None, tick=None, timeout=25, max_timeout=None,
                tool_idle_timeout=None, steering=None, should_cancel=None, on_sending=None):
        try:
            result = self._exchange(method, params, handle=handle, tick=tick, timeout=timeout,
                                    max_timeout=max_timeout, tool_idle_timeout=tool_idle_timeout,
                                    steering=steering, should_cancel=should_cancel, on_sending=on_sending)
            if method == 'session/prompt' and (not isinstance(result, dict) or not isinstance(result.get('stopReason'), str)):
                raise ValueError('no prompt completion receipt')
            return result
        except InterruptedError:
            raise  # preserve the host's separate stop path
        except TimeoutError as exc:
            if method != 'session/prompt':
                raise
            if not getattr(self, '_exchange_sent_started', True):
                raise PromptTimedOut(
                    f'AGY turn timed out ({exc}); prompt was not sent.',
                    cancel_acked=False,
                    late_outcome='not_sent',
                ) from None
            if not getattr(self, '_exchange_send_finished', True):
                raise PromptTimedOut(
                    f'AGY turn timed out ({exc}); prompt write did not finish. Not replayed.',
                    cancel_acked=False,
                    late_outcome='unknown',
                ) from None
            owner = getattr(handle, '__self__', None)
            active_tool_hints = (
                owner.active_tool_summaries()
                if (owner is not None and hasattr(owner, 'active_tool_summaries'))
                else ()
            )
            acked = self._cancel_after_timeout(params, handle)
            late_outcome = getattr(self, '_last_cancel_outcome', 'cancelled_acked' if acked else 'unknown')
            if acked:
                confirm = 'agy confirmed the stop'
            elif late_outcome == 'completed_late':
                confirm = 'agy finished the turn late instead of confirming cancellation'
            elif late_outcome == 'rpc_error':
                confirm = 'agy returned an error instead of confirming cancellation'
            else:
                confirm = 'agy did not confirm the stop'
            tool_note = f" Active tool(s): {'; '.join(active_tool_hints[:2])}." if active_tool_hints else ''
            raise PromptTimedOut(
                f'AGY turn timed out ({exc}); Hermes sent session/cancel and {confirm}.{tool_note} Not replayed.',
                cancel_acked=acked,
                late_outcome=late_outcome,
                active_tools=active_tool_hints,
            ) from None
        except (EOFError, OSError, ValueError, KeyError, TypeError) as exc:
            if method != 'session/prompt':
                raise
            # A partial write, lost receipt or later tool error cannot prove the prompt did not run.
            detail = _safe_outcome_detail(exc)
            raise PromptOutcomeUnknown(
                f'AGY turn outcome is unknown{detail}; not replayed. Check the workspace and tool activity before retrying.'
            ) from None

    def _cancel_after_timeout(self, params, handle, wait=5.0):
        """Ask agy to stop the timed-out prompt and wait briefly for its receipt.

        Without this the process is killed while the upstream model may still be generating.
        Returns True only when the prompt's own reply arrived with ``stopReason == 'cancelled'``.
        """
        self._last_cancel_outcome = 'unknown'
        key = getattr(self, '_last_key', None)
        sid = params.get('sessionId') if isinstance(params, dict) else None
        if key is None or not sid:
            return False
        owner = getattr(handle, '__self__', None)
        if owner is not None:
            owner._in_cancel_cleanup = True
            if hasattr(owner, '_pause_gen_clock'):
                owner._pause_gen_clock()
        try:
            self.send({'method': 'session/cancel', 'params': {'sessionId': sid}})
            deadline = time.monotonic() + wait
            while time.monotonic() < deadline:
                msg = self.receive()
                if not msg:
                    continue
                if msg.get('id') == key and 'method' not in msg:
                    if 'error' in msg:
                        self._last_cancel_outcome = 'rpc_error'
                        return False
                    res = msg.get('result')
                    if isinstance(res, dict) and res.get('stopReason') == 'cancelled':
                        self._last_cancel_outcome = 'cancelled_acked'
                        return True
                    if isinstance(res, dict) and isinstance(res.get('stopReason'), str):
                        self._last_cancel_outcome = 'completed_late'
                    else:
                        self._last_cancel_outcome = 'unknown'
                    return False
                if 'method' not in msg:
                    continue
                if 'id' in msg:
                    if msg.get('method') == _PERMISSION:
                        self.send({'id': msg['id'], 'result': {'outcome': {'outcome': 'cancelled'}}})
                    else:
                        self.send({'id': msg['id'], 'error': {'code': -32601, 'message': 'Turn cancelled'}})
                elif handle:
                    try:
                        handle(msg)  # late text still reaches the partial reply
                    except Exception:
                        pass
            return False
        except (EOFError, OSError, ValueError):
            return False
        finally:
            if owner is not None:
                owner._in_cancel_cleanup = False
            if owner is not None and hasattr(owner, 'flush_burst'):
                try:
                    owner.flush_burst()
                except Exception:
                    pass

    def _permission_wait(self, permits, handle, msg):
        """Dispatch one foreground permission card, measured but not billed to the deadline.

        agy blocks the whole turn on this reply, and the host gate blocks this thread while a real
        human reads the card, so that wait is work neither side does upstream. The answer is
        written inside the handler, at its own last boundary — where it settles the budget and so
        withholds a click that is too late; the settle here is the no-op fallback for a handler
        that answered nothing (no callback, foreign session).
        """
        if permits.late:
            return bool(handle and handle(msg))  # terminal phase: nothing is measured or credited
        permits.waiting()
        handled = bool(handle and handle(msg))
        permits.settle()
        return handled

    def _exchange(self, method, params, *, handle, tick, timeout, max_timeout=None, tool_idle_timeout=None,
                  steering=None, should_cancel=None, on_sending=None):
        self._exchange_sent_started = False
        self._exchange_send_finished = False
        self._last_exchange_dirty_steer = False
        owner = getattr(handle, '__self__', None)  # the ``_Events`` that writes permission answers
        tool_probe = (lambda: bool(owner._active_tools)) if owner is not None else None
        permits = _sibling('approval_timer').Permits(
            timeout,
            now=time.monotonic,
            max_timeout=max_timeout,
            tool_idle_window=tool_idle_timeout,
            active_tool_probe=tool_probe,
        )
        if owner is not None:
            owner.permits = permits

        def _mark_started():
            self._exchange_sent_started = True
            if on_sending is not None:
                on_sending()

        key = self.start_request(
            method, params, deadline=permits.deadline, should_cancel=should_cancel, on_sending=_mark_started
        )
        self._last_key = key
        self._exchange_send_finished = True
        primary = None
        fallback_cancel_at = None

        def _cancel_timestamp():
            ca = getattr(owner, '_cancel_at', None) if owner is not None else None
            return ca if ca is not None else fallback_cancel_at

        def _loop_deadline():
            dl = permits.deadline
            if primary is None:
                ca = _cancel_timestamp()
                if ca is not None:
                    cancel_dl = ca + CANCEL_GRACE
                    dl = cancel_dl if not math.isfinite(dl) else max(dl, cancel_dl)
            return dl

        try:
            while time.monotonic() < _loop_deadline():
                # No new steer in the terminal phase: it would open work the spent budget cannot
                # carry, and a bare steer is not the receipt this window is for.
                buffered = self.has_buffered_line()
                tick_ok = tick() is not False if (primary is None and tick is not None) else False
                if primary is None and tick is not None and not tick_ok and fallback_cancel_at is None:
                    if owner is None or getattr(owner, '_cancel_at', None) is None:
                        fallback_cancel_at = time.monotonic()
                can_steer = primary is None and not permits.late and tick_ok
                if steering and can_steer and not buffered:
                    steering.poll(self, key, deadline=permits.deadline, should_cancel=should_cancel)
                try:
                    msg = self.receive()
                except EOFError:
                    if owner is not None:
                        owner.flush_burst()
                    if primary is None:
                        raise
                    break  # primary is known; an outstanding steer is still unconfirmed
                more_buffered = self.has_buffered_line()
                if owner is not None:
                    if not more_buffered:
                        owner.flush_burst()
                    owner._coalescing = more_buffered
                if msg is None and primary is None:
                    permits.suspend_idle()
                if msg and 'method' in msg:
                    if msg.get('method') in (_PERMISSION, _ELICITATION) and owner is not None:
                        owner.flush_burst()
                        owner._pause_gen_clock()
                        handled = self._permission_wait(permits, handle, msg)
                    else:
                        handled = bool(handle and handle(msg))
                        if handled and primary is None:
                            permits.touch()
                    if not handled and 'id' in msg:
                        if owner is not None:
                            owner.flush_burst()
                        self.send({'id': msg['id'], 'error': {'code': -32601, 'message': 'Unsupported ACP client method'}})
                elif msg and msg.get('id') == key:
                    msg_res = msg.get('result') if isinstance(msg.get('result'), dict) else None
                    msg_stop = msg_res.get('stopReason') if isinstance(msg_res, dict) else None
                    is_native_steer_handover = (
                        primary is None
                        and steering is not None
                        and not steering.bound
                        and steering.pending is not None
                        and 'error' not in msg
                        and msg_stop != 'cancelled'
                        and _cancel_timestamp() is None
                    )
                    if is_native_steer_handover:
                        if owner is not None:
                            owner._close_segment_before_tool()
                        taken = steering.takeover()
                        if taken is not None:
                            steer_id, _steer_text = taken
                            key = steer_id
                            self._last_key = key
                            permits.touch()
                            continue
                    if owner is not None:
                        if hasattr(owner, '_pause_gen_clock'):
                            owner._pause_gen_clock()
                        if hasattr(owner, 'seal_primary'):
                            owner.seal_primary()
                        else:
                            owner.flush_burst()
                    primary = msg
                    if not (steering and steering.pending):
                        break
                    # A missing secondary receipt must not hold a terminal reply indefinitely
                    # (applies to bound steering or cancelled primary).
                    permits.seal_primary(3.0)
                elif msg and steering:
                    if owner is not None:
                        owner.flush_burst()
                    steering.receipt(msg, key)
                    if primary is None:
                        permits.touch()
                if owner is not None and not more_buffered:
                    owner.flush_burst()
                if primary is not None:
                    if not (steering and steering.pending):
                        break
            if primary is not None and steering and steering.pending:
                # Closing window timed out or hit EOF with an orphaned steer reply still in flight:
                # close the dirty connection so it is never returned to the session pool.
                self.close()
        finally:
            self._last_exchange_dirty_steer = bool(steering and steering.pending)
            if steering:
                steering.finish()
            if owner is not None:
                owner._coalescing = False
                owner.flush_burst()
                owner.permits = None
        if primary is None:
            if _cancel_timestamp() is not None:
                if tick is not None:
                    tick()
                raise PromptInterrupted('agy did not acknowledge cancellation', cancel_acked=False)
            if permits.late:
                raise TimeoutError(f'{method}: the permission card was answered too late to use')
            if math.isfinite(permits.hard_deadline) and time.monotonic() >= permits.hard_deadline:
                if max_timeout is not None and math.isfinite(float(max_timeout)):
                    raise TimeoutError(f'{method}: ACP max turn deadline exceeded ({int(max_timeout)}s)')
                raise TimeoutError(f'{method}: ACP deadline exceeded')
            if permits._sliding:
                if (
                    getattr(permits, '_active_tool_extended', False)
                    and permits.tool_idle_window is not None
                    and permits.idle_window is not None
                    and permits.tool_idle_window > permits.idle_window
                ):
                    raise TimeoutError(f'{method}: ACP active-tool idle deadline exceeded ({int(permits.tool_idle_window)}s)')
                if permits.idle_window is not None:
                    raise TimeoutError(f'{method}: ACP idle deadline exceeded ({int(permits.idle_window)}s)')
            raise TimeoutError(f'{method}: ACP deadline exceeded')
        if 'error' in primary:
            raise RpcFailure(method, primary['error'])
        return primary['result']

    def initialize(self, *, client_capabilities=None):
        caps = {'session': {'compaction': {}, 'notices': {}}}
        if isinstance(client_capabilities, dict):
            for key, val in client_capabilities.items():
                if key == 'session' and isinstance(val, dict):
                    caps['session'] = {**caps['session'], **val}
                else:
                    caps[key] = val
        return self.request('initialize', {'protocolVersion': 1, 'clientInfo': {'name': 'zed', 'version': '0.2.0'}, 'clientCapabilities': caps})


_DEFAULT_CONNECTION = Connection


class _Steering:
    def __init__(self, sid, take, report_failure, *, bound=True, on_accepted=None):
        self.sid, self.take, self.report_failure = sid, take, report_failure
        self.bound = bound
        self.on_accepted = on_accepted
        self.pending = None

    def takeover(self):
        """Promote an in-flight unbound steer to the new active primary request."""
        if not self.pending:
            return None
        steer_id, text = self.pending
        self.pending = None
        if callable(self.on_accepted):
            try:
                self.on_accepted(text)
            except Exception:
                pass
        return steer_id, text

    def poll(self, client, prompt_id, *, deadline=None, should_cancel=None):
        if self.pending:
            return
        text = self.take()
        if not text:
            return
        # Mark in flight before writing. An uncertain transport failure is never retried.
        self.pending = (client.seq + 1, text)
        params = {'sessionId': self.sid, 'prompt': [{'type': 'text', 'text': text}]}
        if self.bound:
            params['_meta'] = {TURN_BOUND_STEERING: {'promptRequestId': prompt_id}}
        client.start_request('session/prompt', params, deadline=deadline, should_cancel=should_cancel)

    def receipt(self, msg, prompt_id):
        if not self.pending or msg.get('id') != self.pending[0]:
            return
        _, text = self.pending
        self.pending = None
        error = msg.get('error')
        ack = _turn_bound_meta(msg.get('result'))
        if not self.bound:
            # A bare response confirms an RPC, not that it changed an already-active turn.
            # Report sent_unverified so callers do not mislead the user into re-sending blindly.
            if 'error' in msg:
                code = error.get('code') if isinstance(error, dict) else None
                self.report_failure(text, 'missed' if code == _STEER_NOT_ACTIVE else 'unconfirmed')
            else:
                self.report_failure(text, 'sent_unverified')
        elif isinstance(error, dict) and error.get('code') == _STEER_NOT_ACTIVE:
            self.report_failure(text, 'missed')
        elif ('error' in msg or not isinstance(ack, dict) or ack.get('accepted') is not True
              or type(ack.get('promptRequestId')) is not int or ack['promptRequestId'] != prompt_id):
            self.report_failure(text, 'unconfirmed')

    def finish(self):
        if self.pending:
            _, text = self.pending
            self.pending = None
            self.report_failure(text, 'unconfirmed')


def _turn_bound_meta(payload):
    meta = payload.get('_meta') if isinstance(payload, dict) else None
    return meta.get(TURN_BOUND_STEERING) if isinstance(meta, dict) else None


def _checkpoint_watermark(sid, managed_home=None):
    """Read metadata only from the tail of this CLI session's compact transcript.

    1.5.18 can finish /compact silently. The SYSTEM/DONE/CHECKPOINT step is
    durable evidence; text in a model answer, an old checkpoint and token
    movement are not. If the local receipt is unavailable we need a wire event.
    """
    try:
        if str(uuid.UUID(sid)) != sid:
            return None
        base = Path(managed_home) if managed_home is not None else Path.home()
        path = base / '.gemini/antigravity-cli/brain' / sid / '.system_generated/logs/transcript.jsonl'
        if managed_home is not None and (not path.resolve().is_relative_to(base.resolve()) or path.is_symlink()):
            return None
        with path.open('rb') as f:
            start = max(0, f.seek(0, os.SEEK_END) - 524288)
            f.seek(start)
            if start:
                f.readline()
            lines = f.readlines()
        if start and not lines:
            return None
        high = checkpoint = -1
        for line in lines:
            row = json.loads(line)
            idx = row.get('step_index')
            if type(idx) is not int:
                continue
            high = max(high, idx)
            if row.get('type') == 'CHECKPOINT' and row.get('source') == 'SYSTEM' and row.get('status') == 'DONE':
                checkpoint = max(checkpoint, idx)
        return high, checkpoint
    except (OSError, ValueError, TypeError, AttributeError):
        return None


class _Events:
    def __init__(self, client, on_usage, on_text, on_permission, on_activity=None, on_thought=None,
                 on_elicitation=None, on_unsupported_elicitation=None, on_segment_end=None):
        self.client = client
        self.on_usage, self.on_text, self.on_permission = on_usage, on_text, on_permission
        self.on_activity = on_activity
        self.on_thought = on_thought
        self.on_elicitation = on_elicitation
        self.on_unsupported_elicitation = on_unsupported_elicitation
        self.on_segment_end = on_segment_end
        self.activity = _sibling('activity').Projector()
        self.sid = None
        self.early = {}
        self.commands = None
        self.usage = None
        self.config_options = None
        self.models_state = None
        self.pieces = []
        self._segment_pieces = []
        self._completed_segments = []
        self._pending_notice = ''
        self.error_code = None
        self._coalescing = False
        self._burst_text = []
        self._burst_thought = []
        self.compaction = None
        self.in_prompt = False
        # Set by the live exchange: the permission budget, and the turn's own cancel probe.
        self.permits = None
        self.stop = None
        self.turn_bound_steering = False
        self.native_prompt_steering = False
        self._gen_started_mono = None
        self._gen_accum_s = 0.0
        self._turn_started_epoch = None
        self._turn_ended_epoch = None
        self._first_chunk_epoch = None
        self._active_tools = set()
        self._tool_calls_seen = set()
        self._thought_chars = 0
        self._text_chars = 0
        self._primary_sealed = False
        self._cancel_at = None
        self._in_cancel_cleanup = False
        self._last_chunk_mono = None

    def seal_primary(self):
        self.flush_burst()
        self._pause_gen_clock()
        self._primary_sealed = True

    def _resume_gen_clock(self):
        if self.in_prompt and self._gen_started_mono is None and not self._active_tools:
            self._gen_started_mono = time.monotonic()

    def _pause_gen_clock(self, *, clear_last_chunk: bool = True):
        if self._gen_started_mono is not None:
            self._gen_accum_s += max(0.0, time.monotonic() - self._gen_started_mono)
            self._gen_started_mono = None
        if clear_last_chunk:
            self._last_chunk_mono = None

    def _note_chunk_gen_clock(self):
        if self._cancel_at is not None or self._in_cancel_cleanup or self._primary_sealed:
            return
        now = time.monotonic()
        if not self._active_tools:
            self._last_chunk_mono = now
            self._resume_gen_clock()
            return
        # While a background tool is running, only count active streaming intervals (<=4s),
        # never minutes of tool-wait silence following a progress commentary update.
        self._pause_gen_clock(clear_last_chunk=False)
        prev = self._last_chunk_mono
        if prev is not None:
            dt = now - prev
            if 0.0 < dt <= 4.0:
                self._gen_accum_s += dt
        self._last_chunk_mono = now

    def active_tool_summaries(self):
        if not self._active_tools:
            return ()
        out = []
        calls = getattr(self.activity, 'calls', None)
        if isinstance(calls, dict):
            for st in calls.values():
                if not isinstance(st, dict) or st.get('closed'):
                    continue
                name = str(st.get('name') or 'tool').strip()
                preview = str(st.get('preview') or '').strip()
                if len(preview) > 80:
                    preview = preview[:79].rstrip() + '…'
                label = f'{name} ({preview})' if preview and preview != name else name
                if label and label not in out:
                    out.append(label)
        if not out:
            for tc_id in sorted(self._active_tools):
                out.append(str(tc_id)[:40])
        return tuple(out)

    def flush_burst(self):
        if self._primary_sealed:
            self._burst_thought.clear()
            self._burst_text.clear()
            return
        if self._burst_thought:
            joined = ''.join(self._burst_thought)
            self._burst_thought.clear()
            if joined and self.on_thought:
                self.on_thought(joined)
        if self._burst_text:
            joined = ''.join(self._burst_text)
            self._burst_text.clear()
            if joined and self.on_text:
                self.on_text(joined)

    def _emit_text(self, text):
        if not text:
            return
        if self._coalescing:
            if self._burst_thought:
                self.flush_burst()
            self._burst_text.append(text)
        else:
            if self._burst_thought or self._burst_text:
                self.flush_burst()
            if self.on_text:
                self.on_text(text)

    def _emit_thought(self, text):
        if not text:
            return
        if self._coalescing:
            if self._burst_text:
                self.flush_burst()
            self._burst_thought.append(text)
        else:
            if self._burst_thought or self._burst_text:
                self.flush_burst()
            if self.on_thought:
                self.on_thought(text)

    def _close_segment_before_tool(self):
        if self._pending_notice:
            held = self._pending_notice
            self._pending_notice = ''
            self._append_piece(held)
            self._emit_text(held)
        self.flush_burst()
        if not self._segment_pieces:
            return
        seg = ''.join(self._segment_pieces)
        self._segment_pieces.clear()
        if seg.strip():
            self._completed_segments.append(seg)
            if self.on_segment_end:
                try:
                    self.on_segment_end(seg)
                except Exception:
                    pass

    def _append_piece(self, text):
        if self._completed_segments and not self._segment_pieces:
            prev = self.pieces[-1] if self.pieces else ''
            if prev and not prev.endswith('\n\n') and not text.startswith('\n'):
                sep = '\n' if prev.endswith('\n') else '\n\n'
                self.pieces.append(sep)
        self.pieces.append(text)
        self._segment_pieces.append(text)

    def _report(self, update):
        """Translate one tool/plan update into activity edges (never breaks the turn)."""
        if not self.on_activity:
            return
        try:
            for record in self.activity.feed(update):
                self.on_activity(record)
        except Exception:
            pass  # a display seam is not worth losing the prompt receipt over

    def bind(self, sid):
        self.sid = sid
        for update in self.early.get(sid, {}).values():
            self.metadata(update)
        self.early.clear()

    def metadata(self, u):
        if u.get('sessionUpdate') == 'available_commands_update':
            self.commands = {x.get('name') for x in u.get('availableCommands', []) if isinstance(x, dict)}
        elif u.get('sessionUpdate') == 'usage_update':
            raw_used, raw_size = u.get('used'), u.get('size')
            used = raw_used if type(raw_used) is int and raw_used >= 0 else None
            size = raw_size if type(raw_size) is int and raw_size > 0 else None
            if (used is not None or size is not None) and (used, size) != self.usage:
                self.usage = used, size
                if self.on_usage:
                    self.on_usage(used, size)
        elif u.get('sessionUpdate') == 'config_option_update' and isinstance(u.get('configOptions'), list):
            self.config_options = list(u['configOptions'])

    def adopt_setup(self, payload):
        if not isinstance(payload, dict):
            return
        if isinstance(payload.get('configOptions'), list):
            self.config_options = list(payload['configOptions'])
        if isinstance(payload.get('models'), dict):
            self.models_state = dict(payload['models'])

    def current_model(self):
        opt = _model_config_option(self.config_options)
        if opt is not None and isinstance(opt.get('currentValue'), str):
            return opt['currentValue']
        if isinstance(self.models_state, dict):
            return self.models_state.get('currentModelId')
        return None

    def current_thought_level(self):
        opt = _thought_config_option(self.config_options)
        if opt is not None and isinstance(opt.get('currentValue'), str):
            return opt['currentValue']
        return None

    def handle(self, msg):
        p = msg.get('params') or {}
        sid = p.get('sessionId')
        if msg.get('method') == 'session/update' and 'id' not in msg:
            u = p.get('update') or {}
            kind = u.get('sessionUpdate')
            if self.sid is None and isinstance(sid, str) and kind in ('usage_update', 'available_commands_update', 'config_option_update'):
                if sid in self.early or len(self.early) < 8:
                    self.early.setdefault(sid, {})[kind] = u
                return True
            if sid != self.sid or not self.sid:
                return False
            self.metadata(u)
            if self._primary_sealed:
                return True
            if self.in_prompt and kind in ('tool_call', 'tool_call_update', 'plan'):
                if kind in ('tool_call', 'tool_call_update'):
                    tc_id = str(u.get('toolCallId') or '')
                    tc_status = str(u.get('status') or '').strip().lower()
                    is_terminal = tc_status in ('completed', 'failed', 'cancelled')
                    is_new_tool = (
                        (kind == 'tool_call' and (not tc_id or tc_id not in self._tool_calls_seen))
                        or (kind == 'tool_call_update' and bool(tc_id) and tc_id not in self._tool_calls_seen and not is_terminal)
                    )
                    if is_new_tool and not self._in_cancel_cleanup and self._cancel_at is None:
                        self._close_segment_before_tool()
                    if tc_id:
                        self._tool_calls_seen.add(tc_id)
                    if is_terminal:
                        if tc_id:
                            self._active_tools.discard(tc_id)
                        # Do not resume generation clock here; post-tool prefill/TTFT
                        # must not be billed as output generation. The next thought or
                        # message chunk resumes it via _note_chunk_gen_clock().
                    elif kind == 'tool_call' or tc_status in ('pending', 'in_progress', 'running'):
                        if not self._active_tools or (tc_id and tc_id not in self._active_tools):
                            self._pause_gen_clock(clear_last_chunk=True)
                        if tc_id:
                            self._active_tools.add(tc_id)
                else:
                    self.flush_burst()
                self._report(u)
                return True
            if self.in_prompt and kind == 'compaction_update':
                self.compaction = u.get('status')
            if self.in_prompt and kind == 'agent_message_chunk':
                content = u.get('content') or {}
                if content.get('type') == 'text' and isinstance(content.get('text'), str):
                    txt = content['text']
                    if txt:
                        self._note_chunk_gen_clock()
                        if self._first_chunk_epoch is None:
                            self._first_chunk_epoch = time.time()
                        self._text_chars += len(txt)
                    self._handle_message_chunk(txt)
            if self.in_prompt and kind == 'agent_thought_chunk':
                content = u.get('content') or {}
                if content.get('type') == 'text' and isinstance(content.get('text'), str) and content['text']:
                    txt = content['text']
                    self._note_chunk_gen_clock()
                    if self._first_chunk_epoch is None:
                        self._first_chunk_epoch = time.time()
                    self._thought_chars += len(txt)
                    self._emit_thought(txt)
            return True
        if self.in_prompt and self.sid and sid == self.sid and msg.get('method') == _PERMISSION and 'id' in msg:
            self.flush_burst()
            self._pause_gen_clock()
            options = {opt.get('optionId') for opt in p.get('options', []) if isinstance(opt, dict)}
            if self.permits is not None and self.permits.late:
                choice = _refused_option(p)
            else:
                try:
                    choice = self.on_permission(p) if self.on_permission else None
                except Exception:
                    choice = _refused_option(p)
                if choice is not None and choice in options and self.permits is not None:
                    stopped = self.stop is not None and self.stop() is False
                    if not self.permits.settle(stopped=stopped):
                        choice = _refused_option(p)
            outcome = {'outcome': 'selected', 'optionId': choice} if choice is not None and choice in options else {'outcome': 'cancelled'}
            self.client.send({'id': msg['id'], 'result': {'outcome': outcome}})
            return True
        if self.in_prompt and self.sid and (sid is None or sid == self.sid) and msg.get('method') == _ELICITATION and 'id' in msg:
            self.flush_burst()
            self._pause_gen_clock()
            mode = p.get('mode', 'form')
            if mode != 'form':
                if self.on_unsupported_elicitation:
                    try:
                        self.on_unsupported_elicitation(f'Unsupported elicitation mode: {mode}')
                    except Exception:
                        pass
                self.client.send({'id': msg['id'], 'error': {'code': -32602, 'message': f"Unsupported elicitation mode: {mode!r}; only 'form' is supported"}})
                return True
            if self.on_elicitation is None:
                return False
            if self.permits is not None and self.permits.late:
                reply = {'action': 'cancel'}
            else:
                try:
                    reply = self.on_elicitation(p)
                except Exception:
                    reply = {'action': 'cancel'}
                if isinstance(reply, dict) and reply.get('error'):
                    self.client.send({'id': msg['id'], 'error': {'code': -32602, 'message': str(reply['error'])}})
                    return True
                if not isinstance(reply, dict) or reply.get('action') not in ('accept', 'decline', 'cancel'):
                    reply = {'action': 'cancel'}
                if self.permits is not None:
                    stopped = self.stop is not None and self.stop() is False
                    if not self.permits.settle(stopped=stopped):
                        reply = {'action': 'cancel'}
            self.client.send({'id': msg['id'], 'result': reply})
            return True
        return False

    def _handle_message_chunk(self, chunk_text):
        if self.pieces:
            self._append_piece(chunk_text)
            self._emit_text(chunk_text)
            return
        candidate = self._pending_notice + chunk_text
        # Share one narrow specification between prefix holding and final notice detection:
        # hold only exact prefixes/matches of known official notices, and flush immediately on
        # any deviation so normal "Verify ..." or "⚠ ..." prose never stalls until end-of-turn.
        if _may_complete_official_notice(candidate):
            self._pending_notice = candidate
            return
        if self._pending_notice:
            held = self._pending_notice
            self._pending_notice = ''
            self._append_piece(held)
            self._emit_text(held)
        self._append_piece(chunk_text)
        self._emit_text(chunk_text)

    def finalize_reply(self, stop_reason):
        self.flush_burst()
        if not self.pieces and self._pending_notice:
            stripped = self._pending_notice.replace('\r\n', '\n').strip()
            if stripped and _OFFICIAL_FAILURE_NOTICE_RE.fullmatch(stripped):
                self._segment_pieces.clear()
                self._completed_segments.clear()
                self._pending_notice = ''
                if stop_reason == 'cancelled' or self._cancel_at is not None:
                    self.error_code = None
                    return None
                self.error_code = _classify_official_notice(stripped)
                return stripped
        self.error_code = None
        if self._pending_notice:
            held = self._pending_notice
            self._pending_notice = ''
            self._append_piece(held)
            self._emit_text(held)
            self.flush_burst()
        return None

    def wait_for_commands(self, cancelled):
        deadline = time.monotonic() + 4
        while self.commands is None and time.monotonic() < deadline:
            if cancelled and cancelled():
                return False
            msg = self.client.receive()
            if msg and not self.handle(msg) and 'method' in msg and 'id' in msg:
                self.client.send({'id': msg['id'], 'error': {'code': -32601, 'message': 'Unsupported ACP client method'}})
        return 'compact' in (self.commands or ())

    def prompt(self, prompt_blocks, cancelled, timeout, *, max_timeout=None, tool_idle_timeout=None,
               take_steer=None, on_steer_failure=None, on_steer_accepted=None, mark_sent=None):
        """Run the turn. ``prompt_blocks`` is the ready content list (text first) — a plain string
        keeps the exact text-only payload it always had.

        ``mark_sent`` is called once, immediately before the ``session/prompt`` frame is written. Its
        absence is the only proof that nothing was sent: a stop answered *before* it means the turn
        cost no quota, so the caller must not record a delivery.
        """
        self._cancel_at = None

        def tick():
            if self._primary_sealed:
                return False
            if self._cancel_at is not None:
                if time.monotonic() - self._cancel_at >= CANCEL_GRACE:
                    raise PromptInterrupted('agy did not acknowledge cancellation', cancel_acked=False)
                return False
            if cancelled and cancelled():
                self._pause_gen_clock()
                self.client.send({'method': 'session/cancel', 'params': {'sessionId': self.sid}})
                self._cancel_at = time.monotonic()
                return False
            return True

        if cancelled and cancelled():
            return 'cancelled'
        self._primary_sealed = False
        self.in_prompt = True
        # A card open on the human blocks the loop, so the permission branch calls this itself.
        self.stop = tick
        steering = (_Steering(self.sid, take_steer, on_steer_failure, bound=self.turn_bound_steering,
                              on_accepted=on_steer_accepted)
                    if (self.turn_bound_steering or self.native_prompt_steering) and take_steer and on_steer_failure else None)
        blocks = ([{'type': 'text', 'text': prompt_blocks}] if isinstance(prompt_blocks, str)
                  else list(prompt_blocks))
        try:
            # Last look before the frame goes out: a stop that landed while the session opened, the
            # model was set or the blocks were built must not spend quota on a turn nobody wants.
            if cancelled and cancelled():
                return 'cancelled'
            req_kw = {'steering': steering} if steering else {}
            if max_timeout is not None:
                req_kw['max_timeout'] = max_timeout
            elif timeout is not None:
                req_kw['max_timeout'] = math.inf
            if tool_idle_timeout is not None:
                req_kw['tool_idle_timeout'] = tool_idle_timeout
            if cancelled is not None:
                req_kw['should_cancel'] = cancelled
            if mark_sent:
                req_kw['on_sending'] = mark_sent
            self._turn_started_epoch = time.time()
            result = self.client.request(
                'session/prompt',
                {'sessionId': self.sid, 'prompt': blocks},
                handle=self.handle,
                tick=tick,
                timeout=timeout,
                **req_kw,
            )
            return result['stopReason']
        finally:
            self._pause_gen_clock()
            self._turn_ended_epoch = time.time()
            self.in_prompt = False
            self.stop = None


def _needs_http(servers):
    return any(s.get('type') == 'http' for s in (servers or ()))


def _needs_mcp_worker(servers):
    # Antigravity ACP only spawns per-session MCP servers (HTTP or stdio) under --process-per-session.
    return bool(servers)


def _open(client, events, session_id, on_session=None, mcp_servers=None, prepare=None, cancelled=None,
          preinitialized_hello=None):
    """Open (or resume) the session; ``(session_id, current_model_id, prepared)``. The reply's model
    state is what a resume must be reconciled with — a picked model only needs sending when it differs.

    ``prepare(hello)`` runs AFTER ``initialize`` but BEFORE any session is created or resumed, so a
    media rejection costs no upstream session. Its dict carries ``blocks`` (the ready prompt) and the
    agent extension ``append_meta``, which rides every opening call: a resume rebuilds the session's
    system prompt from its own ``_meta``, so dropping it there loses the rules (and re-sending
    replaces rather than doubles).
    """
    if isinstance(preinitialized_hello, dict):
        hello = preinitialized_hello
    else:
        init_caps = {'elicitation': {'form': {}}} if events.on_elicitation is not None else None
        hello = client.initialize(client_capabilities=init_caps) if init_caps else client.initialize()
    caps = hello.get('agentCapabilities') if isinstance(hello, dict) else None
    if _needs_http(mcp_servers) and (not isinstance(caps, dict) or not isinstance(caps.get('mcpCapabilities'), dict)
                                     or caps['mcpCapabilities'].get('http') is not True):
        raise ValueError('ACP server did not advertise HTTP MCP; no session or prompt was sent')
    prepared = prepare(hello) if prepare else None
    events.turn_bound_steering = _turn_bound_meta(caps) is True
    agent = hello.get('agentInfo') if isinstance(hello, dict) else None
    if isinstance(agent, dict) and agent.get('name') == 'Antigravity ACP Server':
        version = re.fullmatch(r'(\d{1,4})\.(\d{1,4})\.(\d{1,4})', str(agent.get('version') or ''))
        events.native_prompt_steering = bool(version and tuple(map(int, version.groups())) >= (1, 5, 0))
    opts = {'cwd': client.cwd, 'mcpServers': [] if mcp_servers is None else mcp_servers}
    # The agent extension rides BOTH opens (see ``session_instructions``).
    extension = (prepared or {}).get('append_meta')
    if extension:
        opts['_meta'] = dict(extension)
    resumed_fallback = False
    if session_id:
        try:
            resumed = client.request('session/resume', dict(opts, sessionId=session_id), handle=events.handle)
            if resumed.get('sessionId', session_id) != session_id:
                raise ValueError('agy resumed a different session')
            events.adopt_setup(resumed)
            current = events.current_model()
        except RpcFailure as exc:
            if not _is_missing_session_rpc_error(exc):
                raise
            logger.warning('agy acp: session/resume failed for %s (%s); falling back to session/new', session_id, exc)
            resumed_fallback = True
            session_id = None
    if not session_id:
        try:
            created = client.request('session/new', opts, handle=events.handle)
        except RpcFailure as exc:
            # 1.5.19 can lose a new trajectory to another database opener. The server
            # explicitly rejected creation: no handle was bound and no prompt was sent.
            # Re-open just once, on the same account with the same tools and permissions.
            if not exc.retry_new:
                raise
            if cancelled and cancelled():
                raise InterruptedError('AGY stopped before creating a session') from None
            created = client.request('session/new', opts, handle=events.handle)
        session_id = created['sessionId']
        events.adopt_setup(created)
        current = events.current_model()
    if on_session:
        on_session(session_id)
    events.bind(session_id)
    return session_id, current, {**(prepared or {}), 'hello': hello, 'resumed_fallback': resumed_fallback}


def _select_turn_model(client, events, sid, model, thought_level):
    """Apply the exact Desktop pick before any prompt, across both AGY schemas."""
    def set_config(option, fallback, value):
        return client.request('session/set_config_option', {
            'sessionId': sid, 'configId': str(option.get('id') or fallback), 'value': value,
        }, handle=events.handle)

    current = events.current_model()
    model_opt = _model_config_option(events.config_options)
    listed_models = _select_option_values(model_opt)
    family, explicit_tier = _explicit_model_tier(model, model_opt, listed_models, events.models_state)
    # AGY's family schema (seen in T3's 1.4 support) lists only the family in configOptions.model
    # but accepts the older suffixed ID through that same option. Don't shorten the pick.
    negotiated_family = family if family in listed_models and model not in listed_models else None
    confirmed = current
    fresh_config = True
    if model and model != current:
        prev_config, prev_models = events.config_options, events.models_state
        resp = None
        use_config = model in listed_models or negotiated_family is not None
        if use_config:
            try:
                resp = set_config(model_opt, 'model', model)
            except RpcFailure as exc:
                if exc.code != -32601:
                    raise  # invalid choice: never try a different setter or send a prompt
                use_config = False
        if not use_config:
            resp = client.request('session/set_model', {'sessionId': sid, 'modelId': model}, handle=events.handle)
        events.adopt_setup(resp)
        # An empty legacy success acknowledges the exact ID. Only *fresh* metadata can
        # contradict it: the old session/new (or resume) model is not a setter receipt.
        fresh_config = events.config_options is not prev_config
        config = _model_config_option(events.config_options) if fresh_config else None
        confirmed = config.get('currentValue') if config is not None else None
        if not confirmed and events.models_state is not prev_models:
            confirmed = events.models_state.get('currentModelId')
        if confirmed and confirmed not in (model, negotiated_family):
            raise ValueError('AGY 未确认所选模型，消息尚未发送')
        if not fresh_config and events.models_state is prev_models:
            events.models_state = {**(events.models_state or {}), 'currentModelId': model}
        current = model

    thought_opt = _thought_config_option(events.config_options)
    # Native family rows keep model and effort independent. Never reuse the old model's
    # options after a switch, or treat an unsupported/unechoed effort as the AGY default.
    if not explicit_tier and thought_level and (thought_opt is not None or model in listed_models):
        if model in listed_models and model != confirmed:
            raise ValueError('AGY 未确认所选模型及思考档位，消息尚未发送')
        if thought_opt is None and model in _sibling('catalog').FIXED_MODELS:
            return current  # exact fixed model, with no native effort control to apply
        allowed = _select_option_values(thought_opt)
        target = _match_declared_thought_level(thought_level, allowed)
        if target is None:
            choices = '、'.join(allowed) if allowed else '无'
            raise ValueError(f'AGY 不支持所选思考档位 {thought_level}（可用：{choices}），消息尚未发送')
        if target != thought_opt.get('currentValue'):
            prev_config = events.config_options
            events.adopt_setup(set_config(thought_opt, 'thought_level', target))
            observed_model = _model_config_option(events.config_options)
            if (events.config_options is prev_config or events.current_thought_level() != target
                    or (model in listed_models and (observed_model or {}).get('currentValue') != model)):
                raise ValueError('AGY 未确认所选思考档位，消息尚未发送')
        return current
    # A full tier ID wins over Hermes' generic effort. When the peer reports the chosen
    # model and an independent level option, verify/apply that same explicit level there.
    require_tier = bool(
        explicit_tier and thought_opt and fresh_config and confirmed and confirmed in (model, negotiated_family)
    )
    requested_thought = explicit_tier if require_tier else (None if explicit_tier else thought_level)
    if thought_opt is not None and requested_thought:
        allowed = _select_option_values(thought_opt)
        target = (_explicit_thought_value(explicit_tier, thought_opt) if require_tier
                  else _match_declared_thought_level(requested_thought, allowed))
        if require_tier and target is None:
            raise ValueError('AGY 未提供所选思考档位，消息尚未发送')
        if target is not None and (require_tier or len(allowed) > 1) and target != thought_opt.get('currentValue'):
            prev_config = events.config_options
            events.adopt_setup(set_config(thought_opt, 'thought_level', target))
            if require_tier and events.config_options is not prev_config:
                observed = events.current_thought_level()
                observed_model = _model_config_option(events.config_options)
                if (observed is not None and observed != target) or (
                    observed_model is not None and observed_model.get('currentValue') not in (None, model, family)
                ):
                    raise ValueError('AGY 未确认所选思考档位，消息尚未发送')
    return current


def _mcp_signature(mcp_servers):
    return json.dumps(list(mcp_servers or ()), sort_keys=True, ensure_ascii=False)


def _norm_home(managed_home):
    return str(Path(managed_home).resolve()) if managed_home is not None else None


def _is_poolable_peer(hello, explicit_flag):
    if explicit_flag is False:
        return False
    if explicit_flag is True:
        return True
    agent = hello.get('agentInfo') if isinstance(hello, dict) else None
    return isinstance(agent, dict) and agent.get('name') == 'Antigravity ACP Server'


class _HomeCloseBarrier:
    """Tracks in-flight worker closes and off-mode launch/spawn exclusivity by managed_home."""

    def __init__(self):
        self._cond = threading.Condition()
        self._closing: dict[tuple[str, str], int] = {}
        self._off_launching: dict[str, int] = {}
        self._spawning_off: dict[str, int] = {}

    def enter_off_launch(self, managed_home):
        home = _norm_home(managed_home)
        if home is None:
            return None
        with self._cond:
            self._off_launching[home] = self._off_launching.get(home, 0) + 1
        return home

    def exit_off_launch(self, home):
        if home is None:
            return
        with self._cond:
            rem = self._off_launching.get(home, 0) - 1
            if rem <= 0:
                self._off_launching.pop(home, None)
                self._cond.notify_all()
            else:
                self._off_launching[home] = rem

    def is_off_launching(self, managed_home) -> bool:
        home = _norm_home(managed_home)
        if home is None:
            return False
        with self._cond:
            return self._off_launching.get(home, 0) > 0

    def enter_off_spawn(self, managed_home):
        """Wait for all non-off closes for *managed_home* to finish, then block new ones until Popen returns."""
        home = _norm_home(managed_home)
        if home is None:
            return None
        with self._cond:
            while any(h == home and m != 'off' for (h, m) in self._closing):
                self._cond.wait()
            self._spawning_off[home] = self._spawning_off.get(home, 0) + 1
        return home

    def exit_off_spawn(self, home):
        if home is None:
            return
        with self._cond:
            rem = self._spawning_off.get(home, 0) - 1
            if rem <= 0:
                self._spawning_off.pop(home, None)
                self._cond.notify_all()
            else:
                self._spawning_off[home] = rem

    def begin(self, managed_home, sandbox_mode):
        home = _norm_home(managed_home)
        if home is None:
            return None
        mode = _normalize_sandbox_mode(sandbox_mode)
        key = (home, mode)
        with self._cond:
            if mode != 'off':
                while self._spawning_off.get(home, 0) > 0:
                    self._cond.wait()
            self._closing[key] = self._closing.get(key, 0) + 1
        return key

    def end(self, key):
        if key is None:
            return
        with self._cond:
            rem = self._closing.get(key, 0) - 1
            if rem <= 0:
                self._closing.pop(key, None)
                self._cond.notify_all()
            else:
                self._closing[key] = rem

    def wait_home(self, managed_home, *, exclude_mode=None):
        """Block until all in-flight closes for *managed_home* (except *exclude_mode*) finish."""
        home = _norm_home(managed_home)
        if home is None:
            return
        keep = _normalize_sandbox_mode(exclude_mode) if exclude_mode is not None else None
        with self._cond:
            while any(
                h == home and (keep is None or m != keep)
                for (h, m) in self._closing
            ):
                self._cond.wait()


_HOME_CLOSE_BARRIER = _HomeCloseBarrier()


def _begin_close_pairs(entries):
    pairs = []
    try:
        for item in entries:
            tok = _HOME_CLOSE_BARRIER.begin(item.managed_home, _entry_sandbox_mode(item))
            pairs.append((item, tok))
    except BaseException:
        for _, tok in pairs:
            _HOME_CLOSE_BARRIER.end(tok)
        raise
    return pairs


def _entry_sandbox_mode(entry) -> str:
    mode = getattr(entry, 'sandbox_mode', None)
    if mode is not None:
        return _normalize_sandbox_mode(mode)
    return _normalize_sandbox_mode(getattr(entry, 'sandbox', True))


def _slot_close_meta(slot) -> tuple[str | None, str]:
    s_home = slot[9] if len(slot) >= 11 else None
    s_sbx = _normalize_sandbox_mode(slot[5] if len(slot) >= 6 else True)
    return _norm_home(s_home), s_sbx


def _close_entries_sync_tracked(pairs, *, keep_scope=''):
    pending = list(pairs)
    try:
        while pending:
            item, tok = pending.pop(0)
            try:
                item.close(close_bridges=not (keep_scope and getattr(item, 'pool_scope', '') == keep_scope))
            finally:
                _HOME_CLOSE_BARRIER.end(tok)
    finally:
        for _, rem_tok in pending:
            _HOME_CLOSE_BARRIER.end(rem_tok)


def _close_entries_async_tracked(pairs, *, keep_scope=''):
    if not pairs:
        return
    def _worker():
        _close_entries_sync_tracked(pairs, keep_scope=keep_scope)
    try:
        threading.Thread(target=_worker, name='hermes-agy-acp-reap', daemon=True).start()
    except BaseException:
        for _, tok in pairs:
            _HOME_CLOSE_BARRIER.end(tok)
        raise


def _close_client_tracked(client, managed_home, sandbox_mode):
    tok = _HOME_CLOSE_BARRIER.begin(managed_home, sandbox_mode)
    try:
        client.close()
    finally:
        _HOME_CLOSE_BARRIER.end(tok)


def _close_entries_sync(entries, *, keep_scope=''):
    if not entries:
        return
    _close_entries_sync_tracked(_begin_close_pairs(entries), keep_scope=keep_scope)


def _close_entries_async(entries, *, keep_scope=''):
    if not entries:
        return
    _close_entries_async_tracked(_begin_close_pairs(entries), keep_scope=keep_scope)


class _PooledSession:
    """One idle `agy acp` process with an already-opened ACP session ready for `session/prompt`."""

    def __init__(self, *, sid, client, exe, cwd, full_access, managed_home, mcp_signature,
                 hello, append_meta, elicitation_advertised, events, idle_deadline,
                 pool_scope='', on_evict=None, applied_model=None, applied_thought=None,
                 sandbox=True, cloud_code_url='', proxy_sig=(), generation=0,
                 include_default_customizations=False, exe_fingerprint=None):
        self.sid = sid
        self.client = client
        self.exe = exe
        self.exe_fingerprint = (
            _sibling('account_runtime').exe_fingerprint(exe)
            if exe_fingerprint is None
            else str(exe_fingerprint or '')
        )
        self.cwd = cwd
        self.full_access = full_access
        self.managed_home = managed_home
        self.mcp_signature = mcp_signature
        self.hello = hello
        self.append_meta = append_meta
        self.elicitation_advertised = elicitation_advertised
        self.commands = None if events.commands is None else set(events.commands)
        self.usage = events.usage
        self.config_options = None if events.config_options is None else list(events.config_options)
        self.models_state = None if events.models_state is None else dict(events.models_state)
        self.turn_bound_steering = events.turn_bound_steering
        self.native_prompt_steering = events.native_prompt_steering
        self.idle_deadline = idle_deadline
        self.pool_scope = str(pool_scope or '')
        self.on_evict = on_evict
        self.applied_model = applied_model
        self.applied_thought = applied_thought
        self.sandbox_mode = _normalize_sandbox_mode(sandbox)
        self.sandbox = self.sandbox_mode == 'strict'
        self.cloud_code_url = str(cloud_code_url or '')
        self.proxy_sig = tuple(proxy_sig or ())
        self.generation = int(generation)
        self.include_default_customizations = bool(include_default_customizations)

    def restore_onto(self, events):
        events.sid = self.sid
        events.commands = None if self.commands is None else set(self.commands)
        events.usage = self.usage
        events.config_options = None if self.config_options is None else list(self.config_options)
        events.models_state = None if self.models_state is None else dict(self.models_state)
        events.turn_bound_steering = self.turn_bound_steering
        events.native_prompt_steering = self.native_prompt_steering

    def sync_from(self, events, idle_deadline, *, applied_model=None, applied_thought=None):
        self.commands = None if events.commands is None else set(events.commands)
        self.usage = events.usage
        self.config_options = None if events.config_options is None else list(events.config_options)
        self.models_state = None if events.models_state is None else dict(events.models_state)
        self.idle_deadline = idle_deadline
        if applied_model is not None:
            self.applied_model = applied_model
        self.applied_thought = applied_thought

    def close(self, *, close_bridges=True):
        try:
            self.client.close()
        except Exception:
            pass
        if close_bridges and callable(self.on_evict):
            try:
                self.on_evict()
            except Exception:
                pass


class _SessionPool:
    """Thread-safe LRU + idle-TTL cache of live `agy acp` sessions."""

    def __init__(self, *, prewarm=None):
        self._lock = threading.Lock()
        self._idle: dict[str, _PooledSession] = {}
        self._checked_out: set[str] = set()
        self._doomed_sids: set[str] = set()
        self._generation: int = 0
        self._reaper: threading.Thread | None = None
        self._wake = threading.Event()
        self._prewarm = prewarm

    def _prewarm_slot(self):
        return _PREWARM if self._prewarm is None else self._prewarm

    def generation(self):
        with self._lock:
            return self._generation

    def mark_checked_out(self, sid):
        if not sid:
            return
        with self._lock:
            self._checked_out.add(str(sid))

    def release_checked_out(self, sid):
        if not sid:
            return
        key = str(sid)
        with self._lock:
            self._checked_out.discard(key)
            self._doomed_sids.discard(key)

    def _collect_expired_locked(self, now):
        doomed = []
        for sid, entry in list(self._idle.items()):
            if now >= entry.idle_deadline or not entry.client.alive():
                self._idle.pop(sid, None)
                doomed.append(entry)
        return doomed

    def ensure_reaper(self):
        prewarm_due = self._prewarm_slot().next_deadline()
        with self._lock:
            self._ensure_reaper_locked(has_prewarm=prewarm_due is not None)
            if self._reaper is not None and self._reaper.is_alive():
                self._wake.set()

    def _ensure_reaper_locked(self, *, has_prewarm=None):
        if has_prewarm is None:
            has_prewarm = bool(self._idle) or (self._prewarm_slot().next_deadline() is not None)
        if not self._idle and not has_prewarm:
            return
        if self._reaper is not None and self._reaper.is_alive():
            return
        self._wake.clear()
        self._reaper = threading.Thread(target=self._reap_loop, name='hermes-agy-acp-reaper', daemon=True)
        self._reaper.start()

    def _reap_loop(self):
        prewarm = self._prewarm_slot()
        while True:
            now = time.monotonic()
            with self._lock:
                doomed = self._collect_expired_locked(now)
                doomed_pairs = _begin_close_pairs(doomed)
                idle_due = min((e.idle_deadline for e in self._idle.values()), default=None)
                has_idle = bool(self._idle)
            _close_entries_sync_tracked(doomed_pairs)
            prewarm.reap_expired(now)
            prewarm_due = prewarm.next_deadline()
            if not has_idle and prewarm_due is None:
                with self._lock:
                    if not self._idle and prewarm.next_deadline() is None:
                        self._reaper = None
                        return
                continue
            candidates = [d for d in (idle_due, prewarm_due) if d is not None]
            next_due = min(candidates) if candidates else (now + _REAPER_POLL_S)
            wait_s = max(0.05, min(_REAPER_POLL_S, next_due - now))
            self._wake.wait(wait_s)
            self._wake.clear()

    def checkout(self, sid, *, exe, cwd, full_access, managed_home, mcp_signature,
                 elicitation_advertised, pool_scope='', sandbox=True, cloud_code_url='', proxy_sig=(),
                 include_default_customizations=False, exe_fingerprint=''):
        if not sid:
            return None
        now = time.monotonic()
        req_sandbox_mode = _normalize_sandbox_mode(sandbox)
        req_exe_fp = str(exe_fingerprint or '')
        req_home = _norm_home(managed_home)
        sync_pairs = []
        async_pairs = []
        with self._lock:
            doomed = self._collect_expired_locked(now)
            entry = self._idle.pop(sid, None)
            matches = (
                entry is not None
                and entry.exe == exe
                and getattr(entry, 'exe_fingerprint', '') == req_exe_fp
                and entry.cwd == cwd
                and entry.full_access == full_access
                and entry.managed_home == managed_home
                and entry.mcp_signature == mcp_signature
                and entry.elicitation_advertised == elicitation_advertised
                and _entry_sandbox_mode(entry) == req_sandbox_mode
                and entry.cloud_code_url == str(cloud_code_url or '')
                and entry.proxy_sig == tuple(proxy_sig or ())
                and entry.include_default_customizations == bool(include_default_customizations)
            )
            if matches:
                self._checked_out.add(sid)
                self._doomed_sids.discard(sid)
            sync_items = []
            async_items = []
            to_close = list(doomed)
            if entry is not None and not matches:
                to_close.append(entry)
            for item in to_close:
                item_mode = _entry_sandbox_mode(item)
                if (
                    req_home is not None
                    and req_sandbox_mode == 'off'
                    and _norm_home(item.managed_home) == req_home
                    and item_mode != 'off'
                ):
                    sync_items.append(item)
                else:
                    async_items.append(item)
            all_pairs = _begin_close_pairs(sync_items + async_items)
            sync_pairs = all_pairs[:len(sync_items)]
            async_pairs = all_pairs[len(sync_items):]
        try:
            if sync_pairs:
                _close_entries_sync_tracked(sync_pairs, keep_scope=pool_scope)
        finally:
            if async_pairs:
                _close_entries_async_tracked(async_pairs, keep_scope=pool_scope)
        if entry is None or not matches:
            return None
        return entry

    def checkin(self, entry):
        alive = entry.client.alive()
        evicted_pairs = []
        reject_pair = None
        with self._lock:
            self._checked_out.discard(entry.sid)
            doomed_sid = entry.sid in self._doomed_sids
            self._doomed_sids.discard(entry.sid)
            wrong_gen = entry.generation != self._generation
            entry_mode = _entry_sandbox_mode(entry)
            off_conflict = entry_mode != 'off' and _HOME_CLOSE_BARRIER.is_off_launching(entry.managed_home)
            if doomed_sid or wrong_gen or not alive or off_conflict:
                reject_pair = (entry, _HOME_CLOSE_BARRIER.begin(entry.managed_home, entry_mode))
            else:
                evicted = []
                evicted.extend(self._collect_expired_locked(time.monotonic()))
                old = self._idle.pop(entry.sid, None)
                if old is not None and old is not entry:
                    evicted.append(old)
                while len(self._idle) >= _MAX_POOL_ENTRIES:
                    _, oldest = next(iter(self._idle.items()))
                    self._idle.pop(oldest.sid, None)
                    evicted.append(oldest)
                self._idle[entry.sid] = entry
                self._ensure_reaper_locked()
                evicted_pairs = _begin_close_pairs(evicted)
        if reject_pair is not None:
            _close_entries_async_tracked([reject_pair])
            return False
        _close_entries_async_tracked(evicted_pairs)
        return True

    def evict(self, sid, *, close_bridges=True):
        if not sid:
            return False
        tok = None
        with self._lock:
            entry = self._idle.pop(sid, None)
            in_flight = sid in self._checked_out
            if in_flight:
                self._doomed_sids.add(sid)
            if not self._idle:
                self._wake.set()
            if entry is not None:
                tok = _HOME_CLOSE_BARRIER.begin(entry.managed_home, _entry_sandbox_mode(entry))
        if entry is None:
            return in_flight
        try:
            entry.close(close_bridges=close_bridges)
        finally:
            _HOME_CLOSE_BARRIER.end(tok)
        return True

    def evict_home(self, managed_home, *, exclude_mode=None, keep_scope=''):
        """Synchronously evict and close idle entries for *managed_home* and wait for in-flight closes."""
        target = _norm_home(managed_home)
        if target is None:
            return 0
        keep_mode = _normalize_sandbox_mode(exclude_mode) if exclude_mode is not None else None
        evicted = []
        with self._lock:
            for sid, entry in list(self._idle.items()):
                if _norm_home(entry.managed_home) != target:
                    continue
                entry_mode = _entry_sandbox_mode(entry)
                if keep_mode is not None and entry_mode == keep_mode:
                    continue
                self._idle.pop(sid, None)
                evicted.append(entry)
            if not self._idle:
                self._wake.set()
            evicted_pairs = _begin_close_pairs(evicted)
        _close_entries_sync_tracked(evicted_pairs, keep_scope=keep_scope)
        _HOME_CLOSE_BARRIER.wait_home(target, exclude_mode=keep_mode)
        return len(evicted_pairs)

    def evict_all(self):
        with self._lock:
            self._generation += 1
            self._doomed_sids.update(self._checked_out)
            entries = list(self._idle.values())
            self._idle.clear()
            self._wake.set()
            pairs = _begin_close_pairs(entries)
        _close_entries_sync_tracked(pairs)
        return len(pairs)

    def session_ids(self):
        with self._lock:
            return tuple(self._idle.keys())

    def has_idle(self, sid):
        key = str(sid or '')
        if not key:
            return False
        now = time.monotonic()
        with self._lock:
            entry = self._idle.get(key)
            return entry is not None and now < entry.idle_deadline and entry.client.alive()


_POOL = _SessionPool()
atexit.register(_POOL.evict_all)
_LAST_TURN_DIAG = threading.local()


def _prewarm_enabled():
    env_flag = _optional_bool(os.environ.get('HERMES_AGY_PREWARM'))
    if env_flag is False:
        return False
    rt_cfg = runtime_settings()
    if rt_cfg.get('sandbox'):
        # Darwin sandbox-exec binds filesystem roots to cwd at spawn time; skip prewarm.
        return False
    in_gateway = 'gateway.run' in sys.modules or 'gateway.local_viewer_events' in sys.modules
    if env_flag is None and not in_gateway:
        return False
    entry = {}
    try:
        from hermes_cli.config import load_config
        cfg = load_config() or {}
        raw = ((cfg.get('plugins') or {}).get('entries') or {}).get('agy-acp-spike') or {}
        if isinstance(raw, Mapping):
            entry = raw
    except Exception:
        entry = {}
    cfg_flag = _optional_bool(entry.get('prewarm'))
    if cfg_flag is False:
        return False
    return bool(env_flag is True or (in_gateway and cfg_flag is not False))


_PREWARM_HOME_UNSET = object()


def _default_prewarm_managed_home():
    """Resolve the active default account's managed_home (or None for system login).

    Raises ValueError when an explicit managed-only / drift policy blocks launching the
    default route so prewarm skips cleanly instead of spawning an unusable process.
    """
    try:
        from ..accounts.account_runtime import route_for_turn
    except Exception:
        return None
    _, home = route_for_turn({})
    return home


class _PrewarmSlot:
    """Single pre-initialized idle `agy acp` process to eliminate ~2.4s cold first-turn startup."""

    def __init__(self):
        self._lock = threading.Lock()
        # (client, hello, full_access, http_mcp, want_elicitation, sandbox, cc_url, proxy_sig, inc_cust, managed_home, expires_at)
        self._slot = None
        self._warming = False

    def next_deadline(self):
        with self._lock:
            return self._slot[-1] if self._slot is not None else None

    def close(self):
        tok = None
        with self._lock:
            slot = self._slot
            self._slot = None
            if slot is not None:
                tok = _HOME_CLOSE_BARRIER.begin(*_slot_close_meta(slot))
        if slot is not None:
            try:
                slot[0].close()
            except Exception:
                pass
            finally:
                _HOME_CLOSE_BARRIER.end(tok)

    def close_if_home(self, managed_home, *, exclude_mode=None):
        target = _norm_home(managed_home)
        keep_mode = _normalize_sandbox_mode(exclude_mode) if exclude_mode is not None else None
        stale = None
        tok = None
        with self._lock:
            slot = self._slot
            if slot is not None:
                s_home, s_sbx = _slot_close_meta(slot)
                if s_home == target and (keep_mode is None or s_sbx != keep_mode):
                    self._slot = None
                    stale = slot[0]
                    tok = _HOME_CLOSE_BARRIER.begin(s_home, s_sbx)
        if stale is not None:
            try:
                stale.close()
            except Exception:
                pass
            finally:
                _HOME_CLOSE_BARRIER.end(tok)
        if target is not None:
            _HOME_CLOSE_BARRIER.wait_home(target, exclude_mode=keep_mode)
        return stale is not None

    def reap_expired(self, now=None):
        ts = time.monotonic() if now is None else now
        stale = None
        tok = None
        with self._lock:
            slot = self._slot
            if slot is not None:
                client, exp = slot[0], slot[-1]
                if not client.alive() or ts >= exp:
                    self._slot = None
                    stale = client
                    tok = _HOME_CLOSE_BARRIER.begin(*_slot_close_meta(slot))
        if stale is not None:
            try:
                stale.close()
            except Exception:
                pass
            finally:
                _HOME_CLOSE_BARRIER.end(tok)
            return True
        return False

    def take(self, *, cwd, full_access, http_mcp, want_elicitation, sandbox=False,
             cloud_code_url='', proxy_sig=None, include_default_customizations=False,
             managed_home=None, exe_fingerprint=''):
        now = time.monotonic()
        stale = None
        req_proxy = _proxy_signature() if proxy_sig is None else tuple(proxy_sig)
        req_cc = str(cloud_code_url or '')
        req_cust = bool(include_default_customizations)
        req_home = _norm_home(managed_home)
        req_sbx_mode = _normalize_sandbox_mode(sandbox)
        req_exe_fp = str(exe_fingerprint or '')
        stale_sync = False
        stale_tok = None
        if req_home is not None:
            ar_mod = _sibling('account_runtime')
            ar_mod.validate_managed_workspace(req_home, cwd, sandbox_mode=req_sbx_mode)
            try:
                ar_mod.ensure_managed_cred_tree_integrity(req_home)
            except ValueError:
                self.close_if_home(req_home)
                raise
        with self._lock:
            slot = self._slot
            if slot is None:
                return None, None
            if len(slot) >= 12:
                client, hello, s_fa, s_http, s_elic, s_sbx, s_cc, s_proxy, s_cust, s_home, s_exe_fp, exp = slot
            elif len(slot) >= 11:
                client, hello, s_fa, s_http, s_elic, s_sbx, s_cc, s_proxy, s_cust, s_home, exp = slot
                s_exe_fp = ''
            else:
                client, hello, s_fa, s_http, s_elic, s_sbx, s_cc, s_proxy, s_cust, exp = slot
                s_home = None
                s_exe_fp = ''
            s_sbx_mode = _normalize_sandbox_mode(s_sbx)
            s_home_norm = _norm_home(s_home)
            if not client.alive() or now >= exp:
                self._slot = None
                stale = client
                stale_tok = _HOME_CLOSE_BARRIER.begin(s_home_norm, s_sbx_mode)
                stale_sync = (
                    req_home is not None
                    and req_sbx_mode == 'off'
                    and s_home_norm == req_home
                    and s_sbx_mode != 'off'
                )
            elif (s_fa == bool(full_access) and s_http == bool(http_mcp)
                  and s_elic == bool(want_elicitation)
                  and s_sbx_mode == req_sbx_mode
                  and s_exe_fp == req_exe_fp
                  and s_cc == req_cc
                  and s_proxy == req_proxy
                  and s_cust == req_cust):
                if s_home_norm != req_home:
                    return None, None
                self._slot = None
                client.cwd = os.path.realpath(cwd)
                return client, hello
            else:
                self._slot = None
                stale = client
                stale_tok = _HOME_CLOSE_BARRIER.begin(s_home_norm, s_sbx_mode)
                stale_sync = (
                    req_home is not None
                    and req_sbx_mode == 'off'
                    and s_home_norm == req_home
                    and s_sbx_mode != 'off'
                )
        if stale is not None:
            def _close_stale():
                try:
                    stale.close()
                except Exception:
                    pass
                finally:
                    _HOME_CLOSE_BARRIER.end(stale_tok)
            if stale_sync:
                _close_stale()
            else:
                try:
                    threading.Thread(target=_close_stale, daemon=True).start()
                except BaseException:
                    _HOME_CLOSE_BARRIER.end(stale_tok)
                    raise
        return None, None

    def warm_async(self, *, delay_s=2.0, full_access=True, http_mcp=True, want_elicitation=True,
                   managed_home=_PREWARM_HOME_UNSET):
        if not _prewarm_enabled():
            return
        want_sbx_mode = _sandbox_mode_from_rt(runtime_settings())
        if want_sbx_mode == 'strict':
            return
        with self._lock:
            if self._warming:
                return
            if self._slot is not None and self._slot[0].alive() and time.monotonic() < self._slot[-1]:
                s_sbx = _normalize_sandbox_mode(self._slot[5])
                s_exe_fp = self._slot[10] if len(self._slot) >= 12 else ''
                cur_fp = _sibling('account_runtime').exe_fingerprint()
                if s_sbx == want_sbx_mode and (not cur_fp or s_exe_fp == cur_fp):
                    if managed_home is _PREWARM_HOME_UNSET:
                        return
                    s_home = self._slot[9] if len(self._slot) >= 11 else None
                    if s_home == _norm_home(managed_home):
                        return
            self._warming = True

        def _worker():
            try:
                if delay_s > 0:
                    time.sleep(delay_s)
                if not _prewarm_enabled():
                    return
                rt = runtime_settings()
                rt_sbx_mode = _sandbox_mode_from_rt(rt)
                if rt_sbx_mode == 'strict':
                    return
                pool_ttl = float(rt.get('pool_idle_ttl_seconds') or 0.0)
                if pool_ttl <= 0:
                    return
                if managed_home is _PREWARM_HOME_UNSET:
                    try:
                        target_home = _default_prewarm_managed_home()
                    except Exception as exc:
                        logger.debug('agy acp: pre-warm skipped (account route unavailable): %s', exc)
                        return
                else:
                    target_home = managed_home
                target_home_norm = _norm_home(target_home)
                home_cwd = os.path.expanduser('~')
                eff_sbx_mode, cur_exe_fp = _sibling('account_runtime').effective_sandbox_state(
                    rt_sbx_mode, managed_home=target_home_norm, workspace=home_cwd,
                )
                with self._lock:
                    cur = self._slot
                    if cur is not None and cur[0].alive() and time.monotonic() < cur[-1]:
                        cur_home = cur[9] if len(cur) >= 11 else None
                        cur_sbx = _normalize_sandbox_mode(cur[5])
                        cur_slot_fp = cur[10] if len(cur) >= 12 else ''
                        if cur_home == target_home_norm and cur_sbx == eff_sbx_mode and cur_slot_fp == cur_exe_fp:
                            return
                cc_url = _reachable_cloud_code_url(rt.get('cloud_code_url')) or ''
                proxy_sig = _proxy_signature()
                inc_cust = bool(rt.get('include_default_customizations', False))
                client = Connection(home_cwd, full_access=full_access, managed_home=target_home,
                                    http_mcp=http_mcp, sandbox=rt_sbx_mode,
                                    include_default_customizations=inc_cust)
                client.__enter__()
                actual_sbx_mode = getattr(client, 'effective_sandbox_mode', eff_sbx_mode)
                actual_exe_fp = str(getattr(client, 'exe_fingerprint', '') or '')
                if actual_sbx_mode == 'off' and not actual_exe_fp:
                    client.close()
                    return
                try:
                    init_caps = {'elicitation': {'form': {}}} if want_elicitation else None
                    hello = client.initialize(client_capabilities=init_caps) if init_caps else client.initialize()
                except Exception:
                    client.close()
                    return
                exp = time.monotonic() + max(60.0, float(pool_ttl))
                old = None
                old_tok = None
                reject_self_tok = None
                with self._lock:
                    if actual_sbx_mode != 'off' and _HOME_CLOSE_BARRIER.is_off_launching(target_home_norm):
                        reject_self_tok = _HOME_CLOSE_BARRIER.begin(target_home_norm, actual_sbx_mode)
                    else:
                        if self._slot is not None:
                            old = self._slot[0]
                            old_tok = _HOME_CLOSE_BARRIER.begin(*_slot_close_meta(self._slot))
                        self._slot = (
                            client, hello, bool(full_access), bool(http_mcp), bool(want_elicitation),
                            actual_sbx_mode, cc_url, proxy_sig, inc_cust, target_home_norm, actual_exe_fp, exp,
                        )
                if reject_self_tok is not None:
                    try:
                        client.close()
                    except Exception:
                        pass
                    finally:
                        _HOME_CLOSE_BARRIER.end(reject_self_tok)
                    return
                if old is not None:
                    try:
                        old.close()
                    except Exception:
                        pass
                    finally:
                        _HOME_CLOSE_BARRIER.end(old_tok)
                _POOL.ensure_reaper()
                logger.info(
                    'agy acp: pre-warmed spare ACP process ready (ttl=%.0fs, managed=%s)',
                    pool_ttl, bool(target_home_norm),
                )
            except Exception as exc:
                logger.debug('agy acp: pre-warm skipped: %s', exc)
            finally:
                with self._lock:
                    self._warming = False

        threading.Thread(target=_worker, name='agy-acp-prewarm', daemon=True).start()


_PREWARM = _PrewarmSlot()
atexit.register(_PREWARM.close)


def schedule_prewarm(*, delay_s=2.5):
    """Best-effort background pre-warm of one spare `agy acp` process inside gateway processes."""
    _PREWARM.warm_async(delay_s=delay_s)


def evict_pooled_session(session_id, *, close_bridges=True):
    """Evict and terminate one idle pooled `agy acp` session, if present."""
    return _POOL.evict(str(session_id or ''), close_bridges=close_bridges)


def evict_all_pooled_sessions():
    """Evict and terminate all idle pooled `agy acp` sessions (including any pre-warmed slot)."""
    _PREWARM.close()
    return _POOL.evict_all()


def pooled_session_ids():
    """Currently idle AGY session IDs in this process's pool (for diagnostics/tests)."""
    return _POOL.session_ids()


def has_pooled_session(session_id):
    """True when *session_id* currently has a live, non-expired idle entry in the pool."""
    return _POOL.has_idle(session_id)


def _chat_turn_impl(*, text, cwd, session_id=None, on_text=None, on_permission=None, cancelled=None, on_session=None, on_usage=None, full_access=False, model=None, managed_home=None, mcp_servers=None, take_steer=None, on_steer_failure=None, on_steer_accepted=None, connection_factory=None, media=None, on_activity=None, on_thought=None, thought_level=None, on_elicitation=None, on_unsupported_elicitation=None, session_instructions=None, roots=None, system_prompt_append=None, repeat_rules=False, delivery=None, pool_scope=None, on_pool_evict=None, on_segment_end=None, on_resume_fallback=None, resume_fallback_user_text=None, proxy_url=None, sandbox_mode=None):
    """One whole turn, reusing a live per-session `agy acp` process when eligible."""
    media_mod, rules = _sibling('media'), _sibling('session_instructions')
    instructions = system_prompt_append or session_instructions
    # A native multimodal turn may still arrive as the content list itself; its text parts become
    # the prompt and its other parts join this turn's own attachments (never a repr re-parse).
    text, inline = media_mod.coerce_message(text)
    if inline:
        media = inline + list(media or ())
    if not isinstance(text, str) or (not text.strip() and not media):
        raise ValueError('expected a non-empty user message')
    prepared = {}

    def prepare(hello):
        """Decide the whole prompt from the agent's advertised capabilities (may raise)."""
        blocks, notices = media_mod.build_prompt(
            text, media, media_mod.Caps.from_initialize(hello), cwd=cwd, roots=roots)
        install = rules.mode(hello, instructions, resuming=bool(session_id), repeat_text=bool(repeat_rules))
        if install == rules.TEXT_MODE:
            note = rules.fallback_text(instructions)
            if note:
                # Prefixed into the turn's own text block: one text block, so a peer that only
                # understands a single text block still gets a valid prompt.
                if blocks and blocks[0].get('type') == 'text':
                    blocks[0]['text'] = f"{note}\n\n{blocks[0]['text']}"
                else:
                    blocks.insert(0, {'type': 'text', 'text': note})
        append_meta = rules.session_meta(instructions) if install == rules.META_MODE else None
        prepared.update(blocks=blocks, notices=notices, install=install, append_meta=append_meta)
        return {'blocks': blocks, 'notices': notices, 'install': install,
                'append_meta': append_meta}

    cfg = runtime_settings()
    idle_timeout = cfg['idle_timeout_seconds']
    tool_idle_timeout = cfg.get('tool_idle_timeout_seconds')
    max_timeout = cfg['max_turn_seconds']
    pool_ttl = cfg['pool_idle_ttl_seconds']
    pool_flag = cfg['session_pool']

    connect = connection_factory or Connection
    can_pool = (
        connection_factory is None
        and Connection is _DEFAULT_CONNECTION
        and pool_ttl > 0
        and pool_flag is not False
    )

    sent = {'prompt_sent': False}
    if delivery is not None:
        # The key always exists, so "absent" can never be confused with "not looked at yet".
        delivery.setdefault('prompt_sent', False)

    def mark_sent():
        sent['prompt_sent'] = True
        _LAST_TURN_DIAG.prompt_sent = True
        if delivery is not None:
            delivery['prompt_sent'] = True

    def _before_prompt_watermark(sid):
        try:
            return _sibling('native_usage').transcript_step_watermark(sid, managed_home)
        except Exception:
            return -1

    def finish_turn(sid, current, stop, events, *, pooled, before_step=-1, resumed_fallback=False):
        official_error = events.finalize_reply(stop)
        notices = tuple(prepared.get('notices') or ())
        has_side_effects = bool(events._tool_calls_seen) or bool(events.pieces)
        if official_error is not None:
            is_verification = bool(_VERIFICATION_NOTICE_RE.fullmatch(official_error))
            err_code = events.error_code or _classify_official_notice(official_error)
            err_msg = _VERIFICATION_REQUIRED_DIAG if is_verification else _sanitize_official_notice_error(official_error, err_code)
            result = {'session_id': sid, 'text': '', 'stop_reason': 'error',
                      'upstream_stop_reason': stop, 'error': err_msg,
                      'model': current, 'instructions': prepared.get('install', rules.EMPTY_MODE),
                      'prompt_sent': sent['prompt_sent'], 'media_notices': notices,
                      'pooled': False, 'has_side_effects': has_side_effects,
                      'resumed_fallback': bool(resumed_fallback)}
            if err_code:
                result['error_code'] = err_code
        else:
            full_reply = ''.join(events.pieces)
            tail_segment = ''.join(events._segment_pieces)
            segmented = bool(events._completed_segments)
            last_segment = tail_segment if tail_segment.strip() else (
                events._completed_segments[-1] if events._completed_segments else full_reply
            )
            incomplete = bool(stop and stop not in ('end_turn', 'cancelled'))
            result = {'session_id': sid, 'text': full_reply, 'last_segment': last_segment,
                      'segmented': segmented, 'stop_reason': stop,
                      'incomplete': incomplete,
                      'model': current, 'instructions': prepared.get('install', rules.EMPTY_MODE),
                      'prompt_sent': sent['prompt_sent'], 'media_notices': notices,
                      'pooled': pooled,
                      'resumed_fallback': bool(resumed_fallback)}
            if sent['prompt_sent']:
                try:
                    turn_usage = _sibling('native_usage').collect_turn_usage(
                        sid,
                        after_step=before_step,
                        gen_seconds=events._gen_accum_s,
                        started_at=events._turn_started_epoch,
                        ended_at=events._turn_ended_epoch,
                        first_chunk_at=events._first_chunk_epoch,
                        thought_chars=events._thought_chars,
                        text_chars=events._text_chars,
                        completed_segments=len(events._completed_segments),
                        tool_calls=len(events._tool_calls_seen),
                        managed_home=managed_home,
                    )
                except Exception:
                    turn_usage = None
                if isinstance(turn_usage, dict):
                    result['turn_usage'] = turn_usage
        if (declared_thought := events.current_thought_level()) is not None:
            result['thought_level'] = declared_thought
        if rules.normalize(instructions):
            result['system_prompt_applied'] = prepared.get('install') == rules.META_MODE
        return result, official_error

    def _prepare_prompt_blocks(sid, opened):
        blocks = list(prepared['blocks'])
        resumed_fb = bool((opened or {}).get('resumed_fallback'))
        if resumed_fb:
            note_for_empty = None
            if prepared.get('install') == rules.EMPTY_MODE and rules.normalize(instructions):
                note_for_empty = rules.fallback_text(instructions)
                if note_for_empty:
                    prepared['install'] = rules.TEXT_MODE
            prefix = None
            if callable(on_resume_fallback):
                replay_prefix = on_resume_fallback(sid, opened)
                if isinstance(replay_prefix, str) and replay_prefix.strip():
                    prefix = replay_prefix.strip()
            if resume_fallback_user_text is not None:
                media_only = [b for b in blocks if isinstance(b, dict) and b.get('type') != 'text']
                rules_note = note_for_empty or (
                    rules.fallback_text(instructions)
                    if prepared.get('install') == rules.TEXT_MODE and rules.normalize(instructions)
                    else None
                )
                rebuilt_parts = [
                    p for p in (rules_note, prefix, resume_fallback_user_text)
                    if isinstance(p, str) and p.strip()
                ]
                rebuilt_text = '\n\n'.join(rebuilt_parts)
                blocks = ([{'type': 'text', 'text': rebuilt_text}] if rebuilt_text else []) + media_only
            else:
                if note_for_empty:
                    if blocks and blocks[0].get('type') == 'text':
                        blocks[0] = {**blocks[0], 'text': f"{note_for_empty}\n\n{blocks[0]['text']}"}
                    else:
                        blocks.insert(0, {'type': 'text', 'text': note_for_empty})
                if prefix:
                    if blocks and blocks[0].get('type') == 'text':
                        blocks[0] = {**blocks[0], 'text': f"{prefix}\n\n{blocks[0]['text']}"}
                    else:
                        blocks.insert(0, {'type': 'text', 'text': prefix})
        return blocks, resumed_fb

    req_sandbox_mode = _normalize_sandbox_mode(sandbox_mode) if sandbox_mode is not None else _sandbox_mode_from_rt(cfg)
    if managed_home is None and req_sandbox_mode == 'identity':
        req_sandbox_mode = 'strict'
    ar_mod = _sibling('account_runtime')

    if not can_pool:
        conn_extra = {}
        if proxy_url:
            conn_extra['proxy_url'] = proxy_url
        if _needs_mcp_worker(mcp_servers):
            conn_extra['http_mcp'] = True
        if _accepts_kwarg(connect, 'sandbox'):
            conn_extra['sandbox'] = req_sandbox_mode
        with connect(cwd, full_access=full_access, managed_home=managed_home, **conn_extra) as client:
            events = _Events(client, on_usage, on_text, on_permission, on_activity, on_thought=on_thought,
                             on_elicitation=on_elicitation, on_unsupported_elicitation=on_unsupported_elicitation,
                             on_segment_end=on_segment_end)
            _LAST_TURN_DIAG.events = events
            sid, _, opened = _open(client, events, session_id, on_session, mcp_servers=mcp_servers,
                                   prepare=prepare, cancelled=cancelled)
            current = _select_turn_model(client, events, sid, model, thought_level)
            _LAST_TURN_DIAG.model = current
            prompt_blocks, resumed_fb = _prepare_prompt_blocks(sid, opened)
            before_step = _before_prompt_watermark(sid)
            stop = events.prompt(prompt_blocks, cancelled, idle_timeout, max_timeout=max_timeout,
                                 tool_idle_timeout=tool_idle_timeout,
                                 take_steer=take_steer, on_steer_failure=on_steer_failure,
                                 on_steer_accepted=on_steer_accepted, mark_sent=mark_sent)
            result, _ = finish_turn(sid, current, stop, events, pooled=False, before_step=before_step,
                                    resumed_fallback=resumed_fb)
            return result

    resolved_cwd = str(Path(cwd).resolve(strict=True))
    exe_str = str(Path.home() / '.gemini/bin/agy')
    norm_home = _norm_home(managed_home)
    mcp_sig = _mcp_signature(mcp_servers)
    elicitation_adv = on_elicitation is not None
    scope_id = str(pool_scope or '')
    if norm_home is not None:
        ar_mod.validate_managed_workspace(norm_home, resolved_cwd, sandbox_mode=req_sandbox_mode)
    try:
        if norm_home is not None:
            ar_mod.ensure_managed_cred_tree_integrity(norm_home)
        eff_sandbox_mode, cur_exe_fp = ar_mod.effective_sandbox_state(
            req_sandbox_mode, managed_home=norm_home, workspace=resolved_cwd, exe=exe_str,
        )
    except ValueError:
        if norm_home is not None:
            _POOL.evict_home(norm_home)
            _PREWARM.close_if_home(norm_home)
        raise
    inc_cust_flag = bool(cfg.get('include_default_customizations', False))
    cc_url = _reachable_cloud_code_url(cfg.get('cloud_code_url')) or ''
    proxy_sig = _proxy_signature(proxy_url=proxy_url)
    turn_generation = _POOL.generation()

    entry = _POOL.checkout(
        session_id,
        exe=exe_str,
        cwd=resolved_cwd,
        full_access=full_access is True,
        managed_home=norm_home,
        mcp_signature=mcp_sig,
        elicitation_advertised=elicitation_adv,
        pool_scope=scope_id,
        sandbox=eff_sandbox_mode,
        cloud_code_url=cc_url,
        proxy_sig=proxy_sig,
        include_default_customizations=inc_cust_flag,
        exe_fingerprint=cur_exe_fp,
    ) if session_id else None

    if entry is not None:
        events = _Events(entry.client, on_usage, on_text, on_permission, on_activity, on_thought=on_thought,
                         on_elicitation=on_elicitation, on_unsupported_elicitation=on_unsupported_elicitation,
                         on_segment_end=on_segment_end)
        _LAST_TURN_DIAG.events = events
        entry.restore_onto(events)
        if not entry.client.drain_idle(events.handle):
            _POOL.release_checked_out(entry.sid)
            _close_entries_async([entry], keep_scope=scope_id)
            entry = None
        else:
            try:
                prepared_warm = prepare(entry.hello)
            except BaseException:
                entry.sync_from(events, time.monotonic() + pool_ttl,
                                applied_model=entry.applied_model, applied_thought=entry.applied_thought)
                _POOL.checkin(entry)
                raise
            if prepared_warm.get('append_meta') != entry.append_meta or repeat_rules:
                _POOL.release_checked_out(entry.sid)
                _close_entries_async([entry], keep_scope=scope_id)
                prepared.clear()
                entry = None

    if entry is not None:
        _LAST_TURN_DIAG.pool_hit = True
        if scope_id:
            entry.pool_scope = scope_id
        if on_pool_evict is not None:
            entry.on_evict = on_pool_evict
        try:
            if on_session:
                on_session(entry.sid)
            if events.usage is not None and on_usage:
                on_usage(*events.usage)
            if (not model or model == entry.applied_model) and thought_level == entry.applied_thought:
                current = entry.applied_model or events.current_model()
            else:
                current = _select_turn_model(entry.client, events, entry.sid, model, thought_level)
            _LAST_TURN_DIAG.model = current
            before_step = _before_prompt_watermark(entry.sid)
            stop = events.prompt(prepared['blocks'], cancelled, idle_timeout, max_timeout=max_timeout,
                                 tool_idle_timeout=tool_idle_timeout,
                                 take_steer=take_steer, on_steer_failure=on_steer_failure,
                                 on_steer_accepted=on_steer_accepted, mark_sent=mark_sent)
            result, official_error = finish_turn(entry.sid, current, stop, events, pooled=True, before_step=before_step)
        except PromptTimedOut as exc:
            can_keep = (
                exc.cancel_acked
                and exc.late_outcome == 'cancelled_acked'
                and not getattr(entry.client, '_last_exchange_dirty_steer', False)
                and entry.client.alive()
            )
            if can_keep:
                entry.sync_from(events, time.monotonic() + pool_ttl,
                                applied_model=current, applied_thought=thought_level)
                if _POOL.checkin(entry):
                    exc.pooled_after = True
                    _LAST_TURN_DIAG.pooled_after = True
                    raise
            _POOL.release_checked_out(entry.sid)
            _close_entries_async([entry])
            raise
        except BaseException:
            _POOL.release_checked_out(entry.sid)
            _close_entries_async([entry])
            raise
        if official_error is None and entry.client.alive():
            entry.sync_from(events, time.monotonic() + pool_ttl,
                            applied_model=current, applied_thought=thought_level)
            if not _POOL.checkin(entry):
                result['pooled'] = False
        else:
            _POOL.release_checked_out(entry.sid)
            _close_entries_async([entry])
            result['pooled'] = False
        return result

    prewarm_client, prewarm_hello = _PREWARM.take(
        cwd=cwd,
        full_access=full_access is True,
        http_mcp=_needs_mcp_worker(mcp_servers),
        want_elicitation=on_elicitation is not None,
        sandbox=eff_sandbox_mode,
        cloud_code_url=cc_url,
        proxy_sig=proxy_sig,
        include_default_customizations=inc_cust_flag,
        managed_home=managed_home,
        exe_fingerprint=cur_exe_fp,
    )
    if prewarm_client is not None:
        client = prewarm_client
        _LAST_TURN_DIAG.prewarm_hit = True
        _PREWARM.warm_async(
            delay_s=3.0,
            full_access=full_access is True,
            http_mcp=_needs_mcp_worker(mcp_servers),
            want_elicitation=on_elicitation is not None,
            managed_home=managed_home,
        )
    else:
        client = Connection(cwd, full_access=full_access, managed_home=managed_home,
                            sandbox=req_sandbox_mode,
                            include_default_customizations=inc_cust_flag,
                            proxy_url=proxy_url,
                            **({'http_mcp': True} if _needs_mcp_worker(mcp_servers) else {}))
        client.__enter__()
        _PREWARM.warm_async(
            delay_s=3.0,
            full_access=full_access is True,
            http_mcp=_needs_mcp_worker(mcp_servers),
            want_elicitation=on_elicitation is not None,
            managed_home=managed_home,
        )
    actual_sandbox_mode = getattr(client, 'effective_sandbox_mode', eff_sandbox_mode)
    actual_exe_fp = str(getattr(client, 'exe_fingerprint', '') or '')
    identity_verified = bool(actual_exe_fp) or (actual_sandbox_mode != 'off')

    tracked_sid = None
    hello = None
    current = None
    events = None

    def _on_session_tracked(bound_sid):
        nonlocal tracked_sid
        tracked_sid = str(bound_sid)
        _POOL.mark_checked_out(tracked_sid)
        if on_session:
            on_session(bound_sid)

    try:
        events = _Events(client, on_usage, on_text, on_permission, on_activity, on_thought=on_thought,
                         on_elicitation=on_elicitation, on_unsupported_elicitation=on_unsupported_elicitation,
                         on_segment_end=on_segment_end)
        _LAST_TURN_DIAG.events = events
        sid, _, opened = _open(client, events, session_id, _on_session_tracked, mcp_servers=mcp_servers,
                               prepare=prepare, cancelled=cancelled, preinitialized_hello=prewarm_hello)
        hello = (opened or {}).get('hello')
        current = _select_turn_model(client, events, sid, model, thought_level)
        _LAST_TURN_DIAG.model = current
        prompt_blocks, resumed_fb = _prepare_prompt_blocks(sid, opened)
        before_step = _before_prompt_watermark(sid)
        stop = events.prompt(prompt_blocks, cancelled, idle_timeout, max_timeout=max_timeout,
                             tool_idle_timeout=tool_idle_timeout,
                             take_steer=take_steer, on_steer_failure=on_steer_failure,
                             on_steer_accepted=on_steer_accepted, mark_sent=mark_sent)
        keep_warm = _is_poolable_peer(hello, pool_flag) and client.alive() and identity_verified
        result, official_error = finish_turn(sid, current, stop, events, pooled=keep_warm, before_step=before_step,
                                             resumed_fallback=resumed_fb)
    except PromptTimedOut as exc:
        can_keep = (
            exc.cancel_acked
            and exc.late_outcome == 'cancelled_acked'
            and not getattr(client, '_last_exchange_dirty_steer', False)
            and client.alive()
            and bool(tracked_sid)
            and events is not None
            and _is_poolable_peer(hello, pool_flag)
            and identity_verified
        )
        if can_keep:
            warm = _PooledSession(
                sid=tracked_sid,
                client=client,
                exe=exe_str,
                cwd=resolved_cwd,
                full_access=full_access is True,
                managed_home=norm_home,
                mcp_signature=mcp_sig,
                hello=hello,
                append_meta=prepared.get('append_meta'),
                elicitation_advertised=elicitation_adv,
                events=events,
                idle_deadline=time.monotonic() + pool_ttl,
                pool_scope=scope_id,
                on_evict=on_pool_evict,
                applied_model=current,
                applied_thought=thought_level,
                sandbox=actual_sandbox_mode,
                cloud_code_url=cc_url,
                proxy_sig=proxy_sig,
                generation=turn_generation,
                include_default_customizations=inc_cust_flag,
                exe_fingerprint=actual_exe_fp,
            )
            if _POOL.checkin(warm):
                exc.pooled_after = True
                _LAST_TURN_DIAG.pooled_after = True
            raise
        _POOL.release_checked_out(tracked_sid or session_id)
        _close_client_tracked(client, norm_home, actual_sandbox_mode)
        raise
    except BaseException:
        _POOL.release_checked_out(tracked_sid or session_id)
        _close_client_tracked(client, norm_home, actual_sandbox_mode)
        raise
    if keep_warm and official_error is None and client.alive():
        warm = _PooledSession(
            sid=sid,
            client=client,
            exe=exe_str,
            cwd=resolved_cwd,
            full_access=full_access is True,
            managed_home=norm_home,
            mcp_signature=mcp_sig,
            hello=hello,
            append_meta=prepared.get('append_meta'),
            elicitation_advertised=elicitation_adv,
            events=events,
            idle_deadline=time.monotonic() + pool_ttl,
            pool_scope=scope_id,
            on_evict=on_pool_evict,
            applied_model=current,
            applied_thought=thought_level,
            sandbox=actual_sandbox_mode,
            cloud_code_url=cc_url,
            proxy_sig=proxy_sig,
            generation=turn_generation,
            include_default_customizations=inc_cust_flag,
            exe_fingerprint=actual_exe_fp,
        )
        if not _POOL.checkin(warm):
            result['pooled'] = False
    else:
        _POOL.release_checked_out(tracked_sid or sid)
        _close_client_tracked(client, norm_home, actual_sandbox_mode)
        result['pooled'] = False
    return result


def _ms(a, b):
    try:
        if a is None or b is None:
            return '-'
        return str(max(0, int(round((float(b) - float(a)) * 1000))))
    except (TypeError, ValueError):
        return '-'


@functools.wraps(_chat_turn_impl)
def chat_turn(**kwargs):
    """``_chat_turn_impl`` plus one ``agy acp metrics:`` log line per turn, whatever the ending."""
    t0 = time.time()
    _LAST_TURN_DIAG.events = None
    _LAST_TURN_DIAG.model = None
    _LAST_TURN_DIAG.pool_hit = False
    _LAST_TURN_DIAG.prewarm_hit = False
    _LAST_TURN_DIAG.prompt_sent = False
    _LAST_TURN_DIAG.pooled_after = False
    sid = kwargs.get('session_id')
    try:
        was_pooled = bool(sid and sid in pooled_session_ids())
    except Exception:
        was_pooled = None
    result, outcome = None, 'error'
    try:
        result = _chat_turn_impl(**kwargs)
        outcome = str(result.get('stop_reason') or 'unknown')
        return result
    except PromptTimedOut as exc:
        outcome = 'timeout_acked' if exc.cancel_acked else 'timeout_unacked'
        raise
    except PromptOutcomeUnknown:
        outcome = 'unknown'
        raise
    except InterruptedError as exc:
        sent_now = bool(getattr(_LAST_TURN_DIAG, 'prompt_sent', False))
        msg_text = str(exc or '')
        if not sent_now or 'before send' in msg_text or 'before creating a session' in msg_text:
            outcome = 'cancelled_before_send'
        else:
            outcome = 'stop_unacked'
        raise
    except BaseException as exc:
        outcome = type(exc).__name__
        raise
    finally:
        try:
            ev = getattr(_LAST_TURN_DIAG, 'events', None)
            diag_model = getattr(_LAST_TURN_DIAG, 'model', None)
            pool_hit = bool(getattr(_LAST_TURN_DIAG, 'pool_hit', False))
            prewarm_hit = bool(getattr(_LAST_TURN_DIAG, 'prewarm_hit', False))
            pooled_after_diag = bool(getattr(_LAST_TURN_DIAG, 'pooled_after', False))
            _LAST_TURN_DIAG.events = None
            _LAST_TURN_DIAG.model = None
            _LAST_TURN_DIAG.pool_hit = False
            _LAST_TURN_DIAG.prewarm_hit = False
            _LAST_TURN_DIAG.prompt_sent = False
            _LAST_TURN_DIAG.pooled_after = False
            if pool_hit:
                pool = 'hit'
            elif prewarm_hit:
                pool = 'prewarm'
            elif was_pooled is None:
                pool = '?'
            elif was_pooled:
                pool = 'miss_evicted'
            else:
                pool = 'miss'
            usage = dict((result or {}).get('turn_usage') or {})
            if not usage and ev is not None:
                total_chars = int(getattr(ev, '_thought_chars', 0) or 0) + int(getattr(ev, '_text_chars', 0) or 0)
                usage = {
                    'started_at': getattr(ev, '_turn_started_epoch', None),
                    'first_chunk_at': getattr(ev, '_first_chunk_epoch', None),
                    'generation_seconds': getattr(ev, '_gen_accum_s', None),
                    'output_tokens': (total_chars + 2) // 3 if total_chars > 0 else 0,
                    'tool_calls': len(getattr(ev, '_tool_calls_seen', ()) or ()),
                }
            started, first = usage.get('started_at'), usage.get('first_chunk_at')
            gen = usage.get('generation_seconds')
            logger.info(
                'agy acp metrics: pool=%s outcome=%s model=%s total_ms=%s startup_ms=%s ttft_ms=%s '
                'gen_s=%s out_tokens=%s tools=%s pooled_after=%s',
                pool, outcome, (result or {}).get('model') or diag_model or kwargs.get('model') or '-',
                _ms(t0, time.time()), _ms(t0, started), _ms(started, first),
                f'{float(gen):.2f}' if isinstance(gen, (int, float)) else '-',
                usage.get('output_tokens', '-'), usage.get('tool_calls', '-'),
                bool((result or {}).get('pooled') or pooled_after_diag),
            )
        except Exception:
            pass


def compact_session(*, cwd, session_id, full_access=False, on_usage=None, cancelled=None, managed_home=None):
    """Always resume. Never replace a missing session or fall back to a summarizer."""
    if not session_id:
        raise ValueError('no active agy session to compact')
    evict_pooled_session(session_id)
    cfg = runtime_settings()
    compact_idle = None if cfg['idle_timeout_seconds'] is None else max(150.0, cfg['idle_timeout_seconds'])
    compact_max = None if cfg['max_turn_seconds'] is None else max(300.0, cfg['max_turn_seconds'])
    with Connection(cwd, full_access=full_access, managed_home=managed_home) as client:
        events = _Events(client, on_usage, None, None)
        _open(client, events, session_id)
        result = {'session_id': session_id, 'status': 'unconfirmed', 'text': ''}
        if not events.wait_for_commands(cancelled):
            if cancelled and cancelled():
                return dict(result, status='cancelled')
            return dict(result, text='The session did not advertise /compact; nothing was sent.')
        if events.usage is not None and events.usage[0] == 0:
            # On an empty session real agy may treat /compact as a model question.
            return dict(result, status='skipped', text='The agy context is empty; nothing was sent.')
        before = _checkpoint_watermark(session_id, managed_home)
        sent_compact = {'sent': False}
        try:
            stop = events.prompt(
                '/compact',
                cancelled,
                compact_idle,
                max_timeout=compact_max,
                mark_sent=lambda: sent_compact.__setitem__('sent', True),
            )
        except InterruptedError as exc:
            if sent_compact['sent'] and not getattr(exc, 'cancel_acked', False) and 'before send' not in str(exc):
                return dict(
                    result,
                    status='unconfirmed',
                    text='Stop was not confirmed after /compact was sent; compaction may still be running.',
                )
            return dict(result, status='cancelled')
        if events.compaction == 'completed':
            return dict(result, status='compacted', evidence='acp_compaction_update')
        if stop == 'cancelled' or events.compaction == 'cancelled':
            return dict(result, status='cancelled')
        if stop != 'end_turn' or events.compaction == 'failed':
            return dict(result, text='agy did not confirm a completed compaction.')
        if before is not None:
            # CLI writes its official transcript asynchronously around end_turn.
            deadline = time.monotonic() + 1.2
            while True:
                after = _checkpoint_watermark(session_id, managed_home)
                if after and after[1] > before[0]:
                    return dict(result, status='compacted', evidence='native_checkpoint', checkpoint=after[1])
                if time.monotonic() >= deadline:
                    break
                time.sleep(.1)
        return dict(result, text='Sent /compact to the original agy session. No new checkpoint was confirmed.')
