"""The agy CLI's own model catalog, read locally instead of guessed.

Two shapes exist on the wire and both are parsed here: ``agy models`` prints ``id<TAB>label``
lines and the ACP ``session/new`` reply carries ``models.availableModels[{modelId, name}]``.
IDs stay authoritative for validation and selection (``session/set_model``); names are
display metadata that distinguishes thinking levels from other suffixes.

Everything is bounded and cached in-process, keyed on the CLI, so a busy picker never spawns a
process per render: a hit is free, one miss costs one short subprocess, and a missing or wedged
binary degrades to the profile's curated floor instead of stalling the surface.
"""

from __future__ import annotations

from collections import OrderedDict
import contextvars
import json
import logging
import os
import re
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

#: How long a good listing stays authoritative. Catalogs change on CLI release timescales.
TTL_SECONDS = 600.0
#: A failed read is retried soon — but not once per render while the CLI is missing.
FAILURE_TTL_SECONDS = 30.0
#: Hard bound on the subprocess. A listing takes ~2 s; anything past this is a wedge.
TIMEOUT_SECONDS = 8.0

#: Values that stand for "whatever the CLI picks", not for a catalog id.
PLACEHOLDER_IDS = frozenset({"", "agy", "antigravity"})

#: The key a session's ``model_config`` keeps the AGY handle under (adapter's ``STATE_KEY``).
STATE_KEY = "agy_acp_session"

#: A model id as the CLI spells it: no whitespace, no label text.
_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/+-]*$")
#: What makes a lone token an id rather than a header word or a status word (``ID``, ``Loading``).
_ID_SHAPE = re.compile(r"[0-9._:/+-]")
#: Column heads a table header row can print instead of a first model id.
_HEADER_WORDS = frozenset({"id", "model", "models", "name", "label", "available"})

#: JSON keys that may carry the list, most specific first.
_LIST_KEYS = ("availableModels", "available_models", "models", "data", "items")
#: Per-item keys that carry the id.
_ID_KEYS = ("modelId", "model_id", "id", "value", "model")

_lock = threading.Lock()
#: ``binary:profile:account:revision:home -> (read at, id-to-name map or None)``; ``None`` is a
#: cached failure and the account + revision in the key keeps logs and cross-process switches apart.
_cache: OrderedDict[str, tuple[float, Optional[dict[str, str]]]] = OrderedDict()
_generation = 0
#: Per-key monotonic refresh counter so a manual ``force_refresh`` supersedes stale reads.
_key_generations: dict[str, int] = {}
#: ``entry_key -> (global_generation, key_generation)`` for in-flight refreshes.
_inflight: dict[str, tuple[int, int]] = {}


def _now() -> float:
    return time.monotonic()


def ttl_for(listing) -> float:
    return TTL_SECONDS if listing else FAILURE_TTL_SECONDS


def _resolve_binary() -> Optional[str]:
    """Same user-installed executable as chat and quota; never a project PATH entry."""
    path = Path.home() / '.gemini/bin/agy'
    return str(path) if path.is_file() and os.access(path, os.X_OK) else None


def _raw_listing(binary: str, *, timeout: float) -> Optional[str]:
    """One bounded ``models`` call. None on any failure: the caller caches the degrade."""
    env = {k: os.environ[k] for k in ('HOME', 'USER', 'LOGNAME', 'LANG', 'TMPDIR', 'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY', 'NO_PROXY') if k in os.environ}
    env['PATH'] = '/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin'
    try:
        completed = subprocess.run(
            [binary, "models"], capture_output=True, text=True, timeout=timeout,
            stdin=subprocess.DEVNULL, env=env, cwd=str(Path(binary).parent), check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        logger.debug("agy models failed: %s", exc)
        return None
    return (completed.stdout or None) if completed.returncode == 0 else None


def _id_of(item) -> str:
    if isinstance(item, str):
        return item.strip()
    if isinstance(item, dict):
        for key in _ID_KEYS:
            value = item.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return ""


def _items_from_json(payload) -> Optional[list]:
    """The row list of a JSON listing, or None when *payload* is not one."""
    if isinstance(payload, list):
        return payload
    if not isinstance(payload, dict):
        return None
    for key in _LIST_KEYS:
        value = payload.get(key)
        if isinstance(value, list):
            return value
        if isinstance(value, dict):  # e.g. {"models": {"availableModels": [...]}}
            for nested in _LIST_KEYS:
                if isinstance(value.get(nested), list):
                    return value[nested]
    return None


def _parse_json(raw: str) -> Optional[list[tuple[str, str]]]:
    """Parse a JSON listing (the ACP shape and its flat variants); None when *raw* is not JSON."""
    start = min((idx for idx in (raw.find("["), raw.find("{")) if idx >= 0), default=-1)
    if start < 0:
        return None
    try:
        payload = json.loads(raw[start:])
    except ValueError:
        return None
    items = _items_from_json(payload)
    if items is None:
        return None
    return [(_id_of(item), _name_of(item)) for item in items]


def _name_of(item) -> str:
    if isinstance(item, dict):
        for key in ("name", "label"):
            name = item.get(key)
            if isinstance(name, str) and name.strip():
                return name.strip()
    return ""


def _parse_text(raw: str) -> list[tuple[str, str]]:
    """Parse a column listing: ``id<TAB>label``, ``id   label`` or a bare id per line."""
    rows: list[tuple[str, str]] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        name = ""
        if "\t" in line or re.search(r"\s{2,}", line):
            head, name = (column.strip() for column in re.split(r"\t+|\s{2,}", line, maxsplit=1))
            # ``ID<TAB>MODEL`` is a header row, not a model called "ID".
            if head.lower() in _HEADER_WORDS:
                continue
        elif len(line.split()) == 1:
            # A bare word is only a model when it has an id's shape (a digit or a
            # separator): the CLI's progress line and a column header are bare words too.
            if not _ID_SHAPE.search(line):
                continue
            head = line
        else:
            # "Fetching available models..." and other prose: no column, several words.
            continue
        rows.append((head, name))
    return rows


def parse_listing_names(raw: Optional[str]) -> dict[str, str]:
    """Ordered official IDs and names (empty when absent)."""
    if not isinstance(raw, str) or not raw.strip():
        return {}
    rows = _parse_json(raw)
    if rows is None:
        rows = _parse_text(raw)
    names: dict[str, str] = {}
    for model, name in rows:
        if _ID.fullmatch(model) and not names.get(model):
            names[model] = name
    return names


def parse_listing(raw: Optional[str]) -> list[str]:
    """Model ids of a listing in any known shape, de-duplicated, in order."""
    return list(parse_listing_names(raw))


# ── scopes ────────────────────────────────────────────────────────────────────────────────────
#
# A catalog belongs to ONE login. Two scopes exist and they must never borrow each other's list:
#
# * ``default-account`` — the new-chat default route (``/model``, the Desktop picker, ``hermes
#   model``). With no session to bind to, this is the only honest answer, so a surface says so
#   with :data:`DEFAULT_NOTE` instead of implying the open chat's own login.
# * ``session`` — a chat that already owns an ACP handle. ``session_route`` reads the account the
#   handle was opened under, which is the one the turn will use; a model only the default login
#   serves is NOT available to that chat.
#
# Entries are cached per ``binary:account:home``, so the two scopes share one process without
# overwriting each other, and :func:`invalidate` drops both.

DEFAULT_SCOPE = "default-account"
SESSION_SCOPE = "session"
SYSTEM_SCOPE = "system-login"

#: Wording a surface prints for each scope (short: it rides a picker row/heading).
DEFAULT_NOTE = "新聊天默认账号"
SESSION_NOTE = "本聊天绑定账号"
SYSTEM_NOTE = "系统登录"
UNKNOWN_NOTE = "未知（未绑定或未登录）"
#: Sentinel passed by hosts/profile hooks when a session's persisted binding could not be read.
UNKNOWN_STATE = object()

#: Accounts are few; a long-lived gateway re-rendering many of them still stays bounded (LRU).
CACHE_LIMIT = 32


def _entry_key(
    binary: Optional[str],
    account: str,
    home: Optional[str],
    *,
    profile: Optional[str] = None,
    revision: Optional[int] = None,
) -> str:
    if profile is None and revision is None:
        return f'{binary or "missing"}:{account}:{home or "system"}'
    rev_part = "" if revision is None else str(revision)
    return f'{binary or "missing"}:{profile or ""}:{account}:{rev_part}:{home or "system"}'


def _handle(state) -> dict:
    """The AGY handle of a persisted ``model_config`` (or of the handle dict itself).

    Callers hand over a session row's whole ``model_config``; the handle lives under the provider's
    own key there. A dict that already IS a handle (``_read_state``'s shape) is taken as is.
    """
    if not isinstance(state, dict):
        return {}
    inner = state.get(STATE_KEY)
    return dict(inner) if isinstance(inner, dict) else dict(state)


def _route(state: Any) -> tuple[str, Optional[str], Optional[str]]:
    """``(scope, account, home)`` for a session state, or for the default route when it is None.

    Raises ``ValueError`` for a stored binding that cannot be trusted (an invalid account id, a
    managed-only profile refusing system login, an unreadable store) — the caller answers
    ``None``, never a guess.
    """
    from .account_runtime import route_for_turn

    if state is UNKNOWN_STATE:
        raise ValueError("AGY session binding unavailable")
    if isinstance(state, dict) and STATE_KEY in state and state[STATE_KEY] is not None and not isinstance(state[STATE_KEY], dict):
        raise ValueError("Invalid stored AGY session binding")
    handle = _handle(state)
    if not str(handle.get("session_id") or "").strip():
        # No handle yet: both account and home come from ONE route_for_turn({}) snapshot so a
        # concurrent switch between active() reads cannot pair account B with home A.
        account, home = route_for_turn({})
        return DEFAULT_SCOPE, account or "system", (str(home) if home is not None else None)
    account, home = route_for_turn(handle)
    return (SYSTEM_SCOPE if account == "system" else SESSION_SCOPE), account, (
        str(home) if home is not None else None)


def _cached(key: str, *, force_refresh: bool) -> tuple[bool, Optional[dict[str, str]]]:
    """``(hit, names)`` for *key*; a cached failure answers ``(True, None)``."""
    entry = _cache.get(key)
    if entry is None or force_refresh:
        return False, None
    at, names = entry
    if _now() - at < ttl_for(names):
        _cache.move_to_end(key)
        return True, dict(names) if names is not None else None
    return False, None


def _fetch_listing(binary: str, scope_home: Optional[str]) -> Optional[dict[str, str]]:
    from .account_runtime import model_listing

    try:
        raw = model_listing(scope_home) if scope_home is not None else _raw_listing(binary, timeout=TIMEOUT_SECONDS)
    except (ValueError, OSError, RuntimeError):
        raw = None
    return parse_listing_names(raw) or None


def _spawn_refresh(
    binary: str, scope_home: Optional[str], key: str, generation: int, key_generation: int,
) -> None:
    """Warm one ``key`` in a daemon thread; caller already recorded ``_inflight[key]``."""
    def _worker() -> None:
        try:
            names = _fetch_listing(binary, scope_home)
            with _lock:
                if generation == _generation and key_generation == _key_generations.get(key, 0):
                    _remember(key, names)
        finally:
            with _lock:
                if _inflight.get(key) == (generation, key_generation):
                    _inflight.pop(key, None)

    ctx = contextvars.copy_context()
    thread = threading.Thread(target=ctx.run, args=(_worker,), daemon=True, name="agy-catalog-refresh")
    try:
        thread.start()
    except Exception:
        with _lock:
            if _inflight.get(key) == (generation, key_generation):
                _inflight.pop(key, None)


def _listing(
    scope_home: Optional[str],
    *,
    force_refresh: bool,
    account: str,
    non_blocking: bool = False,
    profile: Optional[str] = None,
    revision: Optional[int] = None,
) -> Optional[dict[str, str]]:
    """This scope's IDs and names, or ``None`` when the CLI could not answer for it."""
    binary = _resolve_binary()
    key = _entry_key(binary, account, scope_home, profile=profile, revision=revision)
    with _lock:
        hit, names = _cached(key, force_refresh=force_refresh)
        if hit:
            return names
        if not binary:
            _remember(key, None)
            return None
        if non_blocking and not force_refresh:
            stale = _cache.get(key)
            stale_names = dict(stale[1]) if (stale is not None and stale[1]) else None
            cur_kgen = _key_generations.get(key, 0)
            if _inflight.get(key) != (_generation, cur_kgen) or cur_kgen == 0:
                cur_kgen += 1
                _key_generations[key] = cur_kgen
                _inflight[key] = (_generation, cur_kgen)
                _spawn_refresh(binary, scope_home, key, _generation, cur_kgen)
            return stale_names
        generation = _generation
        cur_kgen = _key_generations.get(key, 0)
        if force_refresh or cur_kgen == 0 or _inflight.get(key) != (generation, cur_kgen):
            cur_kgen += 1
            _key_generations[key] = cur_kgen
            _inflight[key] = (generation, cur_kgen)
            marked_inflight = True
        else:
            marked_inflight = False

    try:
        names = _fetch_listing(binary, scope_home)
        with _lock:
            if generation == _generation and cur_kgen == _key_generations.get(key, 0):
                _remember(key, names)
        return dict(names) if names else None
    finally:
        if marked_inflight:
            with _lock:
                if _inflight.get(key) == (generation, cur_kgen):
                    _inflight.pop(key, None)


def _remember(key: str, names: Optional[dict[str, str]]) -> None:
    """Store one entry (caller holds the lock); LRU-evict beyond :data:`CACHE_LIMIT`."""
    if key in _cache:
        _cache.pop(key, None)
    while len(_cache) >= CACHE_LIMIT:
        _cache.popitem(last=False)
    _cache[key] = (_now(), names)


def models(*, force_refresh: bool = False, non_blocking: bool = False) -> Optional[list[str]]:
    """The **default account's** catalog — what a NEW chat will use. ``None`` when unreadable.

    ``None`` lets the caller keep its curated floor: an empty list would advertise "no models"
    for what is really "not read". A successful run that parses to no id at all is reported as
    ``None`` too — the picker keeps its ``agy`` row instead of a dead, empty group.

    This is NOT proof of what an open chat can serve: a chat already bound to another account must
    read :func:`scoped_listing`, which says where its list comes from.
    """
    return scoped_listing(None, force_refresh=force_refresh, non_blocking=non_blocking)[0]


# Only known fixed-choice IDs from ACP; the current host accepts a reasoning boolean, not a ladder.
FIXED_MODELS = frozenset({
    'gemini-pro-orchestrator', 'gemini-pro-orchestrator-neon', 'gemini-pro-orchestrator-argon',
    'gpt-oss-120b-medium',
})
_THOUGHT_TIERS = frozenset({'none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra'})
_TIER_LABEL = re.compile(r'^(.+?)\s+\(([^()]+)\)$')


_ORDERED_THOUGHT_TIERS = ('none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra')


def _picker_families_and_efforts(names: dict[str, str]) -> tuple[dict[str, str], dict[str, list[str]]]:
    """Collapse multi-tier suffixed IDs into one standalone family ID + its declared effort tiers."""
    variants: dict[str, list[tuple[str, str, str]]] = {}
    for model, name in names.items():
        family, _, tier = model.rpartition('-')
        match = _TIER_LABEL.fullmatch(name)
        if family and tier in _THOUGHT_TIERS and match and match[2].casefold() == tier:
            variants.setdefault(family, []).append((model, match[1], tier))
    collapsed: dict[str, tuple[str, str]] = {}
    efforts: dict[str, list[str]] = {}
    rank = {t: idx for idx, t in enumerate(_ORDERED_THOUGHT_TIERS)}
    for family, entries in variants.items():
        labels = {label for _, label, _ in entries}
        tiers = {tier for _, _, tier in entries}
        if len(tiers) < 2 or len(labels) != 1:
            continue
        label = next(iter(labels))
        if family in names and names[family] != label:
            continue
        collapsed.update((model, (family, label)) for model, _, _ in entries)
        efforts[family] = sorted(tiers, key=lambda t: rank.get(t, 99))
    grouped: dict[str, str] = {}
    for model, name in names.items():
        family, title = collapsed.get(model, (model, name))
        grouped.setdefault(family, title)
    return grouped, efforts


def _picker_families(names: dict[str, str]) -> dict[str, str]:
    """Use one family ID only for corroborated siblings of the same official label."""
    return _picker_families_and_efforts(names)[0]


def scoped_listing(
    state: Any, *, force_refresh: bool = False, non_blocking: bool = False,
) -> tuple[Optional[list[str]], dict]:
    """IDs and display metadata from the same account and catalog read.

    With no AGY handle in *state*, use the new-chat default route and label it accordingly.
    """
    try:
        kind, account, home = _route(state)
    except (ValueError, OSError, RuntimeError):
        return None, {"scope": "unknown", "bound": False, "account": None, "note": UNKNOWN_NOTE}
    profile_key = None
    revision_key = None
    try:
        from .account_store import get_store
        store = get_store()
        profile_key = str(store.profile)
        if kind == DEFAULT_SCOPE:
            active_id, revision_key = store.active()
            if (active_id or "system") != (account or "system"):
                kind, account, home = _route(state)
                active_id, revision_key = store.active()
    except Exception:
        pass
    note = {DEFAULT_SCOPE: DEFAULT_NOTE, SESSION_SCOPE: SESSION_NOTE, SYSTEM_SCOPE: SYSTEM_NOTE}[kind]
    raw_names = _listing(
        home,
        force_refresh=force_refresh,
        account=account or "system",
        non_blocking=non_blocking,
        profile=profile_key,
        revision=revision_key if kind == DEFAULT_SCOPE else None,
    ) or {}
    names, efforts = _picker_families_and_efforts(raw_names)
    meta: dict[str, Any] = {
        "scope": kind, "bound": kind != DEFAULT_SCOPE, "account": account, "note": note,
        "model_names": {model: name for model, name in (names or {}).items() if name},
    }
    if efforts:
        meta["model_efforts"] = efforts
    if raw_names:
        meta["raw_models"] = list(raw_names)
    return (list(names) if names else None), meta


def invalidate() -> None:
    """Drop every scope's memo (``/model --refresh``, a CLI install, a sign-in or account change)."""
    global _generation
    with _lock:
        _generation += 1
        _cache.clear()
        _inflight.clear()


def real_model(model: Optional[str]) -> Optional[str]:
    """*model* when it is a catalog id worth forwarding, else None (placeholders, blanks)."""
    value = (model or "").strip()
    return value if value.lower() not in PLACEHOLDER_IDS else None
