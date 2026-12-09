"""Loopback-only, read-only client for local AGY Relay telemetry events.

Talks strictly to ``<cloud_code_url>/__agy_relay_events?since=<seq>&limit=<n>``
on loopback hosts (``127.0.0.1``, ``localhost``, ``::1``) with zero proxy and a
short fail-open timeout (0.35s default) so an offline or disabled relay never
stalls turns or dashboard requests.
"""

from __future__ import annotations

from collections import deque
import json
import math
import re
import threading
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_DEFAULT_TIMEOUT_S = 0.35
_MAX_RESPONSE_BYTES = 1_048_576
_MAX_RECENT_EVENTS = 64
_MAX_TRACKED_URLS = 16
_REASONING_SUFFIX_RE = re.compile(
    r"-(?:none|minimal|low|medium|high|xhigh|max|ultra|thinking)$"
)
_NUMERIC_VERSION_SUFFIX_RE = re.compile(r"^\d{1,2}(?:-\d{1,2})*$")


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed redirect blocker so loopback telemetry never follows redirects."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ARG002
        if fp is not None:
            try:
                fp.close()
            except Exception:
                pass
        raise urllib.error.URLError("redirect blocked")


_NO_PROXY_OPENER = urllib.request.build_opener(
    urllib.request.ProxyHandler({}),
    _NoRedirectHandler(),
)


class _RelayState:
    __slots__ = ("last_seq", "recent", "seen_seqs", "online")

    def __init__(self) -> None:
        self.last_seq: int = 0
        self.recent: deque[dict[str, Any]] = deque(maxlen=_MAX_RECENT_EVENTS)
        self.seen_seqs: deque[int] = deque(maxlen=_MAX_RECENT_EVENTS * 4)
        self.online: bool = False


_lock = threading.Lock()
_states: dict[str, _RelayState] = {}


def is_loopback_relay_url(cloud_code_url: str | None) -> bool:
    """Return True iff *cloud_code_url* is a valid HTTP(S) loopback URL."""
    return _normalize_loopback_base(cloud_code_url) is not None


def _normalize_loopback_base(cloud_code_url: str | None) -> str | None:
    if not isinstance(cloud_code_url, str):
        return None
    raw = cloud_code_url.strip()
    if not raw or any(ch in raw for ch in ("\r", "\n", "\x00")):
        return None
    try:
        parsed = urllib.parse.urlsplit(raw)
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    host = (parsed.hostname or "").strip().lower()
    if host not in _LOOPBACK_HOSTS:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    netloc = f"[{host}]" if ":" in host else host
    if port is not None:
        netloc = f"{netloc}:{port}"
    base_path = parsed.path.rstrip("/")
    return urllib.parse.urlunsplit((scheme, netloc, base_path, "", ""))


def _state_for(base_url: str) -> _RelayState:
    state = _states.get(base_url)
    if state is None:
        while len(_states) >= _MAX_TRACKED_URLS:
            oldest_key = next(iter(_states))
            _states.pop(oldest_key, None)
        state = _RelayState()
        _states[base_url] = state
    return state


def _nonneg_int(val: Any) -> int | None:
    if isinstance(val, bool):
        return None
    if isinstance(val, (int, float)) and math.isfinite(val) and val >= 0:
        return int(val)
    return None


def _nonneg_float(val: Any) -> float | None:
    if isinstance(val, bool):
        return None
    if isinstance(val, (int, float)) and math.isfinite(val) and val >= 0:
        return float(val)
    return None


def _http_status_of(event: dict[str, Any]) -> int | None:
    for key in ("http_status", "status", "status_code"):
        val = _nonneg_int(event.get(key))
        if val is not None and 100 <= val <= 599:
            return val
    return None


def _breaker_of(event: dict[str, Any]) -> str | None:
    for key in ("breaker_fired", "breaker", "circuit_breaker"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def _error_record_of(event: dict[str, Any]) -> dict[str, Any] | None:
    http_status = _http_status_of(event)
    kind = str(event.get("kind") or event.get("type") or "").strip().lower()
    reason = None
    for key in ("error_reason", "reason", "error_code", "error"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            reason = val.strip()
            break
    is_err = (
        kind in ("error", "http_error", "upstream_error", "breaker")
        or event.get("ok") is False
        or (http_status is not None and http_status >= 400)
        or reason is not None
    )
    if not is_err:
        return None
    retry_after_s: float | None = None
    for key in ("retry_after_s", "retry_after", "retryAfterS"):
        cand = _nonneg_float(event.get(key))
        if cand is not None and cand > 0:
            retry_after_s = cand
            break
    return {
        "http_status": http_status,
        "error_reason": reason,
        "retry_after_s": retry_after_s,
    }


def _usage_fields_of(event: dict[str, Any]) -> dict[str, Any]:
    nested_usage = event.get("usage") if isinstance(event.get("usage"), dict) else {}
    nested_timing = event.get("timings") if isinstance(event.get("timings"), dict) else {}

    def _pick(keys: tuple[str, ...]) -> Any:
        for src in (event, nested_usage, nested_timing):
            for k in keys:
                if k in src and src[k] is not None:
                    return src[k]
        return None

    return {
        "prompt_tokens": _nonneg_int(_pick(("prompt_tokens", "input_tokens", "promptTokenCount"))),
        "cached_tokens": _nonneg_int(
            _pick(("cached_tokens", "cache_read_tokens", "cachedContentTokenCount"))
        ),
        "output_tokens": _nonneg_int(
            _pick(("output_tokens", "candidatesTokenCount"))
        ),
        "thoughts_tokens": _nonneg_int(
            _pick(("thoughts_tokens", "thinking_tokens", "thoughtsTokenCount"))
        ),
        "cache_hit_ratio": _nonneg_float(_pick(("cache_hit_ratio", "cacheHitRatio"))),
        "ttfb_ms": _nonneg_float(_pick(("ttfb_ms", "ttfbMs", "first_byte_ms"))),
        "first_visible_ms": _nonneg_float(
            _pick(("first_visible_ms", "firstVisibleMs"))
        ),
        "total_ms": _nonneg_float(_pick(("total_ms", "totalMs", "duration_ms"))),
    }


def fetch_events(
    cloud_code_url: str | None,
    *,
    since: int | None = None,
    limit: int = 50,
    timeout: float = _DEFAULT_TIMEOUT_S,
) -> tuple[int, list[dict[str, Any]]]:
    """Fetch relay events since *since*; fail-open returning ``(since or 0, [])``."""
    since_arg = max(0, int(since)) if since is not None else None
    base_url = _normalize_loopback_base(cloud_code_url)
    if base_url is None:
        return (since_arg if since_arg is not None else 0, [])

    with _lock:
        state = _state_for(base_url)
        effective_since = since_arg if since_arg is not None else state.last_seq

    bounded_limit = max(1, min(int(limit), 500))
    timeout_s = max(0.05, min(float(timeout), 5.0))
    query = urllib.parse.urlencode({"since": effective_since, "limit": bounded_limit})
    url = f"{base_url}/__agy_relay_events?{query}"

    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
        with _NO_PROXY_OPENER.open(req, timeout=timeout_s) as resp:
            status = getattr(resp, "status", 200)
            if status != 200:
                with _lock:
                    _state_for(base_url).online = False
                return effective_since, []
            raw = resp.read(_MAX_RESPONSE_BYTES + 1)
        if len(raw) > _MAX_RESPONSE_BYTES:
            return effective_since, []
        payload = json.loads(raw.decode("utf-8"))
    except (
        urllib.error.URLError,
        urllib.error.HTTPError,
        TimeoutError,
        OSError,
        ValueError,
        UnicodeDecodeError,
    ):
        with _lock:
            _state_for(base_url).online = False
        return effective_since, []

    raw_events: Any
    top_latest: int | None = None
    if isinstance(payload, dict):
        raw_events = payload.get("events", [])
        top_latest = _nonneg_int(payload.get("latest_seq"))
        if top_latest is None:
            top_latest = _nonneg_int(payload.get("latestSeq"))
        if top_latest is None:
            top_latest = _nonneg_int(payload.get("seq"))
    elif isinstance(payload, list):
        raw_events = payload
    else:
        return effective_since, []

    if not isinstance(raw_events, list):
        return effective_since, []

    events: list[dict[str, Any]] = []
    max_seq = effective_since
    if top_latest is not None and top_latest > max_seq:
        max_seq = top_latest

    for item in raw_events:
        if not isinstance(item, dict):
            continue
        ev_seq = _nonneg_int(item.get("seq"))
        if ev_seq is not None:
            if ev_seq > max_seq:
                max_seq = ev_seq
            if ev_seq <= effective_since:
                continue
        events.append(item)

    with _lock:
        state = _state_for(base_url)
        state.online = True
        if max_seq > state.last_seq:
            state.last_seq = max_seq
        for item in events:
            ev_seq = _nonneg_int(item.get("seq"))
            if ev_seq is not None:
                if ev_seq in state.seen_seqs:
                    continue
                state.seen_seqs.append(ev_seq)
            state.recent.append(item)

    return max_seq, events


def snapshot_cursor(cloud_code_url: str | None) -> int:
    """Read current ``latest_seq`` before a turn (``limit=1`` or cached)."""
    base_url = _normalize_loopback_base(cloud_code_url)
    if base_url is None:
        return 0
    with _lock:
        cached_seq = _state_for(base_url).last_seq
    latest_seq, _ = fetch_events(base_url, since=cached_seq, limit=1)
    return max(cached_seq, latest_seq)


def _norm_model_base(model: str | None) -> str:
    raw = str(model or "").strip().lower()
    if not raw:
        return ""
    if "/" in raw:
        raw = raw.rsplit("/", 1)[-1]
    key = re.sub(r"[^a-z0-9]+", "-", raw).strip("-")
    while True:
        stripped = _REASONING_SUFFIX_RE.sub("", key)
        if stripped == key:
            break
        key = stripped
    return key


def _models_match(hint: str, ev_model: str) -> bool:
    h = _norm_model_base(hint)
    e = _norm_model_base(ev_model)
    if not h or not e:
        return True
    if h == e:
        return True
    if ("orchestrator" in h.split("-")) != ("orchestrator" in e.split("-")):
        return False
    if e.startswith(h + "-"):
        suffix = e[len(h) + 1 :]
        return not bool(_NUMERIC_VERSION_SUFFIX_RE.fullmatch(suffix))
    if h.startswith(e + "-"):
        suffix = h[len(e) + 1 :]
        return not bool(_NUMERIC_VERSION_SUFFIX_RE.fullmatch(suffix))
    return False


_GENERATE_PATH_SUFFIXES = (":streamGenerateContent", ":generateContent")


def _event_path(event: dict[str, Any]) -> str:
    for key in ("path", "endpoint", "url_path"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip().split("?", 1)[0]
    return ""


def _is_generate_path(event: dict[str, Any]) -> bool:
    p = _event_path(event)
    return bool(p and p.endswith(_GENERATE_PATH_SUFFIXES))


def _event_ts_ms(event: dict[str, Any]) -> int | None:
    for key in ("ts_ms", "tsMs", "timestamp_ms", "timestampMs"):
        val = _nonneg_int(event.get(key))
        if val is not None:
            return val
    return None


def _event_model(event: dict[str, Any]) -> str:
    for key in ("model", "model_id", "modelId", "modelName"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


def _event_conv_fp(event: dict[str, Any]) -> str:
    for key in ("conv_fp", "convFp", "conversation_fp"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


def collect_turn_telemetry(
    cloud_code_url: str | None,
    *,
    since_seq: int,
    model_hint: str | None = None,
    min_ts_ms: int | None = None,
) -> dict[str, Any]:
    """Collect and summarize relay telemetry events with ``seq > since_seq``."""
    cursor = max(0, int(since_seq))
    latest_seq, events = fetch_events(cloud_code_url, since=cursor, limit=200)

    base_url = _normalize_loopback_base(cloud_code_url)
    relay_online = False
    if base_url is not None:
        with _lock:
            relay_online = _state_for(base_url).online

    hint_norm = _norm_model_base(model_hint)
    cutoff_ms: int | None = None
    if min_ts_ms is not None and not isinstance(min_ts_ms, bool):
        try:
            cutoff_ms = int(min_ts_ms) - 2000
        except (TypeError, ValueError):
            cutoff_ms = None

    matched_events: list[dict[str, Any]] = []
    saw_non_generate_error = False
    for ev in events:
        if cutoff_ms is not None:
            ev_ts = _event_ts_ms(ev)
            if ev_ts is not None and ev_ts < cutoff_ms:
                continue
        if not _is_generate_path(ev):
            if _error_record_of(ev) is not None:
                saw_non_generate_error = True
            continue
        if hint_norm:
            ev_model = _event_model(ev)
            if not ev_model or not _models_match(hint_norm, ev_model):
                continue
        matched_events.append(ev)

    conv_fps_list = [_event_conv_fp(ev) for ev in matched_events]
    conv_fps = {fp for fp in conv_fps_list if fp}
    has_unfingerprinted = any(not fp for fp in conv_fps_list)
    correlated = (
        len(matched_events) > 0
        and not has_unfingerprinted
        and len(conv_fps) == 1
    )
    ambiguous = not correlated and (bool(matched_events) or saw_non_generate_error)

    last_error: dict[str, Any] | None = None
    breaker_fired: str | None = None

    prompt_tokens = 0
    cached_tokens = 0
    output_tokens = 0
    thoughts_tokens = 0
    newest_cache_ratio: float | None = None
    ttfb_ms: float | None = None
    first_visible_ms: float | None = None
    stream_gen_tokens = 0
    stream_duration_ms = 0.0

    for ev in matched_events:
        err = _error_record_of(ev)
        if err is not None and correlated:
            last_error = err
        brk = _breaker_of(ev)
        if brk is not None:
            breaker_fired = brk

        u = _usage_fields_of(ev)
        ev_prompt = u["prompt_tokens"]
        ev_cached = u["cached_tokens"]
        ev_output = u["output_tokens"]
        ev_thoughts = u["thoughts_tokens"]

        if ev_prompt is not None:
            prompt_tokens += ev_prompt
        if ev_cached is not None:
            cached_tokens += ev_cached
        if ev_output is not None:
            output_tokens += ev_output
        if ev_thoughts is not None:
            thoughts_tokens += ev_thoughts

        if ev_prompt is not None and ev_prompt > 0 and ev_cached is not None:
            newest_cache_ratio = round(min(1.0, max(0.0, ev_cached / ev_prompt)), 4)
        elif u["cache_hit_ratio"] is not None:
            newest_cache_ratio = round(min(1.0, max(0.0, u["cache_hit_ratio"])), 4)

        if u["ttfb_ms"] is not None:
            ttfb_ms = u["ttfb_ms"]
        if u["first_visible_ms"] is not None:
            first_visible_ms = u["first_visible_ms"]

        ev_total_ms = u["total_ms"]
        ev_fv_ms = u["first_visible_ms"]
        gen_tok = (ev_output or 0) + (ev_thoughts or 0)
        if (
            ev_total_ms is not None
            and ev_fv_ms is not None
            and (ev_total_ms - ev_fv_ms) >= 200.0
            and gen_tok >= 2
        ):
            stream_gen_tokens += gen_tok
            stream_duration_ms += ev_total_ms - ev_fv_ms

    if newest_cache_ratio is None and prompt_tokens > 0:
        newest_cache_ratio = round(min(1.0, max(0.0, cached_tokens / prompt_tokens)), 4)

    stream_tps: float | None = None
    if stream_duration_ms >= 200.0 and stream_gen_tokens >= 2:
        cand_tps = round(stream_gen_tokens / (stream_duration_ms / 1000.0), 2)
        if 0.1 <= cand_tps <= 5000.0:
            stream_tps = cand_tps

    return {
        "events_count": len(matched_events),
        "latest_seq": max(cursor, latest_seq),
        "relay_online": relay_online,
        "correlated": correlated,
        "ambiguous": ambiguous,
        "last_error": last_error,
        "breaker_fired": breaker_fired,
        "usage": {
            "prompt_tokens": prompt_tokens,
            "cached_tokens": cached_tokens,
            "output_tokens": output_tokens,
            "thoughts_tokens": thoughts_tokens,
            "cache_hit_ratio": newest_cache_ratio,
            "ttfb_ms": ttfb_ms,
            "first_visible_ms": first_visible_ms,
            "stream_tps": stream_tps,
        },
    }


def recent_summary(cloud_code_url: str | None) -> dict[str, Any]:
    """Lightweight recent telemetry summary for Desktop UI / ``plugin_api.py``."""
    base_url = _normalize_loopback_base(cloud_code_url)
    if base_url is None:
        return {
            "relay_online": False,
            "latest_seq": 0,
            "latest_cache_hit_ratio": None,
            "recent_breaker_count": 0,
            "recent_429_count": 0,
            "recent_403_count": 0,
            "recent_error_count": 0,
            "events_cached": 0,
        }

    fetch_events(base_url, since=None, limit=64)

    with _lock:
        state = _state_for(base_url)
        online = state.online
        latest_seq = state.last_seq
        cached_events = list(state.recent)

    latest_ratio: float | None = None
    breaker_count = 0
    count_429 = 0
    count_403 = 0
    error_count = 0

    for ev in cached_events:
        if _breaker_of(ev) is not None:
            breaker_count += 1
        err = _error_record_of(ev)
        if err is not None:
            error_count += 1
            st = err.get("http_status")
            if st == 429:
                count_429 += 1
            elif st == 403:
                count_403 += 1
        u = _usage_fields_of(ev)
        if u["prompt_tokens"] and u["cached_tokens"] is not None:
            latest_ratio = round(
                min(1.0, max(0.0, u["cached_tokens"] / u["prompt_tokens"])), 4
            )
        elif u["cache_hit_ratio"] is not None:
            latest_ratio = round(min(1.0, max(0.0, u["cache_hit_ratio"])), 4)

    return {
        "relay_online": online,
        "latest_seq": latest_seq,
        "latest_cache_hit_ratio": latest_ratio,
        "recent_breaker_count": breaker_count,
        "recent_429_count": count_429,
        "recent_403_count": count_403,
        "recent_error_count": error_count,
        "events_cached": len(cached_events),
    }


def _reset_cache_for_tests() -> None:
    """Clear in-memory cursor/event cache (test helper)."""
    with _lock:
        _states.clear()
