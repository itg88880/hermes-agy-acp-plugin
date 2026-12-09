"""Per-account AGY usage accounting & official pricing (mirroring agy-max).

Computes per-account request counts, current-cycle/today/7d/cumulative tokens, cache hit rate,
cache savings, and equivalent API cost in USD/CNY from Hermes ``state.db`` AGY
sessions and each session's ``transcript.jsonl`` (exact per-step model & tokens).

Pricing follows the same official sources and matching logic as ``agy-max``:
* Google AI Studio Standard API pricing (``https://aistudio.google.com/docs/pricing``)
* Google Cloud Model Garden partner models (``https://cloud.google.com/model-garden/partner-models/pricing``)
* USD -> CNY FX rate (``https://open.er-api.com/v6/latest/USD``)

Never writes into ``agy-accounts/`` (keeps ``AccountStore`` inert on read); caches live
under ``<profile>/cache/``.
"""

from __future__ import annotations

import contextlib
from datetime import datetime, timedelta, timezone
import fcntl
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import threading
import time
from typing import Any, Optional
import urllib.request

logger = logging.getLogger(__name__)

OFFICIAL_SOURCE = "https://aistudio.google.com/docs/pricing"
PARTNER_SOURCE = "https://cloud.google.com/model-garden/partner-models/pricing"
FX_SOURCE = "https://open.er-api.com/v6/latest/USD"
_VERIFIED_AT = "2026-11-29"
_PRICING_TTL_S = 24 * 3600
_FX_TTL_S = 24 * 3600
_REFRESH_COOLDOWN_S = 1800
_DEFAULT_FX_CNY = 6.7

_AGY_MAX_DIR = Path.home() / ".gemini" / "antigravity" / "plugin_data" / "agy-max"
_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_SUBAGENT_CID_RE = re.compile(
    r'"conversationId"\s*:\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"'
)
_SYSTEM_SENDER_RE = re.compile(
    r"\bsender=([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})(?=\s)"
)
_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_MAX_SUBAGENT_DEPTH = 4
_MAX_SUBAGENT_TRANSCRIPTS = 64

# Built-in baseline rates (USD per 1M tokens; output includes thinking), synced with agy-max.
_BASELINE_RATES: tuple[dict[str, Any], ...] = (
    {
        "model": "gemini-4-carbon",
        "input": 2.0,
        "output": 10.0,
        "cache": 0.1,
        "until": "2026-12-01",
        "next": {"input": 4.0, "output": 20.0, "cache": 0.2},
        "source": OFFICIAL_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "gemini-4-argon",
        "input": 2.0,
        "output": 10.0,
        "cache": 0.1,
        "until": "2026-12-01",
        "next": {"input": 4.0, "output": 20.0, "cache": 0.2},
        "source": OFFICIAL_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "gemini-4-neon",
        "input": 3.0,
        "output": 15.0,
        "cache": 0.15,
        "source": OFFICIAL_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "gemini-4-hydrogen",
        "input": 1.5,
        "output": 7.5,
        "cache": 0.075,
        "source": OFFICIAL_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "gemini-3.8-flash",
        "input": 0.75,
        "output": 3.75,
        "cache": 0.075,
        "until": "2027-01-01",
        "next": {"input": 1.5, "output": 7.5, "cache": 0.15},
        "source": OFFICIAL_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "gemini-3.6-flash",
        "input": 0.75,
        "output": 3.75,
        "cache": 0.075,
        "until": "2027-01-01",
        "next": {"input": 1.5, "output": 7.5, "cache": 0.15},
        "source": OFFICIAL_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-haiku-5-5",
        "input": 0.1,
        "output": 0.5,
        "cache": 0.01,
        "cacheWrite": 0.125,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-sonnet-5-5",
        "input": 2.0,
        "output": 10.0,
        "cache": 0.1,
        "cacheWrite": 2.5,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-opus-5-5",
        "input": 4.0,
        "output": 20.0,
        "cache": 0.2,
        "cacheWrite": 5.0,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-opus-5",
        "input": 5.0,
        "output": 25.0,
        "cache": 0.5,
        "cacheWrite": 6.25,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-sonnet-5",
        "input": 2.0,
        "output": 10.0,
        "cache": 0.2,
        "cacheWrite": 2.5,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-opus-4-8",
        "input": 5.0,
        "output": 25.0,
        "cache": 0.5,
        "cacheWrite": 6.25,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-opus-4-7",
        "input": 5.0,
        "output": 25.0,
        "cache": 0.5,
        "cacheWrite": 6.25,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-opus-4-6",
        "input": 5.0,
        "output": 25.0,
        "cache": 0.5,
        "cacheWrite": 6.25,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-opus-4-5",
        "input": 5.0,
        "output": 25.0,
        "cache": 0.5,
        "cacheWrite": 6.25,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-sonnet-4-6",
        "input": 3.0,
        "output": 15.0,
        "cache": 0.3,
        "cacheWrite": 3.75,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-sonnet-4-5",
        "input": 3.0,
        "output": 15.0,
        "cache": 0.3,
        "cacheWrite": 3.75,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
    {
        "model": "claude-haiku-4-5",
        "input": 1.0,
        "output": 5.0,
        "cache": 0.05,
        "cacheWrite": 1.25,
        "source": PARTNER_SOURCE,
        "verifiedAt": _VERIFIED_AT,
    },
)

_lock = threading.Lock()
_pricing_mem: dict[str, tuple[float, dict[str, Any]]] = {}
_fx_mem: dict[str, tuple[float, dict[str, Any]]] = {}
_refresh_attempt: dict[str, float] = {}
_transcript_cache: dict[str, tuple[int, int, tuple[list[dict[str, Any]], list[str]]]] = {}
_usage_cache: dict[str, tuple[float, str, dict[str, Any]]] = {}
_TRANSCRIPT_CACHE_LIMIT = 512


# --- pricing normalization & matching (agy-max parity) -----------------------

def model_key(label: Any) -> str:
    s = str(label or "").lower()
    s = re.sub(r"\([^)]*\)", "", s).strip()
    s = re.sub(r"\s+", "-", s)
    s = re.sub(r"(claude-(?:opus|sonnet|haiku)-\d+)\.(\d+)", r"\1-\2", s)
    return s


def pricing_key(model: Any, role: str = "") -> str:
    raw = str(model or "").strip()
    if not raw:
        return ""
    if re.search(r"orchestrator", raw, re.I):
        if role == "execution" and re.match(r"^orchestrator\b", raw, re.I):
            return "gemini-4-hydrogen"
        m = re.search(r"claude[\s-]*(opus|sonnet|haiku)[\s-]*(\d+)[.-](\d+)", raw, re.I)
        if m:
            return f"claude-{m.group(1).lower()}-{m.group(2)}-{m.group(3)}"
        m = re.search(r"gemini[\s-]*(\d+(?:\.\d+)?)[\s-]*flash", raw, re.I)
        if m:
            return f"gemini-{m.group(1)}-flash"
        for variant in ("hydrogen", "neon", "argon", "carbon"):
            if re.search(variant, raw, re.I):
                return f"gemini-4-{variant}"
        return "gemini-4-hydrogen" if role == "execution" else "gemini-4-carbon"
    return model_key(raw)


def _match_rate(key: str, rates: list[dict[str, Any]]) -> Optional[dict[str, Any]]:
    if not key or not rates:
        return None
    for r in rates:
        if isinstance(r, dict) and r.get("model") == key:
            return r
    best: Optional[dict[str, Any]] = None
    best_len = -1
    for r in rates:
        m = r.get("model") if isinstance(r, dict) else None
        if isinstance(m, str) and key.startswith(m + "-") and len(m) > best_len:
            best = r
            best_len = len(m)
    return best


def _active_rate_for_date(
    rate: dict[str, Any],
    timestamp_ms: Optional[float],
    *,
    date_str: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    if not date_str:
        if timestamp_ms is not None and timestamp_ms > 0:
            date_str = datetime.fromtimestamp(timestamp_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        else:
            date_str = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")
    until = rate.get("until")
    if isinstance(until, str) and until and date_str >= until and isinstance(rate.get("next"), dict):
        return rate["next"]
    return rate


def estimate_cost_detail(
    model: Any,
    input_tokens: int,
    cache_read_tokens: int,
    output_tokens: int,
    *,
    cache_write_tokens: int = 0,
    timestamp_ms: Optional[float] = None,
    date_str: Optional[str] = None,
    rates: Optional[list[dict[str, Any]]] = None,
    role: str = "",
    force_over200k: Optional[bool] = None,
) -> tuple[Optional[float], float]:
    """Return ``(cost_usd | None, cache_saved_usd)`` for one request/session."""
    if not rates:
        return None, 0.0
    key = pricing_key(model, role=role)
    rate = _match_rate(key, rates)
    if rate is None:
        return None, 0.0
    active = _active_rate_for_date(rate, timestamp_ms, date_str=date_str)
    if not active:
        return None, 0.0
    inp = max(0, int(input_tokens or 0))
    cr = max(0, int(cache_read_tokens or 0))
    cw = max(0, int(cache_write_tokens or 0))
    out = max(0, int(output_tokens or 0))
    is_over = ((inp + cr) > 200_000) if force_over200k is None else bool(force_over200k)
    tier = active["over200k"] if (is_over and isinstance(active.get("over200k"), dict)) else active
    try:
        in_p = float(tier["input"])
        out_p = float(tier["output"])
        cache_p = float(tier["cache"])
        cw_p = float(tier.get("cacheWrite", in_p))
    except (KeyError, TypeError, ValueError):
        return None, 0.0
    if not (
        math.isfinite(in_p) and math.isfinite(out_p) and math.isfinite(cache_p) and math.isfinite(cw_p)
        and in_p >= 0 and out_p >= 0 and cache_p >= 0 and cw_p >= 0
    ):
        return None, 0.0
    cost = (inp * in_p + cr * cache_p + cw * cw_p + out * out_p) / 1_000_000.0
    saved = max(0.0, cr * max(0.0, in_p - cache_p) / 1_000_000.0)
    return cost, saved


# --- official pricing & FX scrapers (same sources as agy-max) ----------------

def parse_official_pricing(markdown: str, date_str: Optional[str] = None) -> list[dict[str, Any]]:
    if not isinstance(markdown, str) or not markdown:
        return []
    today = date_str or datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")
    rates: list[dict[str, Any]] = []
    for section in re.split(r"(?m)^## ", markdown)[1:]:
        m = re.search(r'id="(gemini-[^"]+)"', section, re.I)
        if not m:
            continue
        mid = m.group(1)
        if re.search(r"image|live|tts|embedding|robotics", mid, re.I):
            continue
        parts = re.split(r'tab title="Standard"', section, maxsplit=1)
        if len(parts) < 2:
            continue
        standard = parts[1].split("{% /tab %}", 1)[0]

        def _prices(label: str) -> list[float]:
            sp = re.split(rf"\* {re.escape(label)}[^\n]*\n", standard, maxsplit=1, flags=re.I)
            if len(sp) < 2:
                return []
            chunk = re.split(r"\n\s*---", sp[1], maxsplit=1)[0]
            return [float(x) for x in re.findall(r"\$([\d.]+)", chunk)]

        inp, out, cache = _prices("Input price"), _prices("Output price"), _prices("Context caching price")
        if not inp or not out or not cache:
            continue
        entry: dict[str, Any] = {
            "model": mid,
            "input": inp[0],
            "output": out[0],
            "cache": cache[0],
            "source": OFFICIAL_SOURCE,
            "verifiedAt": today,
        }
        fm = re.search(r"starting ([A-Z][a-z]+ \d{1,2}, \d{4})", standard, re.I)
        if fm and len(inp) > 1 and len(out) > 1 and len(cache) > 1:
            try:
                dt = datetime.strptime(fm.group(1), "%B %d, %Y")
                entry["until"] = dt.strftime("%Y-%m-%d")
                entry["next"] = {"input": inp[1], "output": out[1], "cache": cache[1]}
            except ValueError:
                pass
        elif len(inp) > 1 or len(out) > 1 or len(cache) > 1:
            # Undated tiered context pricing (e.g. <=200k vs >200k prompt tiers): keep both tiers.
            entry["over200k"] = {
                "input": inp[1] if len(inp) > 1 else inp[0],
                "output": out[1] if len(out) > 1 else out[0],
                "cache": cache[1] if len(cache) > 1 else cache[0],
            }
        rates.append(entry)
    return rates


def parse_partner_pricing(html: str, date_str: Optional[str] = None) -> list[dict[str, Any]]:
    if not isinstance(html, str) or not html:
        return []
    today = date_str or datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")
    matches = [
        (m.group(1).lower(), m.group(2).replace(".", "-"), m.start())
        for m in re.finditer(r">\s*(?:Claude\s+)?(Opus|Sonnet|Haiku)\s+(\d+(?:\.\d+)?)\s*<", html, re.I)
    ]
    seen: set[str] = set()
    rates: list[dict[str, Any]] = []
    for idx, (family, version, start) in enumerate(matches):
        mid = f"claude-{family}-{version}"
        if mid in seen:
            continue
        end = min(matches[idx + 1][2] if idx + 1 < len(matches) else len(html), start + 6500)
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html[start:end]))
        m_in = re.search(r"\bInput\s*\$([\d.]+)", text, re.I)
        m_out = re.search(r"\bOutput\s*\$([\d.]+)", text, re.I)
        m_cache = re.search(r"\bCache\s+(?:Hit|Read)\s*\$([\d.]+)", text, re.I)
        if not (m_in and m_out and m_cache):
            continue
        seen.add(mid)
        entry: dict[str, Any] = {
            "model": mid,
            "input": float(m_in.group(1)),
            "output": float(m_out.group(1)),
            "cache": float(m_cache.group(1)),
            "source": PARTNER_SOURCE,
            "verifiedAt": today,
        }
        m_cw = re.search(r"\b5m\s+Cache\s+Write\s*\$([\d.]+)", text, re.I)
        if m_cw:
            entry["cacheWrite"] = float(m_cw.group(1))
            entry["cacheWriteTtl"] = "5m"
        rates.append(entry)
    return rates


def _valid_tier(tier: Any) -> bool:
    if not isinstance(tier, dict):
        return False
    for key, require_pos in (("input", True), ("output", True), ("cache", False)):
        val = tier.get(key)
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            return False
        f = float(val)
        if not math.isfinite(f) or f > 1000.0 or (f <= 0.0 if require_pos else f < 0.0):
            return False
    if "cacheWrite" in tier and tier["cacheWrite"] is not None:
        cw = tier["cacheWrite"]
        if isinstance(cw, bool) or not isinstance(cw, (int, float)):
            return False
        fcw = float(cw)
        if not math.isfinite(fcw) or fcw < 0.0 or fcw > 1000.0:
            return False
    return True


def _sanitize_rates(rates: Any) -> list[dict[str, Any]]:
    if not isinstance(rates, list):
        return []
    out: list[dict[str, Any]] = []
    for item in rates:
        if not isinstance(item, dict):
            continue
        model = item.get("model")
        if not isinstance(model, str) or not model.strip():
            continue
        if not _valid_tier(item):
            continue
        clean = dict(item)
        if "next" in clean and clean["next"] is not None and not _valid_tier(clean["next"]):
            clean.pop("next", None)
            clean.pop("until", None)
        if "over200k" in clean and clean["over200k"] is not None and not _valid_tier(clean["over200k"]):
            clean.pop("over200k", None)
        out.append(clean)
    return out


def _merge_defaults(rates: list[dict[str, Any]]) -> list[dict[str, Any]]:
    valid = _sanitize_rates(rates)
    present = {r["model"] for r in valid}
    merged = [dict(r) for r in valid]
    for base in _BASELINE_RATES:
        if base["model"] not in present:
            merged.append(dict(base))
    return merged


def _cache_dir(profile_dir: str | Path) -> Path:
    return Path(profile_dir) / "cache"


def _parse_iso_ts(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)) and value > 0:
        return float(value) / 1000.0 if value > 1e12 else float(value)
    if not isinstance(value, str) or not value.strip():
        return None
    s = value.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s).timestamp()
    except ValueError:
        return None


def _http_get_text(url: str, *, accept: Optional[str] = None, timeout: float = 8.0) -> Optional[str]:
    headers = {"User-Agent": "hermes-agy-acp-pricing/1.0"}
    if accept:
        headers["Accept"] = accept
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if getattr(resp, "status", 200) != 200:
                return None
            return resp.read().decode("utf-8", errors="replace")
    except Exception:
        return None


def _fx_fetch_enabled() -> bool:
    """Third-party FX fetch (open.er-api.com) is opt-in via env or plugin config."""
    raw = os.environ.get("HERMES_AGY_ENABLE_FX_FETCH")
    if raw is not None:
        return raw.strip().lower() in {"1", "true", "yes", "on"}
    try:
        from hermes_cli.config import load_config

        cfg = load_config() or {}
        entry = ((cfg.get("plugins") or {}).get("entries") or {}).get("agy-acp-spike") or {}
        if isinstance(entry, dict):
            return entry.get("enable_fx_fetch") is True
    except Exception:
        pass
    return False


def refresh_pricing(profile_dir: str | Path, *, include_fx: bool = False) -> dict[str, Any]:
    """Fetch official AI Studio + Partner pricing (and opt-in FX rate) to plugin cache."""
    pkey = str(Path(profile_dir).resolve())
    existing = load_pricing(profile_dir, allow_bg_refresh=False)
    main_text = _http_get_text(OFFICIAL_SOURCE, accept="text/markdown", timeout=9.0)
    partner_text = _http_get_text(PARTNER_SOURCE, timeout=8.0)

    official_rates = parse_official_pricing(main_text or "")
    partner_rates = parse_partner_pricing(partner_text or "")
    if official_rates or partner_rates:
        kept_official = official_rates or [
            r for r in existing["rates"] if not str(r.get("model", "")).startswith("claude-")
        ]
        kept_partner = partner_rates or [
            r for r in existing["rates"] if str(r.get("model", "")).startswith("claude-")
        ]
        data = {
            "rates": _merge_defaults(kept_official + kept_partner),
            "checkedAt": datetime.now(tz=timezone.utc).isoformat().replace("+00:00", "Z"),
            "source": OFFICIAL_SOURCE,
            "status": "live",
        }
        with contextlib.suppress(OSError):
            _write_json_atomic(_cache_dir(profile_dir) / "agy-pricing.json", data)
        with _lock:
            _pricing_mem[pkey] = (time.monotonic() + 300.0, data)
            _usage_cache.pop(pkey, None)
        result = data
    else:
        result = existing

    if include_fx and _fx_fetch_enabled():
        _refresh_fx_rate(profile_dir)
    return result


def _refresh_fx_rate(profile_dir: str | Path) -> dict[str, Any]:
    if not _fx_fetch_enabled():
        return load_fx_rate(profile_dir, allow_bg_refresh=False)
    pkey = str(Path(profile_dir).resolve())
    text = _http_get_text(FX_SOURCE, timeout=6.0)
    if text:
        try:
            rate = float(json.loads(text).get("rates", {}).get("CNY"))
            if 3.0 <= rate <= 15.0:
                data = {"rate": round(rate, 4), "at": int(time.time() * 1000), "source": "live"}
                with contextlib.suppress(OSError):
                    _write_json_atomic(_cache_dir(profile_dir) / "agy-fx-rate.json", data)
                with _lock:
                    _fx_mem[pkey] = (time.monotonic() + 3600.0, data)
                return data
        except Exception:
            pass
    return load_fx_rate(profile_dir, allow_bg_refresh=False)


def _schedule_bg_refresh(profile_dir: str | Path) -> None:
    pkey = str(Path(profile_dir).resolve())
    now = time.monotonic()
    with _lock:
        last = _refresh_attempt.get(pkey)
        if last is not None and now - last < _REFRESH_COOLDOWN_S:
            return
        _refresh_attempt[pkey] = now

    def _run() -> None:
        try:
            refresh_pricing(profile_dir, include_fx=_fx_fetch_enabled())
        except Exception:
            pass

    threading.Thread(target=_run, daemon=True, name="agy-pricing-refresh").start()


def load_pricing(profile_dir: str | Path, *, allow_bg_refresh: bool = True) -> dict[str, Any]:
    """Load newest cached pricing (plugin cache or agy-max cache), else built-in baseline."""
    pkey = str(Path(profile_dir).resolve())
    now_m = time.monotonic()
    with _lock:
        cached = _pricing_mem.get(pkey)
        if cached is not None and now_m < cached[0]:
            return cached[1]

    candidates = [
        _cache_dir(profile_dir) / "agy-pricing.json",
        _AGY_MAX_DIR / "pricing.json",
    ]
    best_data: Optional[dict[str, Any]] = None
    best_ts = -1.0
    for path in candidates:
        try:
            if not path.is_file():
                continue
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                continue
            valid_rates = _sanitize_rates(raw.get("rates"))
            if not valid_rates:
                continue
            ts = _parse_iso_ts(raw.get("checkedAt")) or path.stat().st_mtime
            if ts > best_ts:
                best_ts = ts
                best_data = {
                    "rates": _merge_defaults(valid_rates),
                    "checkedAt": raw.get("checkedAt") or _VERIFIED_AT,
                    "source": raw.get("source") or OFFICIAL_SOURCE,
                    "status": raw.get("status") or "cache",
                }
        except Exception:
            continue

    if best_data is None:
        best_data = {
            "rates": [dict(r) for r in _BASELINE_RATES],
            "checkedAt": _VERIFIED_AT,
            "source": OFFICIAL_SOURCE,
            "status": "snapshot",
        }
        stale = True
    else:
        stale = (time.time() - best_ts) > _PRICING_TTL_S

    with _lock:
        _pricing_mem[pkey] = (now_m + 300.0, best_data)
    if allow_bg_refresh and stale:
        _schedule_bg_refresh(profile_dir)
    return best_data


def load_fx_rate(profile_dir: str | Path, *, allow_bg_refresh: bool = True) -> dict[str, Any]:
    pkey = str(Path(profile_dir).resolve())
    now_m = time.monotonic()
    with _lock:
        cached = _fx_mem.get(pkey)
        if cached is not None and now_m < cached[0]:
            return cached[1]

    candidates = [
        _cache_dir(profile_dir) / "agy-fx-rate.json",
        _AGY_MAX_DIR / "fx-rate.json",
    ]
    best: Optional[dict[str, Any]] = None
    best_at = -1.0
    for path in candidates:
        try:
            if not path.is_file():
                continue
            raw = json.loads(path.read_text(encoding="utf-8"))
            rate = float(raw.get("rate"))
            if not (3.0 <= rate <= 15.0):
                continue
            at = _parse_iso_ts(raw.get("at")) or path.stat().st_mtime
            if at > best_at:
                best_at = at
                best = {"rate": round(rate, 4), "at": int(at * 1000), "source": "cache"}
        except Exception:
            continue

    stale = best is None or (time.time() - best_at) > _FX_TTL_S
    if best is None:
        best = {"rate": _DEFAULT_FX_CNY, "at": None, "source": "fallback"}
    with _lock:
        _fx_mem[pkey] = (now_m + 1800.0, best)
    if allow_bg_refresh and stale and _fx_fetch_enabled():
        _schedule_bg_refresh(profile_dir)
    return best


# --- per-account usage aggregation from state.db + transcript.jsonl ----------

def _safe_agy_root(base: Path, *, strict_managed: bool) -> Optional[Path]:
    """Return resolved ``base/.gemini/antigravity-cli`` if non-symlinked and contained."""
    try:
        dot_gemini = base / ".gemini"
        if strict_managed and dot_gemini.is_symlink():
            return None
        agy_root = dot_gemini / "antigravity-cli"
        if agy_root.is_symlink() or not agy_root.is_dir():
            return None
        base_resolved = base.resolve()
        agy_resolved = agy_root.resolve()
        if strict_managed:
            agy_resolved.relative_to(base_resolved)
        return agy_resolved
    except Exception:
        return None


def _transcript_path_ro(agy_sid: str, managed_home: Optional[Path] = None) -> Optional[Path]:
    sid = str(agy_sid or "").strip()
    if not _UUID_RE.fullmatch(sid):
        return None
    try:
        strict = managed_home is not None
        base = Path(managed_home) if managed_home is not None else Path.home()
        agy_root = _safe_agy_root(base, strict_managed=strict)
        if agy_root is None:
            return None
        brain_dir = agy_root / "brain"
        if brain_dir.is_symlink() or not brain_dir.is_dir():
            return None
        root = brain_dir.resolve()
        root.relative_to(agy_root)
        candidate = (root / sid / ".system_generated" / "logs" / "transcript.jsonl").resolve()
        candidate.relative_to(root)
        return candidate if candidate.is_file() else None
    except Exception:
        return None


def _read_transcript_data(path: Path) -> tuple[list[dict[str, Any]], list[str]]:
    """Parse ``PLANNER_RESPONSE`` usage events and referenced ACP subagent UUIDs from one transcript."""
    try:
        st = path.stat()
    except OSError:
        return [], []
    key = str(path)
    with _lock:
        cached = _transcript_cache.get(key)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2]

    events: list[dict[str, Any]] = []
    child_sids: list[str] = []
    seen_children: set[str] = set()
    try:
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                is_planner = '"PLANNER_RESPONSE"' in line
                has_child_ref = ("conversationId" in line and '"GENERIC"' in line) or (
                    "sender=" in line and '"SYSTEM_MESSAGE"' in line
                )
                if not is_planner and not has_child_ref:
                    continue
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(obj, dict):
                    continue
                rec_type = obj.get("type")
                if rec_type == "PLANNER_RESPONSE":
                    ts_s = _parse_iso_ts(obj.get("created_at"))
                    def _safe_nonneg_int(val: Any) -> int:
                        try:
                            return max(0, int(val or 0))
                        except (TypeError, ValueError):
                            return 0
                    events.append({
                        "model": str(obj.get("model") or "").strip(),
                        "in": _safe_nonneg_int(obj.get("input_tokens")),
                        "cr": _safe_nonneg_int(obj.get("cache_read_tokens")),
                        "cw": _safe_nonneg_int(obj.get("cache_write_tokens")),
                        "out": _safe_nonneg_int(obj.get("output_tokens")),
                        "ts_ms": int(ts_s * 1000) if ts_s is not None else None,
                    })
                elif rec_type == "GENERIC":
                    content = obj.get("content")
                    if isinstance(content, str) and (
                        "Created the following subagent" in content
                        or ("logAbsoluteUri" in content and "conversationId" in content)
                    ):
                        for cid in _SUBAGENT_CID_RE.findall(content):
                            cid_low = cid.lower()
                            if cid_low not in seen_children:
                                seen_children.add(cid_low)
                                child_sids.append(cid)
                elif rec_type == "SYSTEM_MESSAGE":
                    content = obj.get("content")
                    if isinstance(content, str):
                        for cid in _SYSTEM_SENDER_RE.findall(content):
                            cid_low = cid.lower()
                            if cid_low not in seen_children:
                                seen_children.add(cid_low)
                                child_sids.append(cid)
    except OSError:
        return [], []

    parsed = (events, child_sids)
    with _lock:
        if len(_transcript_cache) >= _TRANSCRIPT_CACHE_LIMIT and key not in _transcript_cache:
            _transcript_cache.pop(next(iter(_transcript_cache)))
        _transcript_cache[key] = (st.st_mtime_ns, st.st_size, parsed)
    return parsed


def _collect_descendant_transcripts(
    agy_sid: str,
    managed_home: Optional[Path],
    *,
    extra_child_sids: tuple[str, ...] | list[str] = (),
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    """Return ``(parent_events, child_events, descendant_sids)`` for one AGY session tree."""
    root_sid = str(agy_sid or "").strip()
    parent_events: list[dict[str, Any]] = []
    queue: list[tuple[str, int]] = []
    visited: set[str] = set()
    if root_sid and _UUID_RE.fullmatch(root_sid):
        visited.add(root_sid.lower())
        tpath = _transcript_path_ro(root_sid, managed_home)
        if tpath is not None:
            p_events, p_children = _read_transcript_data(tpath)
            parent_events = list(p_events)
            for cid in p_children:
                if _UUID_RE.fullmatch(cid) and cid.lower() not in visited:
                    visited.add(cid.lower())
                    queue.append((cid, 1))

    for cid in extra_child_sids or ():
        s = str(cid or "").strip()
        if s and _UUID_RE.fullmatch(s) and s.lower() not in visited:
            visited.add(s.lower())
            queue.append((s, 1))

    child_events: list[dict[str, Any]] = []
    descendants: list[str] = []
    idx = 0
    while idx < len(queue) and len(descendants) < _MAX_SUBAGENT_TRANSCRIPTS:
        cid, depth = queue[idx]
        idx += 1
        cpath = _transcript_path_ro(cid, managed_home)
        if cpath is None:
            continue
        descendants.append(cid)
        c_events, grand_children = _read_transcript_data(cpath)
        if c_events:
            child_events.extend(c_events)
        if depth < _MAX_SUBAGENT_DEPTH:
            for gcid in grand_children:
                if (
                    _UUID_RE.fullmatch(gcid)
                    and gcid.lower() not in visited
                    and (len(descendants) + (len(queue) - idx)) < _MAX_SUBAGENT_TRANSCRIPTS
                ):
                    visited.add(gcid.lower())
                    queue.append((gcid, depth + 1))

    return parent_events, child_events, descendants


def _state_account(state: dict[str, Any]) -> Optional[str]:
    if state.get("provider") != "agy-acp" or not state.get("session_id"):
        return None
    account = state.get("account_id") or "system"
    if account == "system":
        return "system"
    return account if isinstance(account, str) and _ID_RE.fullmatch(account) else None


def _display_model_key(model: Any) -> str:
    # Billing aliases (notably the orchestrator variants) are not quota identities.
    mk = model_key(model) or "unknown"
    mk = re.sub(r"-(?:low|medium|high|xhigh|extra-high|max|minimal)$", "", mk)
    return re.sub(r"-tiered$", "", mk)


def _new_bucket() -> dict[str, Any]:
    return {
        "requests": 0,
        "sessions": 0,
        "input_tokens": 0,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "output_tokens": 0,
        "total_tokens": 0,
        "cost_usd": 0.0,
        "cache_saved_usd": 0.0,
        "unpriced_requests": 0,
    }


def _add_event(
    bucket: dict[str, Any],
    *,
    requests: int,
    inp: int,
    cr: int,
    cw: int,
    out: int,
    cost: Optional[float],
    saved: float,
) -> None:
    bucket["requests"] += requests
    bucket["input_tokens"] += inp
    bucket["cache_read_tokens"] += cr
    bucket["cache_write_tokens"] += cw
    bucket["output_tokens"] += out
    bucket["total_tokens"] += inp + cr + cw + out
    if cost is None:
        bucket["unpriced_requests"] += requests
    else:
        bucket["cost_usd"] += cost
        bucket["cache_saved_usd"] += saved


def _finalize_bucket(bucket: dict[str, Any], fx_rate: float) -> dict[str, Any]:
    prompt_total = bucket["input_tokens"] + bucket["cache_read_tokens"]
    cache_hit_pct = round(bucket["cache_read_tokens"] * 100.0 / prompt_total, 1) if prompt_total > 0 else None
    cost_usd = round(bucket["cost_usd"], 4)
    saved_usd = round(bucket["cache_saved_usd"], 4)
    return {
        "requests": bucket["requests"],
        "sessions": bucket["sessions"],
        "input_tokens": bucket["input_tokens"],
        "cache_read_tokens": bucket["cache_read_tokens"],
        "cache_write_tokens": bucket["cache_write_tokens"],
        "output_tokens": bucket["output_tokens"],
        "total_tokens": bucket["total_tokens"],
        "cost_usd": cost_usd,
        "cost_cny": round(cost_usd * fx_rate, 2),
        "cache_saved_usd": saved_usd,
        "cache_hit_pct": cache_hit_pct,
        "unpriced_requests": bucket["unpriced_requests"],
    }


_LEDGER_VERSION = 1
_ledger_lock = threading.Lock()
_WEEKLY_CYCLE_MS = 7 * 86400 * 1000


def _ledger_path(profile_dir: str | Path) -> Path:
    return _cache_dir(profile_dir) / "agy-usage-ledger.json"


def _quota_cache_path(profile_dir: str | Path) -> Path:
    return _cache_dir(profile_dir) / "agy-quota-cache.json"


def _read_disk_quota_snapshots(profile_dir: str | Path) -> dict[str, dict[str, Any]]:
    """Read-only load of ``<profile>/cache/agy-quota-cache.json`` for weekly cycle boundaries."""
    path = _quota_cache_path(profile_dir)
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return {}
        out: dict[str, dict[str, Any]] = {}
        for k, v in raw.items():
            if isinstance(k, str) and isinstance(v, dict) and isinstance(v.get("groups"), list):
                out[k] = v
        return out
    except Exception:
        return {}


def resolve_cycle_window(
    snapshot: Optional[dict[str, Any]],
    *,
    now_ms: Optional[int] = None,
) -> dict[str, Any]:
    """Resolve per-pool and overall weekly reset cycle bounds from one account's quota snapshot.

    Mirrors Antigravity's rolling 7-day weekly reset window:
    * Active window (``remaining < 1`` and ``reset_at > now``): ``[reset_at - 7d, reset_at]``
    * Expired window (``remaining < 1`` and ``0 <= now - reset_at < 7d``): ``[reset_at, now]``
    * Full/unstarted window (``remaining >= 1``): ``[checked_at (or now), None]``
    * Missing/stale (>7d expired) window: fallback ``[now - 7d, now]``
    """
    from .quota_windows import group_pool, resolve_focus

    now = int(now_ms) if now_ms is not None else int(time.time() * 1000)
    checked_raw = snapshot.get("checked_at") if isinstance(snapshot, dict) else None
    checked_ms: Optional[int] = None
    if isinstance(checked_raw, (int, float)) and checked_raw > 0:
        cval = int(round(float(checked_raw) * (1.0 if checked_raw > 1e12 else 1000.0)))
        if cval <= now:
            checked_ms = cval

    groups = snapshot.get("groups") if isinstance(snapshot, dict) else None
    pools: dict[str, dict[str, Any]] = {}
    _STATUS_RANK = {"active": 0, "expired": 1, "unstarted": 2, "fallback": 3}

    if isinstance(groups, list):
        for group in groups:
            if not isinstance(group, dict):
                continue
            pool = group_pool(group)
            if not pool:
                continue
            for w in group.get("windows") or ():
                if not isinstance(w, dict) or w.get("disabled") is True:
                    continue
                wname = str(w.get("window") or "").strip().lower()
                if "weekly" not in wname:
                    continue
                rem_raw = w.get("remaining")
                rem = float(rem_raw) if isinstance(rem_raw, (int, float)) and not isinstance(rem_raw, bool) else None
                reset_s = _parse_iso_ts(w.get("reset_at"))
                reset_ms = int(round(reset_s * 1000.0)) if reset_s is not None else None

                cand: Optional[dict[str, Any]] = None
                if rem is not None and rem >= 1.0:
                    cand = {
                        "status": "unstarted",
                        "start_ms": checked_ms if checked_ms is not None else now,
                        "reset_ms": None,
                    }
                elif reset_ms is not None and reset_ms > now:
                    cand = {
                        "status": "active",
                        "start_ms": reset_ms - _WEEKLY_CYCLE_MS,
                        "reset_ms": reset_ms,
                    }
                elif reset_ms is not None and reset_ms <= now:
                    if (now - reset_ms) < _WEEKLY_CYCLE_MS:
                        cand = {
                            "status": "expired",
                            "start_ms": reset_ms,
                            "reset_ms": None,
                        }
                    else:
                        cand = {
                            "status": "fallback",
                            "start_ms": now - _WEEKLY_CYCLE_MS,
                            "reset_ms": None,
                        }
                if cand is None:
                    continue
                prev = pools.get(pool)
                if prev is None:
                    pools[pool] = cand
                else:
                    prev_rank = _STATUS_RANK.get(prev["status"], 9)
                    cand_rank = _STATUS_RANK.get(cand["status"], 9)
                    if cand_rank < prev_rank or (cand_rank == prev_rank and cand["start_ms"] < prev["start_ms"]):
                        pools[pool] = cand

    active_pools = [p for p in pools.values() if p["status"] == "active"]
    expired_pools = [p for p in pools.values() if p["status"] == "expired"]
    unstarted_pools = [p for p in pools.values() if p["status"] == "unstarted"]
    if active_pools:
        status = "active"
        start_ms = min(p["start_ms"] for p in active_pools)
        reset_vals = [p["reset_ms"] for p in active_pools if p["reset_ms"] is not None]
        reset_ms = min(reset_vals) if reset_vals else None
    elif expired_pools:
        status = "expired"
        start_ms = min(p["start_ms"] for p in expired_pools)
        reset_ms = None
    elif unstarted_pools:
        status = "unstarted"
        start_ms = min(p["start_ms"] for p in unstarted_pools)
        reset_ms = None
    else:
        status = "fallback"
        start_ms = now - _WEEKLY_CYCLE_MS
        reset_ms = None

    return {
        "status": status,
        "start_ms": int(start_ms),
        "reset_ms": int(reset_ms) if reset_ms is not None else None,
        "pools": pools,
        "groups": groups if isinstance(groups, list) else [],
        "argon_pool": resolve_focus(groups, "argon")["pool"],
        "fallback_start_ms": now - _WEEKLY_CYCLE_MS,
    }


def _cycle_window_for_model(acct_cycle: dict[str, Any], mk: str) -> dict[str, Any]:
    from .quota_windows import resolve_focus

    pool = resolve_focus(acct_cycle["groups"], mk)["pool"]
    hit = acct_cycle["pools"].get(pool)
    if hit is not None and hit["status"] != "fallback":
        return dict(hit, pool=pool)
    return {"status": "fallback", "start_ms": acct_cycle["fallback_start_ms"],
            "reset_ms": None, "approximate": True, "pool": pool}


def _slice_in_cycle(epoch_min: int, pool_win: dict[str, Any]) -> bool:
    slot_start_ms = epoch_min * 60_000
    slot_end_ms = slot_start_ms + 60_000
    start_ms = int(pool_win.get("start_ms") or 0)
    reset_ms = pool_win.get("reset_ms")
    if reset_ms is not None and slot_start_ms > int(reset_ms):
        return False
    return slot_end_ms > start_ms


def _local_day_bounds_ms(local_day: str) -> Optional[tuple[int, int]]:
    try:
        dt = datetime.strptime(local_day, "%Y-%m-%d")
        local_tz = datetime.now().astimezone().tzinfo
        start_dt = dt.replace(tzinfo=local_tz)
        end_dt = (dt + timedelta(days=1)).replace(tzinfo=local_tz)
        return int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)
    except (ValueError, OSError, OverflowError):
        return None


def _legacy_day_in_cycle(
    local_day: str,
    pool_win: dict[str, Any],
    entry_updated_at: Any,
) -> tuple[bool, bool]:
    """Match a legacy day-only ledger row against a cycle window -> ``(included, approximate)``."""
    bounds = _local_day_bounds_ms(local_day)
    if bounds is None:
        return False, False
    day_start_ms, day_end_ms = bounds
    start_ms = int(pool_win.get("start_ms") or 0)
    reset_ms = pool_win.get("reset_ms")
    if reset_ms is not None and day_start_ms > int(reset_ms):
        return False, False
    if day_end_ms <= start_ms:
        return False, False
    if day_start_ms >= start_ms:
        return True, False
    # Boundary day: use the entry's updated_at timestamp if it landed on this same local day.
    if isinstance(entry_updated_at, (int, float)) and entry_updated_at > 0:
        upd_ms = int(round(float(entry_updated_at) * (1.0 if entry_updated_at > 1e12 else 1000.0)))
        if day_start_ms <= upd_ms < day_end_ms:
            return (upd_ms >= start_ms), True
    return (pool_win.get("status") != "unstarted"), True


def _local_day_str(ts_ms: Optional[float]) -> str:
    if ts_ms is not None and ts_ms > 0:
        try:
            return datetime.fromtimestamp(ts_ms / 1000.0).astimezone().strftime("%Y-%m-%d")
        except (OSError, OverflowError, ValueError):
            pass
    return datetime.now().astimezone().strftime("%Y-%m-%d")


def _utc_day_str(ts_ms: Optional[float]) -> str:
    if ts_ms is not None and ts_ms > 0:
        try:
            return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        except (OSError, OverflowError, ValueError):
            pass
    return datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")


def _extract_db_baseline(state: Any) -> dict[str, Any]:
    if not isinstance(state, dict):
        return {}
    direct = state.get("db_usage_baseline")
    if isinstance(direct, dict):
        return direct
    splits = state.get("handoff_splits")
    if isinstance(splits, list):
        for sp in reversed(splits):
            if isinstance(sp, dict) and isinstance(sp.get("db_usage_baseline"), dict):
                return sp["db_usage_baseline"]
    return {}


def _session_usage_from_source(
    *,
    agy_sid: str,
    sess_model: str,
    api_calls: int,
    s_in: int,
    s_cr: int,
    s_cw: int,
    s_out: int,
    session_ts_ms: Optional[int],
    managed_home: Optional[Path],
    extra_child_sids: tuple[str, ...] | list[str] = (),
    start_step: int = 0,
    end_step: Optional[int] = None,
    exclude_child_sids: set[str] | frozenset[str] = frozenset(),
    db_baseline: Optional[dict[str, Any]] = None,
) -> tuple[
    dict[str, dict[str, list[int]]],
    dict[str, dict[str, list[int]]],
    dict[str, dict[str, list[int]]],
]:
    """Build ``(days, buckets, slices)`` for one Hermes AGY session.

    ``days`` is ``{local_day: {display_model: [reqs, in, cr, cw, out]}}`` for UI summaries.
    ``buckets`` is ``{local_day: {"utc_day|display_model|0|1": [reqs, in, cr, cw, out]}}`` so
    per-request ``<=200k``/``>200k`` tiering and UTC rate effective dates remain exact across days.
    ``slices`` is ``{epoch_min_str: {"display_model|0|1": [reqs, in, cr, cw, out]}}`` so
    rolling weekly reset cycles (exact timestamp boundaries) filter at 1-minute precision.
    """
    days: dict[str, dict[str, list[int]]] = {}
    buckets: dict[str, dict[str, list[int]]] = {}
    slices: dict[str, dict[str, list[int]]] = {}

    def _accum(
        local_day: str,
        utc_day: str,
        mk: str,
        over200k: bool,
        reqs: int,
        inp: int,
        cr: int,
        cw: int,
        out: int,
        ts_ms: Optional[float] = None,
    ) -> None:
        if reqs <= 0 and (inp + cr + cw + out) <= 0:
            return
        dmap = days.setdefault(local_day, {})
        vec = dmap.get(mk)
        if vec is None:
            dmap[mk] = [reqs, inp, cr, cw, out]
        else:
            vec[0] += reqs
            vec[1] += inp
            vec[2] += cr
            vec[3] += cw
            vec[4] += out

        bmap = buckets.setdefault(local_day, {})
        bkey = f"{utc_day}|{mk}|{'1' if over200k else '0'}"
        bvec = bmap.get(bkey)
        if bvec is None:
            bmap[bkey] = [reqs, inp, cr, cw, out]
        else:
            bvec[0] += reqs
            bvec[1] += inp
            bvec[2] += cr
            bvec[3] += cw
            bvec[4] += out

        if ts_ms is not None and ts_ms > 0:
            min_key = str(int(ts_ms // 60_000))
            smap = slices.setdefault(min_key, {})
            skey = f"{mk}|{'1' if over200k else '0'}"
            svec = smap.get(skey)
            if svec is None:
                smap[skey] = [reqs, inp, cr, cw, out]
            else:
                svec[0] += reqs
                svec[1] += inp
                svec[2] += cr
                svec[3] += cw
                svec[4] += out

    def _accum_events(evs: list[dict[str, Any]]) -> None:
        for ev in evs:
            # A later session model switch cannot name an older unlabelled event.
            model_name = ev["model"]
            ts_ms = ev["ts_ms"] if ev["ts_ms"] is not None else session_ts_ms
            over200k = (int(ev["in"] or 0) + int(ev["cr"] or 0)) > 200_000
            _accum(
                _local_day_str(ts_ms),
                _utc_day_str(ts_ms),
                _display_model_key(model_name),
                over200k,
                1,
                ev["in"],
                ev["cr"],
                ev["cw"],
                ev["out"],
                ts_ms=ts_ms,
            )

    parent_events, child_events, descendant_sids = _collect_descendant_transcripts(
        agy_sid, managed_home, extra_child_sids=extra_child_sids,
    )
    if parent_events:
        lo = max(0, int(start_step or 0))
        hi = int(end_step) if end_step is not None else None
        _accum_events(parent_events[lo:hi])
    elif start_step <= 0 and end_step is None:
        base = db_baseline if isinstance(db_baseline, dict) else {}
        base_api = max(0, int(base.get("api_call_count") or 0))
        base_in = max(0, int(base.get("input_tokens") or 0))
        base_cr = max(0, int(base.get("cache_read_tokens") or 0))
        base_cw = max(0, int(base.get("cache_write_tokens") or 0))
        base_out = max(0, int(base.get("output_tokens") or 0))
        req_n = max(0, int(api_calls or 0) - base_api)
        inp = max(0, int(s_in or 0) - base_in)
        cr = max(0, int(s_cr or 0) - base_cr)
        cw = max(0, int(s_cw or 0) - base_cw)
        out = max(0, int(s_out or 0) - base_out)
        over200k = (req_n > 0) and ((inp + cr) > 200_000 * req_n)
        _accum(
            _local_day_str(session_ts_ms),
            _utc_day_str(session_ts_ms),
            _display_model_key(sess_model),
            over200k,
            req_n,
            inp,
            cr,
            cw,
            out,
            ts_ms=session_ts_ms,
        )

    if exclude_child_sids and descendant_sids:
        excl = {str(c).lower() for c in exclude_child_sids}
        fresh_kids = [c for c in descendant_sids if c.lower() not in excl]
        if fresh_kids:
            for kid in fresh_kids:
                kp = _transcript_path_ro(kid, managed_home)
                if kp is not None:
                    kevs, _ = _read_transcript_data(kp)
                    if kevs:
                        _accum_events(kevs)
    elif child_events:
        _accum_events(child_events)
    return days, buckets, slices


def _session_days_and_buckets_from_source(
    *,
    agy_sid: str,
    sess_model: str,
    api_calls: int,
    s_in: int,
    s_cr: int,
    s_cw: int,
    s_out: int,
    session_ts_ms: Optional[int],
    managed_home: Optional[Path],
    extra_child_sids: tuple[str, ...] | list[str] = (),
    start_step: int = 0,
    end_step: Optional[int] = None,
    exclude_child_sids: set[str] | frozenset[str] = frozenset(),
    db_baseline: Optional[dict[str, Any]] = None,
) -> tuple[dict[str, dict[str, list[int]]], dict[str, dict[str, list[int]]]]:
    """Build ``(days, buckets)`` for one Hermes AGY session."""
    days, buckets, _ = _session_usage_from_source(
        agy_sid=agy_sid,
        sess_model=sess_model,
        api_calls=api_calls,
        s_in=s_in,
        s_cr=s_cr,
        s_cw=s_cw,
        s_out=s_out,
        session_ts_ms=session_ts_ms,
        managed_home=managed_home,
        extra_child_sids=extra_child_sids,
        start_step=start_step,
        end_step=end_step,
        exclude_child_sids=exclude_child_sids,
        db_baseline=db_baseline,
    )
    return days, buckets


def _session_days_from_source(
    *,
    agy_sid: str,
    sess_model: str,
    api_calls: int,
    s_in: int,
    s_cr: int,
    s_cw: int,
    s_out: int,
    session_ts_ms: Optional[int],
    managed_home: Optional[Path],
    extra_child_sids: tuple[str, ...] | list[str] = (),
    start_step: int = 0,
    end_step: Optional[int] = None,
    exclude_child_sids: set[str] | frozenset[str] = frozenset(),
    db_baseline: Optional[dict[str, Any]] = None,
) -> dict[str, dict[str, list[int]]]:
    """Build ``{YYYY-MM-DD: {display_model: [reqs, in, cr, cw, out]}}`` for one Hermes AGY session."""
    days, _ = _session_days_and_buckets_from_source(
        agy_sid=agy_sid,
        sess_model=sess_model,
        api_calls=api_calls,
        s_in=s_in,
        s_cr=s_cr,
        s_cw=s_cw,
        s_out=s_out,
        session_ts_ms=session_ts_ms,
        managed_home=managed_home,
        extra_child_sids=extra_child_sids,
        start_step=start_step,
        end_step=end_step,
        exclude_child_sids=exclude_child_sids,
        db_baseline=db_baseline,
    )
    return days


def _days_totals(days: dict[str, Any]) -> tuple[int, int]:
    reqs = 0
    toks = 0
    if not isinstance(days, dict):
        return 0, 0
    for dmap in days.values():
        if not isinstance(dmap, dict):
            continue
        for vec in dmap.values():
            if isinstance(vec, list) and len(vec) >= 5:
                reqs += max(0, int(vec[0] or 0))
                toks += sum(max(0, int(v or 0)) for v in vec[1:5])
    return reqs, toks


@contextlib.contextmanager
def _locked_ledger(profile_dir: str | Path, *, create: bool = True):
    """Acquire in-process lock plus cross-process ``fcntl.flock`` on the profile ledger lock."""
    profile_path = Path(profile_dir).resolve()
    lock_path = _cache_dir(profile_path) / ".agy-usage-ledger.lock"
    with _ledger_lock:
        if not create and not lock_path.parent.exists():
            yield
            return
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def _fsync_dir(directory: Path) -> None:
    dir_fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _backup_corrupt_ledger(path: Path) -> Path:
    """Persist a corrupt ledger file to ``agy-usage-ledger.corrupt.<ts>.json`` without clobbering."""
    raw_bytes = path.read_bytes()
    existing_backups = sorted(
        path.parent.glob("agy-usage-ledger.corrupt.*.json"),
        key=lambda p: p.stat().st_mtime if p.exists() else 0.0,
        reverse=True,
    )
    for cand in existing_backups[:3]:
        with contextlib.suppress(OSError):
            if cand.read_bytes() == raw_bytes:
                return cand
    ts = int(time.time())
    backup = path.with_name(f"agy-usage-ledger.corrupt.{ts}.json")
    seq = 0
    while backup.exists():
        seq += 1
        backup = path.with_name(f"agy-usage-ledger.corrupt.{ts}.{os.getpid()}.{seq}.json")
    fd = os.open(backup, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(raw_bytes)
            fh.flush()
            os.fsync(fh.fileno())
    except BaseException:
        with contextlib.suppress(OSError):
            backup.unlink()
        raise
    _fsync_dir(path.parent)
    logger.error("Corrupt AGY usage ledger at %s; backed up to %s", path, backup)
    return backup


def _is_corrupt_ledger_file(path: Path) -> bool:
    if not path.is_file():
        return False
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return not (isinstance(raw, dict) and isinstance(raw.get("sessions"), dict))
    except Exception:
        return True


def _recovery_ledger_path(profile_dir: str | Path) -> Path:
    return _cache_dir(profile_dir) / "agy-usage-ledger.recovery.json"


def _read_recovery_sessions(profile_dir: str | Path) -> dict[str, Any]:
    rpath = _recovery_ledger_path(profile_dir)
    if not rpath.is_file():
        return {}
    try:
        raw = json.loads(rpath.read_text(encoding="utf-8"))
        if isinstance(raw, dict) and isinstance(raw.get("sessions"), dict):
            return dict(raw["sessions"])
    except Exception:
        logger.warning("Failed to read AGY recovery usage ledger at %s", rpath, exc_info=True)
    return {}


def _write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def _read_ledger(profile_dir: str | Path) -> dict[str, Any]:
    path = _ledger_path(profile_dir)
    rec_sessions = _read_recovery_sessions(profile_dir)
    if not path.is_file():
        return {"version": _LEDGER_VERSION, "sessions": rec_sessions}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict) and isinstance(raw.get("sessions"), dict):
            if rec_sessions:
                merged = dict(raw)
                sessions = dict(raw["sessions"])
                for k, v in rec_sessions.items():
                    sessions.setdefault(k, v)
                merged["sessions"] = sessions
                return merged
            return raw
    except Exception:
        pass
    backup: Optional[Path] = None
    try:
        backup = _backup_corrupt_ledger(path)
    except OSError:
        logger.error("Failed to back up corrupt AGY usage ledger at %s", path, exc_info=True)
    out: dict[str, Any] = {"version": _LEDGER_VERSION, "sessions": rec_sessions, "_corrupt_origin": True}
    if backup is not None:
        out["_corrupt_backup"] = str(backup)
    return out


def _write_ledger(profile_dir: str | Path, ledger: dict[str, Any]) -> None:
    path = _ledger_path(profile_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    if _is_corrupt_ledger_file(path):
        _backup_corrupt_ledger(path)
        raise OSError(f"Refusing to overwrite corrupt usage ledger {path}")
    clean = {k: v for k, v in ledger.items() if not str(k).startswith("_")}
    _write_json_atomic(path, clean)


def _write_recovery_ledger(profile_dir: str | Path, sessions: dict[str, Any]) -> None:
    rpath = _recovery_ledger_path(profile_dir)
    existing = _read_recovery_sessions(profile_dir)
    merged = dict(existing)
    merged.update(sessions)
    _write_json_atomic(rpath, {"version": _LEDGER_VERSION, "sessions": merged})


def _merge_ledger_entry(
    sessions: dict[str, Any],
    *,
    account_id: str,
    agy_sid: str,
    hermes_sid: str,
    days: dict[str, dict[str, list[int]]],
    buckets: Optional[dict[str, dict[str, list[int]]]] = None,
    slices: Optional[dict[str, dict[str, list[int]]]] = None,
    mark_deleted: bool = False,
    entry_key: Optional[str] = None,
    current_account: Optional[str] = None,
) -> bool:
    """Upsert one session into *sessions*; returns True if the ledger changed."""
    if not days and not mark_deleted:
        return False
    if entry_key is None and agy_sid:
        handoff_prefix = f"{account_id}:{agy_sid}:handoff:"
        if any(isinstance(k, str) and k.startswith(handoff_prefix) for k in sessions):
            if current_account is not None and current_account != account_id:
                return False
    key = entry_key or (f"{account_id}:{agy_sid}" if agy_sid else f"{account_id}:hermes:{hermes_sid}")
    existing = sessions.get(key)
    new_reqs, new_toks = _days_totals(days)
    changed = False

    if not isinstance(existing, dict):
        if not days:
            return False
        record: dict[str, Any] = {
            "account_id": account_id,
            "agy_sid": agy_sid,
            "hermes_sid": hermes_sid,
            "deleted": bool(mark_deleted),
            "updated_at": int(time.time()),
            "days": days,
        }
        if buckets:
            record["buckets"] = buckets
        if slices:
            record["slices"] = slices
        sessions[key] = record
        return True

    old_days = existing.get("days") if isinstance(existing.get("days"), dict) else {}
    old_reqs, old_toks = _days_totals(old_days)
    # Only replace days when the fresh scan has at least as much recorded usage (guards against
    # partial/deleted transcript reads overwriting a complete snapshot).
    if days and (new_reqs > old_reqs or new_toks > old_toks or (new_reqs == old_reqs and new_toks == old_toks and days != old_days)):
        existing["days"] = days
        if buckets:
            existing["buckets"] = buckets
        if slices:
            existing["slices"] = slices
        existing["updated_at"] = int(time.time())
        changed = True
    elif new_reqs == old_reqs and new_toks == old_toks:
        if buckets and existing.get("buckets") != buckets:
            existing["buckets"] = buckets
            existing["updated_at"] = int(time.time())
            changed = True
        if slices and existing.get("slices") != slices:
            existing["slices"] = slices
            existing["updated_at"] = int(time.time())
            changed = True
    if hermes_sid and existing.get("hermes_sid") != hermes_sid:
        existing["hermes_sid"] = hermes_sid
        changed = True
    if mark_deleted and not existing.get("deleted"):
        existing["deleted"] = True
        existing["updated_at"] = int(time.time())
        changed = True
    return changed


def snapshot_handoff_segment(
    profile_dir: str | Path,
    *,
    account_id: str,
    agy_sid: str,
    hermes_sid: str,
    sess_model: str,
    api_calls: int,
    s_in: int,
    s_cr: int,
    s_cw: int,
    s_out: int,
    session_ts_ms: Optional[int],
    managed_home: Optional[Path],
    start_step: int = 0,
    end_step: Optional[int] = None,
    exclude_child_sids: set[str] | frozenset[str] = frozenset(),
    db_baseline: Optional[dict[str, Any]] = None,
    seg_key_override: Optional[str] = None,
    fallback_home: Optional[Path] = None,
) -> bool:
    """Lock a pre-handoff usage slice into ``agy-usage-ledger.json`` under a disjoint key."""
    profile_path = Path(profile_dir).resolve()
    days, buckets, slices = _session_usage_from_source(
        agy_sid=agy_sid,
        sess_model=sess_model,
        api_calls=api_calls,
        s_in=s_in,
        s_cr=s_cr,
        s_cw=s_cw,
        s_out=s_out,
        session_ts_ms=session_ts_ms,
        managed_home=managed_home,
        start_step=start_step,
        end_step=end_step,
        exclude_child_sids=exclude_child_sids,
        db_baseline=db_baseline,
    )
    if not days and fallback_home is not None and fallback_home != managed_home:
        days, buckets, slices = _session_usage_from_source(
            agy_sid=agy_sid,
            sess_model=sess_model,
            api_calls=api_calls,
            s_in=s_in,
            s_cr=s_cr,
            s_cw=s_cw,
            s_out=s_out,
            session_ts_ms=session_ts_ms,
            managed_home=fallback_home,
            start_step=start_step,
            end_step=end_step,
            exclude_child_sids=exclude_child_sids,
            db_baseline=db_baseline,
        )
    if not days:
        return False
    seg_key = seg_key_override or (
        f"{account_id}:{agy_sid}:handoff:{max(0, int(start_step))}:{end_step if end_step is not None else 'all'}"
    )
    with _locked_ledger(profile_path, create=True):
        ledger = _read_ledger(profile_path)
        sessions = ledger.setdefault("sessions", {})
        # If the session previously lived under the plain live key for this account, drop that
        # unsegmented live key so moving A->B->A never double-counts the pre-handoff segment.
        plain_key = f"{account_id}:{agy_sid}"
        dropped = sessions.pop(plain_key, None) is not None
        merged = _merge_ledger_entry(
            sessions,
            account_id=account_id,
            agy_sid=agy_sid,
            hermes_sid=hermes_sid,
            days=days,
            buckets=buckets,
            slices=slices,
            mark_deleted=False,
            entry_key=seg_key,
        )
        if merged or dropped:
            if ledger.get("_corrupt_origin") or _is_corrupt_ledger_file(_ledger_path(profile_path)):
                _write_recovery_ledger(profile_path, sessions)
            else:
                _write_ledger(profile_path, ledger)
    with _lock:
        _usage_cache.pop(str(profile_path), None)
    return bool(merged)


def _resolve_managed_home(profile_path: Path, account_id: str, homes_dir: Optional[Path] = None) -> Optional[Path]:
    if account_id == "system":
        return None
    if not _ID_RE.fullmatch(account_id):
        return None
    root = (homes_dir if homes_dir is not None else (profile_path / "agy-accounts" / "homes")).resolve()
    cand = root / account_id
    try:
        if cand.is_symlink() or not cand.is_dir():
            return None
        resolved = cand.resolve()
        resolved.relative_to(root)
        return resolved
    except Exception:
        return None


def snapshot_sessions_before_delete(
    profile_dir: str | Path,
    records: list[dict[str, Any]],
    *,
    mark_deleted: bool = True,
    homes_dir: Optional[Path] = None,
) -> int:
    """Persist Hermes AGY session usage into ``agy-usage-ledger.json`` before deleting files."""
    if not records:
        return 0
    profile_path = Path(profile_dir).resolve()
    saved = 0
    with _locked_ledger(profile_path, create=True):
        ledger = _read_ledger(profile_path)
        sessions = ledger.setdefault("sessions", {})
        dirty = False
        for rec in records:
            try:
                if not isinstance(rec, dict):
                    continue
                acct = str(rec.get("account_id") or "").strip()
                agy_sid = str(rec.get("agy_sid") or "").strip()
                hermes_sid = str(rec.get("hermes_sid") or "").strip()
                if not acct or (acct != "system" and not _ID_RE.fullmatch(acct)):
                    continue
                managed_home = _resolve_managed_home(profile_path, acct, homes_dir=homes_dir)
                ts_s = rec.get("ts_s")
                ts_ms = int(float(ts_s) * 1000) if isinstance(ts_s, (int, float)) and ts_s > 0 else None
                extra_kids = rec.get("extra_child_sids")
                step_offset = max(0, int(rec.get("usage_step_offset") or 0))
                billed_kids = frozenset(
                    str(c).strip().lower()
                    for c in (rec.get("handoff_child_sids") or ())
                    if isinstance(c, str) and c.strip()
                )
                days, buckets, slices = _session_usage_from_source(
                    agy_sid=agy_sid,
                    sess_model=str(rec.get("model") or ""),
                    api_calls=int(rec.get("api_calls") or 0),
                    s_in=int(rec.get("input_tokens") or 0),
                    s_cr=int(rec.get("cache_read_tokens") or 0),
                    s_cw=int(rec.get("cache_write_tokens") or 0),
                    s_out=int(rec.get("output_tokens") or 0),
                    session_ts_ms=ts_ms,
                    managed_home=managed_home,
                    extra_child_sids=list(extra_kids) if isinstance(extra_kids, (list, tuple, set)) else (),
                    start_step=step_offset,
                    exclude_child_sids=billed_kids,
                    db_baseline=_extract_db_baseline(rec),
                )
                if _merge_ledger_entry(
                    sessions,
                    account_id=acct,
                    agy_sid=agy_sid,
                    hermes_sid=hermes_sid,
                    days=days,
                    buckets=buckets,
                    slices=slices,
                    mark_deleted=mark_deleted,
                ):
                    dirty = True
                    saved += 1
            except Exception:
                logger.warning(
                    "agy usage: skipping corrupted session record during delete snapshot (%s)",
                    rec.get("hermes_sid") or rec.get("agy_sid") if isinstance(rec, dict) else "?",
                    exc_info=True,
                )
        if dirty:
            if ledger.get("_corrupt_origin") or _is_corrupt_ledger_file(_ledger_path(profile_path)):
                _write_recovery_ledger(profile_path, sessions)
            else:
                _write_ledger(profile_path, ledger)
    with _lock:
        _usage_cache.pop(str(profile_path), None)
    return saved


def _surviving_account_sids(
    profile_path: Path,
    acct: str,
    *,
    exclude_sid: str,
    managed_home: Optional[Path],
) -> set[str]:
    """Return lowercase AGY session UUIDs (and their descendants) referenced by surviving Hermes sessions."""
    db_path = profile_path / "state.db"
    if not db_path.is_file():
        return set()
    protected: set[str] = set()
    surviving_roots: list[str] = []
    seen_roots: set[str] = {exclude_sid.lower()}
    try:
        conn = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, timeout=2.0)
        try:
            rows = conn.execute(
                "SELECT model_config FROM sessions WHERE model_config LIKE '%agy_acp_session%'"
            ).fetchall()
        finally:
            conn.close()
    except (sqlite3.Error, OSError):
        return protected

    for (raw_cfg,) in rows:
        if not raw_cfg:
            continue
        try:
            cfg = json.loads(raw_cfg) if isinstance(raw_cfg, (str, bytes, bytearray)) else raw_cfg
        except (TypeError, ValueError):
            continue
        if not isinstance(cfg, dict):
            continue
        state = cfg.get("agy_acp_session")
        if not isinstance(state, dict) or _state_account(state) != acct:
            continue
        surv_sid = str(state.get("session_id") or "").strip()
        if surv_sid and _UUID_RE.fullmatch(surv_sid):
            low = surv_sid.lower()
            if low not in seen_roots:
                seen_roots.add(low)
                protected.add(low)
                surviving_roots.append(surv_sid)
        for child_ref in (state.get("handoff_child_sids") or ()):
            c_str = str(child_ref or "").strip()
            if c_str and _UUID_RE.fullmatch(c_str) and c_str.lower() != exclude_sid.lower():
                protected.add(c_str.lower())

    for root_sid in surviving_roots:
        try:
            _, _, surv_desc = _collect_descendant_transcripts(root_sid, managed_home)
            for c in surv_desc:
                if _UUID_RE.fullmatch(c) and c.lower() != exclude_sid.lower():
                    protected.add(c.lower())
        except Exception:
            continue
    return protected


def cleanup_agy_session_files(
    profile_dir: str | Path,
    account_id: str,
    agy_sid: str,
    *,
    homes_dir: Optional[Path] = None,
) -> dict[str, Any]:
    """Safely remove local AGY conversation DB + brain directory for one deleted Hermes session.

    Strict confinement: requires UUID ``agy_sid``, refuses symlinks, verifies ``relative_to``,
    and evicts any live pooled ACP process first so SQLite WAL handles close cleanly.
    """
    result: dict[str, Any] = {"removed_files": [], "removed_brain": False}
    sid = str(agy_sid or "").strip()
    if not _UUID_RE.fullmatch(sid):
        return result
    acct = str(account_id or "").strip()
    profile_path = Path(profile_dir).resolve()
    if acct == "system":
        base = Path.home()
    else:
        managed = _resolve_managed_home(profile_path, acct, homes_dir=homes_dir)
        if managed is None:
            return result
        base = managed

    # Discover ACP subagent conversation UUIDs before deleting the parent transcript,
    # excluding any UUID still referenced by a surviving Hermes session or its tree.
    managed_for_scan = None if acct == "system" else base
    _, _, descendant_sids = _collect_descendant_transcripts(sid, managed_for_scan)
    protected_sids = _surviving_account_sids(
        profile_path,
        acct,
        exclude_sid=sid,
        managed_home=managed_for_scan,
    )
    target_sids = [
        sid,
        *[c for c in descendant_sids if _UUID_RE.fullmatch(c) and c.lower() not in protected_sids],
    ]
    result["removed_children"] = 0

    # Evict any idle pooled ACP process holding open handles to this AGY session DB.
    try:
        from ..core import acp_client
        for tsid in target_sids:
            acp_client.evict_pooled_session(tsid, close_bridges=True)
    except Exception:
        pass

    agy_root_resolved = _safe_agy_root(base, strict_managed=(acct != "system"))
    if agy_root_resolved is None:
        return result

    conv_dir = agy_root_resolved / "conversations"
    conv_root: Optional[Path] = None
    if not conv_dir.is_symlink() and conv_dir.is_dir():
        try:
            cand_conv = conv_dir.resolve()
            cand_conv.relative_to(agy_root_resolved)
            conv_root = cand_conv
        except Exception:
            conv_root = None

    brain_dir = agy_root_resolved / "brain"
    brain_root: Optional[Path] = None
    if not brain_dir.is_symlink() and brain_dir.is_dir():
        try:
            cand_brain = brain_dir.resolve()
            cand_brain.relative_to(agy_root_resolved)
            brain_root = cand_brain
        except Exception:
            brain_root = None

    for idx_t, tsid in enumerate(target_sids):
        removed_this_child = False
        # 1. Remove conversations/<uuid>.db (+ -wal/-shm/-journal)
        if conv_root is not None:
            for suffix in (".db", ".db-wal", ".db-shm", ".db-journal"):
                target = conv_root / f"{tsid}{suffix}"
                try:
                    if target.is_symlink() or not target.exists():
                        continue
                    resolved = target.resolve()
                    resolved.relative_to(conv_root)
                    if resolved.is_file():
                        resolved.unlink()
                        result["removed_files"].append(str(resolved))
                        removed_this_child = True
                except Exception:
                    logger.debug("agy cleanup: failed to unlink %s", target, exc_info=True)

        # 2. Remove brain/<uuid>/
        if brain_root is not None:
            target_dir = brain_root / tsid
            try:
                if not target_dir.is_symlink() and target_dir.is_dir():
                    resolved_dir = target_dir.resolve()
                    resolved_dir.relative_to(brain_root)
                    if resolved_dir != brain_root:
                        tpath_key = str((resolved_dir / ".system_generated" / "logs" / "transcript.jsonl").resolve())
                        shutil.rmtree(resolved_dir)
                        if idx_t == 0:
                            result["removed_brain"] = True
                        else:
                            removed_this_child = True
                        with _lock:
                            _transcript_cache.pop(tpath_key, None)
            except Exception:
                logger.debug("agy cleanup: failed to remove brain dir %s", target_dir, exc_info=True)

        if idx_t > 0 and removed_this_child:
            result["removed_children"] += 1

    return result


def _db_stamp(db: Path, ledger: Path, watched: tuple[Path, ...] = ()) -> str:
    parts = []
    for p in (db, Path(f"{db}-wal"), ledger, *watched):
        try:
            st = p.stat()
            parts.append(f"{st.st_mtime_ns}:{st.st_size}")
        except OSError:
            parts.append("")
    return "|".join(parts)


def _current_session_bindings(db_path: Path, sids: list[str]) -> dict[str, tuple[Optional[str], int, int]]:
    out: dict[str, tuple[Optional[str], int, int]] = {}
    if not sids or not db_path.is_file():
        return out
    try:
        conn = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, timeout=2.0)
        try:
            for sid in sids:
                row = conn.execute("SELECT model_config FROM sessions WHERE id = ?", (sid,)).fetchone()
                if not row or not row[0]:
                    continue
                try:
                    cfg = json.loads(row[0]) if isinstance(row[0], (str, bytes, bytearray)) else row[0]
                except (TypeError, ValueError):
                    continue
                state = cfg.get("agy_acp_session") if isinstance(cfg, dict) else None
                if not isinstance(state, dict):
                    continue
                out[sid] = (
                    _state_account(state),
                    max(0, int(state.get("usage_step_offset") or 0)),
                    int(state.get("binding_epoch") or 0),
                )
        finally:
            conn.close()
    except (sqlite3.Error, OSError):
        pass
    return out


def collect_accounts_usage(
    profile_dir: str | Path,
    *,
    store: Any = None,
    quota_snapshots: Optional[dict[str, dict[str, Any]]] = None,
    now_ms: Optional[int] = None,
) -> dict[str, Any]:
    """Compute per-account usage stats for *profile_dir* (live state.db + persistent ledger).

    Returns ``{"by_account": {account_id: {...}}, "pricing": {...}, "fx_cny": float}``.
    """
    profile_path = Path(profile_dir).resolve()
    pkey = str(profile_path)
    pricing = load_pricing(profile_path)
    fx = load_fx_rate(profile_path)
    fx_rate = float(fx.get("rate") or _DEFAULT_FX_CNY)
    rates = pricing.get("rates") or []

    db_path = profile_path / "state.db"
    ledger_path = _ledger_path(profile_path)
    quota_path = _quota_cache_path(profile_path)
    now_wall_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
    local_now = datetime.fromtimestamp(now_wall_ms / 1000.0).astimezone()
    today_str = local_now.strftime("%Y-%m-%d")
    week_cutoff_str = (local_now - timedelta(days=6)).strftime("%Y-%m-%d")

    merged_quota = _read_disk_quota_snapshots(profile_path)
    if isinstance(quota_snapshots, dict):
        for aid, snap in quota_snapshots.items():
            if not isinstance(aid, str) or not isinstance(snap, dict):
                continue
            groups = snap.get("groups")
            if isinstance(groups, list) and groups:
                merged_quota[aid] = snap
            elif aid not in merged_quota:
                merged_quota[aid] = snap

    cycle_windows: dict[str, dict[str, Any]] = {}
    for aid, snap in merged_quota.items():
        cycle_windows[aid] = resolve_cycle_window(snap, now_ms=now_wall_ms)

    def _cycle_stamp_token() -> str:
        parts = [f"m:{now_wall_ms // 60_000}"]
        for aid in sorted(cycle_windows):
            cw = cycle_windows[aid]
            pools = cw.get("pools") or {}
            ptoks = ",".join(
                f"{p}:{pools[p]['status']}:{pools[p]['start_ms']}:{pools[p].get('reset_ms')}"
                for p in sorted(pools)
            )
            parts.append(f"{aid}={cw['status']}:{cw['start_ms']}:{cw.get('reset_ms')}:{cw['argon_pool']}[{ptoks}]")
        return ";".join(parts)

    cycle_stamp = _cycle_stamp_token()
    now_m = time.monotonic()
    with _lock:
        cached = _usage_cache.get(pkey)
        if cached is not None and now_m < cached[0]:
            watched = cached[3] if len(cached) >= 4 else ()
            cur_stamp = f"{_db_stamp(db_path, ledger_path, (*watched, quota_path))}|{pricing.get('checkedAt')}|{fx_rate}|{today_str}|{cycle_stamp}"
            if cached[1] == cur_stamp:
                return cached[2]

    rows = []
    children_by_parent: dict[str, list[str]] = {}
    if db_path.is_file():
        try:
            conn = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, timeout=2.0)
            try:
                rows = conn.execute(
                    """
                    SELECT id, model, model_config,
                           COALESCE(api_call_count, 0),
                           COALESCE(input_tokens, 0),
                           COALESCE(cache_read_tokens, 0),
                           COALESCE(cache_write_tokens, 0),
                           COALESCE(output_tokens, 0),
                           started_at, ended_at, last_activity_at
                    FROM sessions
                    WHERE model_config LIKE '%agy_acp_session%'
                    """
                ).fetchall()
                sub_rows = conn.execute(
                    """
                    SELECT parent_session_id, model_config
                    FROM sessions
                    WHERE source = 'subagent' AND model_config LIKE '%agy_child_conversation_id%'
                    """
                ).fetchall()
                for p_sid, raw_sub_cfg in sub_rows:
                    if not raw_sub_cfg:
                        continue
                    try:
                        scfg = json.loads(raw_sub_cfg) if isinstance(raw_sub_cfg, (str, bytes, bytearray)) else raw_sub_cfg
                    except (TypeError, ValueError):
                        continue
                    if not isinstance(scfg, dict):
                        continue
                    cid = str(scfg.get("agy_child_conversation_id") or "").strip()
                    if not cid or not _UUID_RE.fullmatch(cid):
                        continue
                    parent_key = str(p_sid or scfg.get("_delegate_from") or "").strip()
                    if parent_key:
                        children_by_parent.setdefault(parent_key, []).append(cid)
            finally:
                conn.close()
        except (sqlite3.Error, OSError):
            rows = []

    homes_dir = getattr(store, "homes_dir", None) if store is not None else (profile_path / "agy-accounts" / "homes")
    homes_dir_path = Path(homes_dir) if homes_dir is not None else None
    live_updates: list[tuple[str, str, str, dict[str, dict[str, list[int]]], dict[str, dict[str, list[int]]], dict[str, dict[str, list[int]]], int, int]] = []
    pending_segments: list[tuple[dict[str, Any], Optional[Path]]] = []
    watched_paths: list[Path] = []
    for row in rows:
        try:
            sid, sess_model, raw_cfg, api_calls, s_in, s_cr, s_cw, s_out, started_at, ended_at, last_act = row
            if not raw_cfg:
                continue
            try:
                cfg = json.loads(raw_cfg) if isinstance(raw_cfg, (str, bytes, bytearray)) else raw_cfg
            except (TypeError, ValueError):
                continue
            if not isinstance(cfg, dict):
                continue
            state = cfg.get("agy_acp_session")
            if not isinstance(state, dict):
                continue
            acct = _state_account(state)
            if acct is None:
                continue
            agy_sid = str(state.get("session_id") or "")
            managed_home = _resolve_managed_home(profile_path, acct, homes_dir=homes_dir_path)
            tpath = _transcript_path_ro(agy_sid, managed_home)
            if tpath is not None:
                watched_paths.append(tpath)
            session_ts_s = last_act or ended_at or started_at
            session_ts_ms = int(float(session_ts_s) * 1000) if isinstance(session_ts_s, (int, float)) and session_ts_s > 0 else None
            step_offset = max(0, int(state.get("usage_step_offset") or 0))
            binding_epoch = int(state.get("binding_epoch") or 0)
            billed_kids = frozenset(
                str(c).strip().lower()
                for c in (state.get("handoff_child_sids") or [])
                if isinstance(c, str) and c.strip()
            )
            for sp in (state.get("handoff_splits") or ()):
                if isinstance(sp, dict) and sp.get("ledger_persisted") is False and isinstance(sp.get("pending_ledger"), dict):
                    pending_segments.append((dict(sp["pending_ledger"]), managed_home))
            days, buckets, slices = _session_usage_from_source(
                agy_sid=agy_sid,
                sess_model=str(sess_model or ""),
                api_calls=int(api_calls or 0),
                s_in=int(s_in or 0),
                s_cr=int(s_cr or 0),
                s_cw=int(s_cw or 0),
                s_out=int(s_out or 0),
                session_ts_ms=session_ts_ms,
                managed_home=managed_home,
                extra_child_sids=children_by_parent.get(str(sid or ""), ()),
                start_step=step_offset,
                exclude_child_sids=billed_kids,
                db_baseline=_extract_db_baseline(state),
            )
            live_updates.append((acct, agy_sid, str(sid or ""), days, buckets, slices, step_offset, binding_epoch))
        except Exception:
            logger.warning(
                "agy usage: skipping corrupted session row (%s)",
                row[0] if isinstance(row, (tuple, list)) and row else "?",
                exc_info=True,
            )

    with _locked_ledger(profile_path, create=profile_path.exists()):
        ledger = _read_ledger(profile_path)
        ledger_corrupt = bool(ledger.get("_corrupt_origin")) or _is_corrupt_ledger_file(_ledger_path(profile_path))
        corrupt_backup = ledger.get("_corrupt_backup")
        sessions = ledger.setdefault("sessions", {})
        dirty = False
        reconciled_dirty = False
        for seg, fallback_home in pending_segments:
            try:
                p_acct = str(seg.get("account_id") or "").strip()
                p_agy_sid = str(seg.get("agy_sid") or "").strip()
                p_hermes_sid = str(seg.get("hermes_sid") or "").strip()
                p_seg_key = str(seg.get("seg_key") or "").strip()
                if not p_acct or not p_agy_sid or not p_seg_key or p_seg_key in sessions:
                    continue
                p_home = _resolve_managed_home(profile_path, p_acct, homes_dir=homes_dir_path)
                p_excl = frozenset(
                    str(c).strip().lower()
                    for c in (seg.get("exclude_child_sids") or ())
                    if isinstance(c, str) and c.strip()
                )
                p_days, p_buckets, p_slices = _session_usage_from_source(
                    agy_sid=p_agy_sid,
                    sess_model=str(seg.get("sess_model") or ""),
                    api_calls=int(seg.get("api_calls") or 0),
                    s_in=int(seg.get("s_in") or 0),
                    s_cr=int(seg.get("s_cr") or 0),
                    s_cw=int(seg.get("s_cw") or 0),
                    s_out=int(seg.get("s_out") or 0),
                    session_ts_ms=seg.get("ts_ms"),
                    managed_home=p_home,
                    start_step=int(seg.get("start_step") or 0),
                    end_step=seg.get("end_step"),
                    exclude_child_sids=p_excl,
                    db_baseline=seg.get("db_baseline") if isinstance(seg.get("db_baseline"), dict) else None,
                )
                if not p_days and fallback_home is not None and fallback_home != p_home:
                    p_days, p_buckets, p_slices = _session_usage_from_source(
                        agy_sid=p_agy_sid,
                        sess_model=str(seg.get("sess_model") or ""),
                        api_calls=int(seg.get("api_calls") or 0),
                        s_in=int(seg.get("s_in") or 0),
                        s_cr=int(seg.get("s_cr") or 0),
                        s_cw=int(seg.get("s_cw") or 0),
                        s_out=int(seg.get("s_out") or 0),
                        session_ts_ms=seg.get("ts_ms"),
                        managed_home=fallback_home,
                        start_step=int(seg.get("start_step") or 0),
                        end_step=seg.get("end_step"),
                        exclude_child_sids=p_excl,
                        db_baseline=seg.get("db_baseline") if isinstance(seg.get("db_baseline"), dict) else None,
                    )
                if p_days:
                    plain_key = f"{p_acct}:{p_agy_sid}"
                    if sessions.pop(plain_key, None) is not None:
                        dirty = True
                        reconciled_dirty = True
                    if _merge_ledger_entry(
                        sessions,
                        account_id=p_acct,
                        agy_sid=p_agy_sid,
                        hermes_sid=p_hermes_sid,
                        days=p_days,
                        buckets=p_buckets,
                        slices=p_slices,
                        mark_deleted=False,
                        entry_key=p_seg_key,
                    ):
                        dirty = True
                        reconciled_dirty = True
            except Exception:
                logger.warning("agy usage: failed to reconcile pending handoff segment", exc_info=True)

        handoff_suspect_sids = [
            hermes_sid
            for acct, agy_sid, hermes_sid, _days, _bkts, _slcs, _off, _ep in live_updates
            if hermes_sid and agy_sid and any(
                isinstance(k, str) and f":{agy_sid}:handoff:" in k for k in sessions
            )
        ]
        current_bindings = _current_session_bindings(db_path, handoff_suspect_sids)
        for acct, agy_sid, hermes_sid, days, buckets, slices, snap_offset, snap_epoch in live_updates:
            cur_acct: Optional[str] = None
            if hermes_sid in current_bindings:
                cur_acct, cur_offset, cur_epoch = current_bindings[hermes_sid]
                if cur_acct != acct or cur_offset != snap_offset or cur_epoch != snap_epoch:
                    continue
            elif agy_sid and any(isinstance(k, str) and k.startswith(f"{acct}:{agy_sid}:handoff:") for k in sessions):
                # Handoff segment exists for this (acct, agy_sid) while live row is missing/rebound.
                fresh = _current_session_bindings(db_path, [hermes_sid]) if hermes_sid else {}
                if hermes_sid not in fresh or fresh[hermes_sid] != (acct, snap_offset, snap_epoch):
                    continue
                cur_acct = fresh[hermes_sid][0]
            if _merge_ledger_entry(
                sessions,
                account_id=acct,
                agy_sid=agy_sid,
                hermes_sid=hermes_sid,
                days=days,
                buckets=buckets,
                slices=slices,
                mark_deleted=False,
                current_account=cur_acct,
            ):
                dirty = True
        if dirty:
            try:
                if ledger_corrupt:
                    if reconciled_dirty:
                        _write_recovery_ledger(profile_path, sessions)
                else:
                    _write_ledger(profile_path, ledger)
            except OSError:
                logger.warning("agy usage: failed to persist usage ledger update", exc_info=True)
        # Take an immutable shallow view of entries to aggregate outside the lock.
        all_entries = [dict(v) for v in sessions.values() if isinstance(v, dict)]

    acc_all: dict[str, dict[str, Any]] = {}
    acc_today: dict[str, dict[str, Any]] = {}
    acc_week: dict[str, dict[str, Any]] = {}
    acc_cycle: dict[str, dict[str, Any]] = {}
    acc_models: dict[str, dict[str, dict[str, Any]]] = {}
    acc_models_today: dict[str, dict[str, dict[str, Any]]] = {}
    acc_models_week: dict[str, dict[str, dict[str, Any]]] = {}
    acc_models_cycle: dict[str, dict[str, dict[str, Any]]] = {}
    acc_cycle_approx: dict[str, bool] = {}

    def _add_model_stat(
        m_map: dict[str, dict[str, Any]],
        mk: str,
        reqs: int,
        total_tok: int,
        cost: Optional[float],
    ) -> None:
        me = m_map.setdefault(mk, {"model": mk, "requests": 0, "total_tokens": 0, "cost_usd": 0.0})
        me["requests"] += reqs
        me["total_tokens"] += total_tok
        if cost is not None:
            me["cost_usd"] += cost

    def _top_models(m_map: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
        ranked = sorted(
            m_map.values(),
            key=lambda x: (x["cost_usd"], x["total_tokens"]),
            reverse=True,
        )[:4]
        return [
            {
                "model": m["model"],
                "requests": m["requests"],
                "total_tokens": m["total_tokens"],
                "cost_usd": round(m["cost_usd"], 4),
            }
            for m in ranked
        ]

    for entry in all_entries:
        try:
            acct = entry.get("account_id")
            days = entry.get("days")
            buckets = entry.get("buckets")
            slices = entry.get("slices")
            has_buckets = isinstance(buckets, dict) and bool(buckets)
            has_slices = isinstance(slices, dict) and bool(slices)
            if not isinstance(acct, str) or not acct or (not has_buckets and (not isinstance(days, dict) or not days)):
                continue
            acct_cycle = cycle_windows.get(acct)
            if acct_cycle is None:
                acct_cycle = resolve_cycle_window(None, now_ms=now_wall_ms)
                cycle_windows[acct] = acct_cycle
            b_all = acc_all.setdefault(acct, _new_bucket())
            b_today = acc_today.setdefault(acct, _new_bucket())
            b_week = acc_week.setdefault(acct, _new_bucket())
            b_cycle = acc_cycle.setdefault(acct, _new_bucket())
            m_map = acc_models.setdefault(acct, {})
            m_map_today = acc_models_today.setdefault(acct, {})
            m_map_week = acc_models_week.setdefault(acct, {})
            m_map_cycle = acc_models_cycle.setdefault(acct, {})

            saw_any = False
            saw_today = False
            saw_week = False
            saw_cycle = False
            entry_updated_at = entry.get("updated_at")

            def _apply_bucket_row(
                local_day: str,
                utc_day: str,
                mk: str,
                vec: Any,
                force_over: Optional[bool],
                *,
                also_cycle_legacy: bool = False,
            ) -> None:
                nonlocal saw_any, saw_today, saw_week, saw_cycle
                if not isinstance(vec, list) or len(vec) < 5:
                    return
                reqs = max(0, int(vec[0] or 0))
                inp = max(0, int(vec[1] or 0))
                cr = max(0, int(vec[2] or 0))
                cw = max(0, int(vec[3] or 0))
                out = max(0, int(vec[4] or 0))
                total_tok = inp + cr + cw + out
                if reqs <= 0 and total_tok <= 0:
                    return
                saw_any = True
                cost, saved = estimate_cost_detail(
                    mk,
                    inp,
                    cr,
                    out,
                    cache_write_tokens=cw,
                    date_str=utc_day,
                    rates=rates,
                    force_over200k=force_over,
                )
                _add_event(
                    b_all, requests=reqs, inp=inp, cr=cr, cw=cw, out=out,
                    cost=cost, saved=saved,
                )
                _add_model_stat(m_map, mk, reqs, total_tok, cost)
                if local_day == today_str:
                    saw_today = True
                    _add_event(
                        b_today, requests=reqs, inp=inp, cr=cr, cw=cw, out=out,
                        cost=cost, saved=saved,
                    )
                    _add_model_stat(m_map_today, mk, reqs, total_tok, cost)
                if local_day >= week_cutoff_str:
                    saw_week = True
                    _add_event(
                        b_week, requests=reqs, inp=inp, cr=cr, cw=cw, out=out,
                        cost=cost, saved=saved,
                    )
                    _add_model_stat(m_map_week, mk, reqs, total_tok, cost)
                if also_cycle_legacy:
                    pool_win = _cycle_window_for_model(acct_cycle, mk)
                    in_cycle, approx = _legacy_day_in_cycle(local_day, pool_win, entry_updated_at)
                    if approx or (in_cycle and pool_win.get("approximate")):
                        acc_cycle_approx[acct] = True
                    if in_cycle:
                        saw_cycle = True
                        _add_event(
                            b_cycle, requests=reqs, inp=inp, cr=cr, cw=cw, out=out,
                            cost=cost, saved=saved,
                        )
                        _add_model_stat(m_map_cycle, mk, reqs, total_tok, cost)

            if has_buckets:
                for local_day, bmap in buckets.items():
                    if not isinstance(local_day, str) or not isinstance(bmap, dict):
                        continue
                    for bkey, vec in bmap.items():
                        if not isinstance(bkey, str) or bkey.count("|") < 2:
                            continue
                        utc_day, mk, tier_flag = bkey.rsplit("|", 2)
                        _apply_bucket_row(
                            local_day, utc_day, mk, vec, tier_flag == "1",
                            also_cycle_legacy=not has_slices,
                        )
            else:
                assert isinstance(days, dict)
                for day_str, model_map in days.items():
                    if not isinstance(day_str, str) or not isinstance(model_map, dict):
                        continue
                    for mk, vec in model_map.items():
                        if not isinstance(vec, list) or len(vec) < 5:
                            continue
                        reqs = max(0, int(vec[0] or 0))
                        inp = max(0, int(vec[1] or 0))
                        cr = max(0, int(vec[2] or 0))
                        force_over = (reqs > 0) and ((inp + cr) > 200_000 * reqs)
                        _apply_bucket_row(
                            day_str, day_str, mk, vec, force_over,
                            also_cycle_legacy=not has_slices,
                        )

            if has_slices:
                assert isinstance(slices, dict)
                for min_str, smap in slices.items():
                    if not isinstance(smap, dict):
                        continue
                    try:
                        epoch_min = int(min_str)
                    except (TypeError, ValueError):
                        continue
                    utc_day = _utc_day_str(epoch_min * 60_000)
                    for skey, vec in smap.items():
                        if not isinstance(skey, str) or "|" not in skey or not isinstance(vec, list) or len(vec) < 5:
                            continue
                        mk, tier_flag = skey.rsplit("|", 1)
                        pool_win = _cycle_window_for_model(acct_cycle, mk)
                        if not _slice_in_cycle(epoch_min, pool_win):
                            continue
                        reqs = max(0, int(vec[0] or 0))
                        inp = max(0, int(vec[1] or 0))
                        cr = max(0, int(vec[2] or 0))
                        cw = max(0, int(vec[3] or 0))
                        out = max(0, int(vec[4] or 0))
                        total_tok = inp + cr + cw + out
                        if reqs <= 0 and total_tok <= 0:
                            continue
                        if pool_win.get("approximate"):
                            acc_cycle_approx[acct] = True
                        saw_cycle = True
                        cost, saved = estimate_cost_detail(
                            mk,
                            inp,
                            cr,
                            out,
                            cache_write_tokens=cw,
                            date_str=utc_day,
                            rates=rates,
                            force_over200k=(tier_flag == "1"),
                        )
                        _add_event(
                            b_cycle, requests=reqs, inp=inp, cr=cr, cw=cw, out=out,
                            cost=cost, saved=saved,
                        )
                        _add_model_stat(m_map_cycle, mk, reqs, total_tok, cost)

            if saw_any:
                b_all["sessions"] += 1
            if saw_today:
                b_today["sessions"] += 1
            if saw_week:
                b_week["sessions"] += 1
            if saw_cycle:
                b_cycle["sessions"] += 1
        except Exception:
            logger.warning("agy usage: skipping corrupted ledger entry", exc_info=True)

    by_account: dict[str, dict[str, Any]] = {}
    for acct, b_all in acc_all.items():
        acct_cycle = cycle_windows.get(acct) or resolve_cycle_window(None, now_ms=now_wall_ms)
        all_models = _top_models(acc_models.get(acct, {}))
        today_models = _top_models(acc_models_today.get(acct, {}))
        week_models = _top_models(acc_models_week.get(acct, {}))
        cycle_models = _top_models(acc_models_cycle.get(acct, {}))
        for model in cycle_models:
            pool_window = _cycle_window_for_model(acct_cycle, model["model"])
            model.update(cycle_pool=pool_window["pool"], cycle_status=pool_window["status"],
                         cycle_start_ms=pool_window["start_ms"], cycle_reset_ms=pool_window["reset_ms"])
        all_bucket = _finalize_bucket(b_all, fx_rate)
        today_bucket = _finalize_bucket(acc_today[acct], fx_rate)
        week_bucket = _finalize_bucket(acc_week[acct], fx_rate)
        cycle_bucket = _finalize_bucket(acc_cycle[acct], fx_rate)
        all_bucket["models"] = all_models
        today_bucket["models"] = today_models
        week_bucket["models"] = week_models
        cycle_bucket["models"] = cycle_models
        cycle_bucket["cycle_start_ms"] = acct_cycle["start_ms"]
        cycle_bucket["cycle_reset_ms"] = acct_cycle["reset_ms"]
        cycle_bucket["cycle_status"] = acct_cycle["status"]
        cycle_bucket["cycle_multiple_pools"] = len(acct_cycle["pools"]) > 1
        cycle_bucket["cycle_approximate"] = bool(acc_cycle_approx.get(acct))
        by_account[acct] = {
            "all": all_bucket,
            "today": today_bucket,
            "week": week_bucket,
            "cycle": cycle_bucket,
            "models": all_models,
        }

    result = {
        "by_account": by_account,
        "pricing": {
            "status": pricing.get("status", "snapshot"),
            "checked_at": pricing.get("checkedAt", _VERIFIED_AT),
            "source": pricing.get("source", OFFICIAL_SOURCE),
            "fx_cny": fx_rate,
        },
        "fx_cny": fx_rate,
        "ledger_corrupt": ledger_corrupt,
    }
    if corrupt_backup:
        result["ledger_backup"] = Path(str(corrupt_backup)).name
    watched_tuple = tuple(dict.fromkeys(watched_paths))
    fresh_stamp = f"{_db_stamp(db_path, ledger_path, (*watched_tuple, quota_path))}|{pricing.get('checkedAt')}|{fx_rate}|{today_str}|{cycle_stamp}"
    with _lock:
        _usage_cache[pkey] = (now_m + 1.5, fresh_stamp, result, watched_tuple)
    return result


def session_cache_heat(
    agy_sid: str,
    managed_home: Optional[Path] = None,
    *,
    ttl_ms: int = 300_000,
) -> Optional[dict[str, Any]]:
    """Compute implicit KV-cache heat & step vs cumulative hit rate for one AGY session.

    Skips trailing zero-token / failed calls so a failed last request never clobbers the
    session's cache reading. Pure local read backed by ``_transcript_cache`` (zero network).
    """
    tpath = _transcript_path_ro(agy_sid, managed_home)
    if tpath is None:
        return None
    events, _ = _read_transcript_data(tpath)
    valid = [ev for ev in events if (int(ev.get("in") or 0) + int(ev.get("cr") or 0)) > 0]
    if not valid:
        return None
    last = valid[-1]
    last_in = int(last.get("in") or 0)
    last_cr = int(last.get("cr") or 0)
    last_prompt = last_in + last_cr
    last_ts_ms = last.get("ts_ms")
    if last_ts_ms is None:
        try:
            last_ts_ms = int(tpath.stat().st_mtime * 1000)
        except OSError:
            last_ts_ms = None
    cum_in = sum(int(e.get("in") or 0) for e in valid)
    cum_cr = sum(int(e.get("cr") or 0) for e in valid)
    cum_prompt = cum_in + cum_cr
    return {
        "last_step_ts_ms": last_ts_ms,
        "last_hit_pct": round(last_cr * 100.0 / last_prompt, 1) if last_prompt > 0 else None,
        "cum_hit_pct": round(cum_cr * 100.0 / cum_prompt, 1) if cum_prompt > 0 else None,
        "last_prompt_tokens": last_prompt,
        "steps": len(valid),
        "ttl_ms": int(ttl_ms),
        "server_now_ms": int(time.time() * 1000),
    }


_AUDIT_LOG_CACHE_MAX = 64
_AUDIT_LOG_SCAN_LIMIT = 24
_AUDIT_LOG_MIN_BYTES = 4096
_AUDIT_SEVERE_OVERHEAT_CALLS = 3
_AUDIT_OVERHEAT_MIN_TOKENS = 120_000
_AUDIT_SEV_LEN_RE = re.compile(r"LLM Monitor severe_internal_risks_agy: Trajectory formatted, length: (\d+)")
_AUDIT_CONV_UUID_RE = re.compile(
    r"(?:Created|Resumed|Loaded)\s+conversation\s+([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
    r"|brain/([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
)
_audit_log_cache: dict[str, tuple[int, int, dict[str, Any]]] = {}
_audit_log_lock = threading.Lock()


def _parse_acp_audit_log(path: Path) -> Optional[dict[str, Any]]:
    try:
        st = path.stat()
    except OSError:
        return None
    if st.st_size < _AUDIT_LOG_MIN_BYTES:
        return None
    key = str(path)
    with _audit_log_lock:
        cached = _audit_log_cache.get(key)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2]
    try:
        text = path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return None

    cids: set[str] = set()
    for m in _AUDIT_CONV_UUID_RE.finditer(text):
        cid = (m.group(1) or m.group(2) or "").lower()
        if cid:
            cids.add(cid)

    lines = text.splitlines()
    sir_calls = 0
    severe_calls = 0
    severe_chars = 0
    pending_sev_len = 0
    def _is_locally_bypassed(start_idx: int) -> bool:
        for look in lines[start_idx + 1 : start_idx + 6]:
            if "Calling LLM" in look:
                return False
            if "ResponseID:" in look:
                return "ResponseID: local-monitor-bypass" in look
        return False

    for idx, line in enumerate(lines):
        if "LLM Monitor severe_internal_risks_agy: Trajectory formatted, length:" in line:
            ml = _AUDIT_SEV_LEN_RE.search(line)
            pending_sev_len = int(ml.group(1)) if ml else 0
            continue
        if "LLM Monitor sir_flash_lite: Calling LLM" in line:
            if not _is_locally_bypassed(idx):
                sir_calls += 1
        elif "LLM Monitor severe_internal_risks_agy: Calling LLM" in line:
            if not _is_locally_bypassed(idx):
                severe_calls += 1
                severe_chars += pending_sev_len
            pending_sev_len = 0

    entry = {
        "cids": frozenset(cids),
        "sir_calls": sir_calls,
        "severe_calls": severe_calls,
        "severe_chars": severe_chars,
    }
    with _audit_log_lock:
        if len(_audit_log_cache) >= _AUDIT_LOG_CACHE_MAX:
            _audit_log_cache.clear()
        _audit_log_cache[key] = (st.st_mtime_ns, st.st_size, entry)
    return entry


def session_audit_health(
    agy_sid: str,
    managed_home: Optional[Path] = None,
    *,
    last_prompt_tokens: Optional[int] = None,
) -> Optional[dict[str, Any]]:
    """Summarize upstream background safety re-audits for one AGY ACP session.

    Pure local, mtime-cached read of recent ``acp-*.log`` files (zero network, zero daemon).
    Ignores locally short-circuited calls and flags ``overheated`` only when real upstream
    heavy re-audits accumulate on a large context.
    """
    sid = str(agy_sid or "").strip().lower()
    if not sid or not _UUID_RE.fullmatch(sid):
        return None
    base = Path(managed_home) if managed_home is not None else Path.home()
    log_dir = base / ".gemini" / "antigravity-cli" / "log"
    if not log_dir.is_dir():
        return None
    try:
        candidates = []
        for entry in log_dir.iterdir():
            name = entry.name
            if not (name.startswith("acp-") and name.endswith(".log")):
                continue
            try:
                st = entry.stat()
            except OSError:
                continue
            if st.st_size >= _AUDIT_LOG_MIN_BYTES:
                candidates.append((st.st_mtime_ns, entry))
    except OSError:
        return None
    if not candidates:
        return None
    candidates.sort(key=lambda pair: pair[0], reverse=True)

    sir_calls = 0
    severe_calls = 0
    severe_chars = 0
    matched_logs = 0
    for _, path in candidates[:_AUDIT_LOG_SCAN_LIMIT]:
        parsed = _parse_acp_audit_log(path)
        if not parsed or sid not in parsed["cids"]:
            continue
        matched_logs += 1
        sir_calls += parsed["sir_calls"]
        severe_calls += parsed["severe_calls"]
        severe_chars += parsed["severe_chars"]

    if matched_logs == 0 or (sir_calls == 0 and severe_calls == 0):
        return None
    large_enough = last_prompt_tokens is None or int(last_prompt_tokens) >= _AUDIT_OVERHEAT_MIN_TOKENS
    overheated = bool(severe_calls >= _AUDIT_SEVERE_OVERHEAT_CALLS and large_enough)
    return {
        "sir_calls": sir_calls,
        "severe_calls": severe_calls,
        "severe_chars": severe_chars,
        "overheated": overheated,
    }


def empty_usage(
    fx_rate: float = _DEFAULT_FX_CNY,
    *,
    quota_snapshot: Optional[dict[str, Any]] = None,
    now_ms: Optional[int] = None,
) -> dict[str, Any]:
    def _zero():
        b = _finalize_bucket(_new_bucket(), fx_rate)
        b["models"] = []
        return b
    cw = resolve_cycle_window(quota_snapshot, now_ms=now_ms)
    cycle_zero = _zero()
    cycle_zero["cycle_start_ms"] = cw["start_ms"]
    cycle_zero["cycle_reset_ms"] = cw["reset_ms"]
    cycle_zero["cycle_status"] = cw["status"]
    cycle_zero["cycle_approximate"] = False
    return {"all": _zero(), "today": _zero(), "week": _zero(), "cycle": cycle_zero, "models": []}
