"""UTF-8 budget for model-facing MCP text (after decoding the outer JSON-RPC frame)."""

from __future__ import annotations

import json

MAX_RESULT_BYTES = 9_600
_TRIMMED = "\n\n[trimmed by the tool bridge; narrow the query for more detail]\n\n"


def utf8_size(text: str) -> int:
    return len(text.encode("utf-8"))


def result_json(value) -> str:
    return json.dumps(value, ensure_ascii=False)


def _json_string_size(text: str) -> int:
    # The enclosing quotes already belong to the surrounding JSON object.
    return utf8_size(result_json(text)) - 2


def bound_result_text(text: str, max_bytes: int = MAX_RESULT_BYTES, *, json_string: bool = False) -> str:
    """Keep the first and last parts (70/30), allowing for the marker and JSON escapes."""
    size = _json_string_size if json_string else utf8_size
    if len(text) <= max_bytes and size(text) <= max_bytes:
        return text
    room = max_bytes - size(_TRIMMED)
    if room < 0:
        return ""

    def fit(budget: int, *, tail: bool = False) -> str:
        # Slice by Python characters, and measure exactly what the caller will send.
        lo, hi = 0, min(len(text), budget)
        while lo < hi:
            n = (lo + hi + 1) // 2
            part = text[-n:] if tail else text[:n]
            if size(part) <= budget:
                lo = n
            else:
                hi = n - 1
        return (text[-lo:] if lo else "") if tail else text[:lo]

    head = fit(room * 7 // 10)
    tail = fit(room - size(head), tail=True)
    return head + _TRIMMED + tail


def bound_json_field(payload: dict, key: str) -> str:
    """Fit one display field without changing the serialized metadata around it."""
    overhead = utf8_size(result_json({**payload, key: ""}))
    return bound_result_text(payload[key], MAX_RESULT_BYTES - overhead, json_string=True)
