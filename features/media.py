"""Negotiated ACP prompt media: only the current turn's own parts, or an honest refusal.

Hermes hands a chat surface *images* as OpenAI-style ``image_url`` parts (``agent.image_routing
.build_native_content_parts``) and documents as a path. The AGY CLI is an ACP agent, so what it
accepts is declared by the agent itself in ``initialize.agentCapabilities.promptCapabilities``
(``image``, ``audio``, ``embeddedContext``). Nothing is assumed: a block type is only sent when
the flag is literally ``true``.

Provenance — what counts as an attachment
-----------------------------------------
Only a part that is *in this turn's own list* is an attachment. Nothing is parsed back out of the
chat text: a prompt that merely mentions a path, or a whole content list that arrives as a Python
repr, stays prose. Two provenances are trusted:

* **bytes** — a ``data:`` URL, already in memory, needing no filesystem at all. A surface that
  attached pixels already hands these over (``agent.image_routing.build_native_content_parts``
  inlines local files as ``data:``), so this is the normal, verifiable case;
* **an explicit current-turn path** — absolute, existing, resolving inside an approved root (the
  session's own cwd or a caller-passed root) *and outside the private subtrees*.

Being inside ``$HERMES_HOME`` is **not** enough. A path under ``cache/images`` is only a directory
name: the same profile cache is shared by every session and account, so neither the folder, the
suffix, the final basename nor the fact that the string appears in this turn's arguments says
which turn received that file. Private paths are therefore always refused, with the advice to
attach the bytes; a project file beside the work is what a path is for.

Representation — inline when the content would otherwise be invisible
--------------------------------------------------------------------
=========================================  ==========================================
attachment                                 block
=========================================  ==========================================
image (png/jpeg/bmp/webp, bytes or path)   ``image`` (base64 ``data``)
audio                                      ``audio`` (base64 ``data``)
text file, ``embeddedContext: true``       ``resource`` (inline text)
text file, no embedded context / too big   ``resource_link`` (a real, contained file)
``application/pdf``                        ``resource_link`` (never inlined)
remote ``http(s)`` image/file              ``resource_link`` (never downloaded here)
=========================================  ==========================================

Fail closed instead of degrading — the turn is refused *before* any ``session/new``/``prompt``
----------------------------------------------------------------------------------------------
An all-in commit beats a quietly thinner answer, so the build collects *every* bad attachment and
raises one :class:`MediaRejected` naming them: a missing/unreadable/out-of-bounds path, a relative
path, an unsupported or mislabelled image, an image or audio prompt the agent never advertised,
too many attachments, or a prompt past the transport budget. Zero session and zero prompt are
spent, and the sentence is bounded so the adapter's 300-char error budget never chops the first
bullets.
"""

from __future__ import annotations

import base64
import binascii
import json
import mimetypes
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Optional
from urllib.parse import unquote, urlparse

#: ``agy`` accepts these image mime types natively (measured 1.5.19; same set as T3).
IMAGE_MIME_TYPES = frozenset({"image/bmp", "image/jpeg", "image/png", "image/webp"})
#: Audio the CLI can carry a block for. Measured ``audio: false`` — kept for when it flips.
AUDIO_MIME_TYPES = frozenset({
    "audio/aac", "audio/flac", "audio/mp3", "audio/mpeg", "audio/mp4", "audio/m4a",
    "audio/x-m4a", "audio/ogg", "audio/wav", "audio/x-wav", "audio/webm",
})
#: MIME types that are text but do not start with ``text/``.
TEXT_MIME_TYPES = frozenset({
    "application/json", "application/ld+json", "application/javascript", "application/typescript",
    "application/xml", "application/yaml", "application/x-yaml", "application/x-sh",
})
#: Extensions that are text even when the platform MIME table says nothing.
TEXT_EXTENSIONS = frozenset({
    ".txt", ".md", ".mdx", ".json", ".jsonl", ".yaml", ".yml", ".toml", ".xml", ".csv", ".tsv",
    ".ini", ".conf", ".log", ".py", ".js", ".ts", ".tsx", ".sh", ".sql", ".rs", ".go",
})
#: Staging subdirectories of ``$HERMES_HOME`` a gateway/platform writes inbound media into. Listed
#: because they are directories a user's path may name — not because they grant anything on their
#: own: everything under ``$HERMES_HOME`` is private, so a staged path is refused like any other.
STAGING_SUBDIRS = ("cache/images", "cache/documents", "cache/audio")

#: What may be read from one file, before base64.
MAX_IMAGE_BYTES = 20 * 1024 * 1024
MAX_TEXT_BYTES = 4 * 1024 * 1024
MAX_AUDIO_BYTES = 20 * 1024 * 1024
#: The prompt is ONE json-rpc line on a stdio pipe, and base64 inflates a payload by exactly 4/3,
#: so the cap is a *serialized* budget (the text is charged too).
MAX_PROMPT_BYTES = 40 * 1024 * 1024
#: A prompt with more parts than this is not a chat message any more.
MAX_ATTACHMENTS = 20
#: json-rpc envelope, method params and a session id, reserved off the budget up front.
ENVELOPE_BYTES = 256
#: Bounded note text so a pathological name cannot bloat the prompt.
NOTE_LIMIT = 160
#: Error copy is budgeted for ``adapter._explain`` (truncates at 300 chars): a short reason, the
#: tail of the name, and at most three examples.
REASON_LIMIT = 34
HANDLE_LIMIT = 30
MAX_REPORTED = 3
MESSAGE_LIMIT = 288

NOTE_PREFIX = "[Attachment omitted: "
NOTE_SUFFIX = "]"

_SIGNATURES = {
    "image/png": (b"\x89PNG\r\n\x1a\n",),
    "image/jpeg": (b"\xff\xd8\xff",),
    "image/bmp": (b"BM",),
}
_WEBP = (b"RIFF", b"WEBP")

#: What to tell a user when the agent cannot carry the content at all.
_NO_CAP = {kind: f"agy takes no {kind} prompts" for kind in ("image", "audio")}


class MediaRejected(ValueError):
    """A turn-level media rejection; the message is safe to show the user verbatim."""


@dataclass(frozen=True)
class Caps:
    """What this agent advertised for *prompt* content. Absent flags are ``False``."""

    image: bool = False
    audio: bool = False
    embedded: bool = False
    #: Whether the agent reported prompt media at all (any flag at all present).
    advertised: bool = False

    @classmethod
    def from_initialize(cls, hello: Any) -> Caps:
        """Read ``agentCapabilities.promptCapabilities`` defensively (never raises)."""
        agent = hello.get("agentCapabilities") if isinstance(hello, dict) else None
        caps = agent.get("promptCapabilities") if isinstance(agent, dict) else None
        if not isinstance(caps, dict):
            return cls()
        # ``is True`` only: a string "true" must not authorize a block shape.
        return cls(
            image=caps.get("image") is True,
            audio=caps.get("audio") is True,
            embedded=caps.get("embeddedContext") is True,
            advertised=True,
        )


# ── small shared helpers ────────────────────────────────────────────────────────────────────


def _sanitize(text: str) -> str:
    return " ".join(str(text).split())


def _mime_main(mime: Any) -> str:
    return str(mime or "").split(";", 1)[0].strip().lower()


def _is_text_mime(mime: str) -> bool:
    return mime.startswith("text/") or mime in TEXT_MIME_TYPES


def _guess_mime(path: Path) -> str:
    return _mime_main(mimetypes.guess_type(path.name)[0]) or ""


def _signature_ok(mime: str, data: bytes) -> bool:
    """True when the leading bytes look like ``mime`` (or the type has no signature)."""
    if not data:
        return False
    if mime == "image/webp":
        return data[:4] == _WEBP[0] and data[8:12] == _WEBP[1]
    expected = _SIGNATURES.get(mime)
    return True if expected is None else any(data.startswith(sig) for sig in expected)


def _mib(size: int) -> str:
    """A byte count as a printable MiB figure (``"10 MiB"``, ``"0.0 MiB"`` under a test cap)."""
    whole = size // (1024 * 1024)
    return f"{whole} MiB" if whole and whole * 1024 * 1024 == size else f"{size / (1024 * 1024):.1f} MiB"


def _base64_len(size: int) -> int:
    """Serialized length of *size* raw bytes once base64 encoded (exactly 4/3, padded)."""
    return 4 * ((size + 2) // 3)


def _json_len(value: Any) -> int:
    """Bytes *value* adds once serialized — the real cost, so quoting/escaping is included.

    ``ensure_ascii=False`` is what the transport writes, so non-ASCII text counts as UTF-8 rather
    than doubling through a U+XXXX escape; a lone surrogate (which plain ``.encode()`` would
    reject) is counted with ``surrogatepass`` so budgeting never crashes on it.
    """
    try:
        return len(json.dumps(value, ensure_ascii=False).encode("utf-8", "surrogatepass"))
    except (TypeError, ValueError):  # pragma: no cover - blocks are plain json values
        return len(json.dumps(str(value)).encode("utf-8", "surrogatepass"))


def _decode_text(data: bytes) -> Optional[str]:
    """Decoded text, or ``None`` for binary (NUL bytes / no clean text encoding)."""
    if b"\x00" in data and not data.startswith((b"\xff\xfe", b"\xfe\xff")):
        return None
    encoding = "utf-16" if data.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    try:
        return data.decode(encoding)
    except UnicodeDecodeError:
        return None


def _data_url(url: str, *, max_bytes: Optional[int] = None) -> Optional[tuple[str, bytes]]:
    """``(mime, bytes)`` from a base64 ``data:`` URL; ``None`` when invalid or above *max_bytes*."""
    if not url.startswith("data:"):
        return None
    header, _, body = url[5:].partition(",")
    if not body or ";base64" not in header:
        return None
    if max_bytes is not None:
        # base64.b64decode(..., validate=True) rejects whitespace, so exact decoded size is O(1).
        b_len = len(body)
        if b_len > ((max_bytes + 2) // 3) * 4:
            return None
        pad = 2 if body.endswith("==") else (1 if body.endswith("=") else 0)
        if (b_len // 4) * 3 - pad > max_bytes:
            return None
    mime = _mime_main(header.split(";", 1)[0])
    try:
        raw = base64.b64decode(body, validate=True)
    except (binascii.Error, ValueError):
        return None
    if max_bytes is not None and len(raw) > max_bytes:
        return None
    return (mime, raw) if raw else None


def _data_url_too_large(url: str, max_bytes: int) -> bool:
    if not url.startswith("data:"):
        return False
    header, _, body = url[5:].partition(",")
    if not body or ";base64" not in header:
        return False
    b_len = len(body)
    if b_len > ((max_bytes + 2) // 3) * 4:
        return True
    pad = 2 if body.endswith("==") else (1 if body.endswith("=") else 0)
    return (b_len // 4) * 3 - pad > max_bytes


def _as_path(url: str) -> tuple[Optional[Path], str]:
    """``(absolute path, "")`` from a ``file:`` URL or a bare path, else ``(None, reason)``."""
    raw = (url or "").strip()
    if not raw:
        return None, "an empty path"
    parsed = urlparse(raw)
    if parsed.scheme == "file":
        if parsed.netloc not in ("", "localhost"):
            return None, "a file url on another host"
        raw = unquote(parsed.path or "")
    elif len(parsed.scheme) > 1:
        return None, f"a {parsed.scheme}: url"
    if not raw:
        return None, "an empty path"
    path = Path(raw)
    if not path.is_absolute():
        return None, "a relative path is ambiguous"
    return path, ""


def _existing_dir(path: Any) -> Optional[Path]:
    try:
        resolved = Path(path).resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return None
    return resolved if resolved.is_dir() else None


def _home() -> Path:
    """``$HERMES_HOME`` — the root inbound media is staged under."""
    try:
        from hermes_constants import get_hermes_home

        return Path(get_hermes_home())
    except Exception:  # pragma: no cover - hermes_constants is always importable in-tree
        return Path.home() / ".hermes"


_SECRET_FILENAMES = frozenset({
    ".env", ".ssh", ".hermes", ".netrc", ".git-credentials", ".npmrc", ".pypirc", ".aws",
    ".gnupg", ".docker", ".kube", ".htpasswd", ".config", ".pgpass", ".vault-token", ".terraformrc",
    "id_rsa", "id_ed25519", "id_ecdsa", "id_dsa",
    "credentials", "oauth_creds.json", "credentials.json", "secrets.json", "secrets.yaml", "secrets.yml",
    "auth.json",
})
_SECRET_SUFFIXES = (".pem", ".key", ".p12", ".pfx", ".tfstate", ".tfstate.backup")
_SAFE_ENV_SUFFIXES = (".example", ".sample", ".template")


def _is_secret_filename(name: str) -> bool:
    lowered = name.lower()
    if lowered in _SECRET_FILENAMES or lowered.endswith(_SECRET_SUFFIXES):
        return True
    if lowered.startswith(".env.") and not lowered.endswith(_SAFE_ENV_SUFFIXES):
        return True
    return False


def _hard_private_dirs() -> tuple[Path, ...]:
    try:
        home = Path.home()
    except (OSError, RuntimeError):  # pragma: no cover - $HOME always resolves on macOS
        home = None
    hermes_home = _home()
    candidates = [hermes_home / "agy-accounts", hermes_home / "credentials"]
    if home is not None:
        candidates.extend((
            home / ".ssh",
            home / ".aws",
            home / ".gnupg",
            home / ".config",
            home / ".kube",
            home / ".docker",
            home / ".gemini" / "antigravity-cli",
        ))
    return tuple(resolved for resolved in map(_existing_dir, candidates) if resolved is not None)


def private_dirs() -> tuple[Path, ...]:
    """Credential subtrees that are never readable as user media, resolved and existing."""
    hermes_home = _existing_dir(_home())
    hard = _hard_private_dirs()
    if hermes_home is not None and hermes_home not in hard:
        return (hermes_home, *hard)
    return hard


def approved_roots(cwd: Any = None, roots: Optional[Iterable[Any]] = None) -> tuple[Path, ...]:
    """Directories an explicit current-turn attachment path may resolve inside."""
    candidates: list[Any] = ([cwd] if cwd else []) + (list(roots) if roots is not None else [])
    out: list[Path] = []
    for candidate in candidates:
        resolved = _existing_dir(candidate)
        if resolved is not None and resolved not in out:
            out.append(resolved)
    return tuple(out)


def _contained(path: Path, roots: Iterable[Path],
               private: Iterable[Path] = (),
               explicit_roots: Iterable[Path] = ()) -> tuple[Optional[Path], str]:
    """``(resolved regular file, "")`` when it may be read, else ``(None, reason)``."""
    try:
        resolved = path.resolve(strict=True)
    except FileNotFoundError:
        return None, "no longer exists"
    except (OSError, RuntimeError):
        return None, "could not be resolved"
    try:
        linfo = os.stat(resolved, follow_symlinks=False)
    except OSError:
        return None, "could not be resolved"
    if stat.S_ISDIR(linfo.st_mode):
        return None, "is a folder, not a file"
    if not stat.S_ISREG(linfo.st_mode):
        return None, "is not a regular file"
    hermes_home = _existing_dir(_home())
    matched_explicit = next(
        (
            er for er in explicit_roots
            if hermes_home is not None and er != hermes_home and _inside(er, hermes_home) and _inside(resolved, er)
        ),
        None,
    )
    if matched_explicit is not None and hermes_home is not None:
        check_parts = resolved.relative_to(hermes_home).parts
    else:
        check_parts = resolved.parts
    if any(_is_secret_filename(part) for part in check_parts):
        return None, "in a private folder (send bytes)"
    hard_private = _hard_private_dirs()
    if any(_inside(resolved, secret) for secret in hard_private):
        return None, "in a private folder (send bytes)"
    for secret in private:
        if _inside(resolved, secret):
            if hermes_home is not None and secret == hermes_home and matched_explicit is not None:
                continue
            return None, "in a private folder (send bytes)"
    if not any(_inside(resolved, root) for root in roots):
        return None, "outside the approved folders"
    return resolved, ""


def _inside(path: Optional[Path], parent: Path) -> bool:
    if path is None:
        return False
    try:
        return path.is_relative_to(parent)
    except (OSError, RuntimeError, ValueError):
        return False


def _link(uri: str, name: str, mime: Optional[str], size: Optional[int]) -> dict[str, Any]:
    """A ``resource_link`` block (legal with no capability advertised)."""
    block: dict[str, Any] = {"type": "resource_link", "uri": uri, "name": _sanitize(name)[:NOTE_LIMIT]}
    if mime:
        block["mimeType"] = mime
    if size is not None:
        block["size"] = int(size)
    return block


@dataclass(frozen=True)
class _Part:
    """One parsed inbound part. ``kind`` is ``image``/``audio``/``file``, "auto" for a bare path."""

    kind: str
    source: str
    mime: str = ""
    name: str = ""


def _parse(part: Any) -> Optional[_Part]:
    """A parsed attachment part, ``None`` when the entry carries nothing (``None``/``{}``).

    Raises :class:`MediaRejected` immediately for a shape whose content would be *lost* silently.
    Understood shapes, most specific first:

    * ``{"type": "image_url", "image_url": {"url": …}}`` — Hermes' native image part;
    * ``{"type": "image"|"audio"|"file"|"resource", "path"|"url"|"uri"|"data": …, "mime": …}``;
    * a bare path string — its kind is decided from the file itself.
    """
    if isinstance(part, str):
        return _Part("auto", part.strip()) if part.strip() else None
    if not isinstance(part, dict):
        return None
    kind = str(part.get("type") or "").strip().lower()
    mime = _mime_main(part.get("mime") or part.get("mime_type") or part.get("mimeType"))
    name = str(part.get("name") or "").strip()
    if kind == "image_url":
        holder = part.get("image_url")
        source = holder.get("url") if isinstance(holder, dict) else holder
        return _Part("image", str(source or "").strip(), mime, name)
    if kind in ("image", "audio", "file", "resource"):
        source = part.get("path") or part.get("url") or part.get("uri") or part.get("data")
        chosen = "file" if kind == "resource" else kind
        return _Part(chosen, str(source or "").strip(), mime, name)
    if kind == "text":
        return _Part("text", str(part.get("text") or ""))
    if not kind and not (part.get("path") or part.get("url")):
        return None
    raise MediaRejected(f"agy cannot take a '{kind or 'unknown'}' attachment")


class _Build:
    """Accumulates blocks and every problem for one prompt, then either builds or refuses."""

    def __init__(self, text: str, caps: Caps, roots: tuple[Path, ...],
                 explicit_roots: tuple[Path, ...] = ()):
        self.caps, self.roots, self.text = caps, roots, text
        self.explicit_roots = explicit_roots
        self.private = private_dirs()
        self.blocks: list[dict[str, Any]] = []
        self.problems: list[tuple[str, str]] = []
        self.security_problems: list[tuple[str, str]] = []
        #: Representation losses the USER must see (a link is not the content).
        self.notices: list[str] = []
        self.counted = 0
        # The text and the envelope travel in the same line, so both are charged from the start.
        self.total = ENVELOPE_BYTES
        self.over_budget = False
        if text.strip():
            self._append({"type": "text", "text": text.strip()}, None, charge=False)

    # -- problems ---------------------------------------------------------------------------
    def fail(self, handle: str, reason: str, *, security: bool = False) -> None:
        item = (_clip(handle, HANDLE_LIMIT), _clip(reason, REASON_LIMIT))
        self.problems.append(item)
        if security or "private folder" in reason:
            self.security_problems.append(item)

    def _append(self, block: dict[str, Any], handle: Optional[str], *, charge: bool = True) -> bool:
        """Append *block*, charging its REAL serialized size (escapes included)."""
        cost = _json_len(block)
        if charge and not self.charge(cost, handle or ""):
            return False
        if not charge:
            self.total += cost
        self.blocks.append(block)
        return True

    def charge(self, cost: int, handle: str) -> bool:
        """Charge an already-serialized cost; ``False`` once the turn is over budget."""
        if cost <= 0:
            self.fail(handle, "is empty")
            return False
        if self.total + cost > MAX_PROMPT_BYTES:
            if not self.over_budget:
                self.fail("", f"over the {_mib(MAX_PROMPT_BYTES)} prompt limit")
            self.over_budget = True
            return False
        self.total += cost
        return True

    # -- text -------------------------------------------------------------------------------
    def note(self, reason: str, handle: str, *, prefix: str = NOTE_PREFIX) -> None:
        """Record a representation loss: a model-side hint here, and a USER-visible notice.

        The agent sees the prompt, not our transcript, so a note in the prompt alone would leave a
        linked-but-unread attachment invisible to the user — hence ``notices`` as well.
        """
        self.notices.append(f"{_clip(handle, HANDLE_LIMIT)} ({reason})")
        if not _mentioned(self.text, handle):
            self._append({"type": "text", "text": _note(f"{reason}: {handle}", prefix=prefix)}, handle)

    # -- files ------------------------------------------------------------------------------
    def _file(self, part: _Part, handle: str) -> Optional[Path]:
        path, reason = _as_path(part.source)
        if path is None:
            self.fail(handle, reason)
            return None
        resolved, reason = _contained(path, self.roots, self.private, self.explicit_roots)
        if resolved is None:
            self.fail(handle, reason)
            return None
        return resolved

    def _read(self, path: Path, limit: int, label: str, handle: str) -> Optional[bytes]:
        try:
            expected = os.stat(path, follow_symlinks=False)
        except OSError:
            self.fail(handle, "could not be read")
            return None
        if not stat.S_ISREG(expected.st_mode):
            self.fail(handle, "is not a regular file")
            return None
        if expected.st_size > limit:
            self.fail(handle, f"over the {_mib(limit)} {label} limit")
            return None
        flags = os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
        try:
            fd = os.open(path, flags)
        except OSError:
            self.fail(handle, "could not be read")
            return None
        try:
            actual = os.fstat(fd)
            if not stat.S_ISREG(actual.st_mode) or (actual.st_dev, actual.st_ino) != (expected.st_dev, expected.st_ino):
                self.fail(handle, "could not be read")
                return None
            if actual.st_size > limit:
                self.fail(handle, f"over the {_mib(limit)} {label} limit")
                return None
        except OSError:
            os.close(fd)
            self.fail(handle, "could not be read")
            return None
        except BaseException:
            os.close(fd)
            raise
        try:
            with os.fdopen(fd, "rb") as stream:
                return stream.read(limit + 1)
        except OSError:
            self.fail(handle, "could not be read")
            return None

    # -- images -----------------------------------------------------------------------------
    def image(self, part: _Part, handle: str) -> None:
        if part.source.startswith(("http://", "https://")):
            # Never downloaded here: the uri alone is the link (legal without image capability).
            self._append(_link(part.source, handle, part.mime or None, None), handle)
            self.note("linked, not read", part.source, prefix="[Image omitted: ")
            return
        if not self.caps.image:
            self.fail(handle, _NO_CAP["image"])
            return
        if part.source.startswith("data:"):
            if _data_url_too_large(part.source, MAX_IMAGE_BYTES):
                self.fail(handle, f"over the {_mib(MAX_IMAGE_BYTES)} image limit")
                return
            info = _data_url(part.source, max_bytes=MAX_IMAGE_BYTES)
            if info is None:
                self.fail(handle, "not base64 data")
                return
            self._image(info[0] or part.mime, info[1], None, handle)
            return
        resolved = self._file(part, handle)
        if resolved is None:
            return
        mime = part.mime or _guess_mime(resolved)
        if mime not in IMAGE_MIME_TYPES:
            self.fail(handle, f"unsupported image type {mime or 'unknown'}")
            return
        data = self._read(resolved, MAX_IMAGE_BYTES, "image", handle)
        if data is not None:
            self._image(mime, data, resolved, handle)

    def _image(self, mime: str, data: bytes, path: Optional[Path], handle: str) -> None:
        if mime not in IMAGE_MIME_TYPES:
            self.fail(handle, f"unsupported image type {mime or 'unknown'}")
            return
        if len(data) > MAX_IMAGE_BYTES:
            self.fail(handle, f"over the {_mib(MAX_IMAGE_BYTES)} image limit")
            return
        if not _signature_ok(mime, data):
            self.fail(handle, f"content does not match {mime}")
            return
        # Inline block: the bytes are the block, so no file uri is exposed alongside them.
        self._append({"type": "image", "data": base64.b64encode(data).decode("ascii"),
                      "mimeType": mime}, handle)

    # -- audio ------------------------------------------------------------------------------
    def audio(self, part: _Part, handle: str) -> None:
        if part.source.startswith(("http://", "https://")):
            self._append(_link(part.source, handle, part.mime or None, None), handle)
            self.note("linked, not read", part.source, prefix="[Audio omitted: ")
            return
        if not self.caps.audio:
            self.fail(handle, _NO_CAP["audio"])
            return
        if part.source.startswith("data:"):
            if _data_url_too_large(part.source, MAX_AUDIO_BYTES):
                self.fail(handle, f"over the {_mib(MAX_AUDIO_BYTES)} audio limit")
                return
            info = _data_url(part.source, max_bytes=MAX_AUDIO_BYTES)
            if info is None:
                self.fail(handle, "not base64 data")
                return
            if len(info[1]) > MAX_AUDIO_BYTES:
                self.fail(handle, f"over the {_mib(MAX_AUDIO_BYTES)} audio limit")
                return
            self._append({"type": "audio", "data": base64.b64encode(info[1]).decode("ascii"),
                          "mimeType": info[0] or part.mime}, handle)
            return
        resolved = self._file(part, handle)
        if resolved is None:
            return
        data = self._read(resolved, MAX_AUDIO_BYTES, "audio", handle)
        if data is None:
            return
        self._append({"type": "audio", "data": base64.b64encode(data).decode("ascii"),
                      "mimeType": part.mime or _guess_mime(resolved)}, handle)

    # -- text / pdf / unknown-extension files -----------------------------------------------
    def file(self, part: _Part, handle: str) -> None:
        if part.source.startswith(("http://", "https://")):
            self._append(_link(part.source, handle, part.mime or None, None), handle)
            self.note("linked, not read", part.source)
            return
        resolved = self._file(part, handle)
        if resolved is None:
            return
        mime = part.mime or _guess_mime(resolved)
        size = _size(resolved)
        if mime == "application/pdf":
            self._append(_link(resolved.as_uri(), handle, mime, size), handle)
            self.note("linked, not read", handle)
            return
        if mime in IMAGE_MIME_TYPES:
            self.image(_Part("image", part.source, mime), handle)
            return
        if mime in AUDIO_MIME_TYPES:
            self.audio(_Part("audio", part.source, mime), handle)
            return
        textual = _is_text_mime(mime) or resolved.suffix.lower() in TEXT_EXTENSIONS
        if not textual:
            # Not text and no way to inline it: the contained file itself is the honest answer.
            self._append(_link(resolved.as_uri(), handle, mime or None, size), handle)
            self.note("linked, not inlined", handle)
            return
        if not self.caps.embedded:
            self._append(_link(resolved.as_uri(), handle, mime or None, size), handle)
            self.note("agy takes no embedded context", handle)
            return
        if size is not None and size > MAX_TEXT_BYTES:
            self._append(_link(resolved.as_uri(), handle, mime or None, size), handle)
            self.note(f"linked, over the {_mib(MAX_TEXT_BYTES)} text limit", handle)
            return
        data = self._read(resolved, MAX_TEXT_BYTES, "text", handle)
        if data is None:
            return
        decoded = _decode_text(data)
        if decoded is None:
            self._append(_link(resolved.as_uri(), handle, mime or None, size), handle)
            self.note("not decodable text", handle)
            return
        self._append({"type": "resource", "resource": {
            "uri": resolved.as_uri(), "mimeType": mime or "text/plain", "text": decoded}}, handle)

    # -- dispatch ---------------------------------------------------------------------------
    def auto(self, part: _Part, handle: str) -> None:
        """A bare path: the file itself decides whether it is an image, audio or a document."""
        path, reason = _as_path(part.source)
        if path is None:
            self.fail(handle, reason)
            return
        resolved, reason = _contained(path, self.roots, self.private, self.explicit_roots)
        if resolved is None:
            self.fail(handle, reason)
            return
        mime = _guess_mime(resolved)
        if mime in IMAGE_MIME_TYPES:
            self.image(_Part("image", part.source, mime), handle)
        elif mime in AUDIO_MIME_TYPES:
            self.audio(_Part("audio", part.source, mime), handle)
        else:
            self.file(_Part("file", part.source, mime), handle)

    # -- outcome ----------------------------------------------------------------------------
    def finish(self, *, strict: bool = False) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
        if self.security_problems:
            raise MediaRejected(_message(self.security_problems, self.counted))
        if self.problems:
            if strict or not self.blocks:
                raise MediaRejected(_message(self.problems, self.counted))
            for handle, reason in self.problems:
                label = handle or "attachment"
                self.notices.append(f"{label} (skipped: {reason})")
                note_block = {"type": "text", "text": f"[Attachment skipped: {label} — {reason}]"}
                if self.total + _json_len(note_block) <= MAX_PROMPT_BYTES:
                    self._append(note_block, None, charge=False)
        if not self.blocks:
            raise MediaRejected("a turn needs text or at least one attachment")
        # Belt and braces on the accounting above: measure the line that would really be written.
        serialized = _json_len({"jsonrpc": "2.0", "method": "session/prompt",
                                "params": {"sessionId": "x" * 36, "prompt": self.blocks}})
        if serialized > MAX_PROMPT_BYTES:
            raise MediaRejected(
                f"1 of {self.counted} attachment(s) cannot be sent to agy — fix or drop them, "
                f"then resend:\n• the attachments — the prompt serializes to "
                f"{serialized / (1024 * 1024):.1f} MiB, over the {_mib(MAX_PROMPT_BYTES)} limit")
        return self.blocks, tuple(self.notices)


def _clip(text: str, limit: int) -> str:
    cleaned = _sanitize(text)
    return cleaned if len(cleaned) <= limit else "…" + cleaned[-(limit - 1):]


def _note(text: str, *, prefix: str = NOTE_PREFIX) -> str:
    return f"{prefix}{_clip(text, NOTE_LIMIT)}{NOTE_SUFFIX}"


def _display(part: _Part) -> str:
    """A short handle for a part: a ``data:`` URL collapses to a clean placeholder."""
    if part.name:
        return part.name
    src = part.source or ""
    if src.startswith("data:"):
        mime = _mime_main(src[5:].split(";", 1)[0]) or part.mime
        if part.kind == "image" or mime.startswith("image/"):
            return "inline image"
        if part.kind == "audio" or mime.startswith("audio/"):
            return "inline audio"
        return "inline attachment"
    tail = src.rsplit("/", 1)[-1] if src else ""
    if tail:
        return tail
    return src or "an attachment"


def _mentioned(text: str, handle: str) -> bool:
    return bool(handle) and handle in text


def _size(path: Path) -> Optional[int]:
    try:
        return path.stat().st_size
    except OSError:
        return None


def _message(problems: list[tuple[str, str]], total: int) -> str:
    """The user-facing refusal: what, how many, and what to do — inside one error budget."""
    header = (f"{len(problems)} of {total} attachment(s) cannot be sent to agy — fix or drop them, "
              "then resend:")
    chosen = [f"• {handle or 'the attachments'} — {reason}" for handle, reason in problems[:MAX_REPORTED]]
    rest = len(problems) - len(chosen)
    while rest and chosen and len("\n".join([header, *chosen, f"• and {rest} more"])) > MESSAGE_LIMIT:
        chosen.pop()
        rest += 1
    lines = [header, *chosen]
    if rest:
        lines.append(f"• and {rest} more")
    return "\n".join(lines)[:MESSAGE_LIMIT]


def build_blocks(text: str, media: Any, caps: Caps, *, cwd: Any,
                 roots: Optional[Iterable[Any]] = None, strict: bool = False) -> list[dict[str, Any]]:
    """The prompt blocks only — see :func:`build_prompt` for the notices as well."""
    return build_prompt(text, media, caps, cwd=cwd, roots=roots, strict=strict)[0]


def build_prompt(text: str, media: Any, caps: Caps, *, cwd: Any,
                 roots: Optional[Iterable[Any]] = None, strict: bool = False) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
    """``(blocks, notices)`` for one turn: text first, then the attachments.

    *media* is this turn's own part list; *roots* overrides the approved attachment directories
    (see :func:`approved_roots`). Raises :class:`MediaRejected` naming every unusable attachment.
    A *notice* is a representation loss the caller must show the USER (a ``resource_link`` is a
    pointer, not read content), in addition to the model-side hint that rides the prompt.
    """
    if media is None:
        media = ()
    elif isinstance(media, (str, dict)):
        media = [media]
    elif not isinstance(media, (list, tuple)):
        raise MediaRejected("media must be a list of content parts")

    parsed: list[_Part] = []
    unusable: list[tuple[str, str]] = []
    for raw in media:
        try:
            part = _parse(raw)
        except MediaRejected as exc:  # a shape whose content would be lost
            unusable.append(("", str(exc)))
            continue
        if part is not None:
            parsed.append(part)
    parts = parsed
    texts = [text or ""] + [part.source for part in parts if part.kind == "text"]
    attachments = [part for part in parts if part.kind != "text"]

    explicit_roots = approved_roots(None, roots) if roots is not None else ()
    build = _Build("\n".join(part.strip() for part in texts if part.strip()),
                   caps, approved_roots(cwd, roots), explicit_roots=explicit_roots)
    build.counted = len(attachments) + len(unusable)
    build.problems.extend(unusable)
    if len(attachments) > MAX_ATTACHMENTS:
        build.fail("", f"only {MAX_ATTACHMENTS} attachments fit")
        attachments = attachments[:MAX_ATTACHMENTS]
    for part in attachments:
        handle = _display(part)
        if part.kind == "image":
            build.image(part, handle)
        elif part.kind == "audio":
            build.audio(part, handle)
        elif part.kind == "auto":
            build.auto(part, handle)
        else:
            build.file(part, handle)
    return build.finish(strict=strict)


def coerce_message(value: Any) -> tuple[str, list[Any]]:
    """``(text, parts)`` from a prompt that is already a native content list (``[]`` otherwise).

    A list is split into its text parts and its attachments. Anything else — including a Python
    ``repr`` of a list — is returned as-is: a repr is prose, and guessing it back apart is how a
    chat message comes to be treated as an attachment it never was.
    """
    if not isinstance(value, (list, tuple)):
        return (value if isinstance(value, str) else ""), []
    parts = [part for part in value if isinstance(part, dict)]
    texts = [str(part["text"]) for part in parts
             if part.get("type") == "text" and isinstance(part.get("text"), str)]
    return "\n".join(texts).strip(), [part for part in parts if part.get("type") != "text"]


__all__ = [
    "IMAGE_MIME_TYPES",
    "MAX_ATTACHMENTS",
    "MAX_IMAGE_BYTES",
    "MAX_PROMPT_BYTES",
    "Caps",
    "MediaRejected",
    "approved_roots",
    "build_blocks",
    "build_prompt",
    "coerce_message",
    "private_dirs",
]
