"""Private, metadata-only account book for the ``agy-acp`` provider.

State lives in a plugin-owned directory under the profile home
(``HERMES_HOME/agy-accounts``): one SQLite database for the roster and the active-route
revision, and ``homes/<32-hex-id>/`` — the staged ``HOME`` itself — per account. Nothing here
reads or writes the CLI's credential files, the global Keychain, or ``~/.gemini``; an account
home is only a private directory the login driver points the CLI at.

The store is *inert on read*: :func:`get_store` computes paths and never creates anything, so a
plain single-account chat or a ``GET /quota`` probe leaves no state behind. An absent store
reads as "system route" (no account, revision ``0``) and the first write creates it.

Every open and write refuses a symlinked state path or one owned by another user, and staged
homes are created ``0700`` — the confinement ``account_runtime`` re-checks before it spawns the
CLI. Active-route switching is a compare-and-swap on an integer revision, so two operators (or
two windows) cannot silently overwrite each other's choice: a select either lands on the
expected revision or raises :class:`StaleRevision`. ``None`` (wire spelling ``"system"``) means
the existing system ``agy`` default; it is a real, selectable route, not "unset".

Interface (frozen; the dashboard routes and the login driver read it, not the schema):

``get_store(profile_dir=None) -> store``
``store.root: Path``
``store.active() -> (account_id | None, revision)``
``store.accounts() -> list[{"id", "label"}]``
``store.add_verified(account_id, label, identity=None) -> str`` (login driver only)
``store.account_home(account_id, allow_unregistered=False) -> Path`` (creates a private dir)
``store.new_home(account_id) -> Path`` (staging alias)
``store.select(account_id, expected_revision) -> int`` (CAS; new revision)
``new_account_id() -> str`` (32 lowercase hex, generated server-side)
"""

from __future__ import annotations

import contextlib
import fcntl
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import stat
import sys
import threading
import time
import urllib.parse

from hermes_constants import get_hermes_home

#: Directory name under the profile home that this plugin owns.
ROOT_NAME = "agy-accounts"
DB_NAME = "state.db"
#: Staged homes live here; the id-named directory *is* the HOME, no further suffix.
HOMES_DIR = "homes"
#: Marker written once by the isolated operator launcher: the profile must never fall back
#: to (or even probe) the everyday system login.
MANAGED_ONLY_MARKER = "managed-only"
#: Generated ids are fixed-shape: 32 lowercase hex characters, never a path fragment.
ID_RE = re.compile(r"^[0-9a-f]{32}$")
#: Wire spelling for the existing system ``agy`` login.
SYSTEM = "system"

_BUSY_TIMEOUT_S = 5.0
_SCHEMA_VERSION = 1
_ALLOWED_PROXY_SCHEMES = frozenset({"http", "https", "socks5", "socks5h"})
_ACCOUNT_HEALTH_DDL = """CREATE TABLE IF NOT EXISTS account_health (
        account_id TEXT NOT NULL,
        model_family TEXT NOT NULL DEFAULT '*',
        cooldown_until REAL,
        cooldown_reason TEXT,
        verification_at REAL,
        last_error_code TEXT,
        last_error_at REAL,
        consecutive_errors INTEGER NOT NULL DEFAULT 0,
        updated_at REAL NOT NULL,
        PRIMARY KEY (account_id, model_family)
    )"""
_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS accounts (
        id TEXT PRIMARY KEY,
        label TEXT NOT NULL,
        identity TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER
    )""",
    """CREATE UNIQUE INDEX IF NOT EXISTS accounts_identity
        ON accounts(identity) WHERE identity IS NOT NULL""",
    """CREATE TABLE IF NOT EXISTS active (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        account_id TEXT REFERENCES accounts(id),
        revision INTEGER NOT NULL,
        pinned_system_email TEXT,
        observed_system_email TEXT
    )""",
)

_stores: dict[str, AccountStore] = {}
_stores_lock = threading.Lock()


class StoreError(RuntimeError):
    """Base for account-store refusals."""


class InsecureState(StoreError):
    """A state path is a symlink, foreign-owned, or not private."""


class StaleRevision(StoreError):
    """The caller's ``expected_revision`` is no longer the current one."""

    def __init__(self, expected, current) -> None:
        super().__init__(f"revision {expected} is stale (current {current})")
        self.expected = expected
        self.current = current


class UnknownAccount(StoreError):
    """A select named an account that is not registered."""


class InvalidAccountId(ValueError):
    """An id is not the generated 32-hex shape, or escapes the managed root."""


def new_account_id() -> str:
    """A fresh generated account id (32 lowercase hex)."""
    return secrets.token_hex(16)


def canon(account_id: str | None) -> str | None:
    """Wire/canonical normalisation: ``None``/``""``/``"system"`` all mean the system route."""
    if account_id is None:
        return None
    if not isinstance(account_id, str):
        raise InvalidAccountId(f"account id must be a string or None, got {type(account_id).__name__}")
    value = account_id.strip()
    if not value or value.lower() == SYSTEM:
        return None
    return value.lower()


def validate_proxy_url(proxy_url: str | None) -> str | None:
    """Validate and normalize an optional proxy URL (never leaks credentials)."""
    if proxy_url is None:
        return None
    if not isinstance(proxy_url, str):
        raise ValueError("Invalid proxy URL")
    cleaned = proxy_url.strip()
    if not cleaned:
        return None
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned):
        raise ValueError("Invalid proxy URL")
    try:
        parsed = urllib.parse.urlsplit(cleaned)
    except ValueError:
        raise ValueError("Invalid proxy URL") from None
    if parsed.scheme.lower() not in _ALLOWED_PROXY_SCHEMES:
        raise ValueError("Invalid proxy URL")
    host = parsed.hostname
    if not host or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in host):
        raise ValueError("Invalid proxy URL")
    try:
        port = parsed.port
    except ValueError:
        raise ValueError("Invalid proxy URL") from None
    if port is not None and not (1 <= port <= 65535):
        raise ValueError("Invalid proxy URL")
    return cleaned


def get_store(profile_dir=None) -> AccountStore:
    """The store for a profile (default: the active ``HERMES_HOME``); creates nothing."""
    base = Path(profile_dir).expanduser() if profile_dir is not None else Path(get_hermes_home())
    candidate = Path(base).resolve() / ROOT_NAME
    if candidate.is_symlink():
        raise InsecureState(f"{candidate} is a symlink")
    root = candidate.resolve()
    key = str(root)
    with _stores_lock:
        store = _stores.get(key)
        if store is None:
            store = _stores[key] = AccountStore(root, profile=Path(base).resolve())
        return store


class AccountStore:
    """One profile's roster and active route. Cheap to construct; opens per operation."""

    def __init__(self, root: Path, profile: Path | None = None) -> None:
        self.root = Path(root)
        #: The profile home this store scopes (``login_routes`` compares a grant against it).
        self.profile = Path(profile) if profile is not None else self.root.parent
        self.db_path = self.root / DB_NAME
        self.homes_dir = self.root / HOMES_DIR
        self._lock = threading.RLock()
        self._adopt_lock = threading.RLock()

    # --- paths -----------------------------------------------------------------

    @property
    def exists(self) -> bool:
        """True once any state was written for this profile."""
        return self.db_path.is_file()

    def _check_id(self, account_id: str) -> str:
        if not isinstance(account_id, str) or not ID_RE.fullmatch(account_id):
            raise InvalidAccountId(f"account id must be 32 lowercase hex: {account_id!r}")
        return account_id

    def account_home(self, account_id: str, allow_unregistered: bool = False) -> Path:
        """``<root>/homes/<id>``, confined to the managed root; creates it private ``0700``.

        Registered ids are always served; a generated-but-not-yet-verified id is only staged
        with ``allow_unregistered=True`` (the login driver's staging, also :meth:`new_home`).
        """
        account_id = self._check_id(account_id)
        path = self.homes_dir / account_id
        try:
            # A 32-hex child cannot escape lexically; refuse a swapped-in symlink anyway.
            if path.is_symlink():
                raise InsecureState(f"{path} is a symlink")
            path.relative_to(self.root)
        except ValueError:  # pragma: no cover - kept as a guard
            raise InvalidAccountId(f"account home escapes the managed root: {path}") from None
        with self._lock:
            if not allow_unregistered and account_id not in {a["id"] for a in self.accounts()}:
                raise UnknownAccount(f"account {account_id} is not registered")
            _ensure_private_dir(self.root)
            _ensure_private_dir(self.homes_dir)
            _ensure_private_dir(path)
        return path

    def new_home(self, account_id: str) -> Path:
        """Stage a generated id's private home (never touches credentials); refuses registered ids."""
        account_id = self._check_id(account_id)
        with self._lock:
            if account_id in {a["id"] for a in self.accounts()}:
                raise StoreError(f"cannot stage new home for registered account {account_id}")
            return self.account_home(account_id, allow_unregistered=True)

    def new_account_id(self) -> str:
        return new_account_id()

    # --- mode -------------------------------------------------------------------

    @property
    def managed_only(self) -> bool:
        """True when the launcher marked this profile isolated (read-only check, creates nothing).

        In that mode there is no system route: until an account is selected the CLI must not be
        invoked at all, and ``/accounts/select`` refuses the system row.
        """
        marker = self.root / MANAGED_ONLY_MARKER
        try:
            info = marker.lstat()
        except FileNotFoundError:
            return False
        if stat.S_ISLNK(info.st_mode):
            raise InsecureState(f"{marker} is a symlink")
        return True

    def mark_managed_only(self) -> Path:
        """Write the marker (idempotent); the launcher's only store-side call."""
        _ensure_private_dir(self.root)
        marker = self.root / MANAGED_ONLY_MARKER
        if marker.is_symlink():
            raise InsecureState(f"{marker} is a symlink")
        if not marker.exists():
            marker.write_text("managed-only\n", encoding="utf-8")
        return marker

    def clear_managed_only(self) -> bool:
        """Remove the managed-only marker if present (refuses symlinks)."""
        marker = self.root / MANAGED_ONLY_MARKER
        try:
            info = marker.lstat()
        except FileNotFoundError:
            return False
        if stat.S_ISLNK(info.st_mode):
            raise InsecureState(f"{marker} is a symlink")
        marker.unlink()
        self._invalidate_caches()
        return True

    # --- sqlite ----------------------------------------------------------------

    def _schema_ready(self, conn: sqlite3.Connection) -> bool:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('accounts', 'active')"
        ).fetchall()
        return len(rows) == 2

    def _connect(self, create: bool = True) -> sqlite3.Connection | None:
        """A connection for one operation; ``None`` when reading an absent or uninitialized store."""
        with self._lock:
            if not self.db_path.is_file():
                if not create:
                    return None
                _ensure_private_dir(self.root)
            else:
                _guard_file(self.db_path)

            if not create:
                conn = sqlite3.connect(self.db_path, timeout=_BUSY_TIMEOUT_S, isolation_level=None)
                conn.row_factory = sqlite3.Row
                try:
                    if not self._schema_ready(conn):
                        conn.close()
                        return None
                except BaseException:
                    conn.close()
                    raise
                return conn

            _ensure_private_dir(self.root)
            conn = sqlite3.connect(self.db_path, timeout=_BUSY_TIMEOUT_S, isolation_level=None)
            conn.row_factory = sqlite3.Row
            try:
                if not self._schema_ready(conn):
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.execute("PRAGMA synchronous=NORMAL")
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        for statement in _SCHEMA:
                            conn.execute(statement)
                        conn.execute("INSERT OR IGNORE INTO active(id, account_id, revision) VALUES (1, NULL, 0)")
                        conn.execute("COMMIT")
                    except BaseException:
                        if conn.in_transaction:
                            conn.execute("ROLLBACK")
                        raise
                cols = {row[1] for row in conn.execute("PRAGMA table_info(accounts)").fetchall()}
                if "updated_at" not in cols:
                    conn.execute("ALTER TABLE accounts ADD COLUMN updated_at INTEGER")
                active_cols = {row[1] for row in conn.execute("PRAGMA table_info(active)").fetchall()}
                if "pinned_system_email" not in active_cols:
                    conn.execute("ALTER TABLE active ADD COLUMN pinned_system_email TEXT")
                if "observed_system_email" not in active_cols:
                    conn.execute("ALTER TABLE active ADD COLUMN observed_system_email TEXT")
                conn.execute("INSERT OR IGNORE INTO active(id, account_id, revision) VALUES (1, NULL, 0)")
                self._migrate(conn)
                _guard_file(self.db_path)
            except BaseException:
                conn.close()
                raise
            return conn

    def _migrate(self, conn: sqlite3.Connection) -> None:
        """Idempotent ``PRAGMA user_version`` schema migration (0 -> 1)."""
        ver_row = conn.execute("PRAGMA user_version").fetchone()
        ver = int(ver_row[0]) if ver_row is not None else 0
        if ver >= _SCHEMA_VERSION:
            return
        conn.execute("BEGIN IMMEDIATE")
        try:
            if ver < 1:
                conn.execute(_ACCOUNT_HEALTH_DDL)
                cols = {row[1] for row in conn.execute("PRAGMA table_info(accounts)").fetchall()}
                if "proxy_url" not in cols:
                    conn.execute("ALTER TABLE accounts ADD COLUMN proxy_url TEXT")
                if "priority" not in cols:
                    conn.execute("ALTER TABLE accounts ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
                if "enabled" not in cols:
                    conn.execute("ALTER TABLE accounts ADD COLUMN enabled INTEGER NOT NULL DEFAULT 1")
                conn.execute("PRAGMA user_version = 1")
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    # --- reads -----------------------------------------------------------------

    def active(self) -> tuple[str | None, int]:
        """``(account_id | None, revision)``; an absent store reads as system, revision ``0``.

        Read-only: nothing is created on the way.
        """
        conn = self._connect(create=False)
        if conn is None:
            return None, 0
        try:
            row = conn.execute("SELECT account_id, revision FROM active WHERE id = 1").fetchone()
        finally:
            conn.close()
        if row is None:  # pragma: no cover - the row is created with the schema
            return None, 0
        return row["account_id"], int(row["revision"])

    @staticmethod
    def _norm_email(value: str | None) -> str | None:
        if not isinstance(value, str):
            return None
        cleaned = value.strip().lower()
        return cleaned if cleaned and "@" in cleaned and len(cleaned) <= 254 else None

    def system_identity(self) -> tuple[str | None, str | None]:
        """``(pinned_system_email, observed_system_email)``; inert when store is absent."""
        conn = self._connect(create=False)
        if conn is None:
            return None, None
        try:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(active)").fetchall()}
            if "pinned_system_email" not in cols or "observed_system_email" not in cols:
                return None, None
            row = conn.execute(
                "SELECT pinned_system_email, observed_system_email FROM active WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None, None
        return self._norm_email(row["pinned_system_email"]), self._norm_email(row["observed_system_email"])

    def system_drift(self, actual_email: str | None = None) -> dict:
        """Compare the pinned system identity against the latest observed/live email (read-only)."""
        pinned, observed = self.system_identity()
        actual = self._norm_email(actual_email) or observed
        drifted = bool(pinned and actual and pinned != actual)
        return {
            "drifted": drifted,
            "pinned_email": pinned,
            "actual_email": actual,
        }

    def record_system_email(self, email: str | None, *, pin: bool = False) -> dict:
        """Record the live system CLI email.

        Passive probes (``pin=False``) are strictly inert on an absent store so read-only
        probing creates no state. Once a store exists, passive probes latch the initial
        ``pinned_system_email`` only when ``active`` is on ``system`` and no pin exists yet;
        subsequent changes by Antigravity Desktop update ``observed_system_email`` alone so
        identity drift is detected instead of silently taking over the default route.
        Explicit confirmation (``pin=True``) updates both pinned and observed identities.
        """
        norm = self._norm_email(email)
        if norm is None:
            return self.system_drift()
        if not pin and not self.exists:
            return {"drifted": False, "pinned_email": None, "actual_email": norm}
        with self._lock:
            conn = self._connect(create=True)
            assert conn is not None
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT account_id, pinned_system_email, observed_system_email FROM active WHERE id = 1"
                ).fetchone()
                cur_acct = row["account_id"] if row is not None else None
                cur_pinned = self._norm_email(row["pinned_system_email"]) if row is not None else None
                if pin:
                    next_pinned = norm
                elif cur_pinned is None and cur_acct is None:
                    next_pinned = norm
                else:
                    next_pinned = cur_pinned
                conn.execute(
                    "UPDATE active SET pinned_system_email = ?, observed_system_email = ? WHERE id = 1",
                    (next_pinned, norm),
                )
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()
        return {
            "drifted": bool(next_pinned and next_pinned != norm),
            "pinned_email": next_pinned,
            "actual_email": norm,
        }

    def accounts(self) -> list[dict]:
        """Registered accounts as ``{"id", "label"}``, oldest first."""
        conn = self._connect(create=False)
        if conn is None:
            return []
        try:
            rows = conn.execute("SELECT id, label FROM accounts ORDER BY created_at, id").fetchall()
        finally:
            conn.close()
        return [{"id": row["id"], "label": row["label"]} for row in rows]

    def accounts_meta(self) -> list[dict]:
        """Registered accounts with scheduling metadata (``id``, ``label``, ``priority``, ``enabled``, ``has_proxy``)."""
        conn = self._connect(create=False)
        if conn is None:
            return []
        try:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(accounts)").fetchall()}
            prio_expr = "COALESCE(priority, 0) AS priority" if "priority" in cols else "0 AS priority"
            enab_expr = "COALESCE(enabled, 1) AS enabled" if "enabled" in cols else "1 AS enabled"
            proxy_expr = "proxy_url" if "proxy_url" in cols else "NULL AS proxy_url"
            rows = conn.execute(
                f"SELECT id, label, {prio_expr}, {enab_expr}, {proxy_expr} FROM accounts ORDER BY created_at, id"
            ).fetchall()
        finally:
            conn.close()
        return [
            {
                "id": row["id"],
                "label": row["label"],
                "priority": int(row["priority"]),
                "enabled": bool(int(row["enabled"])),
                "has_proxy": bool(row["proxy_url"]),
            }
            for row in rows
        ]

    # --- health, cooldown, verification, proxy, priority, enabled --------------

    def _check_health_id(self, account_id: str | None) -> str:
        if account_id is None:
            return SYSTEM
        if isinstance(account_id, str):
            stripped = account_id.strip().lower()
            if not stripped or stripped == SYSTEM:
                return SYSTEM
            return self._check_id(stripped)
        raise InvalidAccountId(f"account id must be a string or None, got {type(account_id).__name__}")

    @staticmethod
    def _norm_family(model_family: str | None) -> str:
        cleaned = (model_family or "*").strip().lower() if isinstance(model_family, str) else "*"
        return cleaned or "*"

    _validate_proxy_url = staticmethod(validate_proxy_url)

    @staticmethod
    def _has_health_table(conn: sqlite3.Connection) -> bool:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'account_health'"
        ).fetchone()
        return row is not None

    def _compute_health(
        self,
        *,
        aid: str,
        registered: bool,
        enabled: bool,
        rows: list[sqlite3.Row],
        model_family: str | None,
        ts: float,
    ) -> dict:
        families: dict[str, dict] = {}
        star_row: dict | None = None
        for r in rows:
            fam = str(r["model_family"] or "*")
            cd_until = float(r["cooldown_until"]) if r["cooldown_until"] is not None else None
            cd_rem = max(0.0, cd_until - ts) if (cd_until is not None and cd_until > ts) else 0.0
            ver_at = float(r["verification_at"]) if r["verification_at"] is not None else None
            entry = {
                "cooldown_until": cd_until,
                "cooldown_remaining_s": round(cd_rem, 3),
                "cooldown_reason": r["cooldown_reason"],
                "verification_at": ver_at,
                "last_error_code": r["last_error_code"],
                "last_error_at": float(r["last_error_at"]) if r["last_error_at"] is not None else None,
                "consecutive_errors": int(r["consecutive_errors"] or 0),
                "updated_at": float(r["updated_at"]),
                "available": bool(
                    registered
                    and enabled
                    and not (ver_at is not None and ver_at > 0)
                    and cd_rem <= 0.0
                ),
            }
            families[fam] = entry
            if fam == "*":
                star_row = entry

        verification_at = star_row["verification_at"] if star_row is not None else None
        needs_verification = bool(verification_at is not None and verification_at > 0)

        target_fam = self._norm_family(model_family) if model_family is not None else None
        active_cd_until: float | None = None
        active_cd_reason: str | None = None
        relevant_entries = []
        if star_row is not None:
            relevant_entries.append(star_row)
        if target_fam is not None and target_fam != "*" and target_fam in families:
            relevant_entries.append(families[target_fam])

        for ent in relevant_entries:
            cu = ent["cooldown_until"]
            if cu is not None and cu > ts:
                if active_cd_until is None or cu > active_cd_until:
                    active_cd_until = cu
                    active_cd_reason = ent["cooldown_reason"]

        if target_fam is None and active_cd_until is None:
            # Show any active family cooldown metadata when inspecting overall account health
            for fam, ent in families.items():
                if fam == "*":
                    continue
                cu = ent["cooldown_until"]
                if cu is not None and cu > ts:
                    if active_cd_until is None or cu > active_cd_until:
                        active_cd_until = cu
                        active_cd_reason = ent["cooldown_reason"]

        cooldown_remaining_s = (
            round(max(0.0, active_cd_until - ts), 3) if active_cd_until is not None else 0.0
        )

        if target_fam is not None:
            consec_source = relevant_entries
            star_blocked = bool(star_row and (star_row["cooldown_until"] or 0.0) > ts)
            fam_blocked = bool(
                target_fam != "*"
                and target_fam in families
                and (families[target_fam]["cooldown_until"] or 0.0) > ts
            )
            available = bool(registered and enabled and not needs_verification and not star_blocked and not fam_blocked)
        else:
            consec_source = list(families.values())
            star_blocked = bool(star_row and (star_row["cooldown_until"] or 0.0) > ts)
            available = bool(registered and enabled and not needs_verification and not star_blocked)

        consecutive_errors = max((ent["consecutive_errors"] for ent in consec_source), default=0)

        return {
            "available": available,
            "enabled": enabled,
            "needs_verification": needs_verification,
            "verification_at": verification_at,
            "cooldown_until": active_cd_until,
            "cooldown_remaining_s": cooldown_remaining_s,
            "cooldown_reason": active_cd_reason,
            "consecutive_errors": consecutive_errors,
            "families": families,
        }

    def mark_cooldown(
        self,
        account_id: str,
        model_family: str,
        *,
        seconds: float,
        reason: str,
        error_code: str | None = None,
        now: float | None = None,
    ) -> dict:
        """Record a family-scoped (or ``'*'``) cooldown on *account_id* (clamped 5..86400s)."""
        aid = self._check_health_id(account_id)
        fam = self._norm_family(model_family)
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not math.isfinite(seconds):
            raise ValueError("seconds must be a finite number")
        clamped = max(5.0, min(86400.0, float(seconds)))
        ts = float(now) if now is not None else time.time()
        if not math.isfinite(ts):
            raise ValueError("now must be finite")
        cooldown_until = ts + clamped
        clean_reason = str(reason or "error").strip() or "error"
        clean_code = str(error_code).strip() if isinstance(error_code, str) and error_code.strip() else None

        with self._lock:
            conn = self._connect(create=True)
            assert conn is not None
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO account_health (
                        account_id, model_family, cooldown_until, cooldown_reason,
                        verification_at, last_error_code, last_error_at, consecutive_errors, updated_at
                    ) VALUES (?, ?, ?, ?, NULL, ?, ?, 1, ?)
                    ON CONFLICT(account_id, model_family) DO UPDATE SET
                        cooldown_until = excluded.cooldown_until,
                        cooldown_reason = excluded.cooldown_reason,
                        last_error_code = COALESCE(excluded.last_error_code, account_health.last_error_code),
                        last_error_at = excluded.last_error_at,
                        consecutive_errors = account_health.consecutive_errors + 1,
                        updated_at = excluded.updated_at
                    """,
                    (aid, fam, cooldown_until, clean_reason, clean_code, ts, ts),
                )
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()
        return self.get_health(aid, fam, now=ts)

    def clear_cooldown(self, account_id: str, model_family: str | None = None) -> None:
        """Clear cooldown for *account_id* (specific family or all families when ``None``)."""
        aid = self._check_health_id(account_id)
        ts = time.time()
        with self._lock:
            conn = self._connect(create=False)
            if conn is None:
                return
            try:
                if not self._has_health_table(conn):
                    return
                conn.execute("BEGIN IMMEDIATE")
                if model_family is None:
                    conn.execute(
                        "UPDATE account_health SET cooldown_until = NULL, cooldown_reason = NULL, "
                        "consecutive_errors = 0, updated_at = ? WHERE account_id = ?",
                        (ts, aid),
                    )
                else:
                    fam = self._norm_family(model_family)
                    conn.execute(
                        "UPDATE account_health SET cooldown_until = NULL, cooldown_reason = NULL, "
                        "consecutive_errors = 0, updated_at = ? WHERE account_id = ? AND model_family = ?",
                        (ts, aid, fam),
                    )
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def mark_verification_required(self, account_id: str, *, now: float | None = None) -> dict:
        """Mark *account_id* as requiring verification under ``model_family='*'``."""
        aid = self._check_health_id(account_id)
        ts = float(now) if now is not None else time.time()
        if not math.isfinite(ts):
            raise ValueError("now must be finite")
        with self._lock:
            conn = self._connect(create=True)
            assert conn is not None
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO account_health (
                        account_id, model_family, cooldown_until, cooldown_reason,
                        verification_at, last_error_code, last_error_at, consecutive_errors, updated_at
                    ) VALUES (?, '*', NULL, NULL, ?, 'VALIDATION_REQUIRED', ?, 1, ?)
                    ON CONFLICT(account_id, model_family) DO UPDATE SET
                        verification_at = excluded.verification_at,
                        last_error_code = 'VALIDATION_REQUIRED',
                        last_error_at = excluded.last_error_at,
                        consecutive_errors = account_health.consecutive_errors + 1,
                        updated_at = excluded.updated_at
                    """,
                    (aid, ts, ts, ts),
                )
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()
        return self.get_health(aid, "*", now=ts)

    def clear_verification_required(self, account_id: str) -> None:
        """Clear verification_required flag on *account_id*."""
        aid = self._check_health_id(account_id)
        ts = time.time()
        with self._lock:
            conn = self._connect(create=False)
            if conn is None:
                return
            try:
                if not self._has_health_table(conn):
                    return
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE account_health SET verification_at = NULL, updated_at = ? "
                    "WHERE account_id = ? AND model_family = '*'",
                    (ts, aid),
                )
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def record_success(self, account_id: str, model_family: str) -> None:
        """Clear cooldown on *model_family*, reset consecutive_errors, and clear verification_at."""
        aid = self._check_health_id(account_id)
        fam = self._norm_family(model_family)
        ts = time.time()
        with self._lock:
            conn = self._connect(create=False)
            if conn is None:
                return
            try:
                if not self._has_health_table(conn):
                    return
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE account_health SET cooldown_until = NULL, cooldown_reason = NULL, "
                    "verification_at = NULL, consecutive_errors = 0, updated_at = ? "
                    "WHERE account_id = ? AND model_family = ?",
                    (ts, aid, fam),
                )
                if fam != "*":
                    conn.execute(
                        "UPDATE account_health SET verification_at = NULL, cooldown_until = NULL, "
                        "cooldown_reason = NULL, consecutive_errors = 0, updated_at = ? "
                        "WHERE account_id = ? AND model_family = '*'",
                        (ts, aid),
                    )
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def get_health(
        self,
        account_id: str,
        model_family: str | None = None,
        *,
        now: float | None = None,
    ) -> dict:
        """Return health status dict for *account_id* (inert on read)."""
        aid = self._check_health_id(account_id)
        ts = float(now) if now is not None else time.time()
        conn = self._connect(create=False)
        if conn is None:
            reg = aid == SYSTEM
            en = (not self.managed_only) if aid == SYSTEM else False
            return self._compute_health(aid=aid, registered=reg, enabled=en, rows=[], model_family=model_family, ts=ts)
        try:
            if aid == SYSTEM:
                registered = True
                enabled = not self.managed_only
            else:
                cols = {row[1] for row in conn.execute("PRAGMA table_info(accounts)").fetchall()}
                enab_expr = "COALESCE(enabled, 1) AS enabled" if "enabled" in cols else "1 AS enabled"
                acct_row = conn.execute(f"SELECT {enab_expr} FROM accounts WHERE id = ?", (aid,)).fetchone()
                registered = acct_row is not None
                enabled = bool(int(acct_row["enabled"])) if acct_row is not None else False
            rows = (
                conn.execute("SELECT * FROM account_health WHERE account_id = ?", (aid,)).fetchall()
                if self._has_health_table(conn)
                else []
            )
        finally:
            conn.close()
        return self._compute_health(
            aid=aid,
            registered=registered,
            enabled=enabled,
            rows=rows,
            model_family=model_family,
            ts=ts,
        )

    def all_health(self, *, now: float | None = None) -> dict[str, dict]:
        """Return ``{account_id: health_dict}`` for all registered accounts (inert on read)."""
        ts = float(now) if now is not None else time.time()
        conn = self._connect(create=False)
        if conn is None:
            return {}
        try:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(accounts)").fetchall()}
            enab_expr = "COALESCE(enabled, 1) AS enabled" if "enabled" in cols else "1 AS enabled"
            acct_rows = conn.execute(
                f"SELECT id, {enab_expr} FROM accounts ORDER BY created_at, id"
            ).fetchall()
            by_aid: dict[str, list[sqlite3.Row]] = {}
            if self._has_health_table(conn):
                for r in conn.execute("SELECT * FROM account_health").fetchall():
                    by_aid.setdefault(str(r["account_id"]), []).append(r)
        finally:
            conn.close()

        out: dict[str, dict] = {}
        for acct in acct_rows:
            aid = str(acct["id"])
            out[aid] = self._compute_health(
                aid=aid,
                registered=True,
                enabled=bool(int(acct["enabled"])),
                rows=by_aid.get(aid, []),
                model_family=None,
                ts=ts,
            )
        if SYSTEM in by_aid:
            out[SYSTEM] = self._compute_health(
                aid=SYSTEM,
                registered=True,
                enabled=not self.managed_only,
                rows=by_aid[SYSTEM],
                model_family=None,
                ts=ts,
            )
        return out

    def is_account_available(
        self,
        account_id: str,
        model_family: str,
        *,
        now: float | None = None,
    ) -> bool:
        """True iff *account_id* is enabled, unflagged for verification, and not cooled down on ``'*'`` or *model_family*."""
        return bool(self.get_health(account_id, model_family, now=now)["available"])

    def set_account_proxy(self, account_id: str, proxy_url: str | None) -> None:
        """Set or clear per-account proxy URL (validates scheme; never logs credentials)."""
        aid = self._check_id(account_id)
        validated = validate_proxy_url(proxy_url)
        ts = int(time.time())
        with self._lock:
            conn = self._connect(create=True)
            assert conn is not None
            try:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "UPDATE accounts SET proxy_url = ?, updated_at = ? WHERE id = ?",
                    (validated, ts, aid),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    raise UnknownAccount(f"account {aid} is not registered")
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def get_account_proxy(self, account_id: str) -> str | None:
        """Return configured proxy URL for *account_id*, or ``None`` (inert on read)."""
        aid = self._check_health_id(account_id)
        if aid == SYSTEM:
            return None
        conn = self._connect(create=False)
        if conn is None:
            return None
        try:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(accounts)").fetchall()}
            if "proxy_url" not in cols:
                return None
            row = conn.execute("SELECT proxy_url FROM accounts WHERE id = ?", (aid,)).fetchone()
        finally:
            conn.close()
        raw = row["proxy_url"] if row and row["proxy_url"] else None
        if raw is None:
            return None
        try:
            return validate_proxy_url(raw)
        except ValueError:
            return None

    def set_account_enabled(self, account_id: str, enabled: bool) -> None:
        """Enable or disable a registered account."""
        aid = self._check_id(account_id)
        ts = int(time.time())
        with self._lock:
            conn = self._connect(create=True)
            assert conn is not None
            try:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "UPDATE accounts SET enabled = ?, updated_at = ? WHERE id = ?",
                    (1 if enabled else 0, ts, aid),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    raise UnknownAccount(f"account {aid} is not registered")
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def set_account_priority(self, account_id: str, priority: int) -> None:
        """Set scheduling priority for a registered account."""
        aid = self._check_id(account_id)
        if isinstance(priority, bool) or not isinstance(priority, int):
            raise ValueError("priority must be an int")
        ts = int(time.time())
        with self._lock:
            conn = self._connect(create=True)
            assert conn is not None
            try:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "UPDATE accounts SET priority = ?, updated_at = ? WHERE id = ?",
                    (int(priority), ts, aid),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    raise UnknownAccount(f"account {aid} is not registered")
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def delete_account(self, account_id: str) -> bool:
        """Remove a registered account, its ``account_health`` rows, and its staged home."""
        aid = self._check_id(account_id)
        was_active = False
        deleted = False
        with self._cross_process_lock(), self._adopt_lock, self._lock:
            conn = self._connect(create=False)
            if conn is None:
                return False
            try:
                conn.execute("BEGIN IMMEDIATE")
                active_row = conn.execute("SELECT account_id FROM active WHERE id = 1").fetchone()
                if active_row is not None and active_row["account_id"] == aid:
                    was_active = True
                    conn.execute(
                        "UPDATE active SET account_id = NULL, revision = revision + 1 WHERE id = 1"
                    )
                if self._has_health_table(conn):
                    conn.execute("DELETE FROM account_health WHERE account_id = ?", (aid,))
                cur = conn.execute("DELETE FROM accounts WHERE id = ?", (aid,))
                deleted = cur.rowcount > 0
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

            if was_active:
                self._evict_account_pool(aid)
            if deleted or was_active:
                self._invalidate_caches()
            if deleted:
                with contextlib.suppress(Exception):
                    self.discard_home(aid)
        return deleted

    def label(self, account_id: str) -> str | None:
        conn = self._connect(create=False)
        if conn is None:
            return None
        try:
            row = conn.execute("SELECT label FROM accounts WHERE id = ?", (account_id,)).fetchone()
        finally:
            conn.close()
        return row["label"] if row else None

    def discard_home(self, account_id: str) -> bool:
        """Safely remove an unregistered staged home; refuses registered ids and symlinks."""
        account_id = self._check_id(account_id)
        if not getattr(shutil.rmtree, "avoids_symlink_attacks", False):
            raise StoreError("safe directory removal is unsupported on this platform")
        with self._lock:
            conn = self._connect(create=False)
            if conn is not None:
                try:
                    in_accounts = conn.execute("SELECT 1 FROM accounts WHERE id = ?", (account_id,)).fetchone()
                    in_active = conn.execute("SELECT 1 FROM active WHERE account_id = ?", (account_id,)).fetchone()
                finally:
                    conn.close()
                if in_accounts is not None or in_active is not None:
                    raise StoreError(f"cannot discard registered account home {account_id}")
            try:
                self.root.lstat()
            except FileNotFoundError:
                return False
            _ensure_private_dir(self.root)
            try:
                self.homes_dir.lstat()
            except FileNotFoundError:
                return False
            _ensure_private_dir(self.homes_dir)
            target = self.homes_dir / account_id
            homes_fd = os.open(self.homes_dir, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY | os.O_CLOEXEC)
            try:
                homes_info = os.fstat(homes_fd)
                if homes_info.st_uid != os.getuid():
                    raise InsecureState(f"{self.homes_dir} is owned by uid {homes_info.st_uid}, not {os.getuid()}")
                try:
                    info = os.lstat(account_id, dir_fd=homes_fd)
                except FileNotFoundError:
                    return False
                if stat.S_ISLNK(info.st_mode):
                    raise InsecureState(f"{target} is a symlink")
                if not stat.S_ISDIR(info.st_mode):
                    raise InsecureState(f"{target} is not a directory")
                if info.st_uid != os.getuid():
                    raise InsecureState(f"{target} is owned by uid {info.st_uid}, not {os.getuid()}")
                shutil.rmtree(account_id, dir_fd=homes_fd)
                return True
            finally:
                os.close(homes_fd)

    # --- writes ----------------------------------------------------------------

    def _evict_account_pool(self, account_id: str | None) -> None:
        old_home = None if account_id is None else str((self.homes_dir / account_id).resolve())
        seen_ids: set[int] = set()
        candidates: list = []
        try:
            from ..core import acp_client
            seen_ids.add(id(acp_client))
            candidates.append(acp_client)
        except Exception:
            pass
        for name, mod in list(sys.modules.items()):
            if mod is None or not name.endswith(".core.acp_client"):
                continue
            if "agy_acp_spike" not in name and "_hermes_agy_acp_spike_runtime" not in name:
                continue
            if id(mod) not in seen_ids:
                seen_ids.add(id(mod))
                candidates.append(mod)
        for acp_client in candidates:
            try:
                pool = getattr(acp_client, "_POOL", None)
                if pool is not None and hasattr(pool, "_lock") and hasattr(pool, "_idle"):
                    with pool._lock:
                        sids = [
                            sid for sid, entry in pool._idle.items()
                            if (str(Path(entry.managed_home).resolve()) if entry.managed_home is not None else None) == old_home
                        ]
                    for sid in sids:
                        acp_client.evict_pooled_session(sid, close_bridges=True)
                    prewarm = getattr(acp_client, "_PREWARM", None)
                    if prewarm is not None and hasattr(prewarm, "close_if_home"):
                        prewarm.close_if_home(old_home)
                else:
                    acp_client.evict_all_pooled_sessions()
            except Exception:
                pass

    @contextlib.contextmanager
    def _cross_process_lock(self):
        """Serialize home swaps with ``session_handoff`` across processes without holding SQLite locks."""
        _ensure_private_dir(self.root)
        lock_base = self.profile if self.profile.is_dir() and not self.profile.is_symlink() else self.root
        lock_path = lock_base / ".agy-handoff.lock"
        if lock_path.is_symlink():
            raise InsecureState(f"{lock_path} is a symlink")
        o_nofollow = getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | o_nofollow | os.O_CLOEXEC, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            with contextlib.suppress(OSError):
                os.close(fd)

    @staticmethod
    def _invalidate_caches() -> None:
        try:
            from . import quota_usage
            quota_usage.invalidate()
        except Exception:
            pass
        try:
            from . import catalog
            catalog.invalidate()
        except Exception:
            pass

    @staticmethod
    def _preserve_session_dirs(old_home: Path, new_home: Path) -> None:
        """Preserve historical conversations/brain from *old_home* into *new_home* before swap."""
        old_dot_gemini = old_home / ".gemini"
        if old_dot_gemini.is_symlink() or not old_dot_gemini.is_dir():
            return
        old_agy = old_dot_gemini / "antigravity-cli"
        if old_agy.is_symlink() or not old_agy.is_dir():
            return
        try:
            old_agy.resolve().relative_to(old_home.resolve())
        except Exception:
            return

        def _skip_symlinks(dirpath: str, names: list[str]) -> set[str]:
            base_dir = Path(dirpath)
            return {n for n in names if (base_dir / n).is_symlink()}

        new_agy = new_home / ".gemini" / "antigravity-cli"
        for sub in ("conversations", "brain"):
            src_sub = old_agy / sub
            if src_sub.is_symlink() or not src_sub.is_dir():
                continue
            dst_sub = new_agy / sub
            _ensure_private_dir(new_home / ".gemini")
            _ensure_private_dir(new_agy)
            _ensure_private_dir(dst_sub)
            for item in src_sub.iterdir():
                if item.is_symlink():
                    continue
                target = dst_sub / item.name
                if target.exists() or target.is_symlink():
                    continue
                if item.is_dir():
                    shutil.copytree(
                        item,
                        target,
                        symlinks=False,
                        ignore=_skip_symlinks,
                        ignore_dangling_symlinks=True,
                    )
                elif item.is_file():
                    shutil.copy2(item, target)

    def _adopt_verified_home(self, new_id: str, existing_id: str) -> None:
        """Atomically replace *existing_id*'s HOME with the newly verified *new_id* HOME."""
        new_id = self._check_id(new_id)
        existing_id = self._check_id(existing_id)
        if new_id == existing_id:
            return
        if not getattr(shutil.rmtree, "avoids_symlink_attacks", False):
            raise StoreError("safe directory removal is unsupported on this platform")
        with self._adopt_lock:
            try:
                self.homes_dir.lstat()
            except FileNotFoundError:
                return
            _ensure_private_dir(self.root)
            _ensure_private_dir(self.homes_dir)
            new_home = self.homes_dir / new_id
            old_home = self.homes_dir / existing_id
            if new_home.is_symlink():
                raise InsecureState(f"{new_home} is a symlink")
            if not new_home.exists():
                return
            _ensure_private_dir(new_home)
            if old_home.is_symlink():
                raise InsecureState(f"{old_home} is a symlink")
            if old_home.exists():
                _ensure_private_dir(old_home)

            self._evict_account_pool(existing_id)
            if old_home.exists():
                self._preserve_session_dirs(old_home, new_home)

            backup = self.homes_dir / f".{existing_id}.reauth.{os.getpid()}.{threading.get_ident()}.bak"
            if backup.is_symlink():
                raise InsecureState(f"{backup} is a symlink")
            if backup.exists():
                shutil.rmtree(backup)

            with self._lock:
                had_old = old_home.exists()
                if had_old:
                    os.replace(old_home, backup)
                try:
                    os.replace(new_home, old_home)
                except BaseException:
                    if had_old and backup.exists():
                        if old_home.exists() and not old_home.is_symlink():
                            gemini_dir = old_home / ".gemini"
                            if not gemini_dir.exists() and not gemini_dir.is_symlink():
                                shutil.rmtree(old_home, ignore_errors=True)
                        if not old_home.exists():
                            os.replace(backup, old_home)
                    raise
            if had_old and backup.exists():
                shutil.rmtree(backup, ignore_errors=True)
            self._invalidate_caches()

    def add_verified(self, account_id: str, label: str, identity: str | None = None) -> str:
        """Register a verified login; returns the id actually on the roster.

        Called by the login driver alone, after the CLI proved the login. A duplicate
        *identity* (verified email, lowercased for uniqueness) keeps the existing account id
        and historical session bindings, atomically replacing its HOME with the newly
        verified HOME so re-authentication actually restores credentials.
        """
        account_id = self._check_id(account_id)
        if not isinstance(label, str) or not label.strip():
            raise ValueError("label must be a non-empty string")
        ident = identity.strip().lower() if isinstance(identity, str) and identity.strip() else None
        with self._cross_process_lock(), self._adopt_lock:
            conn = self._connect()
            assert conn is not None
            try:
                # 1. Check duplicate identity BEFORE opening a SQLite write transaction so slow
                #    copytree/swap work in _adopt_verified_home never blocks state.db for >5s.
                if ident is not None:
                    row = conn.execute("SELECT id FROM accounts WHERE identity = ?", (ident,)).fetchone()
                    if row is not None:
                        existing_id = row["id"]
                        if existing_id != account_id:
                            self._adopt_verified_home(account_id, existing_id)

                now = int(time.time())
                for _retry in range(2):
                    conn.execute("BEGIN IMMEDIATE")
                    if ident is not None:
                        row = conn.execute("SELECT id FROM accounts WHERE identity = ?", (ident,)).fetchone()
                        if row is not None:
                            existing_id = row["id"]
                            if existing_id != account_id and (self.homes_dir / account_id).exists():
                                conn.execute("ROLLBACK")
                                self._adopt_verified_home(account_id, existing_id)
                                continue
                            conn.execute(
                                "UPDATE accounts SET label = ?, updated_at = ? WHERE id = ?",
                                (label.strip(), now, existing_id),
                            )
                            conn.execute("COMMIT")
                            return existing_id
                    existing = conn.execute("SELECT id, identity FROM accounts WHERE id = ?", (account_id,)).fetchone()
                    if existing is not None:
                        cur_ident = existing["identity"].strip().lower() if isinstance(existing["identity"], str) and existing["identity"].strip() else None
                        if cur_ident is not None and ident is not None and cur_ident != ident:
                            conn.execute("ROLLBACK")
                            raise StoreError(f"cannot overwrite identity of registered account {account_id}")
                        conn.execute(
                            "UPDATE accounts SET label = ?, identity = COALESCE(?, identity), updated_at = ? WHERE id = ?",
                            (label.strip(), ident, now, account_id),
                        )
                    else:
                        conn.execute(
                            "INSERT INTO accounts(id, label, identity, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                            (account_id, label.strip(), ident, now, now),
                        )
                    conn.execute("COMMIT")
                    return account_id
                raise StoreError(f"failed to register account {account_id}")
            except sqlite3.IntegrityError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                # A concurrent driver won the identity race: adopt its row.
                row = conn.execute("SELECT id FROM accounts WHERE identity = ?", (ident,)).fetchone() if ident else None
                if row is not None:
                    existing_id = row["id"]
                    if existing_id != account_id:
                        self._adopt_verified_home(account_id, existing_id)
                    return existing_id
                raise
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def select(self, account_id: str | None, expected_revision: int) -> int:
        """CAS the active route; returns the new revision.

        ``account_id`` may be ``None``/``"system"``. Raises :class:`StaleRevision` when the
        caller's revision lost, :class:`UnknownAccount` for an unregistered id. Selecting the
        route that is already active is a no-op: the revision does not move, so callers can
        tell a real change (and skip cache invalidation) from a repeat click.
        """
        if isinstance(expected_revision, bool) or not isinstance(expected_revision, int):
            raise ValueError("expected_revision must be an int")
        target = canon(account_id)
        conn = self._connect()
        assert conn is not None
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT account_id, revision FROM active WHERE id = 1").fetchone()
            if row is not None and (row["account_id"], int(row["revision"])) == (target, expected_revision):
                conn.execute("ROLLBACK")
                return expected_revision
            if target is not None and conn.execute(
                    "SELECT 1 FROM accounts WHERE id = ?", (target,)).fetchone() is None:
                conn.execute("ROLLBACK")
                raise UnknownAccount(f"account {target} is not registered")
            prev_account = row["account_id"] if row is not None else None
            cur = conn.execute(
                "UPDATE active SET account_id = ?, revision = revision + 1 WHERE id = 1 AND revision = ?",
                (target, expected_revision))
            if cur.rowcount != 1:
                current = int(conn.execute("SELECT revision FROM active WHERE id = 1").fetchone()["revision"])
                conn.execute("ROLLBACK")
                raise StaleRevision(expected_revision, current)
            new_revision = int(conn.execute("SELECT revision FROM active WHERE id = 1").fetchone()["revision"])
            conn.execute("COMMIT")
            self._evict_account_pool(prev_account)
            self._invalidate_caches()
            return new_revision
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()


def _ensure_private_dir(path: Path) -> None:
    """Create *path* ``0700`` if missing, then verify it is a real own private directory."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass
        info = path.lstat()
    if stat.S_ISLNK(info.st_mode):
        raise InsecureState(f"{path} is a symlink")
    if not stat.S_ISDIR(info.st_mode):
        raise InsecureState(f"{path} is not a directory")
    if info.st_uid != os.getuid():
        raise InsecureState(f"{path} is owned by uid {info.st_uid}, not {os.getuid()}")
    if info.st_mode & 0o077:
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass
        info = path.lstat()
        if info.st_mode & 0o077:
            raise InsecureState(f"{path} is not private (mode {oct(info.st_mode & 0o777)})")


def _guard_file(path: Path) -> None:
    """Refuse a symlinked or foreign-owned state database."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if stat.S_ISLNK(info.st_mode):
        raise InsecureState(f"{path} is a symlink")
    if not stat.S_ISREG(info.st_mode):
        raise InsecureState(f"{path} is not a regular file")
    if info.st_uid != os.getuid():
        raise InsecureState(f"{path} is owned by uid {info.st_uid}, not {os.getuid()}")
