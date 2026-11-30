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

import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import stat
import threading
import time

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
_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS accounts (
        id TEXT PRIMARY KEY,
        label TEXT NOT NULL,
        identity TEXT,
        created_at INTEGER NOT NULL
    )""",
    """CREATE UNIQUE INDEX IF NOT EXISTS accounts_identity
        ON accounts(identity) WHERE identity IS NOT NULL""",
    """CREATE TABLE IF NOT EXISTS active (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        account_id TEXT REFERENCES accounts(id),
        revision INTEGER NOT NULL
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
        if not allow_unregistered and account_id not in {a["id"] for a in self.accounts()}:
            raise UnknownAccount(f"account {account_id} is not registered")
        _ensure_private_dir(self.root)
        _ensure_private_dir(self.homes_dir)
        _ensure_private_dir(path)
        return path

    def new_home(self, account_id: str) -> Path:
        """Stage a generated id's private home (never touches credentials)."""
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
        if not marker.exists():
            marker.write_text("managed-only\n", encoding="utf-8")
        return marker

    # --- sqlite ----------------------------------------------------------------

    def _connect(self, create: bool = True) -> sqlite3.Connection | None:
        """A connection for one operation; ``None`` when reading an absent store."""
        if not self.db_path.is_file():
            if not create:
                return None
            with self._lock:
                _ensure_private_dir(self.root)
                conn = sqlite3.connect(self.db_path, timeout=_BUSY_TIMEOUT_S, isolation_level=None)
                try:
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.execute("PRAGMA synchronous=NORMAL")
                    for statement in _SCHEMA:
                        conn.execute(statement)
                    # Revision 0 is what an absent store reports, so the first CAS from a 0 reached
                    # over GET lands instead of spuriously conflicting.
                    conn.execute("INSERT OR IGNORE INTO active(id, account_id, revision) VALUES (1, NULL, 0)")
                finally:
                    conn.close()
                _guard_file(self.db_path)
        _guard_file(self.db_path)
        conn = sqlite3.connect(self.db_path, timeout=_BUSY_TIMEOUT_S, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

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

    def add_verified(self, account_id: str, label: str, identity: str | None = None) -> str:
        """Register a verified login; returns the id actually on the roster.

        Called by the login driver alone, after the CLI proved the login. A duplicate
        *identity* (verified email, lowercased for uniqueness) never becomes a second row:
        the existing id is returned so the driver adopts it and discards its staged home.
        Re-adding a known id only refreshes the label, which keeps retries idempotent.
        """
        account_id = self._check_id(account_id)
        if not isinstance(label, str) or not label.strip():
            raise ValueError("label must be a non-empty string")
        ident = identity.strip().lower() if isinstance(identity, str) and identity.strip() else None
        conn = self._connect()
        assert conn is not None
        try:
            conn.execute("BEGIN IMMEDIATE")
            if ident is not None:
                row = conn.execute("SELECT id FROM accounts WHERE identity = ?", (ident,)).fetchone()
                if row is not None:
                    conn.execute("UPDATE accounts SET label = ? WHERE id = ?", (label.strip(), row["id"]))
                    conn.execute("COMMIT")
                    return row["id"]
            existing = conn.execute("SELECT id FROM accounts WHERE id = ?", (account_id,)).fetchone()
            if existing is not None:
                conn.execute("UPDATE accounts SET label = ?, identity = COALESCE(?, identity) WHERE id = ?",
                             (label.strip(), ident, account_id))
            else:
                conn.execute("INSERT INTO accounts(id, label, identity, created_at) VALUES (?, ?, ?, ?)",
                             (account_id, label.strip(), ident, int(time.time())))
            conn.execute("COMMIT")
            return account_id
        except sqlite3.IntegrityError:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            # A concurrent driver won the identity race: adopt its row.
            row = conn.execute("SELECT id FROM accounts WHERE identity = ?", (ident,)).fetchone() if ident else None
            if row is not None:
                return row["id"]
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
            try:
                from ..core import acp_client
                pool = getattr(acp_client, "_POOL", None)
                if pool is not None and hasattr(pool, "_lock") and hasattr(pool, "_idle"):
                    old_home = None if prev_account is None else str((self.homes_dir / prev_account).resolve())
                    with pool._lock:
                        sids = [
                            sid for sid, entry in pool._idle.items()
                            if (str(Path(entry.managed_home).resolve()) if entry.managed_home is not None else None) == old_home
                        ]
                    for sid in sids:
                        acp_client.evict_pooled_session(sid, close_bridges=True)
                else:
                    acp_client.evict_all_pooled_sessions()
            except Exception:
                pass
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
