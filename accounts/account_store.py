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
                _guard_file(self.db_path)
            except BaseException:
                conn.close()
                raise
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
