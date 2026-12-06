from dataclasses import dataclass
from pathlib import Path
import sqlite3


@dataclass(frozen=True)
class StateEntry:
    """Tracked local sync state for a single file path."""

    path: str
    path_id: str
    base_version: int
    plaintext_sha256: str | None
    size: int
    mtime_ns: int


@dataclass(frozen=True)
class SkippedEntry:
    """Remote entry skipped because its path cannot be materialized locally."""

    path_id: str
    path: str
    reason: str


class StateStore:
    """Per-client SQLite state database at .syncforge/state.db."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS entries (
                    path TEXT PRIMARY KEY,
                    path_id TEXT NOT NULL UNIQUE,
                    base_version INTEGER NOT NULL,
                    plaintext_sha256 TEXT,
                    size INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS skipped (
                    path_id TEXT PRIMARY KEY,
                    path TEXT NOT NULL,
                    reason TEXT NOT NULL
                );
                """
            )
        finally:
            conn.close()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT value FROM meta WHERE key = ?;", (key,)).fetchone()
            return str(row["value"]) if row is not None else default
        finally:
            conn.close()

    def set_meta(self, key: str, value: str) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value;",
                (key, value),
            )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def get_last_seq(self) -> int:
        val = self.get_meta("last_seq", "0")
        return int(val or "0")

    def set_last_seq(self, seq: int) -> None:
        self.set_meta("last_seq", str(seq))

    def list_entries(self) -> list[StateEntry]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT path, path_id, base_version, plaintext_sha256, size, mtime_ns FROM entries;"
            ).fetchall()
            return [
                StateEntry(
                    path=str(r["path"]),
                    path_id=str(r["path_id"]),
                    base_version=int(r["base_version"]),
                    plaintext_sha256=r["plaintext_sha256"],
                    size=int(r["size"]),
                    mtime_ns=int(r["mtime_ns"]),
                )
                for r in rows
            ]
        finally:
            conn.close()

    def get_entry(self, path: str) -> StateEntry | None:
        conn = self._connect()
        try:
            r = conn.execute(
                "SELECT path, path_id, base_version, plaintext_sha256, size, mtime_ns "
                "FROM entries WHERE path = ?;",
                (path,),
            ).fetchone()
            if r is None:
                return None
            return StateEntry(
                path=str(r["path"]),
                path_id=str(r["path_id"]),
                base_version=int(r["base_version"]),
                plaintext_sha256=r["plaintext_sha256"],
                size=int(r["size"]),
                mtime_ns=int(r["mtime_ns"]),
            )
        finally:
            conn.close()

    def upsert_entry(self, entry: StateEntry) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO entries (path, path_id, base_version, plaintext_sha256, size, mtime_ns)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(path) DO UPDATE SET
                    path_id = excluded.path_id,
                    base_version = excluded.base_version,
                    plaintext_sha256 = excluded.plaintext_sha256,
                    size = excluded.size,
                    mtime_ns = excluded.mtime_ns;
                """,
                (
                    entry.path,
                    entry.path_id,
                    entry.base_version,
                    entry.plaintext_sha256,
                    entry.size,
                    entry.mtime_ns,
                ),
            )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def delete_entry(self, path: str) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute("DELETE FROM entries WHERE path = ?;", (path,))
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def list_skipped(self) -> list[SkippedEntry]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT path_id, path, reason FROM skipped ORDER BY path ASC;"
            ).fetchall()
            return [
                SkippedEntry(
                    path_id=str(r["path_id"]),
                    path=str(r["path"]),
                    reason=str(r["reason"]),
                )
                for r in rows
            ]
        finally:
            conn.close()

    def add_skipped(self, path_id: str, path: str, reason: str) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO skipped (path_id, path, reason)
                VALUES (?, ?, ?)
                ON CONFLICT(path_id) DO UPDATE SET
                    path = excluded.path,
                    reason = excluded.reason;
                """,
                (path_id, path, reason),
            )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def clear_skipped(self, path_id: str) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute("DELETE FROM skipped WHERE path_id = ?;", (path_id,))
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
