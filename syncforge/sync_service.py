from dataclasses import dataclass
from datetime import datetime, timezone
import sqlite3
from uuid import uuid4

from syncforge.paths import normalize_path, validate_namespace
from syncforge.schemas import (
    CommitFileRequest,
    FileState,
    VersionInfo,
    VersionListResponse,
)
from syncforge.storage import BlobStore


class VersionConflictError(Exception):
    """Raised when base_version does not match the current file version."""

    def __init__(self, path: str, your_base_version: int, current: FileState | None) -> None:
        self.path = path
        self.your_base_version = your_base_version
        self.current = current
        super().__init__(f"Version conflict on {path}: base_version={your_base_version}")


class BlobMissingError(Exception):
    """Raised when a committed put references a blob not present in DB and store."""

    def __init__(self, sha256: str) -> None:
        self.sha256 = sha256
        super().__init__(f"Blob missing: {sha256}")


class StoreBusyError(Exception):
    """Raised when SQLite reports the database is locked."""


class NotFoundError(Exception):
    """Raised when a requested file or version does not exist."""


@dataclass(frozen=True)
class CommitResult:
    """Result of committing a file change."""

    file: FileState
    applied: bool
    replayed: bool = False


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _format_ts(raw: str) -> str:
    if "T" in raw and raw.endswith("Z"):
        return raw
    return raw.replace(" ", "T") + "Z"


def _begin_immediate(conn: sqlite3.Connection) -> None:
    try:
        conn.execute("BEGIN IMMEDIATE;")
    except sqlite3.OperationalError as exc:
        msg = str(exc).lower()
        if "locked" in msg or "busy" in msg:
            raise StoreBusyError("Database is busy") from exc
        raise


def _bump_namespace_seq(conn: sqlite3.Connection, namespace: str) -> int:
    row = conn.execute(
        "UPDATE namespaces SET head_seq = head_seq + 1 WHERE namespace = ? RETURNING head_seq;",
        (namespace,),
    ).fetchone()
    assert row is not None
    return int(row["head_seq"])


def _insert_version(
    conn: sqlite3.Connection,
    file_id: str,
    version: int,
    blob_sha256: str | None,
    size_bytes: int,
    op: str,
    seq: int,
    client_id: str,
    created_at: str,
) -> None:
    conn.execute(
        """
        INSERT INTO versions (file_id, version, blob_sha256, size_bytes, op, seq, created_by, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?);
        """,
        (file_id, version, blob_sha256, size_bytes, op, seq, client_id, created_at),
    )


def _row_to_file_state(path: str, file_row: sqlite3.Row, ver_row: sqlite3.Row) -> FileState:
    return FileState(
        path=path,
        version=int(file_row["current_version"]),
        blob_sha256=ver_row["blob_sha256"],
        size_bytes=int(ver_row["size_bytes"] or 0),
        deleted=bool(file_row["deleted"]),
        seq=int(file_row["last_seq"]),
        updated_at=_format_ts(str(file_row["updated_at"])),
    )


def commit_file(
    conn: sqlite3.Connection,
    store: BlobStore,
    namespace: str,
    path: str,
    req: CommitFileRequest,
) -> CommitResult:
    """Commit a file put or delete with optimistic concurrency control."""
    ns = validate_namespace(namespace)
    norm_path = normalize_path(path)

    if req.op == "put":
        assert req.blob_sha256 is not None and req.size_bytes is not None
        blob_row = conn.execute(
            "SELECT size_bytes FROM blobs WHERE sha256 = ?;",
            (req.blob_sha256,),
        ).fetchone()
        if (
            blob_row is None
            or not store.exists(req.blob_sha256)
            or int(blob_row["size_bytes"]) != req.size_bytes
        ):
            raise BlobMissingError(req.blob_sha256)

    _begin_immediate(conn)
    try:
        conn.execute("INSERT OR IGNORE INTO namespaces (namespace) VALUES (?);", (ns,))

        file_row = conn.execute(
            """
            SELECT id, current_version, deleted, last_seq, updated_at
            FROM files
            WHERE namespace = ? AND path = ?;
            """,
            (ns, norm_path),
        ).fetchone()

        if file_row is None:
            current_version = 0
            current_state: FileState | None = None
        else:
            current_version = int(file_row["current_version"])
            ver_row = conn.execute(
                """
                SELECT version, op, blob_sha256, size_bytes, seq, created_by, created_at
                FROM versions
                WHERE file_id = ? AND version = ?;
                """,
                (file_row["id"], current_version),
            ).fetchone()
            assert ver_row is not None
            current_state = _row_to_file_state(norm_path, file_row, ver_row)

        if req.base_version < current_version and file_row is not None:
            replay_row = conn.execute(
                """
                SELECT version, op, blob_sha256, size_bytes, seq, created_by, created_at
                FROM versions
                WHERE file_id = ? AND version = ?;
                """,
                (file_row["id"], req.base_version + 1),
            ).fetchone()
            if (
                replay_row is not None
                and replay_row["op"] == req.op
                and replay_row["blob_sha256"] == req.blob_sha256
                and replay_row["created_by"] == req.client_id
                and (req.op == "delete" or int(replay_row["size_bytes"] or 0) == req.size_bytes)
            ):
                conn.rollback()
                return CommitResult(
                    file=FileState(
                        path=norm_path,
                        version=int(replay_row["version"]),
                        blob_sha256=replay_row["blob_sha256"],
                        size_bytes=int(replay_row["size_bytes"] or 0),
                        deleted=(replay_row["op"] == "delete"),
                        seq=int(replay_row["seq"]),
                        updated_at=_format_ts(str(replay_row["created_at"])),
                    ),
                    applied=False,
                    replayed=True,
                )

        if req.base_version != current_version:
            conn.rollback()
            raise VersionConflictError(
                path=norm_path,
                your_base_version=req.base_version,
                current=current_state,
            )

        if (
            req.op == "put"
            and current_state is not None
            and not current_state.deleted
            and current_state.blob_sha256 == req.blob_sha256
        ):
            conn.rollback()
            return CommitResult(file=current_state, applied=False, replayed=False)

        if req.op == "delete" and (current_state is None or current_state.deleted):
            conn.rollback()
            state = current_state or FileState(
                path=norm_path,
                version=0,
                blob_sha256=None,
                size_bytes=0,
                deleted=True,
                seq=0,
                updated_at=_utc_now(),
            )
            return CommitResult(file=state, applied=False, replayed=False)

        now = _utc_now()
        new_seq = _bump_namespace_seq(conn, ns)
        new_version = current_version + 1
        deleted = 1 if req.op == "delete" else 0
        size_bytes = int(req.size_bytes) if req.op == "put" and req.size_bytes is not None else 0

        if file_row is None:
            file_id = str(uuid4())
            conn.execute(
                """
                INSERT INTO files (id, namespace, path, current_version, deleted, last_seq, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (file_id, ns, norm_path, new_version, deleted, new_seq, now, now),
            )
        else:
            file_id = str(file_row["id"])
            cur = conn.execute(
                """
                UPDATE files
                SET current_version = ?, deleted = ?, last_seq = ?, updated_at = ?
                WHERE id = ? AND current_version = ?;
                """,
                (new_version, deleted, new_seq, now, file_id, current_version),
            )
            assert cur.rowcount == 1

        _insert_version(
            conn=conn,
            file_id=file_id,
            version=new_version,
            blob_sha256=req.blob_sha256,
            size_bytes=size_bytes,
            op=req.op,
            seq=new_seq,
            client_id=req.client_id,
            created_at=now,
        )
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise

    return CommitResult(
        file=FileState(
            path=norm_path,
            version=new_version,
            blob_sha256=req.blob_sha256,
            size_bytes=size_bytes,
            deleted=bool(deleted),
            seq=new_seq,
            updated_at=now,
        ),
        applied=True,
        replayed=False,
    )


def get_file(
    conn: sqlite3.Connection,
    namespace: str,
    path: str,
    version: int | None = None,
) -> FileState:
    """Fetch current or specific historical state of a file."""
    ns = validate_namespace(namespace)
    norm_path = normalize_path(path)

    file_row = conn.execute(
        "SELECT id, current_version FROM files WHERE namespace = ? AND path = ?;",
        (ns, norm_path),
    ).fetchone()
    if file_row is None:
        raise NotFoundError(f"File not found: {norm_path}")

    target_version = version if version is not None else int(file_row["current_version"])
    ver_row = conn.execute(
        """
        SELECT version, op, blob_sha256, size_bytes, seq, created_at
        FROM versions
        WHERE file_id = ? AND version = ?;
        """,
        (file_row["id"], target_version),
    ).fetchone()
    if ver_row is None:
        raise NotFoundError(f"Version {target_version} not found for {norm_path}")

    return FileState(
        path=norm_path,
        version=int(ver_row["version"]),
        blob_sha256=ver_row["blob_sha256"],
        size_bytes=int(ver_row["size_bytes"] or 0),
        deleted=(ver_row["op"] == "delete"),
        seq=int(ver_row["seq"]),
        updated_at=_format_ts(str(ver_row["created_at"])),
    )


def list_versions(
    conn: sqlite3.Connection,
    namespace: str,
    path: str,
    limit: int = 50,
    before_version: int | None = None,
) -> VersionListResponse:
    """List version history for a file in descending version order."""
    ns = validate_namespace(namespace)
    norm_path = normalize_path(path)

    file_row = conn.execute(
        "SELECT id FROM files WHERE namespace = ? AND path = ?;",
        (ns, norm_path),
    ).fetchone()
    if file_row is None:
        raise NotFoundError(f"File not found: {norm_path}")

    if before_version is not None:
        rows = conn.execute(
            """
            SELECT version, op, blob_sha256, size_bytes, seq, created_by, created_at
            FROM versions
            WHERE file_id = ? AND version < ?
            ORDER BY version DESC
            LIMIT ?;
            """,
            (file_row["id"], before_version, limit),
        ).fetchall()
    else:
        rows = conn.execute(
            """
            SELECT version, op, blob_sha256, size_bytes, seq, created_by, created_at
            FROM versions
            WHERE file_id = ?
            ORDER BY version DESC
            LIMIT ?;
            """,
            (file_row["id"], limit),
        ).fetchall()

    versions = [
        VersionInfo(
            version=int(row["version"]),
            op=row["op"],
            blob_sha256=row["blob_sha256"],
            size_bytes=int(row["size_bytes"] or 0),
            seq=int(row["seq"]),
            created_by=str(row["created_by"] or ""),
            created_at=_format_ts(str(row["created_at"])),
        )
        for row in rows
    ]
    return VersionListResponse(path=norm_path, versions=versions)
