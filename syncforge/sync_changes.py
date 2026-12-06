from datetime import datetime, timedelta, timezone
import sqlite3

from syncforge.paths import validate_namespace
from syncforge.schemas import ChangesResponse, FileState, HeadResponse
from syncforge.storage import BlobStore
from syncforge.sync_service import _begin_immediate, _format_ts


class ResyncRequiredError(Exception):
    """Raised when a client's changes cursor is outside [min_valid_seq, head_seq]."""

    def __init__(self, since: int, min_valid_seq: int, head_seq: int) -> None:
        self.since = since
        self.min_valid_seq = min_valid_seq
        self.head_seq = head_seq
        super().__init__(
            f"Resync required: since={since} outside [{min_valid_seq}, {head_seq}]"
        )


def get_head(conn: sqlite3.Connection, namespace: str) -> HeadResponse:
    """Return head_seq and min_valid_seq for a namespace (zeros if unknown)."""
    ns = validate_namespace(namespace)
    row = conn.execute(
        "SELECT head_seq, min_valid_seq FROM namespaces WHERE namespace = ?;",
        (ns,),
    ).fetchone()
    if row is None:
        return HeadResponse(head_seq=0, min_valid_seq=0)
    return HeadResponse(
        head_seq=int(row["head_seq"]),
        min_valid_seq=int(row["min_valid_seq"]),
    )


def get_changes(
    conn: sqlite3.Connection,
    namespace: str,
    since: int = 0,
    limit: int = 500,
) -> ChangesResponse:
    """Return incremental latest-state file changes after `since` in one read snapshot."""
    ns = validate_namespace(namespace)

    conn.execute("BEGIN;")
    try:
        ns_row = conn.execute(
            "SELECT head_seq, min_valid_seq FROM namespaces WHERE namespace = ?;",
            (ns,),
        ).fetchone()
        head_seq = int(ns_row["head_seq"]) if ns_row is not None else 0
        min_valid_seq = int(ns_row["min_valid_seq"]) if ns_row is not None else 0

        if since < min_valid_seq or since > head_seq:
            raise ResyncRequiredError(
                since=since,
                min_valid_seq=min_valid_seq,
                head_seq=head_seq,
            )

        rows = conn.execute(
            """
            SELECT f.path, f.current_version, f.deleted, f.last_seq, f.updated_at,
                   v.blob_sha256, v.size_bytes
            FROM files f
            JOIN versions v ON v.file_id = f.id AND v.version = f.current_version
            WHERE f.namespace = ? AND f.last_seq > ?
            ORDER BY f.last_seq ASC
            LIMIT ?;
            """,
            (ns, since, limit + 1),
        ).fetchall()
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise

    has_more = len(rows) > limit
    page_rows = rows[:limit]
    changes = [
        FileState(
            path=str(r["path"]),
            version=int(r["current_version"]),
            blob_sha256=r["blob_sha256"],
            size_bytes=int(r["size_bytes"] or 0),
            deleted=bool(r["deleted"]),
            seq=int(r["last_seq"]),
            updated_at=_format_ts(str(r["updated_at"])),
        )
        for r in page_rows
    ]
    next_seq = changes[-1].seq if has_more else head_seq
    return ChangesResponse(
        changes=changes,
        next_seq=next_seq,
        head_seq=head_seq,
        min_valid_seq=min_valid_seq,
        has_more=has_more,
    )


def find_missing_blobs(
    conn: sqlite3.Connection,
    store: BlobStore,
    hashes: list[str],
) -> list[str]:
    """Return deduplicated hashes (order-preserving) missing from DB or BlobStore."""
    unique_hashes = list(dict.fromkeys(hashes))
    if not unique_hashes:
        return []

    placeholders = ",".join("?" for _ in unique_hashes)
    rows = conn.execute(
        f"SELECT sha256, size_bytes FROM blobs WHERE sha256 IN ({placeholders});",
        unique_hashes,
    ).fetchall()
    db_sizes = {str(r["sha256"]): int(r["size_bytes"]) for r in rows}

    missing: list[str] = []
    for sha in unique_hashes:
        expected_size = db_sizes.get(sha)
        if expected_size is None or not store.exists(sha) or store.size(sha) != expected_size:
            missing.append(sha)
    return missing


def compact_tombstones(
    conn: sqlite3.Connection,
    namespace: str,
    older_than_seconds: int,
) -> int:
    """Purge deleted files older than cutoff and advance min_valid_seq."""
    ns = validate_namespace(namespace)
    cutoff = (
        datetime.now(timezone.utc) - timedelta(seconds=older_than_seconds)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")

    _begin_immediate(conn)
    try:
        rows = conn.execute(
            """
            SELECT id, last_seq
            FROM files
            WHERE namespace = ? AND deleted = 1 AND updated_at < ?;
            """,
            (ns, cutoff),
        ).fetchall()
        if not rows:
            conn.rollback()
            return 0

        file_ids = [str(r["id"]) for r in rows]
        max_seq = max(int(r["last_seq"]) for r in rows)
        placeholders = ",".join("?" for _ in file_ids)

        conn.execute(
            f"DELETE FROM versions WHERE file_id IN ({placeholders});",
            file_ids,
        )
        conn.execute(
            f"DELETE FROM files WHERE id IN ({placeholders});",
            file_ids,
        )
        conn.execute(
            """
            UPDATE namespaces
            SET min_valid_seq = MAX(min_valid_seq, ?)
            WHERE namespace = ?;
            """,
            (max_seq, ns),
        )
        conn.commit()
        return len(file_ids)
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
