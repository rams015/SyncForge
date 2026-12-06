from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import sqlite3

from syncforge.paths import InvalidPathError, normalize_path, validate_namespace
from syncforge.schemas import (
    BatchCommitRequest,
    BatchCommitResponse,
    BatchItemResult,
    CommitFileRequest,
)
from syncforge.storage import BlobStore
import syncforge.sync_service as sync_service
from syncforge.sync_service import VersionConflictError, _begin_immediate, _utc_now


class DuplicatePathError(Exception):
    """Raised when a batch contains duplicate paths after normalization."""

    def __init__(self, path: str) -> None:
        self.path = path
        super().__init__(f"Duplicate path in batch: {path}")


class IdempotencyKeyReuseError(Exception):
    """Raised when an Idempotency-Key is reused with a different request body."""

    def __init__(self, key: str) -> None:
        self.key = key
        super().__init__(f"Idempotency-Key {key!r} reused with different request payload")


class BatchFailedError(Exception):
    """Raised when an atomic batch fails and all changes are rolled back."""

    def __init__(self, results: list[BatchItemResult]) -> None:
        self.results = results
        super().__init__("Atomic batch commit failed")


@dataclass(frozen=True)
class BatchCommitOutcome:
    """Serialized HTTP outcome of a batch commit."""

    status_code: int
    response_json: str
    replayed: bool = False


def _canonical_request_hash(req: BatchCommitRequest) -> str:
    canonical = json.dumps(
        req.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _precheck_blobs(
    conn: sqlite3.Connection,
    store: BlobStore,
    req: BatchCommitRequest,
) -> dict[str, int]:
    put_hashes = list(
        dict.fromkeys(
            item.blob_sha256
            for item in req.items
            if item.op == "put" and item.blob_sha256 is not None
        )
    )
    if not put_hashes:
        return {}

    placeholders = ",".join("?" for _ in put_hashes)
    rows = conn.execute(
        f"SELECT sha256, size_bytes FROM blobs WHERE sha256 IN ({placeholders});",
        put_hashes,
    ).fetchall()
    valid_blobs: dict[str, int] = {}
    for row in rows:
        sha = str(row["sha256"])
        size = int(row["size_bytes"])
        if store.exists(sha) and store.size(sha) == size:
            valid_blobs[sha] = size
    return valid_blobs


def batch_commit(
    conn: sqlite3.Connection,
    store: BlobStore,
    namespace: str,
    req: BatchCommitRequest,
    idempotency_key: str | None = None,
) -> BatchCommitOutcome:
    """Execute a batch of file commits atomically or per-item with SAVEPOINTs."""
    ns = validate_namespace(namespace)

    normalized_paths: list[str | None] = []
    path_errors: list[str | None] = []
    seen_paths: set[str] = set()
    for item in req.items:
        try:
            norm = normalize_path(item.path)
        except InvalidPathError as exc:
            normalized_paths.append(None)
            path_errors.append(str(exc))
            continue
        if norm in seen_paths:
            raise DuplicatePathError(norm)
        seen_paths.add(norm)
        normalized_paths.append(norm)
        path_errors.append(None)

    request_hash = _canonical_request_hash(req)
    valid_blobs = _precheck_blobs(conn, store, req)

    _begin_immediate(conn)
    try:
        if idempotency_key is not None:
            idem_row = conn.execute(
                """
                SELECT request_hash, status_code, response_json
                FROM idempotency_keys
                WHERE namespace = ? AND key = ?;
                """,
                (ns, idempotency_key),
            ).fetchone()
            if idem_row is not None:
                if str(idem_row["request_hash"]) != request_hash:
                    conn.rollback()
                    raise IdempotencyKeyReuseError(idempotency_key)
                conn.rollback()
                return BatchCommitOutcome(
                    status_code=int(idem_row["status_code"]),
                    response_json=str(idem_row["response_json"]),
                    replayed=True,
                )

        conn.execute("INSERT OR IGNORE INTO namespaces (namespace) VALUES (?);", (ns,))

        results: list[BatchItemResult] = []
        atomic_failed = False

        for idx, item in enumerate(req.items):
            norm = normalized_paths[idx]
            path_err = path_errors[idx]
            if norm is None:
                atomic_failed = True
                results.append(
                    BatchItemResult(
                        path=item.path,
                        status="rejected",
                        error={"code": "invalid_path", "message": path_err or "Invalid path"},
                    )
                )
                continue

            if item.op == "put":
                assert item.blob_sha256 is not None and item.size_bytes is not None
                db_size = valid_blobs.get(item.blob_sha256)
                if db_size is None or db_size != item.size_bytes:
                    atomic_failed = True
                    results.append(
                        BatchItemResult(
                            path=norm,
                            status="rejected",
                            error={
                                "code": "blob_missing",
                                "message": f"Blob missing: {item.blob_sha256}",
                            },
                        )
                    )
                    continue

            commit_req = CommitFileRequest(
                op=item.op,
                base_version=item.base_version,
                blob_sha256=item.blob_sha256,
                size_bytes=item.size_bytes,
                client_id=req.client_id,
            )

            if req.atomic:
                if atomic_failed:
                    results.append(BatchItemResult(path=norm, status="not_applied"))
                    continue
                try:
                    res = sync_service._apply_commit(conn, ns, norm, commit_req)
                    status = "replayed" if res.replayed else ("applied" if res.applied else "noop")
                    results.append(BatchItemResult(path=norm, status=status, file=res.file))
                except VersionConflictError as exc:
                    atomic_failed = True
                    results.append(
                        BatchItemResult(
                            path=norm,
                            status="conflict",
                            current=exc.current,
                            error={"code": "version_conflict", "message": str(exc)},
                        )
                    )
            else:
                sp = f"sp_{idx}"
                conn.execute(f"SAVEPOINT {sp};")
                try:
                    res = sync_service._apply_commit(conn, ns, norm, commit_req)
                    conn.execute(f"RELEASE SAVEPOINT {sp};")
                    status = "replayed" if res.replayed else ("applied" if res.applied else "noop")
                    results.append(BatchItemResult(path=norm, status=status, file=res.file))
                except VersionConflictError as exc:
                    conn.execute(f"ROLLBACK TO SAVEPOINT {sp};")
                    conn.execute(f"RELEASE SAVEPOINT {sp};")
                    results.append(
                        BatchItemResult(
                            path=norm,
                            status="conflict",
                            current=exc.current,
                            error={"code": "version_conflict", "message": str(exc)},
                        )
                    )

        if req.atomic and atomic_failed:
            conn.rollback()
            final_results = [
                BatchItemResult(path=r.path, status="not_applied")
                if r.status in ("applied", "noop", "replayed")
                else r
                for r in results
            ]
            raise BatchFailedError(final_results)

        response_dict = BatchCommitResponse(results=results).model_dump()
        response_json = json.dumps(response_dict, separators=(",", ":"))
        status_code = 200

        if idempotency_key is not None:
            conn.execute(
                """
                INSERT INTO idempotency_keys (namespace, key, request_hash, status_code, response_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?);
                """,
                (ns, idempotency_key, request_hash, status_code, response_json, _utc_now()),
            )

        conn.commit()
        return BatchCommitOutcome(
            status_code=status_code,
            response_json=response_json,
            replayed=False,
        )
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise


def purge_idempotency_keys(
    conn: sqlite3.Connection,
    older_than_seconds: int = 86400,
) -> int:
    """Delete idempotency key rows older than older_than_seconds."""
    cutoff = (
        datetime.now(timezone.utc) - timedelta(seconds=older_than_seconds)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    _begin_immediate(conn)
    try:
        cur = conn.execute(
            "DELETE FROM idempotency_keys WHERE created_at < ?;",
            (cutoff,),
        )
        conn.commit()
        return int(cur.rowcount)
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
