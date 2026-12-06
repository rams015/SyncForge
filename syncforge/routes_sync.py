from collections.abc import Iterator
from datetime import datetime, timezone

from fastapi import APIRouter, Header, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, StreamingResponse

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.schemas import (
    BatchCommitRequest,
    BatchCommitResponse,
    ChangesResponse,
    CommitFileRequest,
    CommitResponse,
    FileState,
    HeadResponse,
    MissingBlobsRequest,
    MissingBlobsResponse,
    VersionListResponse,
)
from syncforge.storage import BlobStore
from syncforge.sync_batch import BatchCommitOutcome, batch_commit
from syncforge.sync_changes import find_missing_blobs, get_changes, get_head
from syncforge.sync_service import commit_file, get_file, list_versions

router = APIRouter(prefix="/v1")


def _get_settings(request: Request) -> Settings:
    return request.app.state.settings


def _get_store(request: Request) -> BlobStore:
    return request.app.state.store


def _record_blob(settings: Settings, sha256: str, size_bytes: int) -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn = connect(settings)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "INSERT OR IGNORE INTO blobs (sha256, size_bytes, created_at) VALUES (?, ?, ?);",
            (sha256, size_bytes, now),
        )
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    finally:
        conn.close()


@router.put("/blobs/{sha256}")
async def put_blob(sha256: str, request: Request) -> JSONResponse:
    settings = _get_settings(request)
    store = _get_store(request)
    store.blob_path(sha256)  # Validates sha256 format -> InvalidHashError if invalid

    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > settings.max_upload_bytes:
                return JSONResponse(
                    status_code=413,
                    content={
                        "error": {
                            "code": "payload_too_large",
                            "message": f"Content-Length exceeds max_upload_bytes ({settings.max_upload_bytes})",
                        }
                    },
                )
        except ValueError:
            pass

    writer = await run_in_threadpool(store.writer)
    try:
        async for chunk in request.stream():
            if chunk:
                await run_in_threadpool(writer.write, chunk)
        stored = await run_in_threadpool(writer.finalize)
    except BaseException:
        await run_in_threadpool(writer.abort)
        raise

    if stored.sha256 != sha256:
        return JSONResponse(
            status_code=422,
            content={
                "error": {
                    "code": "hash_mismatch",
                    "message": f"Uploaded content hash {stored.sha256} does not match {sha256}",
                }
            },
        )

    await run_in_threadpool(_record_blob, settings, stored.sha256, stored.size_bytes)
    status_code = 201 if stored.created else 200
    return JSONResponse(
        status_code=status_code,
        content={
            "sha256": stored.sha256,
            "size_bytes": stored.size_bytes,
            "created": stored.created,
        },
    )


@router.get("/blobs/{sha256}")
async def get_blob(sha256: str, request: Request) -> StreamingResponse:
    settings = _get_settings(request)
    store = _get_store(request)

    def _open_blob():
        size = store.size(sha256)
        handle = store.open(sha256)
        return size, handle

    size, handle = await run_in_threadpool(_open_blob)

    def _iter_chunks() -> Iterator[bytes]:
        try:
            while True:
                chunk = handle.read(settings.chunk_size)
                if not chunk:
                    break
                yield chunk
        finally:
            handle.close()

    return StreamingResponse(
        _iter_chunks(),
        media_type="application/octet-stream",
        headers={
            "ETag": sha256,
            "Content-Length": str(size),
            "Cache-Control": "immutable",
        },
    )


@router.put("/namespaces/{ns}/files/{path:path}", response_model=CommitResponse)
async def put_file(
    ns: str,
    path: str,
    body: CommitFileRequest,
    request: Request,
) -> JSONResponse:
    settings = _get_settings(request)
    store = _get_store(request)

    def _run() -> CommitResponse:
        conn = connect(settings)
        try:
            result = commit_file(conn, store, ns, path, body)
            return CommitResponse(
                file=result.file,
                applied=result.applied,
                replayed=result.replayed,
            )
        finally:
            conn.close()

    resp = await run_in_threadpool(_run)
    status_code = 201 if resp.applied else 200
    return JSONResponse(status_code=status_code, content=resp.model_dump())


@router.get("/namespaces/{ns}/files/{path:path}", response_model=FileState)
async def get_file_route(
    ns: str,
    path: str,
    request: Request,
    version: int | None = Query(default=None, ge=1),
) -> FileState:
    settings = _get_settings(request)

    def _run() -> FileState:
        conn = connect(settings)
        try:
            return get_file(conn, ns, path, version=version)
        finally:
            conn.close()

    return await run_in_threadpool(_run)


@router.get("/namespaces/{ns}/history/{path:path}", response_model=VersionListResponse)
async def get_file_versions(
    ns: str,
    path: str,
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    before: int | None = Query(default=None, ge=1),
) -> VersionListResponse:
    settings = _get_settings(request)

    def _run() -> VersionListResponse:
        conn = connect(settings)
        try:
            return list_versions(conn, ns, path, limit=limit, before_version=before)
        finally:
            conn.close()

    return await run_in_threadpool(_run)


@router.get("/namespaces/{ns}/changes", response_model=ChangesResponse)
async def get_changes_route(
    ns: str,
    request: Request,
    since: int = Query(default=0, ge=0),
    limit: int = Query(default=500, ge=1, le=1000),
) -> ChangesResponse:
    settings = _get_settings(request)

    def _run() -> ChangesResponse:
        conn = connect(settings)
        try:
            return get_changes(conn, ns, since=since, limit=limit)
        finally:
            conn.close()

    return await run_in_threadpool(_run)


@router.get("/namespaces/{ns}/head", response_model=HeadResponse)
async def get_head_route(ns: str, request: Request) -> HeadResponse:
    settings = _get_settings(request)

    def _run() -> HeadResponse:
        conn = connect(settings)
        try:
            return get_head(conn, ns)
        finally:
            conn.close()

    return await run_in_threadpool(_run)


@router.post("/blobs/missing", response_model=MissingBlobsResponse)
async def post_missing_blobs(
    body: MissingBlobsRequest,
    request: Request,
) -> MissingBlobsResponse:
    settings = _get_settings(request)
    store = _get_store(request)

    def _run() -> MissingBlobsResponse:
        conn = connect(settings)
        try:
            missing = find_missing_blobs(conn, store, body.hashes)
            return MissingBlobsResponse(missing=missing)
        finally:
            conn.close()

    return await run_in_threadpool(_run)


@router.post("/namespaces/{ns}/commit", response_model=BatchCommitResponse)
async def post_batch_commit(
    ns: str,
    body: BatchCommitRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> Response:
    """Batch-commit file puts/deletes.

    Non-atomic batches always return HTTP 200; per-item `results` carry any
    individual conflicts or rejections. Atomic batches return HTTP 200 if all
    items succeed, or HTTP 409 `batch_failed` with no changes applied.
    """
    if idempotency_key is not None and (
        not (1 <= len(idempotency_key) <= 128)
        or any(ord(c) < 32 or ord(c) > 126 for c in idempotency_key)
    ):
        return JSONResponse(
            status_code=422,
            content={
                "error": {
                    "code": "invalid_idempotency_key",
                    "message": "Idempotency-Key must be 1..128 printable ASCII characters",
                }
            },
        )

    settings = _get_settings(request)
    store = _get_store(request)

    def _run() -> BatchCommitOutcome:
        conn = connect(settings)
        try:
            return batch_commit(conn, store, ns, body, idempotency_key=idempotency_key)
        finally:
            conn.close()

    outcome = await run_in_threadpool(_run)
    headers = {"Idempotent-Replay": "true"} if outcome.replayed else None
    return Response(
        content=outcome.response_json,
        status_code=outcome.status_code,
        media_type="application/json",
        headers=headers,
    )
