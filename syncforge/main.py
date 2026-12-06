from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from syncforge.config import Settings, get_settings
from syncforge.db import apply_migrations
from syncforge.paths import InvalidPathError
from syncforge.routes_sync import router as sync_router
from syncforge.storage import BlobNotFoundError, BlobStore, InvalidHashError, UploadTooLargeError
from syncforge.sync_batch import BatchFailedError, DuplicatePathError, IdempotencyKeyReuseError
from syncforge.sync_changes import ResyncRequiredError
from syncforge.sync_service import (
    BlobMissingError,
    NotFoundError,
    StoreBusyError,
    VersionConflictError,
)


def _error_response(
    status_code: int,
    code: str,
    message: str,
    headers: dict[str, str] | None = None,
    **extra: object,
) -> JSONResponse:
    payload: dict[str, object] = {"code": code, "message": message, **extra}
    return JSONResponse(status_code=status_code, content={"error": payload}, headers=headers)


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(VersionConflictError)
    async def _conflict_handler(_: Request, exc: VersionConflictError) -> JSONResponse:
        return _error_response(
            409,
            "version_conflict",
            str(exc),
            path=exc.path,
            your_base_version=exc.your_base_version,
            current=exc.current.model_dump() if exc.current is not None else None,
        )

    @app.exception_handler(BlobMissingError)
    async def _blob_missing_handler(_: Request, exc: BlobMissingError) -> JSONResponse:
        return _error_response(422, "blob_missing", str(exc), sha256=exc.sha256)

    @app.exception_handler(InvalidPathError)
    async def _invalid_path_handler(_: Request, exc: InvalidPathError) -> JSONResponse:
        return _error_response(400, "invalid_path", str(exc))

    @app.exception_handler(InvalidHashError)
    async def _invalid_hash_handler(_: Request, exc: InvalidHashError) -> JSONResponse:
        return _error_response(400, "invalid_hash", str(exc))

    @app.exception_handler(BlobNotFoundError)
    async def _blob_not_found_handler(_: Request, exc: BlobNotFoundError) -> JSONResponse:
        return _error_response(404, "blob_not_found", f"Blob not found: {exc}")

    @app.exception_handler(NotFoundError)
    async def _not_found_handler(_: Request, exc: NotFoundError) -> JSONResponse:
        return _error_response(404, "not_found", str(exc))

    @app.exception_handler(UploadTooLargeError)
    async def _too_large_handler(_: Request, exc: UploadTooLargeError) -> JSONResponse:
        return _error_response(413, "payload_too_large", str(exc))

    @app.exception_handler(StoreBusyError)
    async def _busy_handler(_: Request, exc: StoreBusyError) -> JSONResponse:
        return _error_response(503, "busy", str(exc), headers={"Retry-After": "1"})

    @app.exception_handler(ResyncRequiredError)
    async def _resync_handler(_: Request, exc: ResyncRequiredError) -> JSONResponse:
        return _error_response(
            410,
            "resync_required",
            str(exc),
            since=exc.since,
            min_valid_seq=exc.min_valid_seq,
            head_seq=exc.head_seq,
        )

    @app.exception_handler(DuplicatePathError)
    async def _dup_path_handler(_: Request, exc: DuplicatePathError) -> JSONResponse:
        return _error_response(422, "duplicate_path", str(exc), path=exc.path)

    @app.exception_handler(IdempotencyKeyReuseError)
    async def _idem_reuse_handler(_: Request, exc: IdempotencyKeyReuseError) -> JSONResponse:
        return _error_response(422, "idempotency_key_reuse", str(exc))

    @app.exception_handler(BatchFailedError)
    async def _batch_failed_handler(_: Request, exc: BatchFailedError) -> JSONResponse:
        return _error_response(
            409,
            "batch_failed",
            str(exc),
            results=[r.model_dump() for r in exc.results],
        )

    @app.exception_handler(RequestValidationError)
    async def _validation_handler(_: Request, exc: RequestValidationError) -> JSONResponse:
        return _error_response(
            422,
            "validation_error",
            "Request validation failed",
            details=exc.errors(),
        )

    @app.exception_handler(HTTPException)
    async def _http_handler(_: Request, exc: HTTPException) -> JSONResponse:
        return _error_response(exc.status_code, "http_error", str(exc.detail))


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the SyncForge FastAPI application."""
    resolved_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        apply_migrations(resolved_settings)
        application.state.settings = resolved_settings
        application.state.store = BlobStore(resolved_settings)
        yield

    application = FastAPI(title="SyncForge API", version="0.1.0", lifespan=lifespan)
    application.state.settings = resolved_settings
    application.state.store = BlobStore(resolved_settings)
    _register_exception_handlers(application)

    @application.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "service": "syncforge"}

    application.include_router(sync_router)
    return application


app = create_app()
