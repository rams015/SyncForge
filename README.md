# SyncForge — Content-Addressed Sync Engine

SyncForge is a FastAPI-based content-addressed file synchronization engine backed by SQLite metadata and a deduplicated filesystem blob store.

## Overview

SyncForge separates file content from file metadata using **SHA-256 content addressing**. Uploaded payloads are streamed directly to disk, hashed on the fly, and stored under their SHA-256 digest (`blobs/aa/bb/<sha256>`). Identical content is stored only once across all files and versions, and commits reference blobs by hash in a two-phase protocol (upload blob first, then commit metadata).

## Key Features

- **Optimistic Concurrency Control**: Versioned file commits (`base_version`) detect concurrent modifications and return `HTTP 409` (`version_conflict`) with the current server `FileState` so clients can resolve or retry cleanly.
- **Incremental Sync Protocol**: Clients poll `GET /v1/namespaces/{ns}/head` and pull only deltas via `GET /v1/namespaces/{ns}/changes?since=<seq>`, with tombstone support and `HTTP 410` (`resync_required`) when a cursor falls behind compaction.
- **Idempotency Keys**: Batch commits accept an `Idempotency-Key` header stored atomically in the same SQLite transaction as the commit effects, enabling safe retries on network failures (`Idempotent-Replay: true`).
- **Atomic Batch Commits**: `POST /v1/namespaces/{ns}/commit` supports both all-or-nothing `atomic: true` batches (`HTTP 409` `batch_failed` on conflict) and per-item `SAVEPOINT`-isolated batches.
- **Content-Addressed Deduplication & Self-Healing**: `POST /v1/blobs/missing` identifies blobs missing or size-mismatched on disk so clients only upload what the server lacks.
- **Fully Tested**: Covered by 59+ `pytest` tests, including multi-threaded concurrency, transaction atomicity/rollback, and seeded model-based tests.

## API Routes

- `GET /health` — Service health check.
- `PUT /v1/blobs/{sha256}` — Stream-upload a blob, verify its SHA-256 digest (`422` `hash_mismatch`, `413` `payload_too_large`), and record it in `blobs`.
- `GET /v1/blobs/{sha256}` — Stream-download a blob with `ETag`, `Content-Length`, and `Cache-Control: immutable`.
- `POST /v1/blobs/missing` — Check a list of SHA-256 hashes and return those missing from the database or blob store.
- `PUT /v1/namespaces/{ns}/files/{path}` — Commit a single file `put` or `delete` with `base_version` concurrency check.
- `GET /v1/namespaces/{ns}/files/{path}` — Fetch the current `FileState` (or a specific `?version=N`).
- `GET /v1/namespaces/{ns}/history/{path}` — List paginated version history (`?limit=&before=`).
- `POST /v1/namespaces/{ns}/commit` — Batch-commit up to 200 file operations with optional `Idempotency-Key` and `atomic` mode.
- `GET /v1/namespaces/{ns}/changes` — Fetch incremental latest-state changes (`?since=&limit=`).
- `GET /v1/namespaces/{ns}/head` — Poll the namespace `head_seq` and `min_valid_seq`.

## Architecture

- **Metadata Store (`syncforge/db.py`, `syncforge/migrations/`)**: SQLite configured with `WAL` journal mode, `foreign_keys=ON`, `busy_timeout=5000`, and explicit transactions (`isolation_level=None`). Schema evolution is managed by numbered SQL migrations (`001_initial.sql`, `002_sync_core.sql`, `003_sync_protocol.sql`) applied on app startup.
- **Blob Store (`syncforge/storage.py`)**: Pure stdlib filesystem store that streams uploads to a temp directory on the same filesystem, `fsync`s, and atomically `os.replace`s into a two-level hex-sharded directory tree (`blobs/xx/yy/<sha256>`).
- **Concurrency Model (`syncforge/routes_sync.py`)**: Async FastAPI handlers delegate all SQLite and filesystem operations to `run_in_threadpool`, with each task opening and closing its own SQLite connection and `BEGIN IMMEDIATE` serializing writers.

## How to Run

```bash
cd SyncForge
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"
uvicorn syncforge.main:app --reload
```

Open `http://127.0.0.1:8000/docs` for the interactive API documentation, and run the test suite with:

```bash
pytest -q
```
