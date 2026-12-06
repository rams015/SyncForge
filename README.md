![CI](https://github.com/rams015/SyncForge/actions/workflows/ci.yml/badge.svg)

# SyncForge — Zero-Knowledge Encrypted Sync Engine

SyncForge is a zero-knowledge, end-to-end encrypted (E2EE) file synchronization engine and CLI built on FastAPI, SQLite, and a deduplicated content-addressed blob store.

## Overview

SyncForge enforces strict **server blindness**: all chunking, key derivation, and authenticated encryption happen exclusively on the client. The server only ever sees opaque 64-character HMAC `path_id`s and encrypted blobs — it **cannot read file contents, file names, or directory structures**.

For the full cryptographic specification, key hierarchy, wire layouts, and threat model, see [docs/E2EE_DESIGN.md](docs/E2EE_DESIGN.md).

## Key Features

- **End-to-End Encryption (E2EE)**: Vault-keyed deterministic encryption using **HKDF-SHA256** subkey derivation and **ChaCha20-Poly1305** AEAD (with HMAC-SHA256 SIV nonces for chunks and `path_id`-bound AAD for manifests), plus Scrypt-wrapped keyfiles.
- **Content-Addressed Storage**: Deduplication of encrypted chunks across files and versions within a vault, backed by streaming SHA-256 hashing and atomic filesystem writes.
- **Conflict Resolution**: Optimistic concurrency control (`HTTP 409 version_conflict`) for multi-device sync, automatically preserving local edits via conflict copies without data loss.
- **CLI Client**: A pure-stdlib + `cryptography`/`httpx` Python CLI (`syncforge init`, `status`, `push`, `pull`, `sync`) with `.syncforgeignore` support, local hash caching, and parallel chunk uploads.
- **Incremental Sync & Atomic Batches**: Cursor-based delta feed (`GET /v1/namespaces/{ns}/changes?since=seq`), `Idempotency-Key` safe retries, and `SAVEPOINT` / atomic batch commits.
- **Production-Grade Verification**: 152+ `pytest` tests covering cryptographic KATs, multi-threaded concurrency, crash/rollback atomicity, model-based fuzzing, and end-to-end server blindness.

## Architecture

- **Server (`syncforge/`)**: Stateless FastAPI routes delegating to `run_in_threadpool` with per-task SQLite connections (`WAL` mode, `foreign_keys=ON`, `BEGIN IMMEDIATE` writer serialization) and a two-level hex-sharded `BlobStore`.
- **Client (`syncforge_cli/`)**: Strictly isolated from server internals; maintains a local `.syncforge/state.db` for 3-way sync planning (`PULL`, `PUSH`, `ADOPT`, `CONFLICT`) and per-client rollback detection.

## Quick Start

### 1. Install

```bash
git clone https://github.com/rams015/SyncForge.git
cd SyncForge
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -e ".[dev,cli]"
```

### 2. Start the Sync Server

```bash
uvicorn syncforge.main:app --reload
```

Interactive API docs are available at `http://127.0.0.1:8000/docs`.

### 3. Initialize & Sync Clients

Initialize Device A (creates a new Scrypt-protected vault keyfile):

```bash
syncforge init --server http://127.0.0.1:8000 --dir ./vault-a
syncforge sync --dir ./vault-a
```

Initialize Device B using the same vault keyfile and pull the encrypted tree:

```bash
syncforge init --server http://127.0.0.1:8000 --dir ./vault-b --from-keyfile ./vault-a/.syncforge/keyfile.json
syncforge sync --dir ./vault-b
```

### 4. Run Tests

```bash
pytest -q
```

## API Routes

- `GET /health` — Service health check
- `PUT /v1/blobs/{sha256}` / `GET /v1/blobs/{sha256}` — Stream-upload/download content-addressed blobs
- `POST /v1/blobs/missing` — Batch check for missing or corrupted blobs
- `PUT /v1/namespaces/{ns}/files/{path}` / `GET /v1/namespaces/{ns}/files/{path}` — Versioned file commit (`409` on conflict) and state lookup
- `GET /v1/namespaces/{ns}/history/{path}` — Paginated version history
- `POST /v1/namespaces/{ns}/commit` — Idempotent atomic or per-item batch commit
- `GET /v1/namespaces/{ns}/changes` / `GET /v1/namespaces/{ns}/head` — Incremental delta feed and head sequence polling
