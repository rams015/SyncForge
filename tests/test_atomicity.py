from pathlib import Path
import sqlite3

import pytest

from syncforge.config import Settings
from syncforge.db import apply_migrations, connect
from syncforge.schemas import CommitFileRequest
from syncforge.storage import BlobStore
import syncforge.sync_service as sync_service
from tests.invariants import assert_invariants


def _setup(tmp_path: Path) -> tuple[sqlite3.Connection, BlobStore, str, int]:
    settings = Settings(data_dir=tmp_path / "data")
    apply_migrations(settings)
    conn = connect(settings)
    store = BlobStore(settings)
    stored = store.put_bytes(b"atomic payload")
    conn.execute("BEGIN IMMEDIATE;")
    conn.execute(
        "INSERT OR IGNORE INTO blobs (sha256, size_bytes) VALUES (?, ?);",
        (stored.sha256, stored.size_bytes),
    )
    conn.commit()
    return conn, store, stored.sha256, stored.size_bytes


def test_rollback_after_versions_insert_before_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn, store, sha, size = _setup(tmp_path)
    orig_insert = sync_service._insert_version

    def fail_after_insert(**kwargs: object) -> None:
        orig_insert(**kwargs)  # type: ignore[arg-type]
        raise RuntimeError("simulated crash after versions insert")

    monkeypatch.setattr(sync_service, "_insert_version", fail_after_insert)

    try:
        with pytest.raises(RuntimeError, match="simulated crash after versions insert"):
            sync_service.commit_file(
                conn,
                store,
                "ns1",
                "a.txt",
                CommitFileRequest(
                    op="put", base_version=0, blob_sha256=sha, size_bytes=size, client_id="c1"
                ),
            )

        assert conn.execute("SELECT head_seq FROM namespaces WHERE namespace='ns1';").fetchone() is None
        assert conn.execute("SELECT COUNT(*) FROM files;").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM versions;").fetchone()[0] == 0
        assert_invariants(conn, store)
    finally:
        conn.close()


def test_rollback_after_namespace_seq_bump(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn, store, sha, size = _setup(tmp_path)
    orig_bump = sync_service._bump_namespace_seq

    def fail_after_bump(c: sqlite3.Connection, ns: str) -> int:
        orig_bump(c, ns)
        raise RuntimeError("simulated crash after seq bump")

    monkeypatch.setattr(sync_service, "_bump_namespace_seq", fail_after_bump)

    try:
        with pytest.raises(RuntimeError, match="simulated crash after seq bump"):
            sync_service.commit_file(
                conn,
                store,
                "ns1",
                "a.txt",
                CommitFileRequest(
                    op="put", base_version=0, blob_sha256=sha, size_bytes=size, client_id="c1"
                ),
            )

        assert conn.execute("SELECT head_seq FROM namespaces WHERE namespace='ns1';").fetchone() is None
        assert conn.execute("SELECT COUNT(*) FROM files;").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM versions;").fetchone()[0] == 0
        assert_invariants(conn, store)
    finally:
        conn.close()
