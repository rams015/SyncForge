from pathlib import Path
import sqlite3

import pytest

from syncforge.config import Settings
from syncforge.db import apply_migrations, connect
from syncforge.schemas import CommitFileRequest
from syncforge.storage import BlobStore
from syncforge.sync_service import (
    BlobMissingError,
    VersionConflictError,
    commit_file,
    get_file,
    list_versions,
)
from tests.invariants import assert_invariants


def _setup(tmp_path: Path) -> tuple[sqlite3.Connection, BlobStore]:
    settings = Settings(data_dir=tmp_path / "data")
    apply_migrations(settings)
    conn = connect(settings)
    store = BlobStore(settings)
    return conn, store


def _put_blob(conn: sqlite3.Connection, store: BlobStore, data: bytes) -> tuple[str, int]:
    stored = store.put_bytes(data)
    conn.execute("BEGIN IMMEDIATE;")
    conn.execute(
        "INSERT OR IGNORE INTO blobs (sha256, size_bytes) VALUES (?, ?);",
        (stored.sha256, stored.size_bytes),
    )
    conn.commit()
    return stored.sha256, stored.size_bytes


def test_create_and_update(tmp_path: Path) -> None:
    conn, store = _setup(tmp_path)
    try:
        sha1, size1 = _put_blob(conn, store, b"v1 content")
        sha2, size2 = _put_blob(conn, store, b"v2 content")

        r1 = commit_file(
            conn,
            store,
            "ns1",
            "docs/readme.txt",
            CommitFileRequest(
                op="put",
                base_version=0,
                blob_sha256=sha1,
                size_bytes=size1,
                client_id="c1",
            ),
        )
        assert r1.applied is True
        assert r1.replayed is False
        assert r1.file.version == 1
        assert r1.file.seq == 1

        r2 = commit_file(
            conn,
            store,
            "ns1",
            "docs/readme.txt",
            CommitFileRequest(
                op="put",
                base_version=1,
                blob_sha256=sha2,
                size_bytes=size2,
                client_id="c1",
            ),
        )
        assert r2.applied is True
        assert r2.file.version == 2
        assert r2.file.seq == 2
        assert get_file(conn, "ns1", "docs/readme.txt", version=1).blob_sha256 == sha1
        assert len(list_versions(conn, "ns1", "docs/readme.txt").versions) == 2
        assert_invariants(conn, store)
    finally:
        conn.close()


def test_stale_base_and_missing_path_conflict(tmp_path: Path) -> None:
    conn, store = _setup(tmp_path)
    try:
        sha1, size1 = _put_blob(conn, store, b"first")
        sha2, size2 = _put_blob(conn, store, b"second")

        with pytest.raises(VersionConflictError) as exc_missing:
            commit_file(
                conn,
                store,
                "ns1",
                "missing.txt",
                CommitFileRequest(
                    op="put",
                    base_version=1,
                    blob_sha256=sha1,
                    size_bytes=size1,
                    client_id="c1",
                ),
            )
        assert exc_missing.value.current is None
        assert exc_missing.value.your_base_version == 1

        commit_file(
            conn,
            store,
            "ns1",
            "a.txt",
            CommitFileRequest(
                op="put",
                base_version=0,
                blob_sha256=sha1,
                size_bytes=size1,
                client_id="c1",
            ),
        )

        with pytest.raises(VersionConflictError) as exc_stale:
            commit_file(
                conn,
                store,
                "ns1",
                "a.txt",
                CommitFileRequest(
                    op="put",
                    base_version=0,
                    blob_sha256=sha2,
                    size_bytes=size2,
                    client_id="c2",
                ),
            )
        assert exc_stale.value.current is not None
        assert exc_stale.value.current.version == 1
        assert exc_stale.value.current.blob_sha256 == sha1
        assert_invariants(conn, store)
    finally:
        conn.close()


def test_delete_tombstone_and_recreate(tmp_path: Path) -> None:
    conn, store = _setup(tmp_path)
    try:
        sha1, size1 = _put_blob(conn, store, b"hello")
        sha2, size2 = _put_blob(conn, store, b"recreated")

        commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(
                op="put", base_version=0, blob_sha256=sha1, size_bytes=size1, client_id="c1"
            ),
        )
        d = commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(op="delete", base_version=1, client_id="c1"),
        )
        assert d.applied is True
        assert d.file.version == 2
        assert d.file.deleted is True
        assert d.file.blob_sha256 is None

        # No-op delete on already-deleted file
        d_noop = commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(op="delete", base_version=2, client_id="c2"),
        )
        assert d_noop.applied is False
        assert d_noop.file.version == 2

        r = commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(
                op="put", base_version=2, blob_sha256=sha2, size_bytes=size2, client_id="c1"
            ),
        )
        assert r.applied is True
        assert r.file.version == 3
        assert r.file.deleted is False
        assert_invariants(conn, store)
    finally:
        conn.close()


def test_noop_put_and_idempotent_replay(tmp_path: Path) -> None:
    conn, store = _setup(tmp_path)
    try:
        sha1, size1 = _put_blob(conn, store, b"same")
        sha2, size2 = _put_blob(conn, store, b"next")

        r1 = commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(
                op="put", base_version=0, blob_sha256=sha1, size_bytes=size1, client_id="c1"
            ),
        )
        assert r1.applied is True

        noop = commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(
                op="put", base_version=1, blob_sha256=sha1, size_bytes=size1, client_id="c2"
            ),
        )
        assert noop.applied is False
        assert noop.replayed is False
        assert noop.file.version == 1
        assert noop.file.seq == 1

        commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(
                op="put", base_version=1, blob_sha256=sha2, size_bytes=size2, client_id="c2"
            ),
        )

        replay = commit_file(
            conn,
            store,
            "ns1",
            "f.txt",
            CommitFileRequest(
                op="put", base_version=0, blob_sha256=sha1, size_bytes=size1, client_id="c1"
            ),
        )
        assert replay.applied is False
        assert replay.replayed is True
        assert replay.file.version == 1
        assert replay.file.seq == 1
        assert_invariants(conn, store)
    finally:
        conn.close()


def test_blob_missing_and_seq_contiguity_across_files(tmp_path: Path) -> None:
    conn, store = _setup(tmp_path)
    try:
        with pytest.raises(BlobMissingError):
            commit_file(
                conn,
                store,
                "ns1",
                "f.txt",
                CommitFileRequest(
                    op="put",
                    base_version=0,
                    blob_sha256="a" * 64,
                    size_bytes=10,
                    client_id="c1",
                ),
            )

        for i in range(10):
            sha, size = _put_blob(conn, store, f"file-{i}".encode())
            res = commit_file(
                conn,
                store,
                "ns1",
                f"dir/file_{i}.txt",
                CommitFileRequest(
                    op="put", base_version=0, blob_sha256=sha, size_bytes=size, client_id="c1"
                ),
            )
            assert res.file.seq == i + 1

        assert_invariants(conn, store)
    finally:
        conn.close()
