from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.main import create_app
from syncforge.schemas import BatchCommitRequest, BatchItem, CommitFileRequest
from syncforge.storage import BlobStore
from syncforge.sync_batch import batch_commit, purge_idempotency_keys
from syncforge.sync_changes import compact_tombstones
from syncforge.sync_service import commit_file
from tests.invariants import assert_invariants


def test_compact_tombstones_resync_and_recreate(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)
    store = BlobStore(settings)

    with TestClient(app) as client:
        conn = connect(settings)
        try:
            stored = store.put_bytes(b"live-and-deleted")
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "INSERT OR IGNORE INTO blobs (sha256, size_bytes) VALUES (?, ?);",
                (stored.sha256, stored.size_bytes),
            )
            conn.commit()

            # Create live.txt (seq 1), old_del.txt (seq 2 -> delete seq 3), fresh_del.txt (seq 4 -> delete seq 5)
            commit_file(
                conn,
                store,
                "ns1",
                "live.txt",
                CommitFileRequest(
                    op="put", base_version=0, blob_sha256=stored.sha256, size_bytes=stored.size_bytes, client_id="c1"
                ),
            )
            commit_file(
                conn,
                store,
                "ns1",
                "old_del.txt",
                CommitFileRequest(
                    op="put", base_version=0, blob_sha256=stored.sha256, size_bytes=stored.size_bytes, client_id="c1"
                ),
            )
            commit_file(
                conn,
                store,
                "ns1",
                "old_del.txt",
                CommitFileRequest(op="delete", base_version=1, client_id="c1"),
            )
            commit_file(
                conn,
                store,
                "ns1",
                "fresh_del.txt",
                CommitFileRequest(
                    op="put", base_version=0, blob_sha256=stored.sha256, size_bytes=stored.size_bytes, client_id="c1"
                ),
            )
            commit_file(
                conn,
                store,
                "ns1",
                "fresh_del.txt",
                CommitFileRequest(op="delete", base_version=1, client_id="c1"),
            )

            # Backdate old_del.txt updated_at by 2 hours
            old_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "UPDATE files SET updated_at = ? WHERE namespace = 'ns1' AND path = 'old_del.txt';",
                (old_ts,),
            )
            conn.commit()

            purged = compact_tombstones(conn, "ns1", older_than_seconds=3600)
            assert purged == 1

            # No-match run must not change min_valid_seq
            assert compact_tombstones(conn, "ns1", older_than_seconds=3600) == 0

            ns_row = conn.execute(
                "SELECT head_seq, min_valid_seq FROM namespaces WHERE namespace='ns1';"
            ).fetchone()
            assert int(ns_row["min_valid_seq"]) == 3
            assert int(ns_row["head_seq"]) == 5

            # Live file and fresh tombstone remain
            assert conn.execute("SELECT path FROM files WHERE namespace='ns1' AND path='live.txt';").fetchone() is not None
            assert conn.execute("SELECT path FROM files WHERE namespace='ns1' AND path='fresh_del.txt';").fetchone() is not None
            assert conn.execute("SELECT path FROM files WHERE namespace='ns1' AND path='old_del.txt';").fetchone() is None

            # Client with since < min_valid_seq gets 410; since == min_valid_seq succeeds
            assert client.get("/v1/namespaces/ns1/changes?since=2").status_code == 410
            r_ok = client.get("/v1/namespaces/ns1/changes?since=3")
            assert r_ok.status_code == 200
            assert [c["path"] for c in r_ok.json()["changes"]] == ["fresh_del.txt"]

            # Recreating purged path starts again at version 1
            recreated = commit_file(
                conn,
                store,
                "ns1",
                "old_del.txt",
                CommitFileRequest(
                    op="put", base_version=0, blob_sha256=stored.sha256, size_bytes=stored.size_bytes, client_id="c1"
                ),
            )
            assert recreated.file.version == 1
            assert recreated.file.seq == 6
            assert_invariants(conn, store)
        finally:
            conn.close()


def test_purge_idempotency_keys(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)
    store = BlobStore(settings)

    with TestClient(app):
        conn = connect(settings)
        try:
            batch_commit(
                conn,
                store,
                "ns1",
                BatchCommitRequest(
                    client_id="c1",
                    items=[BatchItem(path="a.txt", op="delete", base_version=0)],
                ),
                idempotency_key="old-key",
            )
            batch_commit(
                conn,
                store,
                "ns1",
                BatchCommitRequest(
                    client_id="c1",
                    items=[BatchItem(path="b.txt", op="delete", base_version=0)],
                ),
                idempotency_key="fresh-key",
            )

            old_ts = (datetime.now(timezone.utc) - timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute("UPDATE idempotency_keys SET created_at = ? WHERE key = 'old-key';", (old_ts,))
            conn.commit()

            removed = purge_idempotency_keys(conn, older_than_seconds=86400)
            assert removed == 1
            remaining = [
                r["key"]
                for r in conn.execute("SELECT key FROM idempotency_keys;").fetchall()
            ]
            assert remaining == ["fresh-key"]
            assert_invariants(conn, store)
        finally:
            conn.close()
