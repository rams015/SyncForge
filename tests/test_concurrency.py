from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3

from syncforge.config import Settings
from syncforge.db import apply_migrations, connect
from syncforge.schemas import CommitFileRequest
from syncforge.storage import BlobStore
from syncforge.sync_service import (
    NotFoundError,
    StoreBusyError,
    VersionConflictError,
    commit_file,
    get_file,
)
from tests.invariants import assert_invariants


def _setup(tmp_path: Path) -> tuple[Settings, BlobStore]:
    settings = Settings(data_dir=tmp_path / "data")
    apply_migrations(settings)
    return settings, BlobStore(settings)


def _seed_blob(conn: sqlite3.Connection, store: BlobStore, data: bytes) -> tuple[str, int]:
    stored = store.put_bytes(data)
    conn.execute("BEGIN IMMEDIATE;")
    conn.execute(
        "INSERT OR IGNORE INTO blobs (sha256, size_bytes) VALUES (?, ?);",
        (stored.sha256, stored.size_bytes),
    )
    conn.commit()
    return stored.sha256, stored.size_bytes


def test_20_threads_race_base_version_zero(tmp_path: Path) -> None:
    settings, store = _setup(tmp_path)
    setup_conn = connect(settings)
    try:
        blobs = [_seed_blob(setup_conn, store, f"blob-{i}".encode()) for i in range(20)]
    finally:
        setup_conn.close()

    def worker(idx: int) -> str:
        sha, size = blobs[idx]
        conn = connect(settings)
        try:
            commit_file(
                conn,
                store,
                "ns1",
                "contested.txt",
                CommitFileRequest(
                    op="put",
                    base_version=0,
                    blob_sha256=sha,
                    size_bytes=size,
                    client_id=f"c-{idx}",
                ),
            )
            return "ok"
        except VersionConflictError:
            return "conflict"
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=20) as pool:
        outcomes = list(pool.map(worker, range(20)))

    assert outcomes.count("ok") == 1
    assert outcomes.count("conflict") == 19

    verify_conn = connect(settings)
    try:
        state = get_file(verify_conn, "ns1", "contested.txt")
        assert state.version == 1
        assert_invariants(verify_conn, store)
    finally:
        verify_conn.close()


def test_8_threads_x_25_retry_commits_to_one_path(tmp_path: Path) -> None:
    settings, store = _setup(tmp_path)
    setup_conn = connect(settings)
    try:
        blobs = [
            [_seed_blob(setup_conn, store, f"t-{t}-step-{s}".encode()) for s in range(25)]
            for t in range(8)
        ]
    finally:
        setup_conn.close()

    def worker(t_idx: int) -> int:
        conn = connect(settings)
        committed = 0
        try:
            for s_idx in range(25):
                sha, size = blobs[t_idx][s_idx]
                while True:
                    try:
                        base = get_file(conn, "ns1", "shared.txt").version
                    except NotFoundError:
                        base = 0
                    try:
                        res = commit_file(
                            conn,
                            store,
                            "ns1",
                            "shared.txt",
                            CommitFileRequest(
                                op="put",
                                base_version=base,
                                blob_sha256=sha,
                                size_bytes=size,
                                client_id=f"t-{t_idx}",
                            ),
                        )
                        assert res.applied is True
                        committed += 1
                        break
                    except (VersionConflictError, StoreBusyError):
                        continue
            return committed
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=8) as pool:
        counts = list(pool.map(worker, range(8)))

    assert sum(counts) == 200
    verify_conn = connect(settings)
    try:
        state = get_file(verify_conn, "ns1", "shared.txt")
        assert state.version == 200
        assert_invariants(verify_conn, store)
    finally:
        verify_conn.close()


def test_many_threads_distinct_paths_seq_contiguous(tmp_path: Path) -> None:
    settings, store = _setup(tmp_path)
    setup_conn = connect(settings)
    try:
        blobs = [_seed_blob(setup_conn, store, f"distinct-{i}".encode()) for i in range(40)]
    finally:
        setup_conn.close()

    def worker(idx: int) -> int:
        sha, size = blobs[idx]
        conn = connect(settings)
        try:
            while True:
                try:
                    res = commit_file(
                        conn,
                        store,
                        "ns1",
                        f"files/item-{idx}.txt",
                        CommitFileRequest(
                            op="put",
                            base_version=0,
                            blob_sha256=sha,
                            size_bytes=size,
                            client_id=f"c-{idx}",
                        ),
                    )
                    return res.file.seq
                except StoreBusyError:
                    continue
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=16) as pool:
        seqs = list(pool.map(worker, range(40)))

    assert sorted(seqs) == list(range(1, 41))
    verify_conn = connect(settings)
    try:
        assert_invariants(verify_conn, store)
    finally:
        verify_conn.close()
