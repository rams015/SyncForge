from pathlib import Path
import random
import threading

from fastapi.testclient import TestClient

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.main import create_app
from syncforge.schemas import CommitFileRequest
from syncforge.storage import BlobStore
from syncforge.sync_changes import get_changes
from syncforge.sync_service import commit_file
from tests.invariants import assert_invariants


def test_concurrent_writer_and_paging_reader(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app):
        store = BlobStore(settings)
        seed_conn = connect(settings)
        try:
            blobs: list[tuple[str, int]] = []
            for i in range(15):
                stored = store.put_bytes(f"concurrent-blob-{i}".encode())
                seed_conn.execute("BEGIN IMMEDIATE;")
                seed_conn.execute(
                    "INSERT OR IGNORE INTO blobs (sha256, size_bytes) VALUES (?, ?);",
                    (stored.sha256, stored.size_bytes),
                )
                seed_conn.commit()
                blobs.append((stored.sha256, stored.size_bytes))
        finally:
            seed_conn.close()

        writer_done = threading.Event()
        writer_errors: list[BaseException] = []

        def writer() -> None:
            rng = random.Random(42)
            paths = [f"p/{i}.txt" for i in range(20)]
            versions = {p: 0 for p in paths}
            conn = connect(settings)
            try:
                for _ in range(300):
                    p = rng.choice(paths)
                    if rng.random() < 0.75:
                        sha, size = rng.choice(blobs)
                        req = CommitFileRequest(
                            op="put",
                            base_version=versions[p],
                            blob_sha256=sha,
                            size_bytes=size,
                            client_id="writer",
                        )
                    else:
                        req = CommitFileRequest(
                            op="delete",
                            base_version=versions[p],
                            client_id="writer",
                        )
                    res = commit_file(conn, store, "ns1", p, req)
                    versions[p] = res.file.version
            except BaseException as exc:
                writer_errors.append(exc)
            finally:
                conn.close()
                writer_done.set()

        t = threading.Thread(target=writer)
        t.start()

        reader_dict: dict[str, dict] = {}
        since = 0
        r_conn = connect(settings)
        try:
            while not writer_done.is_set():
                feed = get_changes(r_conn, "ns1", since=since, limit=17)
                for item in feed.changes:
                    reader_dict[item.path] = item.model_dump()
                since = feed.next_seq

            # Final catch-up passes after writer finishes
            while True:
                feed = get_changes(r_conn, "ns1", since=since, limit=17)
                for item in feed.changes:
                    reader_dict[item.path] = item.model_dump()
                since = feed.next_seq
                if not feed.has_more and feed.next_seq == feed.head_seq:
                    break

            t.join()
            assert writer_errors == []

            snapshot = get_changes(r_conn, "ns1", since=0, limit=1000)
            expected_dict = {item.path: item.model_dump() for item in snapshot.changes}
            assert reader_dict == expected_dict
            assert_invariants(r_conn, store)
        finally:
            r_conn.close()
