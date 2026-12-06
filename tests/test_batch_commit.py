from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path

from fastapi.testclient import TestClient

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.main import create_app
from syncforge.schemas import BatchCommitRequest, BatchItem
from syncforge.storage import BlobStore
from syncforge.sync_batch import batch_commit
from syncforge.sync_service import StoreBusyError
from tests.invariants import assert_invariants


def _upload_blob(client: TestClient, data: bytes) -> tuple[str, int]:
    sha = hashlib.sha256(data).hexdigest()
    r = client.put(f"/v1/blobs/{sha}", content=data)
    assert r.status_code in (200, 201)
    return sha, len(data)


def test_non_atomic_batch_mixed_outcomes_and_replay(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app) as client:
        s1, l1 = _upload_blob(client, b"blob-1")
        s2, l2 = _upload_blob(client, b"blob-2")
        s3, l3 = _upload_blob(client, b"blob-3")

        # Seed existing.txt (v1) and replay_target.txt (v1 -> v2)
        assert (
            client.put(
                "/v1/namespaces/ns1/files/existing.txt",
                json={"op": "put", "base_version": 0, "blob_sha256": s1, "size_bytes": l1, "client_id": "c1"},
            ).status_code
            == 201
        )
        assert (
            client.put(
                "/v1/namespaces/ns1/files/replay.txt",
                json={"op": "put", "base_version": 0, "blob_sha256": s1, "size_bytes": l1, "client_id": "c1"},
            ).status_code
            == 201
        )
        assert (
            client.put(
                "/v1/namespaces/ns1/files/replay.txt",
                json={"op": "put", "base_version": 1, "blob_sha256": s2, "size_bytes": l2, "client_id": "c2"},
            ).status_code
            == 201
        )

        r = client.post(
            "/v1/namespaces/ns1/commit",
            json={
                "client_id": "c1",
                "atomic": False,
                "items": [
                    {"path": "new.txt", "op": "put", "base_version": 0, "blob_sha256": s3, "size_bytes": l3},
                    {"path": "existing.txt", "op": "put", "base_version": 1, "blob_sha256": s1, "size_bytes": l1},
                    {"path": "existing.txt.conflict", "op": "delete", "base_version": 1},
                    {"path": "missing_blob.txt", "op": "put", "base_version": 0, "blob_sha256": "0" * 64, "size_bytes": 5},
                    {"path": "../bad.txt", "op": "delete", "base_version": 0},
                    {"path": "replay.txt", "op": "put", "base_version": 0, "blob_sha256": s1, "size_bytes": l1},
                ],
            },
        )
        assert r.status_code == 200
        results = r.json()["results"]
        assert [x["status"] for x in results] == [
            "applied",
            "noop",
            "conflict",
            "rejected",
            "rejected",
            "replayed",
        ]
        assert results[2]["current"] is None
        assert results[3]["error"]["code"] == "blob_missing"
        assert results[4]["error"]["code"] == "invalid_path"
        assert results[5]["file"]["version"] == 1

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_atomic_batch_success_and_failure(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app) as client:
        s1, l1 = _upload_blob(client, b"a1")
        s2, l2 = _upload_blob(client, b"a2")

        r_ok = client.post(
            "/v1/namespaces/ns1/commit",
            json={
                "client_id": "c1",
                "atomic": True,
                "items": [
                    {"path": "a.txt", "op": "put", "base_version": 0, "blob_sha256": s1, "size_bytes": l1},
                    {"path": "b.txt", "op": "put", "base_version": 0, "blob_sha256": s2, "size_bytes": l2},
                ],
            },
        )
        assert r_ok.status_code == 200
        assert [x["status"] for x in r_ok.json()["results"]] == ["applied", "applied"]

        head_before = client.get("/v1/namespaces/ns1/head").json()["head_seq"]

        # Atomic batch where first succeeds and second conflicts -> 409 batch_failed, nothing applied
        r_fail = client.post(
            "/v1/namespaces/ns1/commit",
            json={
                "client_id": "c1",
                "atomic": True,
                "items": [
                    {"path": "c.txt", "op": "put", "base_version": 0, "blob_sha256": s1, "size_bytes": l1},
                    {"path": "a.txt", "op": "put", "base_version": 0, "blob_sha256": s2, "size_bytes": l2},
                    {"path": "d.txt", "op": "put", "base_version": 0, "blob_sha256": s2, "size_bytes": l2},
                ],
            },
        )
        assert r_fail.status_code == 409
        err = r_fail.json()["error"]
        assert err["code"] == "batch_failed"
        assert [x["status"] for x in err["results"]] == ["not_applied", "conflict", "not_applied"]
        assert err["results"][1]["current"]["version"] == 1

        assert client.get("/v1/namespaces/ns1/head").json()["head_seq"] == head_before
        assert client.get("/v1/namespaces/ns1/files/c.txt").status_code == 404

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_batch_validation_and_duplicate_paths(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app) as client:
        s1, l1 = _upload_blob(client, b"dup")

        # Duplicate paths (NFC equivalent)
        r_dup = client.post(
            "/v1/namespaces/ns1/commit",
            json={
                "client_id": "c1",
                "items": [
                    {"path": "caf\u00e9.txt", "op": "put", "base_version": 0, "blob_sha256": s1, "size_bytes": l1},
                    {"path": "cafe\u0301.txt", "op": "delete", "base_version": 0},
                ],
            },
        )
        assert r_dup.status_code == 422
        assert r_dup.json()["error"]["code"] == "duplicate_path"

        # 0 items and 201 items -> 422
        assert client.post("/v1/namespaces/ns1/commit", json={"client_id": "c1", "items": []}).status_code == 422
        too_many = [{"path": f"f{i}.txt", "op": "delete", "base_version": 0} for i in range(201)]
        assert client.post("/v1/namespaces/ns1/commit", json={"client_id": "c1", "items": too_many}).status_code == 422


def test_batch_idempotency_replay_and_reuse(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app) as client:
        s1, l1 = _upload_blob(client, b"idem-1")
        s2, l2 = _upload_blob(client, b"idem-2")

        payload = {
            "client_id": "c1",
            "atomic": True,
            "items": [
                {"path": "x.txt", "op": "put", "base_version": 0, "blob_sha256": s1, "size_bytes": l1},
            ],
        }
        r1 = client.post("/v1/namespaces/ns1/commit", json=payload, headers={"Idempotency-Key": "k-1"})
        assert r1.status_code == 200
        assert "Idempotent-Replay" not in r1.headers

        conn = connect(settings)
        try:
            files_count_1 = conn.execute("SELECT COUNT(*) FROM files;").fetchone()[0]
            versions_count_1 = conn.execute("SELECT COUNT(*) FROM versions;").fetchone()[0]
        finally:
            conn.close()

        r2 = client.post("/v1/namespaces/ns1/commit", json=payload, headers={"Idempotency-Key": "k-1"})
        assert r2.status_code == 200
        assert r2.headers.get("Idempotent-Replay") == "true"
        assert r2.content == r1.content

        conn = connect(settings)
        try:
            assert conn.execute("SELECT COUNT(*) FROM files;").fetchone()[0] == files_count_1
            assert conn.execute("SELECT COUNT(*) FROM versions;").fetchone()[0] == versions_count_1
        finally:
            conn.close()

        # Same key + different body -> 422 idempotency_key_reuse
        different_payload = {
            "client_id": "c1",
            "atomic": True,
            "items": [
                {"path": "y.txt", "op": "put", "base_version": 0, "blob_sha256": s2, "size_bytes": l2},
            ],
        }
        r_reuse = client.post(
            "/v1/namespaces/ns1/commit",
            json=different_payload,
            headers={"Idempotency-Key": "k-1"},
        )
        assert r_reuse.status_code == 422
        assert r_reuse.json()["error"]["code"] == "idempotency_key_reuse"

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_concurrent_same_idempotency_key(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app) as client:
        s1, l1 = _upload_blob(client, b"concurrent-idem")
        store = BlobStore(settings)
        req = BatchCommitRequest(
            client_id="c1",
            atomic=True,
            items=[BatchItem(path="z.txt", op="put", base_version=0, blob_sha256=s1, size_bytes=l1)],
        )

        def worker(_: int):
            conn = connect(settings)
            try:
                while True:
                    try:
                        return batch_commit(conn, store, "ns1", req, idempotency_key="shared-key")
                    except StoreBusyError:
                        continue
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(worker, range(2)))

        assert sorted(o.replayed for o in outcomes) == [False, True]
        assert outcomes[0].response_json == outcomes[1].response_json

        conn = connect(settings)
        try:
            assert conn.execute("SELECT head_seq FROM namespaces WHERE namespace='ns1';").fetchone()[0] == 1
            assert_invariants(conn, store)
        finally:
            conn.close()
