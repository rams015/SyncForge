import hashlib
from pathlib import Path

from fastapi.testclient import TestClient
import pytest

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.main import create_app
from syncforge.storage import BlobStore
from tests.invariants import assert_invariants


def _make_app(tmp_path: Path, max_upload_bytes: int = 10 * 1024 * 1024):
    settings = Settings(data_dir=tmp_path / "data", max_upload_bytes=max_upload_bytes, chunk_size=4096)
    return settings, create_app(settings)


def test_two_phase_sync_flow(tmp_path: Path) -> None:
    settings, app = _make_app(tmp_path)
    payload = b"hello syncforge world!" * 100
    sha = hashlib.sha256(payload).hexdigest()

    with TestClient(app) as client:
        r_blob = client.put(f"/v1/blobs/{sha}", content=payload)
        assert r_blob.status_code == 201
        assert r_blob.json() == {"sha256": sha, "size_bytes": len(payload), "created": True}

        r_blob_dup = client.put(f"/v1/blobs/{sha}", content=payload)
        assert r_blob_dup.status_code == 200
        assert r_blob_dup.json()["created"] is False

        r_commit = client.put(
            "/v1/namespaces/default/files/docs/hello.txt",
            json={
                "op": "put",
                "base_version": 0,
                "blob_sha256": sha,
                "size_bytes": len(payload),
                "client_id": "client-a",
            },
        )
        assert r_commit.status_code == 201
        body = r_commit.json()
        assert body["applied"] is True
        assert body["file"]["version"] == 1
        assert body["file"]["seq"] == 1

        r_file = client.get("/v1/namespaces/default/files/docs/hello.txt")
        assert r_file.status_code == 200
        assert r_file.json()["blob_sha256"] == sha

        r_hist = client.get("/v1/namespaces/default/history/docs/hello.txt")
        assert r_hist.status_code == 200
        assert len(r_hist.json()["versions"]) == 1

        r_dl = client.get(f"/v1/blobs/{sha}")
        assert r_dl.status_code == 200
        assert r_dl.content == payload
        assert r_dl.headers["etag"] == sha
        assert r_dl.headers["cache-control"] == "immutable"

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_conflict_409_payload(tmp_path: Path) -> None:
    settings, app = _make_app(tmp_path)
    p1 = b"version 1"
    p2 = b"version 2"
    s1 = hashlib.sha256(p1).hexdigest()
    s2 = hashlib.sha256(p2).hexdigest()

    with TestClient(app) as client:
        assert client.put(f"/v1/blobs/{s1}", content=p1).status_code == 201
        assert client.put(f"/v1/blobs/{s2}", content=p2).status_code == 201
        assert (
            client.put(
                "/v1/namespaces/ns1/files/a.txt",
                json={
                    "op": "put",
                    "base_version": 0,
                    "blob_sha256": s1,
                    "size_bytes": len(p1),
                    "client_id": "c1",
                },
            ).status_code
            == 201
        )

        r_conflict = client.put(
            "/v1/namespaces/ns1/files/a.txt",
            json={
                "op": "put",
                "base_version": 0,
                "blob_sha256": s2,
                "size_bytes": len(p2),
                "client_id": "c2",
            },
        )
        assert r_conflict.status_code == 409
        err = r_conflict.json()["error"]
        assert err["code"] == "version_conflict"
        assert err["path"] == "a.txt"
        assert err["your_base_version"] == 0
        assert err["current"]["version"] == 1
        assert err["current"]["blob_sha256"] == s1

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_hash_mismatch_422_leaves_no_db_row(tmp_path: Path) -> None:
    settings, app = _make_app(tmp_path)
    wrong_sha = "0" * 64

    with TestClient(app) as client:
        r = client.put(f"/v1/blobs/{wrong_sha}", content=b"actual content")
        assert r.status_code == 422
        assert r.json()["error"]["code"] == "hash_mismatch"

        conn = connect(settings)
        try:
            row = conn.execute("SELECT 1 FROM blobs WHERE sha256 = ?;", (wrong_sha,)).fetchone()
            assert row is None
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


@pytest.mark.parametrize(
    "bad_path",
    [
        "%2e%2e/x",
        "a/%2e%2e/b",
        "/abs",
        "a//b",
        "a\\b",
        "a%00b",
    ],
)
def test_invalid_paths_return_400(tmp_path: Path, bad_path: str) -> None:
    settings, app = _make_app(tmp_path)

    with TestClient(app) as client:
        r = client.request(
            "PUT",
            f"/v1/namespaces/ns1/files/{bad_path}",
            json={"op": "delete", "base_version": 0, "client_id": "c1"},
        )
        assert r.status_code == 400
        assert r.json()["error"]["code"] == "invalid_path"

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_oversize_blob_returns_413_and_old_routes_gone(tmp_path: Path) -> None:
    settings, app = _make_app(tmp_path, max_upload_bytes=100)
    payload = b"x" * 200
    sha = hashlib.sha256(payload).hexdigest()

    with TestClient(app) as client:
        r = client.put(f"/v1/blobs/{sha}", content=payload)
        assert r.status_code == 413
        assert r.json()["error"]["code"] == "payload_too_large"

        assert client.get("/files").status_code == 404
        assert client.post("/files").status_code == 404

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_delete_missing_path_with_nonzero_base_returns_409(tmp_path: Path) -> None:
    settings, app = _make_app(tmp_path)

    with TestClient(app) as client:
        r = client.put(
            "/v1/namespaces/ns1/files/never-existed.txt",
            json={"op": "delete", "base_version": 1, "client_id": "c1"},
        )
        assert r.status_code == 409
        err = r.json()["error"]
        assert err["code"] == "version_conflict"
        assert err["your_base_version"] == 1
        assert err["current"] is None

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()
