import hashlib
from pathlib import Path

from fastapi.testclient import TestClient

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.main import create_app
from syncforge.storage import BlobStore
from tests.invariants import assert_invariants


def test_missing_blobs_and_self_healing_repair(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)
    store = BlobStore(settings)

    b1 = b"present blob"
    b2 = b"deleted from store"
    s1 = hashlib.sha256(b1).hexdigest()
    s2 = hashlib.sha256(b2).hexdigest()
    s_absent = "a" * 64

    with TestClient(app) as client:
        assert client.put(f"/v1/blobs/{s1}", content=b1).status_code == 201
        assert client.put(f"/v1/blobs/{s2}", content=b2).status_code == 201

        # Delete s2 directly from filesystem store
        store.blob_path(s2).unlink()

        r = client.post(
            "/v1/blobs/missing",
            json={"hashes": [s2, s1, s_absent, s2, s_absent]},
        )
        assert r.status_code == 200
        assert r.json() == {"missing": [s2, s_absent]}

        # Re-upload s2 to repair it
        assert client.put(f"/v1/blobs/{s2}", content=b2).status_code == 201
        r2 = client.post("/v1/blobs/missing", json={"hashes": [s1, s2]})
        assert r2.status_code == 200
        assert r2.json() == {"missing": []}

        # Validation: >1000 hashes -> 422, invalid hash -> 422
        assert client.post("/v1/blobs/missing", json={"hashes": [s1] * 1001}).status_code == 422
        assert client.post("/v1/blobs/missing", json={"hashes": ["not-a-sha"]}).status_code == 422

        conn = connect(settings)
        try:
            assert_invariants(conn, store)
        finally:
            conn.close()
