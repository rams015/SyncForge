import hashlib
from pathlib import Path

from fastapi.testclient import TestClient

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.main import create_app
from syncforge.storage import BlobStore
from tests.invariants import assert_invariants


def _put_blob_and_commit(
    client: TestClient,
    ns: str,
    path: str,
    data: bytes,
    base_version: int,
    client_id: str = "c1",
) -> dict:
    sha = hashlib.sha256(data).hexdigest()
    r_b = client.put(f"/v1/blobs/{sha}", content=data)
    assert r_b.status_code in (200, 201)
    r_c = client.put(
        f"/v1/namespaces/{ns}/files/{path}",
        json={
            "op": "put",
            "base_version": base_version,
            "blob_sha256": sha,
            "size_bytes": len(data),
            "client_id": client_id,
        },
    )
    assert r_c.status_code == 201
    return r_c.json()["file"]


def test_changes_latest_state_tombstones_and_pagination(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app) as client:
        for i in range(11):
            _put_blob_and_commit(client, "ns1", f"f{i:02d}.txt", f"v1-{i}".encode(), 0)

        # Update f00 and delete f01 so we have overwrites + tombstones
        _put_blob_and_commit(client, "ns1", "f00.txt", b"v2-0", 1)
        r_del = client.put(
            "/v1/namespaces/ns1/files/f01.txt",
            json={"op": "delete", "base_version": 1, "client_id": "c1"},
        )
        assert r_del.status_code == 201

        r_head = client.get("/v1/namespaces/ns1/head")
        assert r_head.status_code == 200
        assert r_head.json() == {"head_seq": 13, "min_valid_seq": 0}

        # since=0 returns 11 latest-state rows ordered by seq, tombstones included
        r_all = client.get("/v1/namespaces/ns1/changes?since=0&limit=500")
        assert r_all.status_code == 200
        body = r_all.json()
        assert body["has_more"] is False
        assert body["head_seq"] == 13
        assert body["next_seq"] == 13
        assert len(body["changes"]) == 11
        seqs = [c["seq"] for c in body["changes"]]
        assert seqs == sorted(seqs)
        by_path = {c["path"]: c for c in body["changes"]}
        assert by_path["f00.txt"]["version"] == 2
        assert by_path["f01.txt"]["deleted"] is True

        # Paginate with limit=2: no duplicates, no omissions
        since = 0
        seen_paths: list[str] = []
        while True:
            r_page = client.get(f"/v1/namespaces/ns1/changes?since={since}&limit=2")
            assert r_page.status_code == 200
            p = r_page.json()
            seen_paths.extend(c["path"] for c in p["changes"])
            since = p["next_seq"]
            if not p["has_more"]:
                break
        assert len(seen_paths) == 11
        assert len(set(seen_paths)) == 11

        # Rewrite f02 between two pages; client deduping by path converges
        page1 = client.get("/v1/namespaces/ns1/changes?since=0&limit=2").json()
        client_state = {c["path"]: c for c in page1["changes"]}
        _put_blob_and_commit(client, "ns1", "f02.txt", b"v2-2", 1)

        since = page1["next_seq"]
        while True:
            pg = client.get(f"/v1/namespaces/ns1/changes?since={since}&limit=2").json()
            for c in pg["changes"]:
                client_state[c["path"]] = c
            since = pg["next_seq"]
            if not pg["has_more"]:
                break

        full = client.get("/v1/namespaces/ns1/changes?since=0&limit=500").json()
        assert client_state == {c["path"]: c for c in full["changes"]}

        # since=head_seq -> empty
        r_at_head = client.get(f"/v1/namespaces/ns1/changes?since={full['head_seq']}")
        assert r_at_head.status_code == 200
        assert r_at_head.json()["changes"] == []
        assert r_at_head.json()["next_seq"] == full["head_seq"]

        # since > head_seq -> 410 resync_required
        r_future = client.get(f"/v1/namespaces/ns1/changes?since={full['head_seq'] + 1}")
        assert r_future.status_code == 410
        assert r_future.json()["error"]["code"] == "resync_required"

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()


def test_changes_unknown_ns_and_limit_validation(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    app = create_app(settings)

    with TestClient(app) as client:
        assert client.get("/v1/namespaces/unknown_ns/head").json() == {
            "head_seq": 0,
            "min_valid_seq": 0,
        }
        r = client.get("/v1/namespaces/unknown_ns/changes?since=0")
        assert r.status_code == 200
        assert r.json() == {
            "changes": [],
            "next_seq": 0,
            "head_seq": 0,
            "min_valid_seq": 0,
            "has_more": False,
        }
        assert client.get("/v1/namespaces/unknown_ns/changes?since=0&limit=0").status_code == 422
        assert client.get("/v1/namespaces/unknown_ns/changes?since=0&limit=1001").status_code == 422

        conn = connect(settings)
        try:
            assert_invariants(conn, BlobStore(settings))
        finally:
            conn.close()
