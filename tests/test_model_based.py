from dataclasses import dataclass
from pathlib import Path
import random

from syncforge.config import Settings
from syncforge.db import apply_migrations, connect
from syncforge.schemas import CommitFileRequest
from syncforge.storage import BlobStore
from syncforge.sync_service import VersionConflictError, commit_file
from tests.invariants import assert_invariants


@dataclass
class _ModelVersion:
    version: int
    op: str
    blob_sha256: str | None
    client_id: str


def test_model_based_500_random_ops(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    apply_migrations(settings)
    conn = connect(settings)
    store = BlobStore(settings)

    try:
        rng = random.Random(1234)
        blob_pool: list[tuple[str, int]] = []
        for i in range(10):
            stored = store.put_bytes(f"model-blob-{i}".encode())
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "INSERT OR IGNORE INTO blobs (sha256, size_bytes) VALUES (?, ?);",
                (stored.sha256, stored.size_bytes),
            )
            conn.commit()
            blob_pool.append((stored.sha256, stored.size_bytes))

        paths = [f"dir/file_{i}.txt" for i in range(5)]
        clients = ["client-1", "client-2", "client-3"]

        # In-memory model: path -> list[_ModelVersion]
        model: dict[str, list[_ModelVersion]] = {p: [] for p in paths}
        # Track prior requests per client to exercise idempotent replays
        history_reqs: list[tuple[str, CommitFileRequest]] = []

        for step in range(500):
            if history_reqs and rng.random() < 0.2:
                path, req = rng.choice(history_reqs)
            else:
                path = rng.choice(paths)
                client_id = rng.choice(clients)
                cur_vers = model[path]
                cur_ver = len(cur_vers)
                if cur_ver == 0:
                    base = rng.choice([0, 0, 0, 1])
                else:
                    base = rng.choice([cur_ver, cur_ver, max(0, cur_ver - 1), cur_ver + 1])

                if rng.random() < 0.7:
                    sha, size = rng.choice(blob_pool)
                    req = CommitFileRequest(
                        op="put",
                        base_version=base,
                        blob_sha256=sha,
                        size_bytes=size,
                        client_id=client_id,
                    )
                else:
                    req = CommitFileRequest(
                        op="delete",
                        base_version=base,
                        client_id=client_id,
                    )
                history_reqs.append((path, req))

            # Execute against in-memory model
            cur_vers = model[path]
            cur_ver = len(cur_vers)
            model_outcome: str
            if req.base_version < cur_ver:
                prev = cur_vers[req.base_version]
                if (
                    prev.op == req.op
                    and prev.blob_sha256 == req.blob_sha256
                    and prev.client_id == req.client_id
                ):
                    model_outcome = "replayed"
                else:
                    model_outcome = "conflict"
            elif req.base_version != cur_ver:
                model_outcome = "conflict"
            else:
                latest = cur_vers[-1] if cur_vers else None
                if req.op == "put" and latest is not None and latest.op == "put" and latest.blob_sha256 == req.blob_sha256:
                    model_outcome = "noop"
                elif req.op == "delete" and (latest is None or latest.op == "delete"):
                    model_outcome = "noop"
                else:
                    cur_vers.append(
                        _ModelVersion(
                            version=cur_ver + 1,
                            op=req.op,
                            blob_sha256=req.blob_sha256,
                            client_id=req.client_id,
                        )
                    )
                    model_outcome = "applied"

            # Execute against service
            try:
                res = commit_file(conn, store, "ns1", path, req)
                if res.replayed:
                    svc_outcome = "replayed"
                elif res.applied:
                    svc_outcome = "applied"
                else:
                    svc_outcome = "noop"
            except VersionConflictError:
                svc_outcome = "conflict"

            assert svc_outcome == model_outcome, (
                f"Step {step} mismatch on {path} req={req}: svc={svc_outcome} model={model_outcome}"
            )

            if (step + 1) % 50 == 0:
                assert_invariants(conn, store)

        assert_invariants(conn, store)
    finally:
        conn.close()
