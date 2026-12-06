from pathlib import Path

import pytest

from syncforge.config import Settings
from syncforge.db import apply_migrations, connect
from syncforge.schemas import BatchCommitRequest, BatchItem
from syncforge.storage import BlobStore
from syncforge.sync_batch import batch_commit
import syncforge.sync_service as sync_service
from tests.invariants import assert_invariants


def test_batch_failure_rolls_back_all_items_and_idempotency_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(data_dir=tmp_path / "data")
    apply_migrations(settings)
    store = BlobStore(settings)
    conn = connect(settings)

    try:
        stored = store.put_bytes(b"batch atomicity payload")
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "INSERT OR IGNORE INTO blobs (sha256, size_bytes) VALUES (?, ?);",
            (stored.sha256, stored.size_bytes),
        )
        conn.commit()

        req = BatchCommitRequest(
            client_id="c1",
            atomic=False,
            items=[
                BatchItem(
                    path="one.txt",
                    op="put",
                    base_version=0,
                    blob_sha256=stored.sha256,
                    size_bytes=stored.size_bytes,
                ),
                BatchItem(
                    path="two.txt",
                    op="put",
                    base_version=0,
                    blob_sha256=stored.sha256,
                    size_bytes=stored.size_bytes,
                ),
            ],
        )

        orig_apply = sync_service._apply_commit
        calls = 0

        def fail_on_second(c, ns, path, commit_req):
            nonlocal calls
            calls += 1
            res = orig_apply(c, ns, path, commit_req)
            if calls == 2:
                raise RuntimeError("simulated crash mid-batch")
            return res

        monkeypatch.setattr(sync_service, "_apply_commit", fail_on_second)

        with pytest.raises(RuntimeError, match="simulated crash mid-batch"):
            batch_commit(conn, store, "ns1", req, idempotency_key="retryable-key")

        assert conn.execute("SELECT COUNT(*) FROM files;").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM versions;").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM idempotency_keys;").fetchone()[0] == 0
        assert conn.execute("SELECT head_seq FROM namespaces WHERE namespace='ns1';").fetchone() is None
        assert_invariants(conn, store)

        # Retry with the same key after crash now succeeds cleanly
        monkeypatch.setattr(sync_service, "_apply_commit", orig_apply)
        outcome = batch_commit(conn, store, "ns1", req, idempotency_key="retryable-key")
        assert outcome.replayed is False
        assert conn.execute("SELECT COUNT(*) FROM files;").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM idempotency_keys;").fetchone()[0] == 1
        assert_invariants(conn, store)
    finally:
        conn.close()
