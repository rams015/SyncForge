import sqlite3

from syncforge.storage import BlobStore


def assert_invariants(conn: sqlite3.Connection, store: BlobStore) -> None:
    """Assert database and blob-store invariants hold across all namespaces and files."""
    fk_errors = conn.execute("PRAGMA foreign_key_check;").fetchall()
    assert fk_errors == [], f"Foreign key violations: {[dict(r) for r in fk_errors]}"

    files = conn.execute(
        "SELECT id, namespace, path, current_version, deleted, last_seq FROM files;"
    ).fetchall()
    for f in files:
        versions = conn.execute(
            "SELECT version, op, blob_sha256, seq FROM versions WHERE file_id = ? ORDER BY version ASC;",
            (f["id"],),
        ).fetchall()
        assert versions, f"File {f['path']} has no versions"
        version_nums = [int(v["version"]) for v in versions]
        expected_nums = list(range(1, len(versions) + 1))
        assert version_nums == expected_nums, f"Non-contiguous versions for {f['path']}: {version_nums}"
        assert int(f["current_version"]) == version_nums[-1]

        latest = versions[-1]
        assert int(f["last_seq"]) == int(latest["seq"])
        assert bool(f["deleted"]) == (latest["op"] == "delete")

        for v in versions:
            if v["op"] == "put":
                sha = v["blob_sha256"]
                assert sha is not None
                blob_row = conn.execute(
                    "SELECT sha256 FROM blobs WHERE sha256 = ?;", (sha,)
                ).fetchone()
                assert blob_row is not None, f"Missing blobs row for {sha}"
                assert store.exists(sha), f"Missing blob file on disk for {sha}"
            else:
                assert v["blob_sha256"] is None

    namespaces = conn.execute("SELECT namespace, head_seq, min_valid_seq FROM namespaces;").fetchall()
    for ns in namespaces:
        seqs = [
            int(r["seq"])
            for r in conn.execute(
                """
                SELECT v.seq
                FROM versions v
                JOIN files f ON f.id = v.file_id
                WHERE f.namespace = ?
                ORDER BY v.seq ASC;
                """,
                (ns["namespace"],),
            ).fetchall()
        ]
        head_seq = int(ns["head_seq"])
        min_valid_seq = int(ns["min_valid_seq"])
        assert all(s <= head_seq for s in seqs), (
            f"Namespace {ns['namespace']} has seq > head_seq ({head_seq}): {seqs}"
        )
        post_compaction = [s for s in seqs if s > min_valid_seq]
        assert post_compaction == list(range(min_valid_seq + 1, head_seq + 1)), (
            f"Namespace {ns['namespace']} seqs > {min_valid_seq} {post_compaction} != "
            f"{min_valid_seq + 1}..{head_seq}"
        )
