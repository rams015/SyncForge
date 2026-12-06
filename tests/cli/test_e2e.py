from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import re

import pytest

from syncforge.config import Settings
from syncforge.db import connect
from syncforge.storage import BlobStore
from syncforge.sync_changes import compact_tombstones
from syncforge_cli.cli import main
from syncforge_cli.client import ServerClient
from syncforge_cli.crypto import derive_keys, make_namespace, make_path_id
from syncforge_cli.engine import _pull_phase, run_pull, run_push, run_sync
from syncforge_cli.errors import RollbackDetectedError
from syncforge_cli.state import StateEntry, StateStore
from syncforge_cli.vault import unlock_keyfile
from tests.invariants import assert_invariants


def _snapshot_tree(root: Path) -> dict[str, bytes]:
    out: dict[str, bytes] = {}
    for p in root.rglob("*"):
        if ".syncforge" in p.parts:
            continue
        if p.is_file():
            out[p.relative_to(root).as_posix()] = p.read_bytes()
    return out


def test_push_a_pull_b_byte_identical(
    paired_clients: tuple[Path, Path, str, Settings],
) -> None:
    dir_a, dir_b, _, settings = paired_clients
    (dir_a / "nested" / "deep").mkdir(parents=True)
    (dir_a / "nested" / "deep" / "hello.txt").write_bytes(b"hello nested")
    (dir_a / "empty.bin").write_bytes(b"")
    (dir_a / "caf\u00e9-\u2603.txt").write_text("unicode content", encoding="utf-8")
    (dir_a / "big.bin").write_bytes(os.urandom(64 * 1024 * 3 + 5000))

    assert run_push(dir_a) == 0
    assert run_pull(dir_b) == 0
    assert _snapshot_tree(dir_a) == _snapshot_tree(dir_b)

    conn = connect(settings)
    try:
        assert_invariants(conn, BlobStore(settings))
    finally:
        conn.close()


def test_dedup_and_noop_second_sync(
    paired_clients: tuple[Path, Path, str, Settings],
) -> None:
    dir_a, _, _, settings = paired_clients
    chunk_a = b"A" * (64 * 1024)
    chunk_b = b"B" * (64 * 1024)
    chunk_c = b"C" * (64 * 1024)

    (dir_a / "f1.bin").write_bytes(chunk_a + chunk_b)
    (dir_a / "f2.bin").write_bytes(chunk_a + chunk_b)  # identical
    (dir_a / "f3.bin").write_bytes(chunk_a + chunk_c)  # shares chunk_a

    assert run_sync(dir_a) == 0

    blobs_count = len([p for p in settings.blobs_dir.rglob("*") if p.is_file()])
    # 3 unique chunks + 3 unique manifests = 6 blobs (naive would be 6 chunks + 3 manifests = 9)
    assert blobs_count < 9

    conn = connect(settings)
    try:
        ver_before = conn.execute("SELECT COUNT(*) FROM versions;").fetchone()[0]
    finally:
        conn.close()

    assert run_sync(dir_a) == 0
    blobs_after = len([p for p in settings.blobs_dir.rglob("*") if p.is_file()])
    assert blobs_after == blobs_count

    conn = connect(settings)
    try:
        ver_after = conn.execute("SELECT COUNT(*) FROM versions;").fetchone()[0]
        assert ver_after == ver_before
        assert_invariants(conn, BlobStore(settings))
    finally:
        conn.close()


def test_conflict_creates_copy_and_converges(
    paired_clients: tuple[Path, Path, str, Settings],
) -> None:
    dir_a, dir_b, _, settings = paired_clients
    (dir_a / "doc.txt").write_bytes(b"initial")
    assert run_sync(dir_a) == 0
    assert run_sync(dir_b) == 0

    (dir_a / "doc.txt").write_bytes(b"edit-from-A")
    (dir_b / "doc.txt").write_bytes(b"edit-from-B")

    assert run_sync(dir_a) == 0
    rc_b = run_sync(dir_b)
    assert rc_b == 1  # conflict encountered and resolved via conflict copy

    tree_b = _snapshot_tree(dir_b)
    assert tree_b["doc.txt"] == b"edit-from-A"
    conflict_files = [k for k in tree_b if "(conflict " in k]
    assert len(conflict_files) == 1
    assert tree_b[conflict_files[0]] == b"edit-from-B"

    # Now A syncs and receives B's conflict copy
    assert run_sync(dir_a) == 0
    assert _snapshot_tree(dir_a) == _snapshot_tree(dir_b)

    conn = connect(settings)
    try:
        assert_invariants(conn, BlobStore(settings))
    finally:
        conn.close()


def test_delete_propagation_and_edit_vs_delete(
    paired_clients: tuple[Path, Path, str, Settings],
) -> None:
    dir_a, dir_b, _, settings = paired_clients
    (dir_a / "del_me.txt").write_bytes(b"gone soon")
    (dir_a / "race.txt").write_bytes(b"base")
    assert run_sync(dir_a) == 0
    assert run_sync(dir_b) == 0

    # Delete-vs-unchanged
    (dir_a / "del_me.txt").unlink()
    # Edit-vs-delete: A deletes race.txt, B edits race.txt
    (dir_a / "race.txt").unlink()
    (dir_b / "race.txt").write_bytes(b"B-edited-beats-delete")

    assert run_sync(dir_a) == 0
    assert run_sync(dir_b) == 0  # edit wins over delete, del_me.txt deleted locally
    assert run_sync(dir_a) == 0  # A receives B's resurrected edit

    tree_a = _snapshot_tree(dir_a)
    tree_b = _snapshot_tree(dir_b)
    assert "del_me.txt" not in tree_b
    assert tree_a == tree_b == {"race.txt": b"B-edited-beats-delete"}

    conn = connect(settings)
    try:
        assert_invariants(conn, BlobStore(settings))
    finally:
        conn.close()


def test_crash_mid_push_recovers_cleanly(
    paired_clients: tuple[Path, Path, str, Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dir_a, _, _, settings = paired_clients
    (dir_a / "f1.txt").write_bytes(b"content-1")
    (dir_a / "f2.txt").write_bytes(b"content-2")

    orig_put = ServerClient.put_blob
    count = 0

    def failing_put(self: ServerClient, sha: str, data: bytes) -> bool:
        nonlocal count
        count += 1
        if count == 2:
            raise RuntimeError("simulated crash mid-push")
        return orig_put(self, sha, data)

    monkeypatch.setattr(ServerClient, "put_blob", failing_put)
    with pytest.raises(RuntimeError, match="simulated crash mid-push"):
        run_push(dir_a)

    st = StateStore(dir_a / ".syncforge" / "state.db")
    assert st.list_entries() == []

    monkeypatch.setattr(ServerClient, "put_blob", orig_put)
    assert run_push(dir_a) == 0
    assert len(st.list_entries()) == 2

    conn = connect(settings)
    try:
        assert_invariants(conn, BlobStore(settings))
    finally:
        conn.close()


def test_410_resync_recovery(
    paired_clients: tuple[Path, Path, str, Settings],
) -> None:
    dir_a, dir_b, _, settings = paired_clients
    (dir_a / "old.txt").write_bytes(b"old")
    (dir_a / "keep.txt").write_bytes(b"keep")
    assert run_sync(dir_a) == 0
    assert run_sync(dir_b) == 0

    # A deletes old.txt and syncs (seq=3), then server compacts tombstones
    (dir_a / "old.txt").unlink()
    assert run_sync(dir_a) == 0

    vk = unlock_keyfile(dir_a / ".syncforge" / "keyfile.json", "test-vault-passphrase")
    ns = make_namespace(derive_keys(vk))

    conn = connect(settings)
    try:
        old_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute("UPDATE files SET updated_at = ? WHERE namespace = ? AND deleted = 1;", (old_ts, ns))
        conn.commit()
        assert compact_tombstones(conn, ns, older_than_seconds=3600) == 1
    finally:
        conn.close()

    # B has last_seq=2 < min_valid_seq=3 -> gets 410, resets to 0, deletes old.txt!
    assert run_sync(dir_b) == 0
    assert _snapshot_tree(dir_b) == {"keep.txt": b"keep"}

    conn = connect(settings)
    try:
        assert_invariants(conn, BlobStore(settings))
    finally:
        conn.close()


def test_wrong_passphrase_returns_exit_code_2(
    paired_clients: tuple[Path, Path, str, Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dir_a, _, _, _ = paired_clients
    monkeypatch.setenv("SYNCFORGE_PASSPHRASE", "wrong-passphrase")
    assert main(["sync", "--dir", str(dir_a)]) == 2


def test_server_blindness_and_no_key_leakage(
    paired_clients: tuple[Path, Path, str, Settings],
    capsys: pytest.CaptureFixture[str],
) -> None:
    dir_a, _, _, settings = paired_clients
    secret_dir = "TOP_SECRET_PROJECT_ALPHA_9981"
    secret_file = "ULTRA_CONFIDENTIAL_BUDGET_2026.txt"
    secret_body = b"PLAINTEXT_SECRET_PAYLOAD_DO_NOT_LEAK_TO_SERVER_774123"

    (dir_a / secret_dir).mkdir()
    (dir_a / secret_dir / secret_file).write_bytes(secret_body)

    assert main(["sync", "--dir", str(dir_a), "--verbose"]) == 0
    captured = capsys.readouterr()
    combined_out = captured.out + captured.err

    vk = unlock_keyfile(dir_a / ".syncforge" / "keyfile.json", "test-vault-passphrase")
    keys = derive_keys(vk)
    assert "test-vault-passphrase" not in combined_out
    for key_bytes in (vk, keys.chunk_enc, keys.chunk_siv, keys.manifest_enc, keys.path_id, keys.namespace):
        assert key_bytes.hex() not in combined_out

    # Read EVERY byte under server data_dir
    for p in settings.data_dir.rglob("*"):
        if p.is_file():
            raw = p.read_bytes()
            assert secret_dir.encode() not in raw, f"Directory name leaked in {p}"
            assert secret_file.encode() not in raw, f"File name leaked in {p}"
            assert secret_body not in raw, f"File content leaked in {p}"

    conn = connect(settings)
    try:
        rows = conn.execute("SELECT path FROM files;").fetchall()
        assert len(rows) == 1
        assert re.fullmatch(r"[0-9a-f]{64}", rows[0]["path"])
        assert_invariants(conn, BlobStore(settings))
    finally:
        conn.close()


def test_rollback_detected_raises(tmp_path: Path) -> None:
    keys = derive_keys(bytes(range(32)))
    pid = make_path_id(keys, "file.txt")
    st = StateStore(tmp_path / ".syncforge" / "state.db")
    st.upsert_entry(
        StateEntry(
            path="file.txt",
            path_id=pid,
            base_version=5,
            plaintext_sha256="a" * 64,
            size=10,
            mtime_ns=1,
        )
    )

    class FakeClient:
        def changes(self, since: int, limit: int = 500):
            return {
                "changes": [
                    {
                        "path": pid,
                        "version": 3,
                        "blob_sha256": None,
                        "deleted": True,
                    }
                ],
                "next_seq": 1,
                "has_more": False,
            }

    from syncforge_cli.engine import ClientConfig

    cfg = ClientConfig(
        server="http://fake",
        client_id="c1",
        chunk_size=4096,
        namespace=make_namespace(keys),
    )
    with pytest.raises(RollbackDetectedError):
        _pull_phase(
            tmp_path,
            cfg,
            keys,
            st,
            FakeClient(),  # type: ignore[arg-type]
            allow_conflict_copy=True,
            dry_run=False,
            verbose=False,
        )
