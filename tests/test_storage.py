from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import os
from pathlib import Path
import time

import pytest

from syncforge.config import Settings
from syncforge.storage import (
    BlobNotFoundError,
    BlobStore,
    InvalidHashError,
    StorageError,
    UploadTooLargeError,
)


def _make_settings(tmp_path: Path, **kwargs: object) -> Settings:
    defaults: dict[str, object] = {
        "data_dir": tmp_path / "data",
        "chunk_size": 64 * 1024,
    }
    defaults.update(kwargs)
    return Settings(**defaults)  # type: ignore[arg-type]


def _all_blob_files(settings: Settings) -> list[Path]:
    return [p for p in settings.blobs_dir.rglob("*") if p.is_file()]


def _all_tmp_files(settings: Settings) -> list[Path]:
    return list(settings.tmp_dir.iterdir())


def test_hash_correctness_bytes_and_stream(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    data1 = b"syncforge-bytes-payload-" * 5000
    expected1 = hashlib.sha256(data1).hexdigest()
    res1 = store.put_bytes(data1)
    assert res1.sha256 == expected1
    assert res1.size_bytes == len(data1)
    assert res1.created is True

    data2 = b"syncforge-stream-payload-" * 5000
    expected2 = hashlib.sha256(data2).hexdigest()
    res2 = store.put_stream(io.BytesIO(data2))
    assert res2.sha256 == expected2
    assert res2.size_bytes == len(data2)
    assert res2.created is True
    assert _all_tmp_files(settings) == []


def test_multi_chunk_uneven_stream(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    payload = os.urandom(5 * 1024 * 1024 + 123)
    expected_sha = hashlib.sha256(payload).hexdigest()

    def chunk_gen():
        sizes = [1, 7, 1024, 65537, 131072, 17, 50000]
        offset = 0
        idx = 0
        while offset < len(payload):
            step = sizes[idx % len(sizes)]
            yield payload[offset : offset + step]
            offset += step
            idx += 1

    res = store.put_stream(chunk_gen())
    assert res.sha256 == expected_sha
    assert res.size_bytes == len(payload)
    assert res.created is True
    assert _all_tmp_files(settings) == []

    with store.open(expected_sha) as f:
        assert f.read() == payload


def test_empty_file(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    empty_sha = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    res = store.put_bytes(b"")
    assert res.sha256 == empty_sha
    assert res.size_bytes == 0
    assert res.created is True
    assert store.exists(empty_sha)
    assert store.size(empty_sha) == 0
    with store.open(empty_sha) as f:
        assert f.read() == b""
    assert _all_tmp_files(settings) == []


def test_dedup_preserves_existing_blob(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)
    data = b"duplicate content" * 1000

    first = store.put_bytes(data)
    assert first.created is True
    blob_file = store.blob_path(first.sha256)
    stat_before = blob_file.stat()

    second = store.put_bytes(data)
    assert second.sha256 == first.sha256
    assert second.size_bytes == len(data)
    assert second.created is False

    stat_after = blob_file.stat()
    assert stat_after.st_ino == stat_before.st_ino
    assert stat_after.st_mtime_ns == stat_before.st_mtime_ns
    assert len(_all_blob_files(settings)) == 1
    assert _all_tmp_files(settings) == []


def test_dedup_repair_truncated_blob(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)
    data = b"repairable-blob-content" * 200

    first = store.put_bytes(data)
    blob_file = store.blob_path(first.sha256)
    blob_file.write_bytes(data[:10])
    assert blob_file.stat().st_size == 10

    repaired = store.put_bytes(data)
    assert repaired.sha256 == first.sha256
    assert repaired.size_bytes == len(data)
    assert repaired.created is True
    assert blob_file.read_bytes() == data
    assert _all_tmp_files(settings) == []


def test_failure_mid_stream_cleans_up(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    def failing_gen():
        yield b"partial-chunk-1"
        yield b"partial-chunk-2"
        raise RuntimeError("stream interrupted")

    with pytest.raises(RuntimeError, match="stream interrupted"):
        store.put_stream(failing_gen())

    assert _all_blob_files(settings) == []
    assert _all_tmp_files(settings) == []


def test_os_replace_failure_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    def fail_replace(src: object, dst: object) -> None:
        raise OSError("simulated replace failure")

    monkeypatch.setattr("syncforge.storage.os.replace", fail_replace)

    with pytest.raises(OSError, match="simulated replace failure"):
        store.put_bytes(b"cannot replace")

    assert _all_blob_files(settings) == []
    assert _all_tmp_files(settings) == []


def test_size_limit_enforced(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, max_upload_bytes=1000)
    store = BlobStore(settings)

    with pytest.raises(UploadTooLargeError):
        store.put_bytes(b"x" * 2000)

    assert _all_blob_files(settings) == []
    assert _all_tmp_files(settings) == []

    exact = store.put_bytes(b"y" * 1000)
    assert exact.size_bytes == 1000
    assert exact.created is True
    assert len(_all_blob_files(settings)) == 1
    assert _all_tmp_files(settings) == []


def test_concurrent_same_content(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)
    payload = os.urandom(1024 * 1024)
    expected_sha = hashlib.sha256(payload).hexdigest()

    def worker(_: int):
        return store.put_bytes(payload)

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(worker, range(16)))

    assert all(r.sha256 == expected_sha for r in results)
    assert all(r.size_bytes == len(payload) for r in results)
    assert any(r.created for r in results)
    assert len(_all_blob_files(settings)) == 1
    assert _all_tmp_files(settings) == []


def test_concurrent_different_content(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)
    payloads = [f"worker-{i}-".encode() + os.urandom(4096) for i in range(16)]

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(store.put_bytes, payloads))

    assert len({r.sha256 for r in results}) == 16
    assert len(_all_blob_files(settings)) == 16
    assert _all_tmp_files(settings) == []
    for payload, res in zip(payloads, results):
        assert res.created is True
        with store.open(res.sha256) as f:
            assert f.read() == payload


@pytest.mark.parametrize(
    "bad_hash",
    [
        "../../etc/passwd",
        "A" * 64,
        "a" * 63,
        "a" * 65,
        "",
        "g" * 64,
        ("a" * 64) + "\n",
    ],
)
def test_invalid_hashes_rejected(tmp_path: Path, bad_hash: str) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    with pytest.raises(InvalidHashError):
        store.blob_path(bad_hash)
    with pytest.raises(InvalidHashError):
        store.exists(bad_hash)
    with pytest.raises(InvalidHashError):
        store.open(bad_hash)


def test_missing_blob_raises(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)
    absent_sha = "0" * 64

    assert store.exists(absent_sha) is False
    with pytest.raises(BlobNotFoundError):
        store.size(absent_sha)
    with pytest.raises(BlobNotFoundError):
        store.open(absent_sha)


def test_cleanup_stale_tmp(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    old_file = settings.tmp_dir / "stale.tmp"
    fresh_file = settings.tmp_dir / "fresh.tmp"
    old_file.write_bytes(b"old")
    fresh_file.write_bytes(b"fresh")

    past = time.time() - 7200
    os.utime(old_file, (past, past))

    removed = store.cleanup_stale_tmp(max_age_seconds=3600)
    assert removed == 1
    assert not old_file.exists()
    assert fresh_file.exists()


def test_writer_context_manager_aborts_if_not_finalized(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    with store.writer() as writer:
        writer.write(b"unfinalized-data")
        assert len(_all_tmp_files(settings)) == 1

    assert _all_tmp_files(settings) == []
    assert _all_blob_files(settings) == []


def test_write_after_finalize_raises(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BlobStore(settings)

    writer = store.writer()
    writer.write(b"hello")
    res = writer.finalize()
    assert res.created is True

    with pytest.raises(StorageError):
        writer.write(b"more")
    with pytest.raises(StorageError):
        writer.finalize()
