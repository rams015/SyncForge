import hashlib
import io
import os
from pathlib import Path

import pytest

from syncforge.paths import InvalidPathError as ServerInvalidPathError
from syncforge.paths import normalize_path as server_normalize_path
from syncforge_cli.chunker import iter_chunks
from syncforge_cli.errors import InvalidPathError as CliInvalidPathError
from syncforge_cli.paths import local_path_ok, normalize_path as cli_normalize_path
from syncforge_cli.scanner import hash_file, scan_tree
from syncforge_cli.state import StateEntry, StateStore


@pytest.mark.parametrize(
    "raw",
    [
        "a.txt",
        "dir/sub/file.txt",
        "caf\u00e9.txt",
        "cafe\u0301.txt",
        "",
        "/leading",
        "trailing/",
        "a\\b",
        "a//b",
        ".",
        "..",
        "a/../b",
        "a/./b",
        "a\x00b",
        "a\nb",
        "x" * 1025,
    ],
)
def test_normalize_path_matches_server(raw: str) -> None:
    try:
        s_res = server_normalize_path(raw)
        s_err = False
    except ServerInvalidPathError:
        s_res = None
        s_err = True

    try:
        c_res = cli_normalize_path(raw)
        c_err = False
    except CliInvalidPathError:
        c_res = None
        c_err = True

    assert c_err == s_err
    assert c_res == s_res


@pytest.mark.parametrize(
    "path,expected_ok",
    [
        ("docs/readme.txt", True),
        ("CON", False),
        ("dir/nul.txt", False),
        ("COM1", False),
        ("lpt9.log", False),
        ("trailing.", False),
        ("trailing ", False),
        ("bad:name.txt", False),
        ("bad*name.txt", False),
        ("bad?name.txt", False),
    ],
)
def test_local_path_ok(path: str, expected_ok: bool) -> None:
    ok, _ = local_path_ok(path)
    assert ok is expected_ok


def test_iter_chunks_boundaries() -> None:
    chunk_size = 64
    for total in [0, 1, chunk_size - 1, chunk_size, chunk_size + 1, 3 * chunk_size]:
        data = os.urandom(total)
        chunks = list(iter_chunks(io.BytesIO(data), chunk_size))
        if total == 0:
            assert chunks == []
        else:
            assert b"".join(chunks) == data
            assert all(len(c) <= chunk_size for c in chunks)


def test_state_store_crud(tmp_path: Path) -> None:
    st = StateStore(tmp_path / ".syncforge" / "state.db")
    assert st.get_last_seq() == 0
    st.set_last_seq(42)
    assert st.get_last_seq() == 42

    e = StateEntry(
        path="a/b.txt",
        path_id="1" * 64,
        base_version=1,
        plaintext_sha256="2" * 64,
        size=10,
        mtime_ns=123456,
    )
    st.upsert_entry(e)
    assert st.get_entry("a/b.txt") == e
    assert st.list_entries() == [e]

    st.add_skipped("3" * 64, "CON", "Windows reserved name")
    assert len(st.list_skipped()) == 1
    st.clear_skipped("3" * 64)
    assert st.list_skipped() == []
    st.delete_entry("a/b.txt")
    assert st.get_entry("a/b.txt") is None


def test_scanner_ignore_symlink_and_hash_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / ".syncforge").mkdir()
    (tmp_path / ".syncforge" / "config.json").write_text("{}", encoding="utf-8")
    (tmp_path / ".syncforgeignore").write_text(
        "# comment\n*.tmp\nbuild/\ndocs/secret.txt\n",
        encoding="utf-8",
    )
    (tmp_path / "build").mkdir()
    (tmp_path / "build" / "out.o").write_bytes(b"ignored-dir")
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "secret.txt").write_bytes(b"ignored-rel")
    (tmp_path / "docs" / "keep.txt").write_bytes(b"keep-me")
    (tmp_path / "junk.tmp").write_bytes(b"ignored-ext")
    (tmp_path / "root.txt").write_bytes(b"root-data")

    # Symlink test (best-effort on Windows if privilege is unavailable)
    try:
        os.symlink(tmp_path / "root.txt", tmp_path / "link.txt")
    except OSError:
        pass

    found = {rel: (sz, mtime) for rel, sz, mtime in scan_tree(tmp_path)}
    assert set(found.keys()) == {".syncforgeignore", "docs/keep.txt", "root.txt"}

    # Hash cache hit vs miss
    root_file = tmp_path / "root.txt"
    sz, mtime = found["root.txt"]
    real_sha = hashlib.sha256(b"root-data").hexdigest()
    assert hash_file(root_file, sz, mtime) == real_sha

    cached_entry = StateEntry(
        path="root.txt",
        path_id="a" * 64,
        base_version=1,
        plaintext_sha256="f" * 64,  # sentinel to prove cache is used
        size=sz,
        mtime_ns=mtime,
    )
    assert hash_file(root_file, sz, mtime, state_entry=cached_entry) == "f" * 64
    assert hash_file(root_file, sz + 1, mtime, state_entry=cached_entry) == real_sha
