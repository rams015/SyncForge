from collections.abc import Iterator
import fnmatch
import hashlib
import logging
import os
from pathlib import Path
import unicodedata

from syncforge_cli.state import StateEntry

logger = logging.getLogger(__name__)
_HASH_BUF_SIZE = 1024 * 1024


def load_ignore_patterns(root: Path) -> list[tuple[str, bool]]:
    """Load .syncforgeignore patterns as (pattern, dir_only) tuples."""
    ignore_file = root / ".syncforgeignore"
    if not ignore_file.is_file():
        return []
    patterns: list[tuple[str, bool]] = []
    for raw_line in ignore_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        dir_only = line.endswith("/")
        pat = line.rstrip("/")
        if pat:
            patterns.append((pat, dir_only))
    return patterns


def _is_ignored(rel_posix: str, name: str, is_dir: bool, patterns: list[tuple[str, bool]]) -> bool:
    for pat, dir_only in patterns:
        if dir_only and not is_dir:
            continue
        if fnmatch.fnmatch(rel_posix, pat) or fnmatch.fnmatch(name, pat):
            return True
    return False


def scan_tree(root: Path) -> Iterator[tuple[str, int, int]]:
    """Iteratively scan `root`, yielding (rel_posix_path, size, mtime_ns)."""
    root = Path(root)
    patterns = load_ignore_patterns(root)
    stack: list[tuple[Path, str]] = [(root, "")]

    while stack:
        current_dir, prefix = stack.pop()
        with os.scandir(current_dir) as it:
            entries = sorted(it, key=lambda e: e.name)
        for entry in entries:
            if entry.is_symlink():
                logger.warning("Skipping symlink: %s", entry.path)
                continue
            name = unicodedata.normalize("NFC", entry.name)
            rel = f"{prefix}/{name}" if prefix else name
            if name == ".syncforge":
                continue
            is_dir = entry.is_dir(follow_symlinks=False)
            if _is_ignored(rel, name, is_dir, patterns):
                continue
            if is_dir:
                stack.append((Path(entry.path), rel))
            elif entry.is_file(follow_symlinks=False):
                st = entry.stat(follow_symlinks=False)
                yield rel, int(st.st_size), int(st.st_mtime_ns)


def hash_file(
    file_path: Path,
    size: int,
    mtime_ns: int,
    state_entry: StateEntry | None = None,
) -> str:
    """Compute SHA-256 hex of `file_path`, reusing state cache when (size, mtime_ns) match."""
    if (
        state_entry is not None
        and state_entry.plaintext_sha256 is not None
        and state_entry.size == size
        and state_entry.mtime_ns == mtime_ns
    ):
        return state_entry.plaintext_sha256

    hasher = hashlib.sha256()
    with open(file_path, "rb") as f:
        while True:
            buf = f.read(_HASH_BUF_SIZE)
            if not buf:
                break
            hasher.update(buf)
    return hasher.hexdigest()
