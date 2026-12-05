from collections.abc import Iterable
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import tempfile
import time
from typing import BinaryIO

from syncforge.config import Settings

_SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")


class StorageError(Exception):
    """Base exception for content-addressed storage errors."""


class InvalidHashError(StorageError):
    """Raised when a SHA-256 digest is malformed."""


class BlobNotFoundError(StorageError):
    """Raised when a requested blob does not exist."""


class UploadTooLargeError(StorageError):
    """Raised when an upload exceeds the configured size limit."""


@dataclass(frozen=True)
class StoredBlob:
    """Metadata describing a stored content-addressed blob."""

    sha256: str
    size_bytes: int
    created: bool


def _fsync_dir(directory: Path) -> None:
    if os.name != "posix":
        return
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class BlobWriter:
    """Streaming writer that hashes content and atomically commits a blob."""

    def __init__(self, store: "BlobStore", tmp_dir: Path, max_upload_bytes: int) -> None:
        self._store = store
        self._max_upload_bytes = max_upload_bytes
        self._hasher = hashlib.sha256()
        self._size = 0
        self._finalized = False
        self._aborted = False
        tmp = tempfile.NamedTemporaryFile(
            mode="wb",
            dir=tmp_dir,
            prefix="upload-",
            suffix=".tmp",
            delete=False,
        )
        self._file: BinaryIO = tmp
        self._temp_path = Path(tmp.name)

    def __enter__(self) -> "BlobWriter":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        if not self._finalized:
            self.abort()

    def write(self, chunk: bytes) -> None:
        """Write a chunk of bytes, updating the SHA-256 digest and size check."""
        if self._finalized or self._aborted:
            raise StorageError("Cannot write to a closed BlobWriter")
        new_size = self._size + len(chunk)
        if new_size > self._max_upload_bytes:
            self.abort()
            raise UploadTooLargeError(
                f"Upload exceeds maximum allowed size of {self._max_upload_bytes} bytes"
            )
        try:
            self._file.write(chunk)
        except BaseException:
            self.abort()
            raise
        self._hasher.update(chunk)
        self._size = new_size

    def finalize(self) -> StoredBlob:
        """Flush, fsync, and atomically move the temp file into the blob store."""
        if self._finalized or self._aborted:
            raise StorageError("BlobWriter is already closed")
        try:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._file.close()

            digest = self._hasher.hexdigest()
            target = self._store.blob_path(digest)

            if self._target_matches(target):
                self._unlink_temp()
                self._finalized = True
                return StoredBlob(sha256=digest, size_bytes=self._size, created=False)

            target.parent.mkdir(parents=True, exist_ok=True)
            os.chmod(self._temp_path, 0o644)
            try:
                os.replace(self._temp_path, target)
            except OSError:
                if self._target_matches(target):
                    self._unlink_temp()
                    self._finalized = True
                    return StoredBlob(sha256=digest, size_bytes=self._size, created=False)
                raise

            _fsync_dir(target.parent)
            self._finalized = True
            return StoredBlob(sha256=digest, size_bytes=self._size, created=True)
        except BaseException:
            self.abort()
            raise

    def abort(self) -> None:
        """Close and delete the temporary file. Idempotent."""
        if self._aborted or self._finalized:
            return
        self._aborted = True
        try:
            if not self._file.closed:
                self._file.close()
        except OSError:
            pass
        self._unlink_temp()

    def _target_matches(self, target: Path) -> bool:
        try:
            return target.stat().st_size == self._size
        except FileNotFoundError:
            return False

    def _unlink_temp(self) -> None:
        try:
            self._temp_path.unlink()
        except FileNotFoundError:
            pass


class BlobStore:
    """Content-addressed filesystem blob store."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._settings.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._settings.tmp_dir.mkdir(parents=True, exist_ok=True)

    def blob_path(self, sha256: str) -> Path:
        """Validate a SHA-256 hex digest and return its storage path."""
        if not isinstance(sha256, str) or not _SHA256_RE.match(sha256):
            raise InvalidHashError(f"Invalid SHA-256 hex digest: {sha256!r}")
        return self._settings.blobs_dir / sha256[0:2] / sha256[2:4] / sha256

    def exists(self, sha256: str) -> bool:
        """Return True if a blob with the given SHA-256 digest exists."""
        return self.blob_path(sha256).is_file()

    def size(self, sha256: str) -> int:
        """Return the size in bytes of the stored blob."""
        path = self.blob_path(sha256)
        try:
            return path.stat().st_size
        except FileNotFoundError as exc:
            raise BlobNotFoundError(sha256) from exc

    def open(self, sha256: str) -> BinaryIO:
        """Open a stored blob for binary reading."""
        path = self.blob_path(sha256)
        try:
            return path.open("rb")
        except FileNotFoundError as exc:
            raise BlobNotFoundError(sha256) from exc

    def writer(self) -> BlobWriter:
        """Create a new BlobWriter for streaming an upload."""
        return BlobWriter(self, self._settings.tmp_dir, self._settings.max_upload_bytes)

    def put_stream(self, source: BinaryIO | Iterable[bytes]) -> StoredBlob:
        """Store content from a binary stream or iterable of byte chunks."""
        with self.writer() as writer:
            if hasattr(source, "read"):
                while True:
                    chunk = source.read(self._settings.chunk_size)  # type: ignore[union-attr]
                    if not chunk:
                        break
                    writer.write(chunk)
            else:
                for chunk in source:
                    writer.write(chunk)
            return writer.finalize()

    def put_bytes(self, data: bytes) -> StoredBlob:
        """Store raw bytes in the blob store."""
        with self.writer() as writer:
            writer.write(data)
            return writer.finalize()

    def cleanup_stale_tmp(self, max_age_seconds: int = 86400) -> int:
        """Delete temporary files older than max_age_seconds and return count removed."""
        cutoff = time.time() - max_age_seconds
        removed = 0
        for entry in self._settings.tmp_dir.iterdir():
            try:
                if not entry.is_file():
                    continue
                if entry.stat().st_mtime < cutoff:
                    entry.unlink()
                    removed += 1
            except FileNotFoundError:
                continue
        return removed
