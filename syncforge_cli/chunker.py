from collections.abc import Iterator
from typing import BinaryIO


def iter_chunks(fileobj: BinaryIO, chunk_size: int) -> Iterator[bytes]:
    """Stream fixed-size chunks from a binary file object (empty file yields nothing)."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    while True:
        chunk = fileobj.read(chunk_size)
        if not chunk:
            break
        yield chunk
