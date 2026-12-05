from dataclasses import dataclass
import os
from pathlib import Path

DEFAULT_DATA_DIR = Path("./data")
DEFAULT_MAX_UPLOAD_BYTES = 5 * 1024 * 1024 * 1024  # 5 GiB
DEFAULT_CHUNK_SIZE = 1024 * 1024  # 1 MiB


@dataclass(frozen=True)
class Settings:
    """Runtime configuration for SyncForge storage."""

    data_dir: Path = DEFAULT_DATA_DIR
    max_upload_bytes: int = DEFAULT_MAX_UPLOAD_BYTES
    chunk_size: int = DEFAULT_CHUNK_SIZE

    def __post_init__(self) -> None:
        if not isinstance(self.data_dir, Path):
            object.__setattr__(self, "data_dir", Path(self.data_dir))
        if self.max_upload_bytes <= 0:
            raise ValueError("max_upload_bytes must be greater than 0")
        if self.chunk_size <= 0:
            raise ValueError("chunk_size must be greater than 0")

    @property
    def blobs_dir(self) -> Path:
        return self.data_dir / "blobs"

    @property
    def tmp_dir(self) -> Path:
        return self.data_dir / "tmp"


def get_settings() -> Settings:
    """Build Settings from the current environment variables."""
    data_dir = Path(os.environ.get("SYNCFORGE_DATA_DIR", str(DEFAULT_DATA_DIR)))
    max_upload_bytes = int(
        os.environ.get("SYNCFORGE_MAX_UPLOAD_BYTES", str(DEFAULT_MAX_UPLOAD_BYTES))
    )
    chunk_size = int(os.environ.get("SYNCFORGE_CHUNK_SIZE", str(DEFAULT_CHUNK_SIZE)))
    return Settings(
        data_dir=data_dir,
        max_upload_bytes=max_upload_bytes,
        chunk_size=chunk_size,
    )
