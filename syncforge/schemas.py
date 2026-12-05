from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class CommitFileRequest(BaseModel):
    """Request body for committing a file put or delete."""

    model_config = ConfigDict(extra="forbid")

    op: Literal["put", "delete"]
    base_version: int = Field(ge=0)
    blob_sha256: Sha256 | None = None
    size_bytes: int | None = Field(default=None, ge=0)
    client_id: str = Field(min_length=1, max_length=64)

    @model_validator(mode="after")
    def _validate_op_fields(self) -> "CommitFileRequest":
        if self.op == "put":
            if self.blob_sha256 is None or self.size_bytes is None:
                raise ValueError("op='put' requires both blob_sha256 and size_bytes")
        elif self.op == "delete":
            if self.blob_sha256 is not None or self.size_bytes is not None:
                raise ValueError("op='delete' forbids blob_sha256 and size_bytes")
        return self


class FileState(BaseModel):
    """Current or historical state of a file in a namespace."""

    path: str
    version: int
    blob_sha256: str | None
    size_bytes: int
    deleted: bool
    seq: int
    updated_at: str


class CommitResponse(BaseModel):
    """Response payload for a file commit operation."""

    file: FileState
    applied: bool
    replayed: bool = False


class VersionInfo(BaseModel):
    """Single version entry in a file's history."""

    version: int
    op: Literal["put", "delete"]
    blob_sha256: str | None
    size_bytes: int
    seq: int
    created_by: str
    created_at: str


class VersionListResponse(BaseModel):
    """Paginated version history for a file path."""

    path: str
    versions: list[VersionInfo]


class ErrorResponse(BaseModel):
    """Standardized error envelope."""

    error: dict[str, Any]
