import re
import unicodedata

_NAMESPACE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}\Z")


class InvalidPathError(ValueError):
    """Raised when a file path or namespace violates normalization/validation rules."""


def normalize_path(raw: str) -> str:
    """NFC-normalize and validate a relative file path."""
    if not isinstance(raw, str):
        raise InvalidPathError("Path must be a string")

    normalized = unicodedata.normalize("NFC", raw)
    if not normalized:
        raise InvalidPathError("Path must not be empty")
    if len(normalized) > 1024:
        raise InvalidPathError("Path exceeds maximum length of 1024 characters")
    if normalized.startswith("/"):
        raise InvalidPathError("Path must not start with '/'")
    if normalized.endswith("/"):
        raise InvalidPathError("Path must not end with '/'")
    if "\\" in normalized:
        raise InvalidPathError("Path must not contain backslashes")

    for ch in normalized:
        code = ord(ch)
        if code < 32 or code == 127:
            raise InvalidPathError("Path must not contain control characters")

    segments = normalized.split("/")
    for seg in segments:
        if not seg:
            raise InvalidPathError("Path must not contain empty segments")
        if seg in (".", ".."):
            raise InvalidPathError("Path must not contain '.' or '..' segments")

    return normalized


def validate_namespace(ns: str) -> str:
    """Validate a sync namespace identifier."""
    if not isinstance(ns, str) or not _NAMESPACE_RE.match(ns):
        raise InvalidPathError(f"Invalid namespace: {ns!r}")
    return ns
