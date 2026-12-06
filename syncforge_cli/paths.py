import unicodedata

from syncforge_cli.errors import InvalidPathError

_WINDOWS_RESERVED = frozenset(
    {"CON", "PRN", "AUX", "NUL"}
    | {f"COM{i}" for i in range(1, 10)}
    | {f"LPT{i}" for i in range(1, 10)}
)
_WINDOWS_FORBIDDEN_CHARS = set('<>:"|?*')


def normalize_path(raw: str) -> str:
    """NFC-normalize and validate a relative file path (matching server rules)."""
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


def local_path_ok(rel: str) -> tuple[bool, str]:
    """Check whether a relative path can be safely materialized on Windows/POSIX."""
    try:
        normalized = normalize_path(rel)
    except InvalidPathError as exc:
        return False, str(exc)

    for seg in normalized.split("/"):
        if seg.endswith(".") or seg.endswith(" "):
            return False, f"Segment ends with dot or space: {seg!r}"
        if any(ch in _WINDOWS_FORBIDDEN_CHARS for ch in seg):
            return False, f"Segment contains forbidden character: {seg!r}"
        stem = seg.split(".", 1)[0].upper()
        if stem in _WINDOWS_RESERVED:
            return False, f"Segment uses Windows reserved device name: {seg!r}"

    return True, ""
