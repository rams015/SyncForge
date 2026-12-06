"""Exceptions for the SyncForge E2EE CLI client."""


class SyncForgeCLIError(Exception):
    """Base exception for all SyncForge CLI errors."""


class CryptoError(SyncForgeCLIError):
    """Base exception for cryptographic failures."""


class DecryptionError(CryptoError):
    """Raised when ciphertext authentication or SIV verification fails."""


class UnsupportedFormatError(CryptoError):
    """Raised when a blob header specifies an unsupported version or algorithm."""


class ManifestError(CryptoError):
    """Raised when a decrypted manifest fails schema or binding validation."""


class WrongPassphraseError(SyncForgeCLIError):
    """Raised when a passphrase fails to unwrap the vault keyfile."""


class VaultError(SyncForgeCLIError):
    """Raised when a vault/keyfile is missing, malformed, or invalid."""


class InvalidPathError(SyncForgeCLIError, ValueError):
    """Raised when a path violates normalization rules."""


class ServerError(SyncForgeCLIError):
    """Raised when the SyncForge server returns an unexpected error response."""

    def __init__(self, code: str, message: str, status_code: int = 0) -> None:
        self.code = code
        self.message = message
        self.status_code = status_code
        super().__init__(f"{code}: {message}")


class ResyncRequired(SyncForgeCLIError):
    """Raised when the server returns HTTP 410 resync_required."""


class HashMismatchError(SyncForgeCLIError):
    """Raised when a downloaded blob does not match its requested SHA-256."""


class RollbackDetectedError(SyncForgeCLIError):
    """Raised when the server reports a version lower than local base_version."""
