from dataclasses import dataclass
import hashlib
import hmac
import json
import os
import re
from typing import Any
import unicodedata

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from syncforge_cli.errors import (
    DecryptionError,
    ManifestError,
    UnsupportedFormatError,
)

FORMAT_VERSION = 1
ALG_CHACHA20POLY1305 = 1
HEADER = bytes([FORMAT_VERSION, ALG_CHACHA20POLY1305])
DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024

_HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")
_MIN_BLOB_LEN = len(HEADER) + 12 + 16
_MANIFEST_KEYS = frozenset(
    {"v", "path", "size", "mtime_ns", "plaintext_sha256", "chunk_size", "chunks"}
)


@dataclass(frozen=True)
class VaultKeys:
    """Subkeys derived from a 32-byte vault key."""

    chunk_enc: bytes
    chunk_siv: bytes
    manifest_enc: bytes
    path_id: bytes
    namespace: bytes

    def __repr__(self) -> str:
        return "VaultKeys(<redacted>)"

    def __str__(self) -> str:
        return "VaultKeys(<redacted>)"


def _hkdf_derive(vault_key: bytes, label: bytes) -> bytes:
    return HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=b"syncforge-v1",
        info=b"sf1/" + label,
    ).derive(vault_key)


def derive_keys(vault_key: bytes) -> VaultKeys:
    """Derive 5 domain-separated 32-byte subkeys from a 32-byte vault key."""
    if not isinstance(vault_key, (bytes, bytearray)) or len(vault_key) != 32:
        raise ValueError("vault_key must be exactly 32 bytes")
    vk = bytes(vault_key)
    return VaultKeys(
        chunk_enc=_hkdf_derive(vk, b"chunk-enc"),
        chunk_siv=_hkdf_derive(vk, b"chunk-siv"),
        manifest_enc=_hkdf_derive(vk, b"manifest-enc"),
        path_id=_hkdf_derive(vk, b"path-id"),
        namespace=_hkdf_derive(vk, b"namespace"),
    )


def encrypt_chunk(keys: VaultKeys, plaintext: bytes) -> bytes:
    """Deterministically encrypt a chunk using vault-keyed SIV + ChaCha20-Poly1305."""
    nonce = hmac.new(keys.chunk_siv, plaintext, hashlib.sha256).digest()[:12]
    ct = ChaCha20Poly1305(keys.chunk_enc).encrypt(nonce, plaintext, b"sf1|chunk|" + HEADER)
    return HEADER + nonce + ct


def decrypt_chunk(keys: VaultKeys, blob: bytes) -> bytes:
    """Decrypt and verify both AEAD tag and SIV nonce of a chunk blob."""
    if len(blob) >= 2 and blob[:2] != HEADER:
        raise UnsupportedFormatError(f"Unsupported chunk header: {blob[:2]!r}")
    if len(blob) < _MIN_BLOB_LEN:
        raise DecryptionError("Chunk blob is truncated")

    nonce = blob[2:14]
    ct = blob[14:]
    try:
        plaintext = ChaCha20Poly1305(keys.chunk_enc).decrypt(
            nonce, ct, b"sf1|chunk|" + HEADER
        )
    except InvalidTag as exc:
        raise DecryptionError("Chunk AEAD authentication failed") from exc

    expected_nonce = hmac.new(keys.chunk_siv, plaintext, hashlib.sha256).digest()[:12]
    if not hmac.compare_digest(nonce, expected_nonce):
        raise DecryptionError("Chunk SIV verification failed")
    return plaintext


def blob_id(blob: bytes) -> str:
    """Compute the content-addressed server blob ID (SHA-256 hex)."""
    return hashlib.sha256(blob).hexdigest()


def validate_manifest(manifest: Any) -> dict[str, Any]:
    """Strictly validate a decrypted file manifest dict."""
    if not isinstance(manifest, dict) or set(manifest.keys()) != _MANIFEST_KEYS:
        raise ManifestError("Invalid manifest keys")
    if type(manifest["v"]) is not int or manifest["v"] != 1:
        raise ManifestError(f"Unsupported manifest version: {manifest['v']!r}")
    if not isinstance(manifest["path"], str) or not manifest["path"]:
        raise ManifestError("Invalid manifest path")
    size = manifest["size"]
    if type(size) is not int or size < 0:
        raise ManifestError("Invalid manifest size")
    mtime_ns = manifest["mtime_ns"]
    if type(mtime_ns) is not int or mtime_ns < 0:
        raise ManifestError("Invalid manifest mtime_ns")
    pt_sha = manifest["plaintext_sha256"]
    if not isinstance(pt_sha, str) or not _HEX64_RE.match(pt_sha):
        raise ManifestError("Invalid manifest plaintext_sha256")
    chunk_size = manifest["chunk_size"]
    if type(chunk_size) is not int or chunk_size <= 0:
        raise ManifestError("Invalid manifest chunk_size")

    chunks = manifest["chunks"]
    if not isinstance(chunks, list):
        raise ManifestError("Manifest chunks must be a list")
    if size == 0 and chunks != []:
        raise ManifestError("Empty file manifest must have chunks=[]")

    total = 0
    for item in chunks:
        if not isinstance(item, dict) or set(item.keys()) != {"id", "len"}:
            raise ManifestError("Invalid chunk entry in manifest")
        cid = item["id"]
        clen = item["len"]
        if not isinstance(cid, str) or not _HEX64_RE.match(cid):
            raise ManifestError("Invalid chunk id in manifest")
        if type(clen) is not int or clen <= 0:
            raise ManifestError("Invalid chunk len in manifest")
        total += clen

    if total != size:
        raise ManifestError(f"Manifest chunk lengths sum ({total}) != size ({size})")
    return manifest


def encrypt_manifest(keys: VaultKeys, path_id: str, manifest: dict[str, Any]) -> bytes:
    """Encrypt a manifest dict with a random nonce and path_id AAD binding."""
    validate_manifest(manifest)
    payload = json.dumps(
        manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    nonce = os.urandom(12)
    aad = b"sf1|manifest|" + HEADER + path_id.encode("utf-8")
    ct = ChaCha20Poly1305(keys.manifest_enc).encrypt(nonce, payload, aad)
    return HEADER + nonce + ct


def decrypt_manifest(keys: VaultKeys, path_id: str, blob: bytes) -> dict[str, Any]:
    """Decrypt and validate a manifest blob bound to path_id."""
    if len(blob) >= 2 and blob[:2] != HEADER:
        raise UnsupportedFormatError(f"Unsupported manifest header: {blob[:2]!r}")
    if len(blob) < _MIN_BLOB_LEN:
        raise DecryptionError("Manifest blob is truncated")

    nonce = blob[2:14]
    ct = blob[14:]
    aad = b"sf1|manifest|" + HEADER + path_id.encode("utf-8")
    try:
        payload = ChaCha20Poly1305(keys.manifest_enc).decrypt(nonce, ct, aad)
    except InvalidTag as exc:
        raise DecryptionError("Manifest AEAD authentication failed") from exc

    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestError("Manifest payload is not valid UTF-8 JSON") from exc

    return validate_manifest(data)


def make_path_id(keys: VaultKeys, rel_path: str) -> str:
    """Compute the deterministic 64-hex path identifier for an NFC-normalized path."""
    nfc = unicodedata.normalize("NFC", rel_path)
    return hmac.new(keys.path_id, nfc.encode("utf-8"), hashlib.sha256).hexdigest()


def make_namespace(keys: VaultKeys) -> str:
    """Compute the server-compatible opaque namespace identifier for a vault."""
    digest = hmac.new(keys.namespace, b"namespace", hashlib.sha256).hexdigest()
    return "v" + digest[:32]
