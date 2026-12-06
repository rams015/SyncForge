import hashlib
import hmac
import json
import os
import random

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
import pytest

from syncforge_cli.crypto import (
    HEADER,
    blob_id,
    decrypt_chunk,
    decrypt_manifest,
    derive_keys,
    encrypt_chunk,
    encrypt_manifest,
    make_namespace,
    make_path_id,
)
from syncforge_cli.errors import (
    DecryptionError,
    ManifestError,
    UnsupportedFormatError,
)


def _keys(seed: int = 0):
    rng = random.Random(seed)
    return derive_keys(bytes(rng.randrange(256) for _ in range(32)))


def test_round_trip_sizes() -> None:
    keys = _keys(1)
    rng = random.Random(99)
    sizes = [0, 1, 15, 16, 17, 255, 4096, 4 * 1024 * 1024 - 1, 4 * 1024 * 1024]
    sizes.extend(rng.randint(0, 65536) for _ in range(50))

    for sz in sizes:
        pt = rng.randbytes(sz)
        blob = encrypt_chunk(keys, pt)
        assert decrypt_chunk(keys, blob) == pt


def test_determinism_and_blob_id() -> None:
    k1 = _keys(1)
    k2 = _keys(2)
    pt = b"deterministic chunk content" * 50

    b1 = encrypt_chunk(k1, pt)
    b1_again = encrypt_chunk(k1, pt)
    b2 = encrypt_chunk(k2, pt)

    assert b1 == b1_again
    assert b1 != b2
    assert blob_id(b1) == hashlib.sha256(b1).hexdigest()


def test_tamper_matrix() -> None:
    keys = _keys(3)
    other_keys = _keys(4)
    pt = b"sensitive-payload-" * 20
    blob = encrypt_chunk(keys, pt)

    # Flip byte in version (0), alg (1), nonce (2..13), ciphertext (14..-17), tag (-16..-1)
    for idx in [0, 1, 2, 7, 13, 14, len(blob) // 2, len(blob) - 17, len(blob) - 16, len(blob) - 1]:
        mutated = bytearray(blob)
        mutated[idx] ^= 0x01
        exc_type = UnsupportedFormatError if idx in (0, 1) else DecryptionError
        with pytest.raises(exc_type):
            decrypt_chunk(keys, bytes(mutated))

    # Truncations
    for cut in [0, 1, 2, 14, len(blob) - 17, len(blob) - 1]:
        with pytest.raises(DecryptionError):
            decrypt_chunk(keys, blob[:cut])

    # Append byte
    with pytest.raises(DecryptionError):
        decrypt_chunk(keys, blob + b"\x00")

    # Wrong key
    with pytest.raises(DecryptionError):
        decrypt_chunk(other_keys, blob)


def test_nonce_swap_rejected() -> None:
    keys = _keys(5)
    b1 = encrypt_chunk(keys, b"chunk-alpha")
    b2 = encrypt_chunk(keys, b"chunk-beta")

    swapped = b2[:2] + b1[2:14] + b2[14:]
    with pytest.raises(DecryptionError):
        decrypt_chunk(keys, swapped)


def test_manifest_round_trip_aad_and_validation() -> None:
    keys = _keys(6)
    pid = make_path_id(keys, "docs/report.txt")
    other_pid = make_path_id(keys, "docs/other.txt")
    pt = b"manifest-backed-data"
    chunk = encrypt_chunk(keys, pt)
    cid = blob_id(chunk)

    manifest = {
        "v": 1,
        "path": "docs/report.txt",
        "size": len(pt),
        "mtime_ns": 1700000000000000000,
        "plaintext_sha256": hashlib.sha256(pt).hexdigest(),
        "chunk_size": 4 * 1024 * 1024,
        "chunks": [{"id": cid, "len": len(pt)}],
    }

    m1 = encrypt_manifest(keys, pid, manifest)
    m2 = encrypt_manifest(keys, pid, manifest)
    assert m1 != m2  # Random nonce
    assert decrypt_manifest(keys, pid, m1) == manifest

    with pytest.raises(DecryptionError):
        decrypt_manifest(keys, other_pid, m1)

    # Empty file manifest
    empty_m = {
        "v": 1,
        "path": "empty.txt",
        "size": 0,
        "mtime_ns": 0,
        "plaintext_sha256": hashlib.sha256(b"").hexdigest(),
        "chunk_size": 4096,
        "chunks": [],
    }
    assert decrypt_manifest(keys, pid, encrypt_manifest(keys, pid, empty_m)) == empty_m

    # Bypass encrypt_manifest validation to test decrypt_manifest strictness
    bad_variants = [
        {**manifest, "v": 2},
        {**manifest, "size": len(pt) + 1},
        {**manifest, "plaintext_sha256": "not-hex"},
        {**manifest, "extra": 123},
        {**empty_m, "chunks": [{"id": cid, "len": 1}]},
    ]
    for bad in bad_variants:
        nonce = os.urandom(12)
        aad = b"sf1|manifest|" + HEADER + pid.encode("utf-8")
        ct = ChaCha20Poly1305(keys.manifest_enc).encrypt(
            nonce, json.dumps(bad).encode("utf-8"), aad
        )
        with pytest.raises(ManifestError):
            decrypt_manifest(keys, pid, HEADER + nonce + ct)


def test_path_id_and_namespace() -> None:
    k1 = _keys(7)
    k2 = _keys(8)

    p_nfc = make_path_id(k1, "caf\u00e9.txt")
    p_nfd = make_path_id(k1, "cafe\u0301.txt")
    assert p_nfc == p_nfd
    assert len(p_nfc) == 64
    assert p_nfc != make_path_id(k2, "caf\u00e9.txt")
    assert p_nfc != make_path_id(k1, "other.txt")

    ns = make_namespace(k1)
    assert ns.startswith("v")
    assert len(ns) == 33
    assert ns != make_namespace(k2)


def test_subkey_separation_and_length_validation() -> None:
    k1 = _keys(9)
    k2 = _keys(10)
    subkeys = [k1.chunk_enc, k1.chunk_siv, k1.manifest_enc, k1.path_id, k1.namespace]
    assert all(len(s) == 32 for s in subkeys)
    assert len(set(subkeys)) == 5
    assert k1.chunk_enc != k2.chunk_enc

    for bad_len in (0, 16, 31, 33, 64):
        with pytest.raises(ValueError):
            derive_keys(b"\x00" * bad_len)


def test_independent_verification_of_wire_layout() -> None:
    vault_key = bytes(range(32))
    keys = derive_keys(vault_key)
    pt = b"independent verification payload"
    blob = encrypt_chunk(keys, pt)

    # Parse manually without crypto.py decrypt
    assert blob[0:2] == b"\x01\x01"
    nonce = blob[2:14]
    ct = blob[14:]

    chunk_enc = HKDF(
        algorithm=hashes.SHA256(), length=32, salt=b"syncforge-v1", info=b"sf1/chunk-enc"
    ).derive(vault_key)
    chunk_siv = HKDF(
        algorithm=hashes.SHA256(), length=32, salt=b"syncforge-v1", info=b"sf1/chunk-siv"
    ).derive(vault_key)

    expected_nonce = hmac.new(chunk_siv, pt, hashlib.sha256).digest()[:12]
    assert nonce == expected_nonce
    decrypted = ChaCha20Poly1305(chunk_enc).decrypt(nonce, ct, b"sf1|chunk|\x01\x01")
    assert decrypted == pt


def test_known_answer_regression() -> None:
    keys = derive_keys(bytes(range(32)))
    pt = b"SyncForge-KAT-100!" * 5 + b"0123456789"
    expected_hex = (
        "01019f531bb8bc29bb1599782f699268849c30ec4e9af368b9a3ce74ce4836c0"
        "6f8516812ad12312bd9a3aa00f8dd5b17f30e1629158a32bffc4ffafdca5e503"
        "49add9f014e27ce95057960f3aade560831c03caa6d1154eb8563ab136576d0a"
        "ea3f344557a22cbaadea7cdd9a5a1f587754cbc2955d9a811a111e885bbf1d41"
        "b53a"
    )
    assert encrypt_chunk(keys, pt).hex() == expected_hex


def test_no_plaintext_or_key_leakage() -> None:
    vault_key = bytes(range(32))
    keys = derive_keys(vault_key)
    distinctive = b"DISTINCTIVE_SECRET_64_BYTE_PLAINTEXT_MARKER_0123456789ABCDEF____"
    assert len(distinctive) == 64

    blob = encrypt_chunk(keys, distinctive)
    assert distinctive not in blob

    rep = repr(keys) + str(keys)
    for sub in (vault_key, keys.chunk_enc, keys.chunk_siv, keys.manifest_enc, keys.path_id, keys.namespace):
        assert sub.hex() not in rep
