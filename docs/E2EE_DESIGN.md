# SyncForge End-to-End Encryption (E2EE) Design

## Goals and Non-Goals

### Goals
- **Server blindness**: The SyncForge server never sees plaintext file contents, file names, directory paths, or plaintext SHA-256 hashes.
- **Within-vault deduplication**: Identical chunks across files and versions within the same vault produce identical encrypted blobs so the server stores them once.
- **Streaming & low memory**: Files are chunked and encrypted/decrypted sequentially with $O(\text{chunk\_size})$ memory.
- **Integrity & binding**: Every chunk, manifest, and keyfile is authenticated with ChaCha20-Poly1305; manifests are bound to their opaque `path_id` via AAD.

### Non-Goals
- Cross-vault deduplication (intentionally avoided to prevent convergent encryption attacks).
- Multi-user sharing or asymmetric key exchange.
- Server-enforced user authentication/authorization (planned for a future milestone).

## Key Hierarchy

A 32-byte random `vault_key` is generated at `syncforge init` and wrapped in `.syncforge/keyfile.json`. Five domain-separated 32-byte subkeys are derived using **HKDF-SHA256** (`salt = b"syncforge-v1"`):

| Subkey | HKDF `info` | Purpose |
|---|---|---|
| `chunk_enc` | `b"sf1/chunk-enc"` | ChaCha20-Poly1305 key for encrypting file chunks |
| `chunk_siv` | `b"sf1/chunk-siv"` | HMAC-SHA256 key for deterministic SIV chunk nonces |
| `manifest_enc` | `b"sf1/manifest-enc"` | ChaCha20-Poly1305 key for encrypting file manifests |
| `path_id` | `b"sf1/path-id"` | HMAC-SHA256 key for mapping NFC relative paths to 64-hex `path_id`s |
| `namespace` | `b"sf1/namespace"` | HMAC-SHA256 key for deriving the opaque server namespace (`"v" + hex[:32]`) |

## Blob Formats

### 1. Chunk Blob (Deterministic SIV-AEAD)
```
+----------+----------+------------------+--------------------------------+
| version  |   alg    |      nonce       |   ciphertext + Poly1305 tag    |
|  1 byte  |  1 byte  |     12 bytes     |        len(pt) + 16 bytes      |
|  (0x01)  |  (0x01)  | HMAC-SHA256[:12] | ChaCha20Poly1305(chunk_enc)    |
+----------+----------+------------------+--------------------------------+
```
- `HEADER = b"\x01\x01"`
- `nonce = HMAC-SHA256(chunk_siv, plaintext)[:12]`
- `AAD = b"sf1|chunk|" + HEADER`
- On decryption, the client verifies both the Poly1305 tag and recomputes `HMAC-SHA256(chunk_siv, plaintext)[:12]` using constant-time comparison (`hmac.compare_digest`).

### 2. Manifest Blob (Randomized AEAD)
```
+----------+----------+------------------+--------------------------------+
| version  |   alg    |      nonce       |   ciphertext + Poly1305 tag    |
|  1 byte  |  1 byte  |     12 bytes     |        len(json) + 16 bytes    |
|  (0x01)  |  (0x01)  |  os.urandom(12)  | ChaCha20Poly1305(manifest_enc) |
+----------+----------+------------------+--------------------------------+
```
- `AAD = b"sf1|manifest|" + HEADER + path_id.encode("utf-8")`
- Binding `path_id` in AAD prevents a compromised server from swapping a manifest from one path to another.

### 3. Keyfile Format (`.syncforge/keyfile.json`)
JSON document:
```json
{
  "v": 1,
  "kdf": "scrypt",
  "n": 32768,
  "r": 8,
  "p": 1,
  "salt": "<base64 16 bytes>",
  "nonce": "<base64 12 bytes>",
  "wrapped": "<base64 ChaCha20Poly1305(scrypt_key, nonce, vault_key, aad=b'sf1|keyfile')>"
}
```
`n` is bounded to `[2**10, 2**20]` on load to guard against CPU/memory DoS.

## Manifest Schema (v1)

Canonical UTF-8 JSON (`sort_keys=True`, compact separators):
```json
{
  "v": 1,
  "path": "docs/report.txt",
  "size": 1048576,
  "mtime_ns": 1700000000000000000,
  "plaintext_sha256": "<64-hex>",
  "chunk_size": 4194304,
  "chunks": [
    {"id": "<64-hex blob_id>", "len": 1048576}
  ]
}
```
Empty files (`size == 0`) have `chunks = []` (no zero-byte chunk blob is uploaded).

## What the Server Can and Cannot See

| Observable | Server Visibility |
|---|---|
| File count & version counts | **Visible** (one `files` row per `path_id`, `versions` rows per commit) |
| Per-file & per-chunk sizes | **Visible** (via blob sizes, minus fixed framing overhead) |
| Upload/commit timing | **Visible** |
| Chunk equality within a vault | **Visible** (deterministic chunk blobs share the same `sha256`) |
| File contents | **Hidden** (ChaCha20-Poly1305 encrypted) |
| File names & directory structure | **Hidden** (replaced by `HMAC-SHA256(path_id_key, NFC(path))`) |
| Plaintext SHA-256 hashes | **Hidden** (only inside encrypted manifests) |

## Why Vault-Keyed Deterministic Encryption Instead of Classic Convergent Encryption

Classic convergent encryption derives the encryption key from `H(plaintext)` alone, enabling cross-user deduplication. However, it is vulnerable to:
1. **Confirmation-of-file attacks**: An adversary who guesses a candidate file can compute `H(candidate)` and check whether the server already holds that ciphertext.
2. **Learn-remaining-information attacks**: When most of a template file is known (e.g., a payroll form with one unknown salary field), the adversary can brute-force the remaining field offline and test each resulting ciphertext against the server.

By keying the SIV nonce (`chunk_siv`) and encryption key (`chunk_enc`) with secrets derived from the user's `vault_key`, an attacker without the `vault_key` cannot compute or test candidate ciphertexts, while all devices sharing the same vault still deduplicate identical chunks.

## Threat Model and Known Limitations

- **No server authentication yet**: Any client knowing the opaque `namespace` can currently talk to the server API.
- **No key rotation**: Rotating `vault_key` requires re-encrypting manifests and chunks.
- **No size padding**: Ciphertext length leaks plaintext chunk size (`+ 30` bytes) and approximate file size.
- **Fixed-size chunking**: Leaks chunk boundaries and identical chunks across files within the same vault.
- **Per-client rollback detection**: Clients reject `remote_version < local_base_version`, but a fresh client with empty `state.db` cannot detect a server-wide rollback.
- **Orphan chunks**: Interrupted uploads or compacted tombstones leave unreferenced blobs on the server until client-driven garbage collection is implemented.
- **Memory hygiene**: Python `bytes` objects are immutable and garbage-collected, so key material cannot be reliably zeroed in memory.
- **Not independently audited**: This design has not undergone a formal third-party cryptographic audit — **do not use for real secrets**.
