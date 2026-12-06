import base64
import binascii
import getpass
import json
import os
from pathlib import Path
import secrets
import tempfile

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt

from syncforge_cli.errors import VaultError, WrongPassphraseError

_MIN_SCRYPT_N = 2**10
_MAX_SCRYPT_N = 2**20
_KEYFILE_AAD = b"sf1|keyfile"
_KEYFILE_KEYS = frozenset({"v", "kdf", "n", "r", "p", "salt", "nonce", "wrapped"})


def _validate_scrypt_n(n: object) -> int:
    if type(n) is not int or n < _MIN_SCRYPT_N or n > _MAX_SCRYPT_N or (n & (n - 1)) != 0:
        raise VaultError(f"Invalid scrypt N parameter: {n!r}")
    return n


def _derive_wrapping_key(passphrase: str, salt: bytes, n: int, r: int, p: int) -> bytes:
    if not passphrase:
        raise VaultError("Passphrase must not be empty")
    kdf = Scrypt(salt=salt, length=32, n=n, r=r, p=p)
    return kdf.derive(passphrase.encode("utf-8"))


def create_keyfile(
    path: Path,
    passphrase: str,
    vault_key: bytes | None = None,
    scrypt_n: int = 2**15,
) -> bytes:
    """Create and atomically write an encrypted vault keyfile."""
    if not passphrase:
        raise VaultError("Passphrase must not be empty")
    n = _validate_scrypt_n(scrypt_n)

    if vault_key is None:
        vk = secrets.token_bytes(32)
    else:
        if not isinstance(vault_key, (bytes, bytearray)) or len(vault_key) != 32:
            raise VaultError("vault_key must be exactly 32 bytes")
        vk = bytes(vault_key)

    salt = secrets.token_bytes(16)
    nonce = secrets.token_bytes(12)
    r = 8
    p = 1
    wrapping_key = _derive_wrapping_key(passphrase, salt, n, r, p)
    wrapped = ChaCha20Poly1305(wrapping_key).encrypt(nonce, vk, _KEYFILE_AAD)

    payload = {
        "v": 1,
        "kdf": "scrypt",
        "n": n,
        "r": r,
        "p": p,
        "salt": base64.b64encode(salt).decode("ascii"),
        "nonce": base64.b64encode(nonce).decode("ascii"),
        "wrapped": base64.b64encode(wrapped).decode("ascii"),
    }
    raw = json.dumps(payload, indent=2).encode("utf-8")

    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.NamedTemporaryFile(
        mode="wb",
        dir=target.parent,
        prefix=".keyfile-",
        suffix=".tmp",
        delete=False,
    )
    tmp_path = Path(tmp.name)
    try:
        tmp.write(raw)
        tmp.flush()
        os.fsync(tmp.fileno())
        tmp.close()
        try:
            os.chmod(tmp_path, 0o600)
        except OSError:
            pass
        os.replace(tmp_path, target)
    except BaseException:
        try:
            if not tmp.closed:
                tmp.close()
        except OSError:
            pass
        try:
            tmp_path.unlink()
        except FileNotFoundError:
            pass
        raise

    return vk


def unlock_keyfile(path: Path, passphrase: str) -> bytes:
    """Load and decrypt a vault keyfile using the given passphrase."""
    if not passphrase:
        raise WrongPassphraseError("Passphrase must not be empty")

    target = Path(path)
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise VaultError(f"Failed to read keyfile: {exc}") from exc

    if not isinstance(data, dict) or set(data.keys()) != _KEYFILE_KEYS:
        raise VaultError("Invalid keyfile structure")
    if type(data["v"]) is not int or data["v"] != 1:
        raise VaultError(f"Unsupported keyfile version: {data['v']!r}")
    if data["kdf"] != "scrypt":
        raise VaultError(f"Unsupported KDF: {data['kdf']!r}")
    n = _validate_scrypt_n(data["n"])
    if type(data["r"]) is not int or data["r"] != 8:
        raise VaultError(f"Unsupported scrypt r: {data['r']!r}")
    if type(data["p"]) is not int or data["p"] != 1:
        raise VaultError(f"Unsupported scrypt p: {data['p']!r}")

    try:
        salt = base64.b64decode(data["salt"], validate=True)
        nonce = base64.b64decode(data["nonce"], validate=True)
        wrapped = base64.b64decode(data["wrapped"], validate=True)
    except (TypeError, binascii.Error) as exc:
        raise VaultError("Invalid base64 encoding in keyfile") from exc

    if len(salt) != 16 or len(nonce) != 12 or len(wrapped) < 16:
        raise VaultError("Invalid keyfile field lengths")

    wrapping_key = _derive_wrapping_key(passphrase, salt, n, data["r"], data["p"])
    try:
        vault_key = ChaCha20Poly1305(wrapping_key).decrypt(nonce, wrapped, _KEYFILE_AAD)
    except InvalidTag as exc:
        raise WrongPassphraseError("Invalid passphrase or corrupted keyfile") from exc

    if len(vault_key) != 32:
        raise VaultError("Unwrapped vault key has invalid length")
    return vault_key


def get_passphrase(confirm: bool = False) -> str:
    """Read passphrase from SYNCFORGE_PASSPHRASE or prompt interactively."""
    env_pw = os.environ.get("SYNCFORGE_PASSPHRASE")
    if env_pw is not None:
        if not env_pw:
            raise VaultError("SYNCFORGE_PASSPHRASE must not be empty")
        return env_pw

    pw = getpass.getpass("Passphrase: ")
    if not pw:
        raise VaultError("Passphrase must not be empty")
    if confirm:
        pw2 = getpass.getpass("Confirm passphrase: ")
        if pw != pw2:
            raise VaultError("Passphrases do not match")
    return pw
