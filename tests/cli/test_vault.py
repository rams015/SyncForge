import base64
import json
import os
from pathlib import Path
import stat

import pytest

from syncforge_cli.errors import VaultError, WrongPassphraseError
from syncforge_cli.vault import create_keyfile, unlock_keyfile


def test_create_and_unlock_round_trip(tmp_path: Path) -> None:
    kf = tmp_path / "keyfile.json"
    vk = create_keyfile(kf, "correct-horse-battery", scrypt_n=2**10)
    assert len(vk) == 32
    assert unlock_keyfile(kf, "correct-horse-battery") == vk

    raw_bytes = kf.read_bytes()
    assert vk not in raw_bytes
    assert vk.hex().encode() not in raw_bytes
    assert base64.b64encode(vk) not in raw_bytes


def test_wrong_passphrase_and_tampered_keyfile(tmp_path: Path) -> None:
    kf = tmp_path / "keyfile.json"
    create_keyfile(kf, "secret-1", scrypt_n=2**10)

    with pytest.raises(WrongPassphraseError):
        unlock_keyfile(kf, "wrong-secret")

    with pytest.raises(WrongPassphraseError):
        unlock_keyfile(kf, "")

    data = json.loads(kf.read_text(encoding="utf-8"))
    wrapped = bytearray(base64.b64decode(data["wrapped"]))
    wrapped[0] ^= 0xFF
    data["wrapped"] = base64.b64encode(bytes(wrapped)).decode("ascii")
    kf.write_text(json.dumps(data), encoding="utf-8")

    with pytest.raises(WrongPassphraseError):
        unlock_keyfile(kf, "secret-1")


def test_empty_passphrase_and_scrypt_n_bounds(tmp_path: Path) -> None:
    kf = tmp_path / "keyfile.json"
    with pytest.raises(VaultError):
        create_keyfile(kf, "", scrypt_n=2**10)

    for bad_n in (2**9, 2**21, 1025):
        with pytest.raises(VaultError):
            create_keyfile(kf, "pass", scrypt_n=bad_n)

    create_keyfile(kf, "pass", scrypt_n=2**10)
    data = json.loads(kf.read_text(encoding="utf-8"))
    for bad_n in (2**9, 2**21, 1025):
        tampered = {**data, "n": bad_n}
        kf.write_text(json.dumps(tampered), encoding="utf-8")
        with pytest.raises(VaultError):
            unlock_keyfile(kf, "pass")


@pytest.mark.skipif(os.name == "nt", reason="POSIX mode 0o600 not enforced on Windows")
def test_keyfile_permissions_posix(tmp_path: Path) -> None:
    kf = tmp_path / "keyfile.json"
    create_keyfile(kf, "pass", scrypt_n=2**10)
    mode = stat.S_IMODE(kf.stat().st_mode)
    assert mode == 0o600
