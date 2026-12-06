from collections.abc import Iterator
from pathlib import Path
import socket
import threading
import time

import pytest
import uvicorn

from syncforge.config import Settings
from syncforge.main import create_app
from syncforge_cli.engine import init_client


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture()
def live_server(tmp_path: Path) -> Iterator[tuple[str, Settings]]:
    settings = Settings(data_dir=tmp_path / "server_data")
    app = create_app(settings)
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    deadline = time.monotonic() + 10.0
    while not server.started:
        if not thread.is_alive():
            raise RuntimeError("Uvicorn server failed to start")
        if time.monotonic() > deadline:
            server.should_exit = True
            raise TimeoutError("Timed out waiting for uvicorn server")
        time.sleep(0.05)

    try:
        yield f"http://127.0.0.1:{port}", settings
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


@pytest.fixture()
def paired_clients(
    tmp_path: Path,
    live_server: tuple[str, Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Path, Path, str, Settings]:
    base_url, settings = live_server
    monkeypatch.setenv("SYNCFORGE_PASSPHRASE", "test-vault-passphrase")

    dir_a = tmp_path / "client_a"
    dir_b = tmp_path / "client_b"
    dir_a.mkdir()
    dir_b.mkdir()

    init_client(dir_a, base_url, chunk_size=64 * 1024, scrypt_n=2**10)
    init_client(
        dir_b,
        base_url,
        from_keyfile=dir_a / ".syncforge" / "keyfile.json",
        chunk_size=64 * 1024,
        scrypt_n=2**10,
    )
    return dir_a, dir_b, base_url, settings
