import hashlib

import httpx
import pytest

from syncforge_cli.client import ServerClient
from syncforge_cli.errors import HashMismatchError, ResyncRequired, ServerError


def test_retry_on_503_and_transport_error() -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("temp network glitch", request=request)
        if calls == 2:
            return httpx.Response(
                503,
                headers={"Retry-After": "1.5"},
                json={"error": {"code": "busy", "message": "busy"}},
            )
        return httpx.Response(200, json={"head_seq": 7, "min_valid_seq": 0})

    with ServerClient(
        "http://test",
        "v123",
        transport=httpx.MockTransport(handler),
        sleep=sleeps.append,
    ) as client:
        res = client.head()
        assert res == {"head_seq": 7, "min_valid_seq": 0}
        assert calls == 3
        assert len(sleeps) == 2
        assert sleeps[1] == 1.5


def test_410_raises_resync_required() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(410, json={"error": {"code": "resync_required", "message": "stale"}})

    with ServerClient("http://test", "v123", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ResyncRequired):
            client.changes(0)


def test_get_blob_verifies_hash() -> None:
    good = b"good-blob"
    good_sha = hashlib.sha256(good).hexdigest()

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"tampered-bytes")

    with ServerClient("http://test", "v123", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(HashMismatchError):
            client.get_blob(good_sha)


def test_4xx_raises_server_error() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": {"code": "not_found", "message": "missing"}})

    with ServerClient("http://test", "v123", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ServerError) as exc:
            client.get_blob("a" * 64)
        assert exc.value.code == "not_found"
        assert exc.value.status_code == 404
