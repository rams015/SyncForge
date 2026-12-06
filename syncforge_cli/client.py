from collections.abc import Callable
import hashlib
import random
import time
from typing import Any

import httpx

from syncforge_cli.errors import HashMismatchError, ResyncRequired, ServerError


class ServerClient:
    """HTTP client for SyncForge v1 endpoints with retries and hash verification."""

    def __init__(
        self,
        base_url: str,
        namespace: str,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.namespace = namespace
        self._sleep = sleep
        self._rng = random.Random()
        self._client = httpx.Client(
            base_url=self.base_url,
            transport=transport,
            timeout=60.0,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "ServerClient":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()

    def _backoff(self, attempt: int, retry_after: str | None = None) -> float:
        if retry_after is not None:
            try:
                val = float(retry_after)
                if val >= 0:
                    return val
            except ValueError:
                pass
        base = 0.2 * (2**attempt)
        return base * (0.5 + 0.5 * self._rng.random())

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        last_exc: Exception | None = None
        for attempt in range(4):
            try:
                resp = self._client.request(method, path, **kwargs)
            except httpx.TransportError as exc:
                last_exc = exc
                if attempt < 3:
                    self._sleep(self._backoff(attempt))
                    continue
                raise ServerError("network_error", str(exc)) from exc

            if resp.status_code == 503:
                if attempt < 3:
                    self._sleep(self._backoff(attempt, resp.headers.get("Retry-After")))
                    continue
                raise ServerError("busy", "Server busy after retries", status_code=503)

            if resp.status_code == 410:
                raise ResyncRequired("Server returned 410 resync_required")

            if resp.status_code >= 400:
                code = f"http_{resp.status_code}"
                message = resp.text
                try:
                    err = resp.json().get("error")
                    if isinstance(err, dict):
                        code = str(err.get("code", code))
                        message = str(err.get("message", message))
                except ValueError:
                    pass
                raise ServerError(code, message, status_code=resp.status_code)

            return resp

        raise ServerError("network_error", str(last_exc or "Request failed"))

    def head(self) -> dict[str, int]:
        return self._request("GET", f"/v1/namespaces/{self.namespace}/head").json()

    def get_file(self, path_id: str) -> dict[str, Any] | None:
        try:
            return self._request(
                "GET", f"/v1/namespaces/{self.namespace}/files/{path_id}"
            ).json()
        except ServerError as exc:
            if exc.status_code == 404:
                return None
            raise

    def changes(self, since: int, limit: int = 500) -> dict[str, Any]:
        return self._request(
            "GET",
            f"/v1/namespaces/{self.namespace}/changes",
            params={"since": since, "limit": limit},
        ).json()

    def missing(self, hashes: list[str]) -> list[str]:
        if not hashes:
            return []
        missing_all: list[str] = []
        for i in range(0, len(hashes), 1000):
            batch = hashes[i : i + 1000]
            data = self._request("POST", "/v1/blobs/missing", json={"hashes": batch}).json()
            missing_all.extend(data["missing"])
        return missing_all

    def put_blob(self, sha: str, data: bytes) -> bool:
        resp = self._request("PUT", f"/v1/blobs/{sha}", content=data)
        return resp.status_code == 201

    def get_blob(self, sha: str) -> bytes:
        resp = self._request("GET", f"/v1/blobs/{sha}")
        content = resp.content
        actual = hashlib.sha256(content).hexdigest()
        if actual != sha:
            raise HashMismatchError(f"Downloaded blob {sha} had actual sha256 {actual}")
        return content

    def commit_batch(
        self,
        items: list[dict[str, Any]],
        client_id: str,
        idempotency_key: str,
    ) -> list[dict[str, Any]]:
        resp = self._request(
            "POST",
            f"/v1/namespaces/{self.namespace}/commit",
            headers={"Idempotency-Key": idempotency_key},
            json={"client_id": client_id, "atomic": False, "items": items},
        )
        return resp.json()["results"]
