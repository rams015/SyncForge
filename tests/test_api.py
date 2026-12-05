from pathlib import Path

from fastapi.testclient import TestClient

from syncforge.config import Settings
from syncforge.main import create_app


def test_health(tmp_path: Path) -> None:
    app = create_app(Settings(data_dir=tmp_path / "data"))
    with TestClient(app) as client:
        response = client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"
