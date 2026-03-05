"""API 레이어 단위 테스트."""

import pytest
from unittest.mock import AsyncMock, patch

from fastapi.testclient import TestClient


@pytest.fixture
def client():
    with patch("api.main.asyncpg") as mock_pg, \
         patch("api.main.aioredis") as mock_redis:
        from api.main import app
        yield TestClient(app)


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert "timestamp" in data
