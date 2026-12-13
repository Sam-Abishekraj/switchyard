import os
from collections.abc import Iterator
from urllib.parse import urlsplit, urlunsplit

import pytest
import redis
from fastapi import FastAPI
from starlette.testclient import TestClient

from switchyard.config import Settings
from switchyard.main import create_app


def redis_test_url() -> str:
    raw = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/15")
    parts = urlsplit(raw)
    return urlunsplit((parts.scheme, parts.netloc, "/15", "", ""))


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(
        _env_file=None,
        database_path=str(tmp_path / "switchyard.db"),
        redis_url=redis_test_url(),
        admin_api_key="test-admin",
        enable_mock=True,
        groq_api_key="",
        gemini_api_key="",
        ollama_base_url="",
        switchyard_prices="",
        bootstrap_team_name="",
        bootstrap_api_key="",
        retry_base_seconds=0.0,
        retry_max_seconds=0.0,
        max_attempts=2,
        breaker_failure_threshold=5,
        breaker_reset_seconds=30,
        rate_limit_on_redis_error="closed",
        default_max_tokens=32,
    )


@pytest.fixture
def app(settings: Settings) -> FastAPI:
    client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        client.ping()
    except redis.RedisError as exc:
        pytest.fail(f"Redis is required for tests at {settings.redis_url}: {exc}")
    client.flushdb()
    client.close()
    return create_app(settings)


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def admin_headers() -> dict[str, str]:
    return {"Authorization": "Bearer test-admin"}


def create_team(client: TestClient, admin_headers: dict[str, str], **overrides) -> dict:
    body = {
        "name": "support",
        "token_budget": 100_000,
        "cost_budget_usd": 10,
        "rate_limit_rps": 1000,
        "rate_limit_burst": 1000,
    }
    body.update(overrides)
    response = client.post("/admin/teams", json=body, headers=admin_headers)
    assert response.status_code == 201, response.text
    return response.json()


def create_key(
    client: TestClient, admin_headers: dict[str, str], team_id: int, **overrides
) -> dict:
    body = {"name": "default", "rate_limit_rps": 1000, "rate_limit_burst": 1000}
    body.update(overrides)
    response = client.post(f"/admin/teams/{team_id}/keys", json=body, headers=admin_headers)
    assert response.status_code == 201, response.text
    return response.json()
