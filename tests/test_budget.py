import threading

import pytest

from switchyard.db import Database
from switchyard.usage import reservation_cost
from tests.conftest import create_key, create_team


@pytest.fixture
def db(tmp_path):
    database = Database(str(tmp_path / "budget.db"))
    yield database
    database.close()


def _team(db: Database, token_budget: int = 100, cost_budget: float = 0):
    return db.create_team("support", token_budget, cost_budget, 10, 10)


def test_reserve_rejects_when_the_budget_is_spent(db: Database):
    team = _team(db, token_budget=100)
    assert db.reserve(team.id, 80, 0) is not None
    assert db.reserve(team.id, 30, 0) is None


def test_release_returns_the_reservation(db: Database):
    team = _team(db, token_budget=100)
    held = db.reserve(team.id, 80, 0)
    assert held is not None
    assert db.reserve(team.id, 30, 0) is None
    db.release(held)
    assert db.reserve(team.id, 30, 0) is not None


def test_commit_records_provider_usage_and_clears_the_reservation(db: Database):
    team = _team(db, token_budget=100, cost_budget=5)
    reservation = db.reserve(team.id, 40, 1)
    assert reservation is not None
    db.commit_usage(reservation, 10, 5, 0.25)
    usage = db.get_usage(team.id)
    assert usage.prompt_tokens == 10
    assert usage.completion_tokens == 5
    assert usage.cost_usd == pytest.approx(0.25)
    assert usage.reserved_tokens == 0
    assert usage.reserved_cost_usd == pytest.approx(0)


def test_recorded_usage_blocks_the_next_reservation(db: Database):
    team = _team(db, token_budget=10)
    reservation = db.reserve(team.id, 6, 0)
    assert reservation is not None
    db.commit_usage(reservation, 4, 4, 0)
    assert db.reserve(team.id, 3, 0) is None
    assert db.reserve(team.id, 2, 0) is not None


def test_cost_budget(db: Database):
    team = _team(db, token_budget=1000, cost_budget=1.0)
    assert db.reserve(team.id, 1, 0.6) is not None
    assert db.reserve(team.id, 1, 0.6) is None


def test_parallel_reservations_cannot_oversubscribe(db: Database):
    team = _team(db, token_budget=100)
    results: list = []
    barrier = threading.Barrier(8)

    def once() -> None:
        barrier.wait()
        results.append(db.reserve(team.id, 60, 0))

    threads = [threading.Thread(target=once) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sum(item is not None for item in results) == 1


def test_reservation_cost_uses_the_most_expensive_provider():
    prices = {
        "groq": {"prompt": 1.0, "completion": 1.0},
        "gemini": {"prompt": 3.0, "completion": 3.0},
    }
    assert reservation_cost(["groq", "gemini"], 1_000, 1_000, prices) == pytest.approx(0.006)


def test_http_over_budget_names_the_team(client, admin_headers):
    team = create_team(client, admin_headers, name="analytics", token_budget=1, cost_budget_usd=0)
    key = create_key(client, admin_headers, team["id"])
    response = client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {key['api_key']}"},
        json={
            "model": "mock",
            "messages": [{"role": "user", "content": "this prompt is more than one token"}],
            "max_tokens": 16,
        },
    )
    assert response.status_code == 402
    error = response.json()["error"]
    assert error["type"] == "budget_exceeded"
    assert error["code"] == "budget_exceeded"
    assert "analytics" in error["message"]
    assert "budget" in error["message"]
