import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from switchyard.errors import RateLimited, RateLimitUnavailable
from switchyard.ratelimit import RateLimiter
from tests.conftest import create_key, create_team, redis_test_url


@pytest.fixture
async def redis_client():
    client = Redis.from_url(redis_test_url(), decode_responses=True)
    try:
        await client.ping()
    except RedisError as exc:
        pytest.fail(f"Redis is required for tests at {redis_test_url()}: {exc}")
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


async def _take(
    limiter: RateLimiter,
    *,
    team_burst: int,
    team_rps: float,
    key_burst: int,
    key_rps: float,
    now_ms: int,
    team_id: int = 21,
    key_id: int = 22,
):
    await limiter.acquire(
        team_id=team_id,
        team_burst=team_burst,
        team_rps=team_rps,
        key_id=key_id,
        key_burst=key_burst,
        key_rps=key_rps,
        now_ms=now_ms,
    )


async def test_burst_is_exact_at_a_fixed_clock(redis_client):
    limiter = RateLimiter(redis_client, fail_open=False)
    for _ in range(3):
        await _take(limiter, team_burst=3, team_rps=0.1, key_burst=3, key_rps=0.1, now_ms=1_000_000)
    with pytest.raises(RateLimited) as caught:
        await _take(limiter, team_burst=3, team_rps=0.1, key_burst=3, key_rps=0.1, now_ms=1_000_000)
    assert "team" in caught.value.message


async def test_a_denied_key_does_not_consume_a_team_token(redis_client):
    limiter = RateLimiter(redis_client, fail_open=False)
    await _take(limiter, team_burst=5, team_rps=1, key_burst=1, key_rps=1, now_ms=5_000_000)
    with pytest.raises(RateLimited) as caught:
        await _take(limiter, team_burst=5, team_rps=1, key_burst=1, key_rps=1, now_ms=5_000_000)
    assert "key" in caught.value.message
    team_tokens = float(await redis_client.hget("rl:team:21", "tokens"))
    key_tokens = float(await redis_client.hget("rl:key:22", "tokens"))
    assert team_tokens == pytest.approx(4)
    assert key_tokens == pytest.approx(0)


async def test_refill_follows_elapsed_time(redis_client):
    limiter = RateLimiter(redis_client, fail_open=False)
    await _take(
        limiter, team_burst=1, team_rps=10, key_burst=1, key_rps=10, now_ms=0, team_id=31, key_id=32
    )
    with pytest.raises(RateLimited):
        await _take(
            limiter,
            team_burst=1,
            team_rps=10,
            key_burst=1,
            key_rps=10,
            now_ms=0,
            team_id=31,
            key_id=32,
        )
    await _take(
        limiter,
        team_burst=1,
        team_rps=10,
        key_burst=1,
        key_rps=10,
        now_ms=100,
        team_id=31,
        key_id=32,
    )


async def test_redis_error_fail_open_allows_the_request():
    class Down:
        async def eval(self, *_args, **_kwargs):
            raise RedisError("down")

    limiter = RateLimiter(Down(), fail_open=True)
    await _take(limiter, team_burst=1, team_rps=1, key_burst=1, key_rps=1, now_ms=0)


async def test_redis_error_fail_closed_rejects_the_request():
    class Down:
        async def eval(self, *_args, **_kwargs):
            raise RedisError("down")

    limiter = RateLimiter(Down(), fail_open=False)
    with pytest.raises(RateLimitUnavailable):
        await _take(limiter, team_burst=1, team_rps=1, key_burst=1, key_rps=1, now_ms=0)


def test_http_key_limit_returns_429(client, admin_headers):
    team = create_team(
        client,
        admin_headers,
        name="limited",
        rate_limit_rps=100,
        rate_limit_burst=100,
    )
    key = create_key(
        client,
        admin_headers,
        team["id"],
        rate_limit_rps=0.01,
        rate_limit_burst=2,
    )
    body = {"model": "mock", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 8}
    headers = {"Authorization": f"Bearer {key['api_key']}"}
    responses = [client.post("/v1/chat/completions", headers=headers, json=body) for _ in range(3)]
    assert [response.status_code for response in responses] == [200, 200, 429]
    error = responses[2].json()["error"]
    assert error["code"] == "rate_limit_exceeded"
    assert "key" in error["message"]
    assert int(responses[2].headers["retry-after"]) >= 1
