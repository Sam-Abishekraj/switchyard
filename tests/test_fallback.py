import pytest
from tests.fakes import ScriptedProvider, make_router, ok_result, sample_request

from switchyard.breaker import OPEN
from switchyard.errors import ProviderError
from switchyard.routing import build_runtime


async def _no_sleep(_seconds: float) -> None:
    return None


async def test_retries_then_uses_the_same_provider():
    slept: list[float] = []

    async def record(seconds: float) -> None:
        slept.append(seconds)

    primary = ScriptedProvider(
        [
            ProviderError("busy", status=503, retryable=True),
            ok_result("later"),
        ]
    )
    router, _breakers = make_router({"primary": primary}, ["primary"], record)
    result = await router.complete("fast", sample_request())
    assert result.provider == "primary"
    assert result.content == "later"
    assert result.attempts == 2
    assert primary.calls == 2
    assert slept == [0.2]


async def test_falls_through_in_order_after_retries():
    slept: list[float] = []

    async def record(seconds: float) -> None:
        slept.append(seconds)

    primary = ScriptedProvider(
        [
            ProviderError("down", status=503, retryable=True),
            ProviderError("down", status=429, retryable=True),
        ]
    )
    secondary = ScriptedProvider([ok_result("from-secondary")])
    router, _breakers = make_router(
        {"primary": primary, "secondary": secondary},
        ["primary", "secondary"],
        record,
    )
    result = await router.complete("fast", sample_request())
    assert result.provider == "secondary"
    assert result.content == "from-secondary"
    assert primary.calls == 2
    assert secondary.calls == 1
    assert slept == [0.2]


async def test_client_error_does_not_fall_back_or_sleep():
    slept: list[float] = []

    async def record(seconds: float) -> None:
        slept.append(seconds)

    primary = ScriptedProvider([ProviderError("bad request", status=400, retryable=False)])
    secondary = ScriptedProvider([ok_result("should-not-run")])
    router, breakers = make_router(
        {"primary": primary, "secondary": secondary},
        ["primary", "secondary"],
        record,
    )
    with pytest.raises(ProviderError) as caught:
        await router.complete("fast", sample_request())
    assert caught.value.status == 400
    assert secondary.calls == 0
    assert slept == []
    assert breakers["primary"].failures == 0


async def test_open_breaker_skips_the_provider():
    primary = ScriptedProvider([ok_result("skipped")])
    secondary = ScriptedProvider([ok_result("used")])
    router, breakers = make_router(
        {"primary": primary, "secondary": secondary},
        ["primary", "secondary"],
        _no_sleep,
    )
    for _ in range(5):
        breakers["primary"].record_failure()
    assert breakers["primary"].state == OPEN
    result = await router.complete("fast", sample_request())
    assert result.provider == "secondary"
    assert primary.calls == 0
    assert secondary.calls == 1


async def test_real_aliases_skip_unconfigured_providers_and_the_mock():
    from tests.fakes import router_settings

    settings = router_settings(
        groq_api_key="groq-key", gemini_api_key="gemini-key", enable_mock=True
    )
    providers, chains, _breakers = build_runtime(settings)
    try:
        assert [target.provider for target in chains["fast"]] == ["groq", "gemini"]
        assert [target.provider for target in chains["default"]] == ["gemini", "groq"]
        assert [target.provider for target in chains["fallback-demo"]] == ["mock-fail", "mock"]
    finally:
        for provider in providers.values():
            await provider.aclose()


def test_http_fallback_demo_serves_the_second_provider(client, admin_headers):
    from tests.conftest import create_key, create_team

    team = create_team(client, admin_headers, name="engineering")
    key = create_key(client, admin_headers, team["id"])
    response = client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {key['api_key']}"},
        json={
            "model": "fallback-demo",
            "messages": [{"role": "user", "content": "ping"}],
            "max_tokens": 8,
        },
    )
    assert response.status_code == 200, response.text
    assert response.headers["x-switchyard-provider"] == "mock"
    assert response.json()["choices"][0]["message"]["content"].startswith("switchyard-mock-")
