import json

from switchyard.errors import ProviderError
from switchyard.providers import StreamEvent
from switchyard.usage import Usage
from tests.conftest import create_key, create_team
from tests.fakes import ScriptedProvider, delta, make_router, sample_request


def _sse_content(body: str) -> str:
    parts: list[str] = []
    for line in body.splitlines():
        if not line.startswith("data: ") or line.endswith("[DONE]"):
            continue
        payload = json.loads(line.removeprefix("data: "))
        for choice in payload.get("choices") or []:
            parts.append((choice.get("delta") or {}).get("content") or "")
    return "".join(parts)


def _auth(client, admin_headers, name: str = "support") -> tuple[dict, dict[str, str]]:
    team = create_team(client, admin_headers, name=name)
    key = create_key(client, admin_headers, team["id"])
    return team, {"Authorization": f"Bearer {key['api_key']}"}


def test_stream_returns_sse_chunks_and_records_usage(client, admin_headers):
    team, headers = _auth(client, admin_headers)
    with client.stream(
        "POST",
        "/v1/chat/completions",
        headers=headers,
        json={
            "model": "mock",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": True,
            "max_tokens": 16,
        },
    ) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        assert response.headers["x-switchyard-provider"] == "mock"
        body = response.read().decode()
    assert "data: [DONE]" in body
    assert _sse_content(body).startswith("switchyard-mock-")
    assert '"finish_reason":"stop"' in body
    usage = client.get(f"/admin/teams/{team['id']}", headers=admin_headers).json()["usage"]
    assert usage["prompt_tokens"] > 0
    assert usage["completion_tokens"] > 0
    assert usage["reserved_tokens"] == 0


def test_stream_falls_back_before_the_body_starts(client, admin_headers):
    _team, headers = _auth(client, admin_headers, name="streaming")
    with client.stream(
        "POST",
        "/v1/chat/completions",
        headers=headers,
        json={
            "model": "fallback-demo",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": True,
            "max_tokens": 16,
        },
    ) as response:
        assert response.status_code == 200, response.read()
        assert response.headers["x-switchyard-provider"] == "mock"
        body = response.read().decode()
    assert "data: [DONE]" in body
    assert _sse_content(body).startswith("switchyard-mock-")


def test_metrics_export_after_a_chat(client, admin_headers):
    _team, headers = _auth(client, admin_headers, name="metrics")
    response = client.post(
        "/v1/chat/completions",
        headers=headers,
        json={"model": "mock", "messages": [{"role": "user", "content": "hello"}], "max_tokens": 8},
    )
    assert response.status_code == 200, response.text
    metrics = client.get("/metrics").text
    for name in (
        "switchyard_requests_total",
        "switchyard_request_latency_seconds",
        "switchyard_tokens_total",
        "switchyard_fallbacks_total",
        "switchyard_circuit_breaker_state",
        "switchyard_budget_rejections_total",
    ):
        assert name in metrics


def test_unknown_key_and_revoked_key(client, admin_headers):
    team = create_team(client, admin_headers, name="keys")
    created = create_key(client, admin_headers, team["id"])
    missing = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer sk-missing"},
        json={"model": "mock", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert missing.status_code == 401
    revoked = client.delete(
        f"/admin/teams/{team['id']}/keys/{created['id']}",
        headers=admin_headers,
    )
    assert revoked.status_code == 204
    rejected = client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {created['api_key']}"},
        json={"model": "mock", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert rejected.status_code == 401


async def test_router_stream_falls_back_before_the_first_event():
    async def record(_seconds: float) -> None:
        return None

    primary = ScriptedProvider(
        [
            ProviderError("down", status=503, retryable=True),
            ProviderError("down", status=503, retryable=True),
        ]
    )
    secondary = ScriptedProvider(
        [[delta("he"), delta("llo"), StreamEvent(kind="usage", usage=Usage(3, 2))]]
    )
    router, _breakers = make_router(
        {"primary": primary, "secondary": secondary},
        ["primary", "secondary"],
        record,
    )
    session = await router.open_stream("fast", sample_request())
    texts = [event.text async for event in session.events if event.kind == "delta"]
    assert session.provider == "secondary"
    assert "".join(texts) == "hello"
    assert primary.calls == 2
    assert secondary.calls == 1
