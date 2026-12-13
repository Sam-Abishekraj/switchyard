import json
import logging
import re
import secrets
import sqlite3
import time
import uuid
from collections.abc import AsyncIterator

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse
from opentelemetry import trace
from pydantic import BaseModel, ConfigDict, Field, field_validator

from switchyard.db import Database, Principal, Reservation, UsageMonth
from switchyard.errors import (
    AllProvidersFailed,
    BudgetExceeded,
    NotFound,
    ProviderError,
    RateLimited,
    SwitchyardError,
    Unauthorized,
)
from switchyard.metrics import (
    BUDGET_REJECTIONS,
    LATENCY,
    RATE_LIMIT_REJECTIONS,
    REQUESTS,
    TOKENS,
)
from switchyard.providers import ChatMessage, ProviderRequest
from switchyard.routing import RouteResult, StreamSession
from switchyard.usage import (
    Usage,
    completion_cap,
    estimate_completion_tokens,
    estimate_prompt_tokens,
    reservation_cost,
    token_cost,
)

log = logging.getLogger("switchyard")
tracer = trace.get_tracer("switchyard")

chat_router = APIRouter()
admin_router = APIRouter()

_TEAM_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")


class ChatMessageIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    role: str = Field(min_length=1, max_length=32)
    content: str

    @field_validator("content", mode="before")
    @classmethod
    def content_must_be_text(cls, value: object) -> str:
        if isinstance(value, str):
            return value
        raise ValueError("message content must be a string")


class ChatRequest(BaseModel):
    """Subset of the OpenAI chat completions request. Unknown fields are ignored."""

    model_config = ConfigDict(extra="ignore")
    model: str = Field(min_length=1)
    messages: list[ChatMessageIn] = Field(min_length=1)
    temperature: float | None = None
    max_tokens: int | None = Field(default=None, gt=0)
    stream: bool = False


class TeamCreate(BaseModel):
    name: str
    token_budget: int = Field(gt=0)
    cost_budget_usd: float = Field(ge=0)
    rate_limit_rps: float = Field(default=10, gt=0)
    rate_limit_burst: int = Field(default=20, gt=0)


class TeamPatch(BaseModel):
    token_budget: int | None = Field(default=None, gt=0)
    cost_budget_usd: float | None = Field(default=None, ge=0)
    rate_limit_rps: float | None = Field(default=None, gt=0)
    rate_limit_burst: int | None = Field(default=None, gt=0)


class KeyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    rate_limit_rps: float = Field(default=5, gt=0)
    rate_limit_burst: int = Field(default=10, gt=0)


def _bearer(request: Request) -> str:
    header = request.headers.get("authorization", "")
    if not header.startswith("Bearer "):
        raise Unauthorized("Missing bearer token.")
    token = header.removeprefix("Bearer ").strip()
    if not token:
        raise Unauthorized("Missing bearer token.")
    return token


def _principal(request: Request) -> Principal:
    principal = request.app.state.db.authenticate(_bearer(request))
    if principal is None:
        raise Unauthorized()
    return principal


def _require_admin(request: Request) -> None:
    expected = request.app.state.settings.admin_api_key
    if not expected:
        raise SwitchyardError(
            "Admin API is disabled. Set ADMIN_API_KEY.",
            status=503,
            code="admin_disabled",
        )
    got = _bearer(request)
    if len(got) != len(expected) or not secrets.compare_digest(got, expected):
        raise Unauthorized("Invalid admin API key.")


def _check_team_name(name: str) -> None:
    if _TEAM_NAME.fullmatch(name) is None:
        raise SwitchyardError(
            "Team name must be lowercase letters, digits, '_' or '-', "
            "and start with a letter or digit.",
            status=400,
            code="invalid_request",
        )


def _header_int(request: Request, name: str) -> int | None:
    raw = request.headers.get(name)
    if raw is None or raw == "":
        return None
    try:
        return int(raw)
    except ValueError as exc:
        raise SwitchyardError(
            f"Header {name} must be an integer.",
            status=400,
            code="invalid_request",
        ) from exc


def _mock_latency_seconds(request: Request) -> float | None:
    raw_ms = _header_int(request, "x-switchyard-mock-latency-ms")
    if raw_ms is None:
        return None
    if raw_ms < 0:
        raise SwitchyardError(
            "Header x-switchyard-mock-latency-ms must be >= 0.",
            status=400,
            code="invalid_request",
        )
    return raw_ms / 1000


def _budget_message(
    principal: Principal,
    usage: UsageMonth,
    prompt_tokens: int,
    completion_tokens: int,
    est_cost: float,
) -> str:
    needed = prompt_tokens + completion_tokens
    used = usage.prompt_tokens + usage.completion_tokens
    parts: list[str] = []
    if used + usage.reserved_tokens + needed > principal.team.token_budget:
        parts.append(
            f"tokens used {used}, reserved {usage.reserved_tokens}, "
            f"this request {needed}, budget {principal.team.token_budget}"
        )
    if usage.cost_usd + usage.reserved_cost_usd + est_cost > principal.team.cost_budget_usd:
        parts.append(
            f"cost used ${usage.cost_usd:.6f}, reserved ${usage.reserved_cost_usd:.6f}, "
            f"this request ${est_cost:.6f}, budget ${principal.team.cost_budget_usd:.6f}"
        )
    if not parts:
        parts.append("the monthly budget check failed")
    return f"Team '{principal.team.name}' is over its monthly budget ({'; '.join(parts)})."


def _observe(team: str, model: str, provider: str, outcome: str, started: float) -> None:
    REQUESTS.labels(team=team, model=model, provider=provider, outcome=outcome).inc()
    LATENCY.labels(model=model).observe(max(0.0, time.perf_counter() - started))


def _count_tokens(team: str, provider: str, usage: Usage) -> None:
    TOKENS.labels(team=team, provider=provider, kind="prompt").inc(usage.prompt_tokens)
    TOKENS.labels(team=team, provider=provider, kind="completion").inc(usage.completion_tokens)


def _log_request(
    principal: Principal,
    model: str,
    provider: str,
    outcome: str,
    started: float,
    usage: Usage | None,
) -> None:
    prompt = usage.prompt_tokens if usage else 0
    completion = usage.completion_tokens if usage else 0
    elapsed_ms = (time.perf_counter() - started) * 1000
    log.info(
        "team=%s model=%s provider=%s outcome=%s latency_ms=%.1f "
        "prompt_tokens=%s completion_tokens=%s",
        principal.team.name,
        model,
        provider or "-",
        outcome,
        elapsed_ms,
        prompt,
        completion,
    )


def _completion(request_id: str, model: str, content: str, usage: Usage) -> dict:
    return {
        "id": request_id,
        "object": "chat.completion",
        "created": int(time.time()),
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": usage.prompt_tokens,
            "completion_tokens": usage.completion_tokens,
            "total_tokens": usage.total,
        },
    }


def _sse(payload: dict) -> str:
    return f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"


def _chunk(request_id: str, model: str, delta: dict, finish: str | None) -> dict:
    return {
        "id": request_id,
        "object": "chat.completion.chunk",
        "created": int(time.time()),
        "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
    }


def _result_headers(result: RouteResult, handler_ms: float) -> dict[str, str]:
    return {
        "X-Switchyard-Provider": result.provider,
        "X-Switchyard-Provider-Model": result.provider_model,
        "X-Switchyard-Provider-Ms": f"{result.provider_ms:.3f}",
        "X-Switchyard-Handler-Ms": f"{handler_ms:.3f}",
        "X-Switchyard-Attempts": str(result.attempts),
        "X-Switchyard-Usage-Estimated": "true" if result.usage_estimated else "false",
    }


def _provider_error(exc: ProviderError) -> SwitchyardError:
    status = exc.status if 400 <= exc.status < 500 else 502
    return SwitchyardError(exc.message, status=status, code="provider_error")


def _reject(
    db: Database,
    reservation: Reservation,
    principal: Principal,
    model: str,
    outcome: str,
    started: float,
) -> None:
    db.release(reservation)
    _observe(principal.team.name, model, "", outcome, started)
    _log_request(principal, model, "", outcome, started, None)


@chat_router.get("/v1/models")
def list_models(request: Request) -> dict:
    _principal(request)
    data = [
        {"id": name, "object": "model", "owned_by": "switchyard"}
        for name in sorted(request.app.state.router.chains)
    ]
    return {"object": "list", "data": data}


@chat_router.post("/v1/chat/completions")
async def chat_completions(request: Request, body: ChatRequest):
    started = time.perf_counter()
    principal = _principal(request)
    mock_status = _header_int(request, "x-switchyard-mock-status")
    mock_latency_s = _mock_latency_seconds(request)
    settings = request.app.state.settings
    db: Database = request.app.state.db
    gateway = request.app.state.router
    targets = gateway.chain_for(body.model)
    prompt_est = estimate_prompt_tokens([message.content for message in body.messages])
    completion_est = completion_cap(body.max_tokens, settings)
    prices = request.app.state.prices
    est_cost = reservation_cost(
        [target.provider for target in targets],
        prompt_est,
        completion_est,
        prices,
    )
    reservation = db.reserve(principal.team.id, prompt_est + completion_est, est_cost)
    if reservation is None:
        usage = db.get_usage(principal.team.id)
        BUDGET_REJECTIONS.labels(team=principal.team.name).inc()
        _observe(principal.team.name, body.model, "", "budget_exceeded", started)
        _log_request(principal, body.model, "", "budget_exceeded", started, None)
        raise BudgetExceeded(
            _budget_message(principal, usage, prompt_est, completion_est, est_cost)
        )

    try:
        await request.app.state.limiter.acquire(
            team_id=principal.team.id,
            team_burst=principal.team.rate_limit_burst,
            team_rps=principal.team.rate_limit_rps,
            key_id=principal.key.id,
            key_burst=principal.key.rate_limit_burst,
            key_rps=principal.key.rate_limit_rps,
        )
    except RateLimited:
        RATE_LIMIT_REJECTIONS.labels(team=principal.team.name).inc()
        _reject(db, reservation, principal, body.model, "rate_limited", started)
        raise

    upstream = ProviderRequest(
        model=body.model,
        messages=[ChatMessage(message.role, message.content) for message in body.messages],
        temperature=body.temperature,
        max_tokens=completion_est,
        mock_status=mock_status,
        mock_latency_s=mock_latency_s,
    )

    with tracer.start_as_current_span("chat.completions") as span:
        span.set_attribute("switchyard.team", principal.team.name)
        span.set_attribute("switchyard.model", body.model)
        span.set_attribute("switchyard.stream", body.stream)

        if body.stream:
            try:
                session = await gateway.open_stream(body.model, upstream)
            except AllProvidersFailed:
                _reject(db, reservation, principal, body.model, "providers_unavailable", started)
                raise
            except ProviderError as exc:
                _reject(db, reservation, principal, body.model, "error", started)
                raise _provider_error(exc) from exc
            span.set_attribute("switchyard.provider", session.provider)
            return StreamingResponse(
                _stream_body(
                    db,
                    session,
                    reservation,
                    principal,
                    body.model,
                    prompt_est,
                    prices,
                    started,
                ),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "X-Accel-Buffering": "no",
                    "X-Switchyard-Provider": session.provider,
                    "X-Switchyard-Provider-Model": session.provider_model,
                    "X-Switchyard-Attempts": str(session.attempts),
                },
            )

        try:
            result = await gateway.complete(body.model, upstream)
        except AllProvidersFailed:
            _reject(db, reservation, principal, body.model, "providers_unavailable", started)
            raise
        except ProviderError as exc:
            _reject(db, reservation, principal, body.model, "error", started)
            raise _provider_error(exc) from exc
        span.set_attribute("switchyard.provider", result.provider)

    cost = token_cost(result.provider, result.usage, prices)
    db.commit_usage(
        reservation,
        result.usage.prompt_tokens,
        result.usage.completion_tokens,
        cost,
    )
    _count_tokens(principal.team.name, result.provider, result.usage)
    _observe(principal.team.name, body.model, result.provider, "success", started)
    _log_request(principal, body.model, result.provider, "success", started, result.usage)
    handler_ms = (time.perf_counter() - started) * 1000
    request_id = "chatcmpl-" + uuid.uuid4().hex[:24]
    return JSONResponse(
        _completion(request_id, body.model, result.content, result.usage),
        headers=_result_headers(result, handler_ms),
    )


async def _stream_body(
    db: Database,
    session: StreamSession,
    reservation: Reservation,
    principal: Principal,
    model: str,
    prompt_est: int,
    prices: dict[str, dict[str, float]],
    started: float,
) -> AsyncIterator[str]:
    """Send SSE chunks. Usage is recorded when the stream finishes.

    If the client goes away after seeing text, the text already sent is counted.
    If the provider fails before the first byte, the reservation is released.
    Fallback has already happened inside the router, before this generator starts.
    """
    request_id = "chatcmpl-" + uuid.uuid4().hex[:24]
    parts: list[str] = []
    usage: Usage | None = None
    settled = False
    sent = False
    role_sent = False
    outcome = "error"
    try:
        async for event in session.events:
            if event.kind == "delta" and event.text:
                parts.append(event.text)
                delta: dict[str, str] = {"content": event.text}
                if not role_sent:
                    delta = {"role": "assistant", "content": event.text}
                    role_sent = True
                sent = True
                yield _sse(_chunk(request_id, model, delta, None))
            elif event.kind == "usage" and event.usage is not None:
                usage = event.usage
        if usage is None:
            usage = Usage(prompt_est, estimate_completion_tokens("".join(parts)))
        yield _sse(_chunk(request_id, model, {}, "stop"))
        yield _sse(
            {
                "id": request_id,
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": model,
                "choices": [],
                "usage": {
                    "prompt_tokens": usage.prompt_tokens,
                    "completion_tokens": usage.completion_tokens,
                    "total_tokens": usage.total,
                },
            }
        )
        yield "data: [DONE]\n\n"
        _settle(db, reservation, principal, session.provider, usage, prices)
        settled = True
        outcome = "success"
    finally:
        if not settled:
            if sent:
                if usage is None:
                    usage = Usage(prompt_est, estimate_completion_tokens("".join(parts)))
                _settle(db, reservation, principal, session.provider, usage, prices)
            else:
                db.release(reservation)
        _observe(principal.team.name, model, session.provider, outcome, started)
        _log_request(principal, model, session.provider, outcome, started, usage)


def _settle(
    db: Database,
    reservation: Reservation,
    principal: Principal,
    provider: str,
    usage: Usage,
    prices: dict[str, dict[str, float]],
) -> None:
    cost = token_cost(provider, usage, prices)
    db.commit_usage(reservation, usage.prompt_tokens, usage.completion_tokens, cost)
    _count_tokens(principal.team.name, provider, usage)


def _team_payload(team, usage: UsageMonth | None = None, keys: list | None = None) -> dict:
    payload = {
        "id": team.id,
        "name": team.name,
        "token_budget": team.token_budget,
        "cost_budget_usd": team.cost_budget_usd,
        "rate_limit_rps": team.rate_limit_rps,
        "rate_limit_burst": team.rate_limit_burst,
    }
    if usage is not None:
        payload["usage"] = {
            "prompt_tokens": usage.prompt_tokens,
            "completion_tokens": usage.completion_tokens,
            "cost_usd": usage.cost_usd,
            "reserved_tokens": usage.reserved_tokens,
            "reserved_cost_usd": usage.reserved_cost_usd,
        }
    if keys is not None:
        payload["keys"] = [
            {
                "id": key.id,
                "name": key.name,
                "prefix": key.prefix,
                "rate_limit_rps": key.rate_limit_rps,
                "rate_limit_burst": key.rate_limit_burst,
            }
            for key in keys
        ]
    return payload


@admin_router.post("/admin/teams", status_code=201)
def create_team(request: Request, body: TeamCreate) -> dict:
    _require_admin(request)
    _check_team_name(body.name)
    db: Database = request.app.state.db
    try:
        team = db.create_team(
            body.name,
            body.token_budget,
            body.cost_budget_usd,
            body.rate_limit_rps,
            body.rate_limit_burst,
        )
    except sqlite3.IntegrityError as exc:
        raise SwitchyardError(
            f"Team '{body.name}' already exists.",
            status=409,
            code="team_exists",
        ) from exc
    return _team_payload(team)


@admin_router.get("/admin/teams")
def list_teams(request: Request) -> dict:
    _require_admin(request)
    teams = request.app.state.db.list_teams()
    return {"teams": [_team_payload(team) for team in teams]}


@admin_router.get("/admin/teams/{team_id}")
def get_team(request: Request, team_id: int) -> dict:
    _require_admin(request)
    db: Database = request.app.state.db
    team = db.get_team(team_id)
    if team is None:
        raise NotFound(f"Team {team_id} was not found.")
    return _team_payload(team, db.get_usage(team_id), db.list_keys(team_id))


@admin_router.patch("/admin/teams/{team_id}")
def patch_team(request: Request, team_id: int, body: TeamPatch) -> dict:
    _require_admin(request)
    team = request.app.state.db.update_team(
        team_id,
        token_budget=body.token_budget,
        cost_budget_usd=body.cost_budget_usd,
        rate_limit_rps=body.rate_limit_rps,
        rate_limit_burst=body.rate_limit_burst,
    )
    if team is None:
        raise NotFound(f"Team {team_id} was not found.")
    return _team_payload(team)


@admin_router.post("/admin/teams/{team_id}/keys", status_code=201)
def create_key(request: Request, team_id: int, body: KeyCreate) -> dict:
    _require_admin(request)
    raw_key = "sk-" + secrets.token_urlsafe(32)
    key = request.app.state.db.create_key(
        team_id,
        body.name,
        raw_key,
        body.rate_limit_rps,
        body.rate_limit_burst,
    )
    if key is None:
        raise NotFound(f"Team {team_id} was not found.")
    return {
        "id": key.id,
        "team_id": key.team_id,
        "name": key.name,
        "prefix": key.prefix,
        "rate_limit_rps": key.rate_limit_rps,
        "rate_limit_burst": key.rate_limit_burst,
        "api_key": raw_key,
    }


@admin_router.delete("/admin/teams/{team_id}/keys/{key_id}", status_code=204)
def revoke_key(request: Request, team_id: int, key_id: int) -> None:
    _require_admin(request)
    if not request.app.state.db.revoke_key(team_id, key_id):
        raise NotFound(f"Key {key_id} was not found.")
