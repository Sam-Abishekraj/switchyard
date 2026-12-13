from collections.abc import Awaitable, Callable

from switchyard.breaker import CircuitBreaker
from switchyard.config import Settings
from switchyard.providers import ChatMessage, ProviderRequest, ProviderResult, StreamEvent
from switchyard.routing import Router, Target
from switchyard.usage import Usage


class ScriptedProvider:
    def __init__(self, outcomes: list) -> None:
        self.outcomes = list(outcomes)
        self.calls = 0

    async def complete(self, request: ProviderRequest) -> ProviderResult:
        self.calls += 1
        item = self.outcomes.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def stream(self, request: ProviderRequest):
        self.calls += 1
        item = self.outcomes.pop(0)
        if isinstance(item, Exception):
            raise item
        for event in item:
            yield event


def ok_result(text: str = "ok") -> ProviderResult:
    return ProviderResult(
        content=text,
        usage=Usage(2, 1),
        usage_estimated=False,
        model="m",
    )


def sample_request() -> ProviderRequest:
    return ProviderRequest(
        model="fast",
        messages=[ChatMessage("user", "hello")],
        temperature=None,
        max_tokens=16,
    )


def router_settings(**overrides) -> Settings:
    values = {
        "max_attempts": 2,
        "retry_base_seconds": 0.2,
        "retry_max_seconds": 1.0,
        "breaker_failure_threshold": 5,
        "breaker_reset_seconds": 30.0,
        "groq_api_key": "",
        "gemini_api_key": "",
        "ollama_base_url": "",
        "enable_mock": False,
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def make_router(
    providers: dict[str, ScriptedProvider],
    order: list[str],
    sleep: Callable[[float], Awaitable[None]],
    settings: Settings | None = None,
) -> tuple[Router, dict[str, CircuitBreaker]]:
    settings = settings or router_settings()
    breakers = {
        name: CircuitBreaker(
            name,
            threshold=settings.breaker_failure_threshold,
            reset_seconds=settings.breaker_reset_seconds,
        )
        for name in providers
    }
    chains = {"fast": [Target(name, "m") for name in order]}
    return Router(providers, chains, breakers, settings, sleep=sleep), breakers


def delta(text: str) -> StreamEvent:
    return StreamEvent(kind="delta", text=text)
