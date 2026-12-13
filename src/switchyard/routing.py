import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, replace

from opentelemetry import trace

from switchyard.breaker import CircuitBreaker
from switchyard.config import Settings
from switchyard.errors import AllProvidersFailed, ProviderError, UnknownModel
from switchyard.metrics import FALLBACKS
from switchyard.providers import (
    MockProvider,
    OpenAICompatProvider,
    ProviderRequest,
    ProviderResult,
    StreamEvent,
)
from switchyard.usage import Usage

Sleep = Callable[[float], Awaitable[None]]


@dataclass(frozen=True)
class Target:
    provider: str
    model: str


@dataclass
class RouteResult:
    content: str
    usage: Usage
    usage_estimated: bool
    provider: str
    provider_model: str
    provider_ms: float
    attempts: int


@dataclass
class StreamSession:
    provider: str
    provider_model: str
    attempts: int
    events: AsyncIterator[StreamEvent]


class Router:
    def __init__(
        self,
        providers: dict,
        chains: dict[str, list[Target]],
        breakers: dict[str, CircuitBreaker],
        settings: Settings,
        sleep: Sleep | None = None,
    ) -> None:
        self.providers = providers
        self.chains = chains
        self.breakers = breakers
        self.settings = settings
        self._sleep = sleep or _async_sleep
        self._tracer = trace.get_tracer("switchyard")

    def chain_for(self, model: str) -> list[Target]:
        chain = self.chains.get(model)
        if not chain:
            raise UnknownModel(model, list(self.chains))
        return chain

    async def complete(self, model: str, request: ProviderRequest) -> RouteResult:
        chain = self.chain_for(model)
        last_error: ProviderError | None = None
        for index, target in enumerate(chain):
            breaker = self.breakers[target.provider]
            if not breaker.acquire():
                self._count_fallback(chain, index)
                continue
            try:
                result, attempts = await self._call(target, request)
            except ProviderError as exc:
                if exc.retryable:
                    breaker.record_failure()
                    last_error = exc
                    self._count_fallback(chain, index)
                    continue
                breaker.record_neutral()
                raise
            breaker.record_success()
            return RouteResult(
                content=result.content,
                usage=result.usage,
                usage_estimated=result.usage_estimated,
                provider=target.provider,
                provider_model=target.model,
                provider_ms=result.provider_ms,
                attempts=attempts,
            )
        raise AllProvidersFailed(last_error)

    async def open_stream(self, model: str, request: ProviderRequest) -> StreamSession:
        """Pick a provider and pull the first event before returning.

        Fallback is only safe before any byte has been sent to the client.
        A failure after that point ends the stream.
        """
        chain = self.chain_for(model)
        last_error: ProviderError | None = None
        for index, target in enumerate(chain):
            breaker = self.breakers[target.provider]
            if not breaker.acquire():
                self._count_fallback(chain, index)
                continue
            try:
                session = await self._open_provider_stream(target, request)
            except ProviderError as exc:
                if exc.retryable:
                    breaker.record_failure()
                    last_error = exc
                    self._count_fallback(chain, index)
                    continue
                breaker.record_neutral()
                raise
            breaker.record_success()
            return session
        raise AllProvidersFailed(last_error)

    async def _call(self, target: Target, request: ProviderRequest) -> tuple[ProviderResult, int]:
        provider = self.providers[target.provider]
        upstream = replace(request, model=target.model)
        delay = self.settings.retry_base_seconds
        attempts = 0
        while True:
            attempts += 1
            with self._tracer.start_as_current_span("provider.attempt") as span:
                span.set_attribute("switchyard.provider", target.provider)
                span.set_attribute("switchyard.provider_model", target.model)
                span.set_attribute("switchyard.attempt", attempts)
                started = time.perf_counter()
                try:
                    result = await provider.complete(upstream)
                except ProviderError as exc:
                    span.set_attribute("switchyard.retryable", exc.retryable)
                    if not exc.retryable or attempts >= self.settings.max_attempts:
                        raise
                else:
                    result.provider_ms = (time.perf_counter() - started) * 1000
                    return result, attempts
            await self._sleep(delay)
            delay = min(delay * 2, self.settings.retry_max_seconds)

    async def _open_provider_stream(
        self, target: Target, request: ProviderRequest
    ) -> StreamSession:
        provider = self.providers[target.provider]
        upstream = replace(request, model=target.model)
        delay = self.settings.retry_base_seconds
        attempts = 0
        while True:
            attempts += 1
            agen = provider.stream(upstream)
            try:
                first = await agen.__anext__()
            except StopAsyncIteration:
                return StreamSession(target.provider, target.model, attempts, _empty())
            except ProviderError as exc:
                await agen.aclose()
                if not exc.retryable or attempts >= self.settings.max_attempts:
                    raise
            else:
                return StreamSession(
                    target.provider,
                    target.model,
                    attempts,
                    _prefix(first, agen),
                )
            await self._sleep(delay)
            delay = min(delay * 2, self.settings.retry_max_seconds)

    def _count_fallback(self, chain: list[Target], index: int) -> None:
        if index + 1 >= len(chain):
            return
        FALLBACKS.labels(
            from_provider=chain[index].provider,
            to_provider=chain[index + 1].provider,
        ).inc()


async def _async_sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def _empty() -> AsyncIterator[StreamEvent]:
    for _ in ():
        yield StreamEvent(kind="delta")


def ollama_base_url(url: str) -> str:
    base = url.rstrip("/")
    if base.endswith("/v1"):
        return base
    return f"{base}/v1"


def build_runtime(
    settings: Settings,
) -> tuple[dict, dict[str, list[Target]], dict[str, CircuitBreaker]]:
    """Providers that have a key or URL set are the only ones placed on real aliases.

    The mock stays off `fast` and `default` once a real provider exists, so a
    Groq outage fails over to Gemini or Ollama and never to a fake answer.
    `mock` and `fallback-demo` remain available while ENABLE_MOCK is true.
    """
    providers: dict = {}
    timeout = settings.provider_timeout_seconds
    if settings.groq_api_key:
        providers["groq"] = OpenAICompatProvider(
            "groq", settings.groq_base_url, settings.groq_api_key, timeout
        )
    if settings.gemini_api_key:
        providers["gemini"] = OpenAICompatProvider(
            "gemini", settings.gemini_base_url, settings.gemini_api_key, timeout
        )
    if settings.ollama_base_url:
        providers["ollama"] = OpenAICompatProvider(
            "ollama", ollama_base_url(settings.ollama_base_url), "", timeout
        )

    fast: list[Target] = []
    default: list[Target] = []
    if "groq" in providers:
        fast.append(Target("groq", settings.groq_model))
    if "gemini" in providers:
        fast.append(Target("gemini", settings.gemini_model))
    if "ollama" in providers:
        fast.append(Target("ollama", settings.ollama_model))
    if "gemini" in providers:
        default.append(Target("gemini", settings.gemini_model))
    if "groq" in providers:
        default.append(Target("groq", settings.groq_model))
    if "ollama" in providers:
        default.append(Target("ollama", settings.ollama_model))

    chains: dict[str, list[Target]] = {}
    if fast:
        chains["fast"] = fast
    if default:
        chains["default"] = default

    if settings.enable_mock:
        providers["mock"] = MockProvider("mock")
        providers["mock-fail"] = MockProvider("mock-fail", fail=True, status=503)
        chains["mock"] = [Target("mock", "mock")]
        chains["fallback-demo"] = [Target("mock-fail", "mock"), Target("mock", "mock")]
        chains.setdefault("fast", [Target("mock", "mock")])
        chains.setdefault("default", [Target("mock", "mock")])

    breakers = {
        name: CircuitBreaker(
            name,
            threshold=settings.breaker_failure_threshold,
            reset_seconds=settings.breaker_reset_seconds,
        )
        for name in providers
    }
    return providers, chains, breakers


async def _prefix(
    first: StreamEvent, rest: AsyncIterator[StreamEvent]
) -> AsyncIterator[StreamEvent]:
    yield first
    async for event in rest:
        yield event
