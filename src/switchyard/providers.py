import asyncio
import hashlib
import json
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass

import httpx

from switchyard.errors import ProviderError
from switchyard.usage import Usage, estimate_completion_tokens, estimate_prompt_tokens


@dataclass(frozen=True)
class ChatMessage:
    role: str
    content: str


@dataclass
class ProviderRequest:
    model: str
    messages: list[ChatMessage]
    temperature: float | None
    max_tokens: int | None
    # Honored only by the mock provider. Real providers never see these.
    mock_status: int | None = None
    mock_latency_s: float | None = None


@dataclass
class ProviderResult:
    content: str
    usage: Usage
    usage_estimated: bool
    model: str
    provider_ms: float = 0.0


@dataclass
class StreamEvent:
    kind: str
    text: str = ""
    usage: Usage | None = None
    usage_estimated: bool = False


def retryable_status(status: int) -> bool:
    return status == 429 or status >= 500


def _message_from_response(status: int, body: bytes) -> str:
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict) and error.get("message"):
            return str(error["message"])
        if payload.get("message"):
            return str(payload["message"])
    text = body.decode(errors="replace").strip()
    if text:
        return text[:300]
    return f"provider returned HTTP {status}"


def _usage_from_payload(raw: object, request: ProviderRequest, content: str) -> tuple[Usage, bool]:
    if isinstance(raw, dict) and (
        raw.get("prompt_tokens") is not None or raw.get("completion_tokens") is not None
    ):
        return (
            Usage(
                prompt_tokens=int(raw.get("prompt_tokens") or 0),
                completion_tokens=int(raw.get("completion_tokens") or 0),
            ),
            False,
        )
    prompt = estimate_prompt_tokens([message.content for message in request.messages])
    return Usage(prompt, estimate_completion_tokens(content)), True


class OpenAICompatProvider:
    """Groq, Gemini's OpenAI endpoint, and Ollama all speak this shape."""

    def __init__(self, name: str, base_url: str, api_key: str, timeout_seconds: float) -> None:
        self.name = name
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(timeout_seconds))

    async def aclose(self) -> None:
        await self.client.aclose()

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        return headers

    def _body(self, request: ProviderRequest, stream: bool) -> dict:
        body: dict = {
            "model": request.model,
            "messages": [
                {"role": message.role, "content": message.content} for message in request.messages
            ],
            "stream": stream,
        }
        if request.temperature is not None:
            body["temperature"] = request.temperature
        if request.max_tokens is not None:
            body["max_tokens"] = request.max_tokens
        if stream:
            body["stream_options"] = {"include_usage": True}
        return body

    async def complete(self, request: ProviderRequest) -> ProviderResult:
        try:
            response = await self.client.post(
                f"{self.base_url}/chat/completions",
                json=self._body(request, stream=False),
                headers=self._headers(),
            )
        except httpx.TimeoutException as exc:
            raise ProviderError("provider timed out", status=504, retryable=True) from exc
        except httpx.TransportError as exc:
            raise ProviderError("provider connection failed", status=503, retryable=True) from exc
        if response.status_code >= 400:
            raise ProviderError(
                _message_from_response(response.status_code, response.content),
                status=response.status_code,
                retryable=retryable_status(response.status_code),
            )
        try:
            payload = response.json()
            content = payload["choices"][0]["message"].get("content") or ""
        except (json.JSONDecodeError, KeyError, IndexError, TypeError) as exc:
            raise ProviderError(
                "provider returned an unexpected payload",
                status=502,
                retryable=True,
            ) from exc
        usage, estimated = _usage_from_payload(payload.get("usage"), request, content)
        return ProviderResult(
            content=content,
            usage=usage,
            usage_estimated=estimated,
            model=request.model,
        )

    async def stream(self, request: ProviderRequest) -> AsyncIterator[StreamEvent]:
        try:
            async with self.client.stream(
                "POST",
                f"{self.base_url}/chat/completions",
                json=self._body(request, stream=True),
                headers=self._headers(),
            ) as response:
                if response.status_code >= 400:
                    raw = await response.aread()
                    raise ProviderError(
                        _message_from_response(response.status_code, raw),
                        status=response.status_code,
                        retryable=retryable_status(response.status_code),
                    )
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[len("data:") :].strip()
                    if data == "[DONE]":
                        break
                    try:
                        event = json.loads(data)
                    except json.JSONDecodeError as exc:
                        raise ProviderError(
                            "provider returned a malformed stream event",
                            status=502,
                            retryable=True,
                        ) from exc
                    usage_raw = event.get("usage")
                    if usage_raw:
                        usage, estimated = _usage_from_payload(usage_raw, request, "")
                        yield StreamEvent(kind="usage", usage=usage, usage_estimated=estimated)
                    choices = event.get("choices") or []
                    if not choices:
                        continue
                    delta = choices[0].get("delta") or {}
                    text = delta.get("content") or ""
                    if text:
                        yield StreamEvent(kind="delta", text=text)
        except ProviderError:
            raise
        except httpx.TimeoutException as exc:
            raise ProviderError("provider timed out", status=504, retryable=True) from exc
        except httpx.TransportError as exc:
            raise ProviderError("provider connection failed", status=503, retryable=True) from exc


class MockProvider:
    """Deterministic provider for tests and for running the stack with no API keys.

    The same prompt always produces the same text. Token counts use the chars/4
    estimate. Headers on the gateway request can force a status or a sleep so the
    bench can inject failures without a separate process.
    """

    def __init__(
        self,
        name: str = "mock",
        *,
        fail: bool = False,
        status: int = 503,
        latency_s: float = 0.0,
    ) -> None:
        self.name = name
        self.fail = fail
        self.status = status
        self.latency_s = latency_s

    async def aclose(self) -> None:
        return None

    def _text(self, request: ProviderRequest) -> str:
        last = request.messages[-1].content if request.messages else ""
        digest = hashlib.sha256(last.encode()).hexdigest()[:12]
        return f"switchyard-mock-{digest}"

    async def _gate(self, request: ProviderRequest) -> float:
        delay = self.latency_s if request.mock_latency_s is None else request.mock_latency_s
        started = time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)
        waited_ms = (time.perf_counter() - started) * 1000
        status = self.status if self.fail else 200
        if request.mock_status is not None:
            status = request.mock_status
        if status != 200:
            raise ProviderError(
                f"mock provider returned {status}",
                status=status,
                retryable=retryable_status(status),
            )
        return waited_ms

    def _usage(self, request: ProviderRequest, content: str) -> Usage:
        prompt = estimate_prompt_tokens([message.content for message in request.messages])
        return Usage(prompt, estimate_completion_tokens(content))

    async def complete(self, request: ProviderRequest) -> ProviderResult:
        waited_ms = await self._gate(request)
        content = self._text(request)
        return ProviderResult(
            content=content,
            usage=self._usage(request, content),
            usage_estimated=False,
            model=request.model,
            provider_ms=waited_ms,
        )

    async def stream(self, request: ProviderRequest) -> AsyncIterator[StreamEvent]:
        await self._gate(request)
        content = self._text(request)
        width = max(1, (len(content) + 2) // 3)
        for start in range(0, len(content), width):
            yield StreamEvent(kind="delta", text=content[start : start + width])
        yield StreamEvent(kind="usage", usage=self._usage(request, content), usage_estimated=False)
