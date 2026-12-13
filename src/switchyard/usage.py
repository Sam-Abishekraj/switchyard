import json
from dataclasses import dataclass

from switchyard.config import Settings


@dataclass(frozen=True)
class Usage:
    prompt_tokens: int
    completion_tokens: int

    @property
    def total(self) -> int:
        return self.prompt_tokens + self.completion_tokens


def estimate_prompt_tokens(texts: list[str]) -> int:
    """Rough stand-in for a tokenizer. Real providers replace this with their usage field."""
    chars = sum(len(text) for text in texts)
    return max(1, (chars + 3) // 4)


def estimate_completion_tokens(text: str) -> int:
    if not text:
        return 0
    return max(1, (len(text) + 3) // 4)


def completion_cap(max_tokens: int | None, settings: Settings) -> int:
    if max_tokens is None:
        return settings.default_max_tokens
    return max_tokens


def load_prices(raw: str) -> dict[str, dict[str, float]]:
    if not raw.strip():
        return {}
    parsed = json.loads(raw)
    prices: dict[str, dict[str, float]] = {}
    for provider, rates in parsed.items():
        prices[str(provider)] = {
            "prompt": float(rates.get("prompt", 0)),
            "completion": float(rates.get("completion", 0)),
        }
    return prices


def token_cost(provider: str, usage: Usage, prices: dict[str, dict[str, float]]) -> float:
    rates = prices.get(provider, {"prompt": 0.0, "completion": 0.0})
    return (
        usage.prompt_tokens * rates["prompt"] + usage.completion_tokens * rates["completion"]
    ) / 1_000_000


def reservation_cost(
    providers: list[str],
    prompt_tokens: int,
    completion_tokens: int,
    prices: dict[str, dict[str, float]],
) -> float:
    """Reserve the highest price in the chain so a fallback still fits the cost budget."""
    worst = 0.0
    usage = Usage(prompt_tokens, completion_tokens)
    for provider in providers:
        worst = max(worst, token_cost(provider, usage, prices))
    return worst
