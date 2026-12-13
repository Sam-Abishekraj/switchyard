from prometheus_client import Counter, Gauge, Histogram

REQUESTS = Counter(
    "switchyard_requests_total",
    "Chat completion requests handled by the gateway.",
    ["team", "model", "provider", "outcome"],
)

LATENCY = Histogram(
    "switchyard_request_latency_seconds",
    "Time spent inside the chat handler, including the provider call.",
    ["model"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 40, 60),
)

TOKENS = Counter(
    "switchyard_tokens_total",
    "Tokens reported by the provider that served the request.",
    ["team", "provider", "kind"],
)

FALLBACKS = Counter(
    "switchyard_fallbacks_total",
    "Times the router left a provider for the next one in the chain.",
    ["from_provider", "to_provider"],
)

BREAKER_STATE = Gauge(
    "switchyard_circuit_breaker_state",
    "Circuit breaker state per provider. 0 is closed, 1 is half-open, 2 is open.",
    ["provider"],
)

BUDGET_REJECTIONS = Counter(
    "switchyard_budget_rejections_total",
    "Requests rejected before a provider call because the team budget was exhausted.",
    ["team"],
)

RATE_LIMIT_REJECTIONS = Counter(
    "switchyard_rate_limit_rejections_total",
    "Requests rejected by the team or key token bucket.",
    ["team"],
)

REDIS_ERRORS = Counter(
    "switchyard_redis_errors_total",
    "Redis errors while evaluating the rate limit script.",
)
