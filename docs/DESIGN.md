# Design

This note is the part that does not fit in the README: the budget reservation, the rate-limit script, and the rules the router uses. The code that does each thing is named below.

## Budget reservation

`Database.reserve` in `src/switchyard/db.py` is one `UPDATE` with the ceiling in the `WHERE` clause. SQLite applies it under the process lock, so two requests cannot both be granted the last tokens.

The gateway reserves `prompt estimate + completion cap` before the provider call. The prompt estimate is at least 1, otherwise `ceil(character count / 4)`. The completion cap is the client's `max_tokens`, or `DEFAULT_MAX_TOKENS` (256) when the client omits it. That cap is also sent upstream, so a request cannot generate more completion tokens than it reserved.

After the provider responds, `commit_usage` adds the provider's `usage` and releases the reservation. Free-tier providers are priced at $0 unless `SWITCHYARD_PRICES` sets a USD-per-1M-token rate. The reservation uses the highest price in the alias chain, so falling over to a more expensive provider still fits the cost budget.

If the provider omits `usage`, the gateway fills it with the same chars/4 estimate and sets `X-Switchyard-Usage-Estimated: true`. A provider tokenizer that counts higher than chars/4 can land slightly over the token budget. The next request is rejected.

A stream that fails before the first byte releases the reservation. A stream that already sent text counts that text. The router does not fail over once the body has started.

## Rate limit

`src/switchyard/ratelimit.py` holds the Lua script. One `EVAL` refills the team bucket and the key bucket, then either takes one token from both or from neither. Checking them in two round trips would let a request consume a team token and then lose the key check.

The bucket stores the token balance and a timestamp. Refill is `min(capacity, balance + elapsed_seconds * rate)`. Capacity is the burst. Rate is the sustained requests per second. A missing key is a full bucket. The key expires only after a full refill, so expiry matches the state an idle bucket would have reached anyway.

The Redis client uses a 0.5s socket timeout. `RATE_LIMIT_ON_REDIS_ERROR=open` (the default) allows the request when Redis raises, and increments `switchyard_redis_errors_total`. The monthly budget still applies, because that check is SQLite. `closed` returns 503 instead. Open is the default so a Redis restart does not take down every product that shares the proxy. The cost is that rate limits are not enforced during the outage.

## Router

`Router` in `src/switchyard/routing.py` walks the alias in order.

Retryable failures are HTTP 429, HTTP 5xx, timeouts, and connection errors. Those are retried on the same provider up to `MAX_ATTEMPTS`, with exponential backoff capped by `RETRY_MAX_SECONDS`. A 400-class response is the client's request, not a dead provider: it is returned immediately and the breaker is left alone.

Each failed request, after its retries are used up, counts as one breaker failure. `CircuitBreaker` in `src/switchyard/breaker.py` opens after `BREAKER_FAILURE_THRESHOLD` consecutive failures, stays open for `BREAKER_RESET_SECONDS`, then allows one trial (half-open). A success closes it. A second request during that trial is skipped, so a herd does not all probe a sick provider. The breaker is per provider, in this process. A second gateway replica has its own breaker. That is deliberate: sharing breaker state in Redis would be more moving parts than this single-node setup needs.

`fast` prefers Groq, then Gemini, then Ollama, skipping any that are not configured. `default` prefers Gemini, then Groq, then Ollama. The mock provider is on those aliases only when nothing else is configured. `fallback-demo` is always mock-fail then mock, for the bench and the tests.

## Storage

One SQLite file, WAL mode. Teams, hashed API keys, and one usage row per team per UTC month. The raw key is returned once at creation and is not stored. This is the right store for one gateway process. It is not a multi-writer database.
