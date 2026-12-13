# Switchyard

Switchyard is an OpenAI-compatible proxy for a company where support, analytics, and engineering share LLM access. Finance caps spend per team for the month. If the provider a request was sent to is down or rate-limited, the gateway tries the next one in that model's chain instead of failing the product.

## Architecture

```mermaid
flowchart TB
  subgraph teams [Teams]
    support[Support]
    analytics[Analytics]
    engineering[Engineering]
  end
  teams --> gateway[Switchyard]
  gateway --> redis[(Redis token buckets)]
  gateway --> sqlite[(SQLite teams, keys, usage)]
  gateway --> groq[Groq]
  gateway --> gemini[Gemini]
  gateway --> ollama[Ollama]
  gateway --> prom[Prometheus]
  prom --> grafana[Grafana]
```

The mock provider lives inside the gateway process. It is not a separate service. Prometheus scrapes `GET /metrics`. Traces are OpenTelemetry spans. They are exported only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set, so the default stack does not run a collector.

## Request flow

1. The caller sends `POST /v1/chat/completions` with a team API key as a bearer token. The key is stored as a SHA-256 hash.
2. The model name is an alias (`fast`, `default`, `mock`, or `fallback-demo`). The alias expands to an ordered list of providers.
3. The gateway reserves tokens and estimated cost against the team's UTC month. If the reservation does not fit, the response is HTTP 402 with `error.code` `budget_exceeded`.
4. One Redis Lua script refills the team bucket and the key bucket and takes one token from both, or from neither.
5. The router walks the chain. A provider whose circuit breaker is open is skipped. A 429, a 5xx, a timeout, or a connection error is retried with backoff, then the next provider is tried. A 4xx other than 429 is returned to the caller.
6. Token totals come from the provider `usage` object. The reservation is replaced with those totals. The response is an OpenAI chat completion. `X-Switchyard-Provider` says which provider answered.

Streaming is the same path up to the provider. SSE starts only after a provider has produced its first event, so a failure before that still falls over. A failure after the first byte ends the stream.

`docs/DESIGN.md` has the reservation SQL, the Lua script's rules, and the breaker states.

## Decisions

**Token bucket, one script for two buckets.** A team needs a burst (the bucket size) and a sustained rate (the refill). A fixed window would allow twice the rate at the boundary. The team limit and the key limit have to move together: if the key bucket says no, the team bucket must not have been charged. Redis runs the script by itself, so the check and the update are one atomic step.

**A breaker per provider, in this process.** Groq being down is a property of Groq, not of one alias. A per-model breaker would keep calling Groq through `default` after `fast` had already seen it fail. The state is local to the process. A second replica would have its own view. Sharing that in Redis is more machinery than a single gateway node needs.

**Redis down.** `RATE_LIMIT_ON_REDIS_ERROR=open` (the default) lets the request through and increments `switchyard_redis_errors_total`. The monthly budget still applies, because that check is SQLite. `closed` returns 503 until Redis answers. Open is the default so a Redis restart does not take every product down with it. During that window the rate limits are not enforced.

**Budget before the call.** The gateway does not know the real token count until the provider responds, so it reserves an estimate first: a chars/4 prompt estimate plus `max_tokens` (or 256 if the client left it off). That same cap is sent upstream. After the call, the estimate is replaced with the provider's counts. Prices default to $0 because Groq, Gemini, and Ollama are used here on free tiers. Set `SWITCHYARD_PRICES` if you want the cost budget to mean something.

**Mock stays off the real chain.** With no keys configured, `fast` and `default` point at the mock, so the stack runs with nothing to pay for. Once Groq, Gemini, or Ollama is configured, those aliases do not fall through to the mock. A fake completion is worse than an error. `mock` and `fallback-demo` stay available while `ENABLE_MOCK=true`, which is the default. Set `ENABLE_MOCK=false` when you do not want them.

`fast` is Groq, then Gemini, then Ollama. `default` is Gemini, then Groq, then Ollama. A provider is omitted from both when its key or URL is empty. Model ids are `GROQ_MODEL`, `GEMINI_MODEL`, and `OLLAMA_MODEL`. Free-tier names change, so those env vars are the place to update them.

## Run

Docker Compose starts the gateway, Redis, Prometheus, and Grafana. The memory caps in `docker-compose.yml` are 96 MB, 512 MB, 384 MB, and 384 MB. Ollama is not in the file. Its weights are the thing that would blow the memory budget. If you already run it on the host:

```bash
# in .env
OLLAMA_BASE_URL=http://host.docker.internal:11434
```

```bash
docker compose up --build
```

The compose file fills in local defaults when `.env` does not. Change them before the port is reachable past your laptop.

| | |
| --- | --- |
| Gateway | http://localhost:8000 |
| Admin key | `dev-admin-change-me` |
| Team `support` key | `sk-local-demo-change-me` |
| Grafana | http://localhost:3000 (anonymous view, admin / admin) |
| Prometheus | http://localhost:9090 |

With no provider keys, `fast` is the mock. The body is deterministic text, not a model answer.

```bash
curl -s http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer sk-local-demo-change-me" \
  -H "Content-Type: application/json" \
  -d '{"model":"fast","messages":[{"role":"user","content":"hello"}],"max_tokens":32}'
```

A 200 from that call, then a 429 and a 402, on the running stack.

![Chat completion, rate limit, and budget rejection](docs/images/gateway-responses.png)

The same traffic on the Grafana dashboard provisioned with the stack.

![Requests, latency, fallbacks, 429s, and budget rejections](docs/images/grafana-dashboard.png)

Prometheus scraping the gateway.

![Switchyard target up in Prometheus](docs/images/prometheus-targets.png)

Add `"stream": true` for SSE. Create another team with the admin key:

```bash
curl -s http://localhost:8000/admin/teams \
  -H "Authorization: Bearer dev-admin-change-me" \
  -H "Content-Type: application/json" \
  -d '{"name":"analytics","token_budget":500000,"cost_budget_usd":0,"rate_limit_rps":5,"rate_limit_burst":10}'
```

`POST /admin/teams/{id}/keys` returns the raw key once. `GET /admin/teams/{id}` shows the current month's usage and key prefixes. `PATCH /admin/teams/{id}` changes the budget and the team rate limit. `DELETE /admin/teams/{id}/keys/{key_id}` revokes a key.

Without Docker, use Python 3.12, a virtualenv, and a local Redis:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
redis-server --daemonize yes --port 6379 --save "" --appendonly no
export ADMIN_API_KEY=dev-admin
export BOOTSTRAP_TEAM_NAME=support
export BOOTSTRAP_API_KEY=sk-local-demo
export REDIS_URL=redis://127.0.0.1:6379/0
uvicorn switchyard.main:app --host 127.0.0.1 --port 8000
```

Copy `.env.example` to `.env` for the rest of the settings. An empty `GROQ_API_KEY` or `GEMINI_API_KEY` leaves that provider out. `OLLAMA_BASE_URL` empty leaves Ollama out.

Tests need Redis on localhost. They use database 15 and flush it.

```bash
pytest
```

GitHub Actions runs `ruff check` and `pytest` against a Redis service container.

## Measured results

One run of `python scripts/bench.py` on a 4 vCPU Intel Xeon VM, Python 3.12, Redis 7.0.15 on localhost. The script flushes Redis database 15, starts the gateway, and talks only to the mock provider. No Groq or Gemini key was set. The script prints times rounded to two decimal places, which is what this table shows. A second run will move them a little.

Overhead is caller time minus `X-Switchyard-Provider-Ms`: 300 requests after 30 warmup, one at a time, mock with no added delay. That includes one localhost HTTP round trip. Handler time is `X-Switchyard-Handler-Ms` minus the same provider time. Fallback uses `fallback-demo` (`MAX_ATTEMPTS=2`, `RETRY_BASE_SECONDS=0.05`, breaker threshold 5): the first provider returns 503 and the second returns 200. The rate-limit key has burst 5 and refills at 0.1 tokens per second. The team bucket is much larger. 0.06 s does not refill a sixth token, so 5 allowed is the whole burst.

| Result | Value |
| --- | --- |
| Client p50 | 2.14 ms |
| Client p95 | 2.70 ms |
| Handler p50 | 1.00 ms |
| Handler p95 | 1.32 ms |
| Fallback | 100 of 100 |
| Rate limit | 5 allowed, 25 rejected, 0.06 s |

## Limits

- One process. Breakers and the Prometheus client are in memory. Run one worker. `uvicorn` in the compose file does.
- SQLite is one writer. Do not point several gateways at the same file.
- The prompt estimate can be lower than a provider's tokenizer, so a month can finish slightly over the token budget. The next request is rejected.
- A stream that dies after the first byte is not retried on the next provider.
- Message `content` has to be a string. Tool calls, images, and `n > 1` are ignored or rejected.
- A provider 404 is returned to the caller. It is not treated as an outage.
- The default admin key and bootstrap key in the compose file are for a laptop. They are not a deployment.
- Groq, Gemini, and Ollama were not called in the measurement above. Set the env vars and send a request when you have a free-tier key. Their quotas are separate from the team budget.
