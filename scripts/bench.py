"""Measure gateway overhead, fallback, and rate-limit behavior against the mock provider.

Uses Redis database 15 on the host in REDIS_URL (default 127.0.0.1:6379) and
flushes that database. No real provider is called.

    python scripts/bench.py
"""

from __future__ import annotations

import json
import math
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
import redis

WARMUP = 30
OVERHEAD_N = 300
FALLBACK_N = 100
RATE_SENT = 30
RATE_BURST = 5
RATE_RPS = 0.1


def redis_url() -> str:
    raw = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/15")
    parts = urlsplit(raw)
    return urlunsplit((parts.scheme, parts.netloc, "/15", "", ""))


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    if not ordered:
        raise RuntimeError("no samples")
    rank = (len(ordered) - 1) * p
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    weight = rank - low
    return ordered[low] * (1 - weight) + ordered[high] * weight


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_until_ready(base: str, process: subprocess.Popen, timeout_s: float = 15) -> None:
    deadline = time.perf_counter() + timeout_s
    last_error = "not started"
    while time.perf_counter() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"gateway exited early with status {process.returncode}")
        try:
            response = httpx.get(f"{base}/health", timeout=1)
            if response.status_code == 200:
                return
            last_error = f"status {response.status_code}"
        except httpx.HTTPError as exc:
            last_error = str(exc)
        time.sleep(0.05)
    raise RuntimeError(f"gateway did not become healthy: {last_error}")


def post(client: httpx.Client, base: str, key: str, model: str) -> tuple[httpx.Response, float]:
    started = time.perf_counter()
    response = client.post(
        f"{base}/v1/chat/completions",
        headers={"Authorization": f"Bearer {key}"},
        json={
            "model": model,
            "messages": [{"role": "user", "content": "bench"}],
            "max_tokens": 16,
        },
    )
    return response, (time.perf_counter() - started) * 1000


def split_overhead(response: httpx.Response, elapsed_ms: float) -> tuple[float, float]:
    provider_ms = float(response.headers["x-switchyard-provider-ms"])
    handler_ms = float(response.headers["x-switchyard-handler-ms"])
    return elapsed_ms - provider_ms, handler_ms - provider_ms


def stop(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def run_cases(base: str) -> dict:
    admin = {"Authorization": "Bearer bench-admin"}
    with httpx.Client(timeout=30) as client:
        team = client.post(
            f"{base}/admin/teams",
            headers=admin,
            json={
                "name": "support",
                "token_budget": 10_000_000,
                "cost_budget_usd": 0,
                "rate_limit_rps": 5000,
                "rate_limit_burst": 5000,
            },
        )
        team.raise_for_status()
        team_id = team.json()["id"]
        wide = client.post(
            f"{base}/admin/teams/{team_id}/keys",
            headers=admin,
            json={"name": "wide", "rate_limit_rps": 5000, "rate_limit_burst": 5000},
        )
        wide.raise_for_status()
        wide_key = wide.json()["api_key"]

        for _ in range(WARMUP):
            response, _elapsed = post(client, base, wide_key, "mock")
            if response.status_code != 200:
                raise RuntimeError(f"warmup failed: {response.status_code} {response.text}")

        client_over: list[float] = []
        handler_over: list[float] = []
        for _ in range(OVERHEAD_N):
            response, elapsed = post(client, base, wide_key, "mock")
            if response.status_code != 200:
                raise RuntimeError(
                    f"overhead request failed: {response.status_code} {response.text}"
                )
            client_ms, handler_ms = split_overhead(response, elapsed)
            client_over.append(client_ms)
            handler_over.append(handler_ms)

        providers: dict[str, int] = {}
        succeeded = 0
        for _ in range(FALLBACK_N):
            response, _elapsed = post(client, base, wide_key, "fallback-demo")
            provider = response.headers.get("x-switchyard-provider", "")
            label = provider or str(response.status_code)
            providers[label] = providers.get(label, 0) + 1
            if response.status_code == 200 and provider == "mock":
                succeeded += 1

        tight = client.post(
            f"{base}/admin/teams/{team_id}/keys",
            headers=admin,
            json={"name": "tight", "rate_limit_rps": RATE_RPS, "rate_limit_burst": RATE_BURST},
        )
        tight.raise_for_status()
        tight_key = tight.json()["api_key"]
        allowed = 0
        limited = 0
        other = 0
        started = time.perf_counter()
        for _ in range(RATE_SENT):
            response, _elapsed = post(client, base, tight_key, "mock")
            if response.status_code == 200:
                allowed += 1
            elif response.status_code == 429:
                limited += 1
            else:
                other += 1
        elapsed_s = time.perf_counter() - started
        expected_max = RATE_BURST + math.floor(RATE_RPS * elapsed_s) + 1

    return {
        "redis_url": redis_url(),
        "overhead": {
            "description": (
                "Sequential requests to the in-process mock with no added delay, "
                "after a warmup. Client time minus X-Switchyard-Provider-Ms includes "
                "one localhost HTTP round trip. Handler time is X-Switchyard-Handler-Ms "
                "minus the same provider time. Percentiles use linear interpolation. "
                "Printed times are rounded to two decimal places."
            ),
            "warmup": WARMUP,
            "n": OVERHEAD_N,
            "client_p50_ms": round(percentile(client_over, 0.50), 2),
            "client_p95_ms": round(percentile(client_over, 0.95), 2),
            "handler_p50_ms": round(percentile(handler_over, 0.50), 2),
            "handler_p95_ms": round(percentile(handler_over, 0.95), 2),
        },
        "fallback": {
            "description": (
                "Alias fallback-demo. mock-fail returns 503, then mock returns 200. "
                "MAX_ATTEMPTS=2, RETRY_BASE_SECONDS=0.05, breaker threshold 5."
            ),
            "n": FALLBACK_N,
            "succeeded": succeeded,
            "success_rate": round(succeeded / FALLBACK_N, 2),
            "providers": providers,
        },
        "rate_limit": {
            "description": (
                "A fresh key bucket with the configured burst and refill, "
                "requests sent with no delay. The team bucket is much larger. "
                "Elapsed time is rounded to two decimal places."
            ),
            "burst": RATE_BURST,
            "rps": RATE_RPS,
            "sent": RATE_SENT,
            "allowed": allowed,
            "limited": limited,
            "other": other,
            "elapsed_s": round(elapsed_s, 2),
            "expected_min": RATE_BURST,
            "expected_max": expected_max,
        },
    }


def format_report(report: dict) -> str:
    overhead = report["overhead"]
    fallback = report["fallback"]
    rate = report["rate_limit"]
    return "\n".join(
        [
            f"client p50: {overhead['client_p50_ms']:.2f} ms",
            f"client p95: {overhead['client_p95_ms']:.2f} ms",
            f"handler p50: {overhead['handler_p50_ms']:.2f} ms",
            f"handler p95: {overhead['handler_p95_ms']:.2f} ms",
            f"fallback: {fallback['succeeded']} of {fallback['n']}",
            (
                f"rate limit: {rate['allowed']} allowed, "
                f"{rate['limited']} rejected, {rate['elapsed_s']:.2f} s"
            ),
        ]
    )


def main() -> int:
    url = redis_url()
    store = redis.Redis.from_url(url, decode_responses=True)
    try:
        store.ping()
    except redis.RedisError as exc:
        print(f"Redis is not reachable at {url}: {exc}", file=sys.stderr)
        return 1
    store.flushdb()
    store.close()

    port = free_port()
    base = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as tmp:
        log_path = Path(tmp) / "gateway.log"
        env = os.environ.copy()
        env.update(
            {
                "DATABASE_PATH": str(Path(tmp) / "bench.db"),
                "REDIS_URL": url,
                "ADMIN_API_KEY": "bench-admin",
                "BOOTSTRAP_TEAM_NAME": "",
                "BOOTSTRAP_API_KEY": "",
                "GROQ_API_KEY": "",
                "GEMINI_API_KEY": "",
                "OLLAMA_BASE_URL": "",
                "SWITCHYARD_PRICES": "",
                "ENABLE_MOCK": "true",
                "RATE_LIMIT_ON_REDIS_ERROR": "closed",
                "MAX_ATTEMPTS": "2",
                "RETRY_BASE_SECONDS": "0.05",
                "RETRY_MAX_SECONDS": "0.2",
                "BREAKER_FAILURE_THRESHOLD": "5",
                "BREAKER_RESET_SECONDS": "30",
                "PROVIDER_TIMEOUT_SECONDS": "5",
                "DEFAULT_MAX_TOKENS": "16",
            }
        )
        with log_path.open("w") as log_file:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "switchyard.main:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(port),
                    "--log-level",
                    "warning",
                ],
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )
            try:
                wait_until_ready(base, process)
                report = run_cases(base)
            finally:
                stop(process)
        if process.returncode not in (0, -signal.SIGTERM):
            sys.stderr.write(log_path.read_text(errors="replace"))

    text = json.dumps(report, indent=2)
    print(format_report(report))
    Path("bench-results.json").write_text(text + "\n")
    rate = report["rate_limit"]
    if report["fallback"]["succeeded"] != report["fallback"]["n"]:
        return 1
    if not (rate["expected_min"] <= rate["allowed"] <= rate["expected_max"]):
        return 1
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1) from exc
