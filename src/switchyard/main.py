import logging
import math
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from switchyard import __version__
from switchyard.api import admin_router, chat_router
from switchyard.config import Settings
from switchyard.db import Database
from switchyard.errors import RateLimited, SwitchyardError
from switchyard.ratelimit import RateLimiter
from switchyard.routing import Router, build_runtime
from switchyard.tracing import setup_tracing
from switchyard.usage import load_prices

log = logging.getLogger("switchyard")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    mode = settings.rate_limit_on_redis_error.strip().lower()
    if mode not in {"open", "closed"}:
        raise ValueError("RATE_LIMIT_ON_REDIS_ERROR must be 'open' or 'closed'")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)

    db = Database(settings.database_path)
    providers, chains, breakers = build_runtime(settings)
    gateway = Router(providers, chains, breakers, settings)
    prices = load_prices(settings.switchyard_prices)
    setup_tracing(settings)
    if not chains:
        log.warning("no model aliases are configured")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # The client is created on the serving loop. TestClient and uvicorn each
        # run their own loop, and an async Redis client must not be built on another one.
        # A short timeout so a dead Redis fails the script quickly. The rate-limit
        # policy (open or closed) then decides the request, instead of the caller
        # waiting on a TCP timeout.
        app.state.redis = Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=0.5,
            socket_timeout=0.5,
        )
        app.state.limiter = RateLimiter(app.state.redis, fail_open=settings.redis_fail_open())
        db.bootstrap(settings)
        yield
        for provider in providers.values():
            await provider.aclose()
        await app.state.redis.aclose()

    app = FastAPI(title="Switchyard", version=__version__, lifespan=lifespan)
    app.state.settings = settings
    app.state.db = db
    app.state.router = gateway
    app.state.breakers = breakers
    app.state.prices = prices

    @app.exception_handler(SwitchyardError)
    async def handle_switchyard_error(_request: Request, exc: SwitchyardError) -> JSONResponse:
        headers: dict[str, str] = {}
        if isinstance(exc, RateLimited):
            headers["Retry-After"] = str(max(1, math.ceil(exc.retry_after_ms / 1000)))
        return JSONResponse(
            status_code=exc.status,
            content={"error": {"message": exc.message, "type": exc.code, "code": exc.code}},
            headers=headers,
        )

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/ready")
    async def ready(request: Request):
        try:
            await request.app.state.redis.ping()
        except Exception:
            log.warning("redis ping failed")
            return JSONResponse({"status": "redis_unavailable"}, status_code=503)
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    app.include_router(chat_router)
    app.include_router(admin_router)
    return app


app = create_app()
