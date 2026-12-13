from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Process configuration. Every field is an environment variable of the same name."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    database_path: str = "data/switchyard.db"
    redis_url: str = "redis://localhost:6379/0"
    admin_api_key: str = ""

    bootstrap_team_name: str = ""
    bootstrap_api_key: str = ""
    bootstrap_token_budget: int = 1_000_000
    bootstrap_cost_budget_usd: float = 0.0
    bootstrap_team_rps: float = 10.0
    bootstrap_team_burst: int = 20
    bootstrap_key_rps: float = 5.0
    bootstrap_key_burst: int = 10

    # "open" serves the request when Redis cannot be reached. Budgets still apply.
    # "closed" rejects the request so a cache outage cannot bypass rate limits.
    rate_limit_on_redis_error: str = "open"

    groq_api_key: str = ""
    groq_base_url: str = "https://api.groq.com/openai/v1"
    groq_model: str = "llama-3.1-8b-instant"

    gemini_api_key: str = ""
    gemini_base_url: str = "https://generativelanguage.googleapis.com/v1beta/openai"
    gemini_model: str = "gemini-2.0-flash"

    # Set to the Ollama server origin, for example http://127.0.0.1:11434.
    # Leave empty to keep Ollama out of the chain.
    ollama_base_url: str = ""
    ollama_model: str = "llama3.2"

    enable_mock: bool = True

    provider_timeout_seconds: float = 20.0
    max_attempts: int = 2
    retry_base_seconds: float = 0.2
    retry_max_seconds: float = 1.0
    breaker_failure_threshold: int = 5
    breaker_reset_seconds: float = 30.0

    # Applied when the client does not send max_tokens, so the reservation has a ceiling.
    default_max_tokens: int = 256

    # Optional JSON, USD per 1M tokens:
    # {"groq": {"prompt": 0.05, "completion": 0.08}}
    # Empty means every provider is priced at 0, which matches the free tiers.
    switchyard_prices: str = ""

    otel_exporter_otlp_endpoint: str = ""
    otel_service_name: str = "switchyard"

    def redis_fail_open(self) -> bool:
        return self.rate_limit_on_redis_error.strip().lower() != "closed"
