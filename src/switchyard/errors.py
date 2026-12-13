class SwitchyardError(Exception):
    """Error returned to the caller as an OpenAI-shaped JSON body."""

    def __init__(self, message: str, *, status: int, code: str) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code


class Unauthorized(SwitchyardError):
    def __init__(self, message: str = "Invalid API key.") -> None:
        super().__init__(message, status=401, code="invalid_api_key")


class BudgetExceeded(SwitchyardError):
    def __init__(self, message: str) -> None:
        super().__init__(message, status=402, code="budget_exceeded")


class RateLimited(SwitchyardError):
    def __init__(self, message: str, *, retry_after_ms: int) -> None:
        super().__init__(message, status=429, code="rate_limit_exceeded")
        self.retry_after_ms = retry_after_ms


class RateLimitUnavailable(SwitchyardError):
    def __init__(self) -> None:
        super().__init__(
            "Rate limit store is unavailable.",
            status=503,
            code="rate_limit_unavailable",
        )


class NotFound(SwitchyardError):
    def __init__(self, message: str) -> None:
        super().__init__(message, status=404, code="not_found")


class UnknownModel(SwitchyardError):
    def __init__(self, model: str, available: list[str]) -> None:
        names = ", ".join(sorted(available)) or "(none configured)"
        super().__init__(
            f"Unknown model '{model}'. Configured aliases: {names}.",
            status=404,
            code="model_not_found",
        )


class ProviderError(Exception):
    """Failure from one provider attempt. The router decides whether to retry or fall over."""

    def __init__(self, message: str, *, status: int, retryable: bool) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.retryable = retryable


class AllProvidersFailed(SwitchyardError):
    def __init__(self, last: ProviderError | None) -> None:
        detail = last.message if last else "no provider accepted the request"
        super().__init__(
            f"Every provider in the chain failed. Last error: {detail}",
            status=502,
            code="providers_unavailable",
        )
