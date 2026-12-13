import threading
import time
from collections.abc import Callable

from switchyard.metrics import BREAKER_STATE

CLOSED = 0
HALF_OPEN = 1
OPEN = 2


class CircuitBreaker:
    """Per-provider breaker. State lives in this process, not in Redis.

    A provider outage trips one breaker and every alias that lists that provider
    stops calling it. Per-model breakers would keep sending traffic to a dead host
    through a different alias.
    """

    def __init__(
        self,
        name: str,
        *,
        threshold: int,
        reset_seconds: float,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.name = name
        self.threshold = threshold
        self.reset_seconds = reset_seconds
        self._clock = clock or time.monotonic
        self.state = CLOSED
        self.failures = 0
        self.open_until = 0.0
        self.half_open_inflight = False
        self._lock = threading.Lock()
        self._publish()

    def acquire(self) -> bool:
        with self._lock:
            if self.state == CLOSED:
                return True
            if self.state == OPEN:
                if self._clock() < self.open_until:
                    return False
                self.state = HALF_OPEN
                self.half_open_inflight = True
                self._publish()
                return True
            if self.half_open_inflight:
                return False
            self.half_open_inflight = True
            return True

    def record_success(self) -> None:
        with self._lock:
            self.failures = 0
            self.half_open_inflight = False
            self.state = CLOSED
            self._publish()

    def record_failure(self) -> None:
        with self._lock:
            self.half_open_inflight = False
            if self.state == HALF_OPEN:
                self.state = OPEN
                self.open_until = self._clock() + self.reset_seconds
                self._publish()
                return
            self.failures += 1
            if self.failures >= self.threshold:
                self.state = OPEN
                self.open_until = self._clock() + self.reset_seconds
            self._publish()

    def record_neutral(self) -> None:
        """A non-retryable response (a bad request) says nothing about provider health."""
        with self._lock:
            self.half_open_inflight = False

    def _publish(self) -> None:
        BREAKER_STATE.labels(provider=self.name).set(self.state)
