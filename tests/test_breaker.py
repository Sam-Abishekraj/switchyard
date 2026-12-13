from switchyard.breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker
from switchyard.metrics import BREAKER_STATE


def _breaker(now: list[float], threshold: int = 3) -> CircuitBreaker:
    return CircuitBreaker(
        "primary-test",
        threshold=threshold,
        reset_seconds=10,
        clock=lambda: now[0],
    )


def test_opens_after_consecutive_failures_and_closes_on_success():
    now = [0.0]
    breaker = _breaker(now)
    assert breaker.acquire()
    breaker.record_failure()
    breaker.record_failure()
    assert breaker.state == CLOSED
    breaker.record_failure()
    assert breaker.state == OPEN
    assert breaker.acquire() is False

    now[0] = 10
    assert breaker.acquire() is True
    assert breaker.state == HALF_OPEN
    assert breaker.acquire() is False
    breaker.record_success()
    assert breaker.state == CLOSED
    assert breaker.failures == 0
    assert breaker.acquire() is True


def test_half_open_failure_reopens():
    now = [0.0]
    breaker = _breaker(now, threshold=1)
    breaker.record_failure()
    assert breaker.state == OPEN
    now[0] = 10
    assert breaker.acquire() is True
    breaker.record_failure()
    assert breaker.state == OPEN
    assert breaker.open_until == 20
    assert breaker.acquire() is False


def test_neutral_does_not_count_as_a_failure_and_releases_the_trial():
    now = [0.0]
    breaker = _breaker(now, threshold=1)
    breaker.record_failure()
    now[0] = 10
    assert breaker.acquire() is True
    breaker.record_neutral()
    assert breaker.state == HALF_OPEN
    assert breaker.half_open_inflight is False
    assert breaker.failures == 1
    assert breaker.acquire() is True


def test_gauge_follows_state():
    now = [0.0]
    breaker = _breaker(now, threshold=1)
    assert BREAKER_STATE.labels(provider="primary-test")._value.get() == CLOSED
    breaker.record_failure()
    assert BREAKER_STATE.labels(provider="primary-test")._value.get() == OPEN
    now[0] = 10
    breaker.acquire()
    assert BREAKER_STATE.labels(provider="primary-test")._value.get() == HALF_OPEN
