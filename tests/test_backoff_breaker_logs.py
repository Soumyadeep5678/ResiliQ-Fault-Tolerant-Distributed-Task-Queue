import json
import logging
import random

import pytest
from pydantic import ValidationError

from resiliq.backoff import backoff_ceiling, backoff_delay
from resiliq.breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker
from resiliq.config import Settings
from resiliq.logs import JsonFormatter, job_id_var

# ---------------------------------------------------------------------------- backoff


@pytest.mark.parametrize(("attempt", "expected"), [(1, 1.0), (2, 2.0), (3, 4.0), (4, 8.0), (5, 16.0)])
def test_ceiling_doubles_each_attempt(attempt, expected):
    assert backoff_ceiling(attempt, base=1.0, cap=300.0) == expected


def test_ceiling_is_capped():
    assert backoff_ceiling(20, base=1.0, cap=300.0) == 300.0


def test_huge_attempt_does_not_overflow():
    assert backoff_ceiling(10_000, base=1.0, cap=60.0) == 60.0


@pytest.mark.parametrize("attempt", [1, 3, 6, 12])
def test_delay_has_equal_jitter_bounds(attempt):
    rng = random.Random(attempt)
    ceiling = backoff_ceiling(attempt, 0.5, 120.0)
    for _ in range(200):
        delay = backoff_delay(attempt, 0.5, 120.0, rng)
        assert ceiling / 2 <= delay <= ceiling


def test_delay_is_jittered():
    rng = random.Random(1)
    assert len({round(backoff_delay(4, 1.0, 300.0, rng), 6) for _ in range(20)}) > 15


@pytest.mark.parametrize(("attempt", "base", "cap"), [(0, 1.0, 10.0), (1, 0.0, 10.0), (1, 1.0, 0.0)])
def test_invalid_backoff_arguments(attempt, base, cap):
    with pytest.raises(ValueError):
        backoff_ceiling(attempt, base, cap)


# ---------------------------------------------------------------------------- circuit breaker


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_breaker_opens_after_threshold():
    breaker = CircuitBreaker(3, 10.0, FakeClock())
    for _ in range(2):
        breaker.record_failure()
        assert breaker.state == CLOSED and breaker.allow()
    breaker.record_failure()
    assert breaker.state == OPEN
    assert not breaker.allow()


def test_success_resets_failure_count():
    breaker = CircuitBreaker(3, 10.0, FakeClock())
    breaker.record_failure()
    breaker.record_failure()
    breaker.record_success()
    breaker.record_failure()
    assert breaker.state == CLOSED and breaker.consecutive_failures == 1


def test_half_open_allows_exactly_one_trial():
    clock = FakeClock()
    breaker = CircuitBreaker(1, 10.0, clock)
    breaker.record_failure()
    clock.now = 10.0
    assert breaker.state == HALF_OPEN
    assert breaker.allow()
    assert not breaker.allow()


def test_half_open_success_closes():
    clock = FakeClock()
    breaker = CircuitBreaker(1, 5.0, clock)
    breaker.record_failure()
    clock.now = 5.0
    assert breaker.allow()
    breaker.record_success()
    assert breaker.state == CLOSED and breaker.allow()


def test_half_open_failure_reopens():
    clock = FakeClock()
    breaker = CircuitBreaker(5, 5.0, clock)
    for _ in range(5):
        breaker.record_failure()
    clock.now = 6.0
    assert breaker.allow()
    breaker.record_failure()
    assert breaker.state == OPEN
    assert breaker.retry_after() == pytest.approx(5.0)


def test_breaker_validates_arguments():
    with pytest.raises(ValueError):
        CircuitBreaker(0, 1.0)
    with pytest.raises(ValueError):
        CircuitBreaker(1, 0.0)


# ---------------------------------------------------------------------------- logging & config


def _record(msg: str, **extra) -> logging.LogRecord:
    record = logging.LogRecord("resiliq.test", logging.INFO, __file__, 1, msg, None, None)
    record.__dict__.update(extra)
    return record


def test_json_formatter_emits_one_json_object():
    entry = json.loads(JsonFormatter().format(_record("hello")))
    assert entry["msg"] == "hello"
    assert entry["level"] == "INFO"
    assert entry["logger"] == "resiliq.test"
    assert entry["ts"].endswith("+00:00")


def test_json_formatter_includes_extra_fields_and_context():
    token = job_id_var.set("job-123")
    try:
        entry = json.loads(JsonFormatter().format(_record("retrying", attempt=2, delay_s=0.5)))
    finally:
        job_id_var.reset(token)
    assert entry["job_id"] == "job-123"
    assert entry["attempt"] == 2 and entry["delay_s"] == 0.5


def test_json_formatter_includes_exception():
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        import sys

        record = logging.LogRecord("x", logging.ERROR, __file__, 1, "failed", None, sys.exc_info())
    entry = json.loads(JsonFormatter().format(record))
    assert "RuntimeError: boom" in entry["exc"]


def test_settings_reject_lease_shorter_than_timeout():
    with pytest.raises(ValidationError):
        Settings(job_timeout_seconds=30, lease_seconds=10)


def test_settings_reject_heartbeat_ttl_shorter_than_interval():
    with pytest.raises(ValidationError):
        Settings(heartbeat_interval_seconds=10, heartbeat_ttl_seconds=5)
