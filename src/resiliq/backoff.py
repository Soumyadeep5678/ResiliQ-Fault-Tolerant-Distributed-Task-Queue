"""Exponential backoff with jitter."""

from __future__ import annotations

import random

_MAX_EXPONENT = 62  # keeps base * 2**n far from float overflow


def backoff_ceiling(attempt: int, base: float, cap: float) -> float:
    """The un-jittered delay after the given failed attempt (1-based): min(cap, base * 2^(attempt-1))."""
    if attempt < 1:
        raise ValueError(f"attempt must be >= 1, got {attempt}")
    if base <= 0 or cap <= 0:
        raise ValueError("base and cap must be > 0")
    return min(cap, base * (2 ** min(attempt - 1, _MAX_EXPONENT)))


def backoff_delay(attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Equal-jitter backoff: a delay uniformly drawn from [ceiling/2, ceiling].

    Jitter stops many jobs that failed together (say, during a dependency outage) from all
    retrying at the same instant and knocking the dependency over again. Keeping half the
    ceiling fixed guarantees that each retry still waits meaningfully longer than the last.
    """
    ceiling = backoff_ceiling(attempt, base, cap)
    source = rng if rng is not None else random
    return ceiling / 2 + source.uniform(0, ceiling / 2)
