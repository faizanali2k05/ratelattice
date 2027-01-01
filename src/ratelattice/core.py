from __future__ import annotations

from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC
from email.utils import parsedate_to_datetime
from math import inf, isfinite, isnan
from threading import RLock
from time import monotonic, time


def _positive(value: float, name: str) -> float:
    value = float(value)
    if value <= 0 or not isfinite(value):
        raise ValueError(f"{name} must be positive and finite")
    return value


def _moment(now: float | None) -> float:
    if now is None:
        return monotonic()
    now = float(now)
    if not isfinite(now):
        raise ValueError("now must be finite")
    return now


@dataclass(frozen=True)
class Decision:
    allowed: bool
    retry_after: float = 0.0
    remaining: float = 0.0
    blocked_by: tuple[str, ...] = ()


class TokenBucket:
    """Thread-safe, process-local token bucket using a monotonic time domain."""

    def __init__(self, capacity: float, refill_per_second: float) -> None:
        self._capacity = _positive(capacity, "capacity")
        self._refill_per_second = _positive(refill_per_second, "refill_per_second")
        self._tokens = self.capacity
        self._updated: float | None = None
        self._lock = RLock()

    @property
    def capacity(self) -> float:
        return self._capacity

    @property
    def refill_per_second(self) -> float:
        return self._refill_per_second

    @property
    def tokens(self) -> float:
        """Stored tokens, without applying any pending refill."""
        with self._lock:
            return self._tokens

    def _available(self, now: float) -> tuple[float, float]:
        # A first access establishes the clock domain. Stale timestamps cannot
        # move the stored timestamp backwards and mint the same tokens twice.
        effective = now if self._updated is None else max(now, self._updated)
        elapsed = 0.0 if self._updated is None else effective - self._updated
        return min(self.capacity, self._tokens + elapsed * self.refill_per_second), effective

    def _decision(self, cost: float, available: float) -> Decision:
        if cost > self.capacity:
            return Decision(False, retry_after=inf, remaining=available)
        if available >= cost:
            return Decision(True, remaining=available - cost)
        return Decision(
            False,
            retry_after=(cost - available) / self.refill_per_second,
            remaining=available,
        )

    def preview(self, cost: float = 1.0, now: float | None = None) -> Decision:
        """Inspect a request without consuming tokens or advancing state."""
        cost = _positive(cost, "cost")
        with self._lock:
            available, _ = self._available(_moment(now))
            return self._decision(cost, available)

    def allow(self, cost: float = 1.0, now: float | None = None) -> Decision:
        cost = _positive(cost, "cost")
        with self._lock:
            available, effective = self._available(_moment(now))
            decision = self._decision(cost, available)
            self._tokens = decision.remaining
            self._updated = effective
            return decision

    def reset(self, now: float | None = None) -> None:
        """Restore capacity; omit now to establish a new clock on next use."""
        with self._lock:
            self._updated = None if now is None else _moment(now)
            self._tokens = self.capacity


class RateLattice:
    """Atomically evaluate multiple process-local buckets and remote cooldowns."""

    def __init__(self, limits: Mapping[str, TokenBucket] | None = None) -> None:
        self._limits: dict[str, TokenBucket] = {}
        self._lock = RLock()
        self._cooldown_until: float | None = None
        self._last_now: float | None = None
        for name, limit in (limits or {}).items():
            self.add(name, limit)

    @property
    def limits(self) -> dict[str, TokenBucket]:
        """Return a snapshot of the configuration; use add() to change it."""
        with self._lock:
            return self._limits.copy()

    def add(self, name: str, limit: TokenBucket) -> None:
        if not isinstance(name, str) or not name or name == "remote":
            raise ValueError("limit name must be nonempty and cannot be 'remote'")
        if not isinstance(limit, TokenBucket):
            raise TypeError("limit must be a TokenBucket")
        with self._lock:
            if any(existing is limit for key, existing in self._limits.items() if key != name):
                raise ValueError("a bucket cannot appear twice in one lattice")
            self._limits[name] = limit

    def _current(self, now: float | None) -> float:
        current = _moment(now)
        return current if self._last_now is None else max(current, self._last_now)

    def defer(self, delay: float, now: float | None = None) -> None:
        """Block subsequent requests for delay seconds, without shortening a cooldown."""
        delay = float(delay)
        if not isfinite(delay) or delay < 0:
            raise ValueError("delay must be non-negative and finite")
        with self._lock:
            current = self._current(now)
            until = current + delay
            if not isfinite(until):
                raise ValueError("cooldown deadline must be finite")
            self._last_now = current
            self._cooldown_until = (
                until if self._cooldown_until is None else max(until, self._cooldown_until)
            )

    def _evaluate(self, cost: float, now: float | None, *, consume: bool) -> Decision:
        cost = _positive(cost, "cost")
        with self._lock, ExitStack() as stack:
            # All participating buckets remain locked across preview and commit.
            # Global object ordering avoids deadlocks across overlapping lattices.
            for bucket in sorted(self._limits.values(), key=id):
                stack.enter_context(bucket._lock)
            current = self._current(now)
            states = {name: bucket._available(current) for name, bucket in self._limits.items()}
            decisions = {
                name: bucket._decision(cost, states[name][0])
                for name, bucket in self._limits.items()
            }
            blocked = {name: d.retry_after for name, d in decisions.items() if not d.allowed}
            if self._cooldown_until is not None and current < self._cooldown_until:
                blocked["remote"] = self._cooldown_until - current

            if blocked:
                if consume:
                    self._last_now = current
                return Decision(
                    False,
                    max(blocked.values()),
                    min((state[0] for state in states.values()), default=0.0),
                    tuple(sorted(blocked)),
                )

            if consume:
                self._last_now = current
                for name, bucket in self._limits.items():
                    bucket._tokens = decisions[name].remaining
                    bucket._updated = states[name][1]
            return Decision(
                True,
                remaining=min((d.remaining for d in decisions.values()), default=0.0),
            )

    def preview(self, cost: float = 1.0, now: float | None = None) -> Decision:
        """Inspect a request without mutating any participating bucket."""
        return self._evaluate(cost, now, consume=False)

    def allow(self, cost: float = 1.0, now: float | None = None) -> Decision:
        return self._evaluate(cost, now, consume=True)

    def reset(self, now: float | None = None) -> None:
        """Restore all shared buckets and clear the local remote cooldown."""
        with self._lock, ExitStack() as stack:
            current = None if now is None else _moment(now)
            for bucket in sorted(self._limits.values(), key=id):
                stack.enter_context(bucket._lock)
            for bucket in self._limits.values():
                bucket.reset(now=current)
            self._last_now = current
            self._cooldown_until = None


def parse_retry_after(value: str | float | None, now: float | None = None) -> float | None:
    """Return finite delay-seconds or an HTTP-date delay; invalid input returns None.

    HTTP-date uses Unix wall-clock seconds for now, not the bucket clock.
    Fractional numeric delay strings are accepted for client convenience.
    """
    if value is None:
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        if not isinstance(value, str):
            return None
        try:
            parsed = parsedate_to_datetime(value.strip())
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            wall = time() if now is None else float(now)
            if not isfinite(wall):
                return None
            result = parsed.timestamp() - wall
        except (TypeError, ValueError, IndexError, OverflowError, OSError):
            return None
    return max(0.0, result) if isfinite(result) else None


def combine_delays(*delays: float | None) -> float:
    """Choose the greatest non-negative delay, retaining infinity for impossible costs."""
    result = 0.0
    for delay in delays:
        if delay is not None:
            if isnan(delay):
                raise ValueError("delay must not be NaN")
            result = max(result, delay)
    return result
