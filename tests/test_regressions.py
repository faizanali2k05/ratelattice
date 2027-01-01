from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from math import inf, nan
from threading import Barrier

import pytest

from ratelattice import RateLattice, TokenBucket, combine_delays, parse_retry_after


@pytest.mark.parametrize("value", [0, -1, inf, -inf, nan])
def test_invalid_bucket_parameters(value):
    with pytest.raises(ValueError):
        TokenBucket(value, 1)
    with pytest.raises(ValueError):
        TokenBucket(1, value)


@pytest.mark.parametrize("value", [0, -1, inf, -inf, nan])
def test_invalid_costs(value):
    bucket = TokenBucket(1, 1)
    lattice = RateLattice({"a": bucket})
    for method in (bucket.allow, bucket.preview, lattice.allow, lattice.preview):
        with pytest.raises(ValueError):
            method(value, now=0)
    assert bucket.tokens == 1


@pytest.mark.parametrize("value", [inf, -inf, nan])
def test_invalid_time(value):
    bucket = TokenBucket(1, 1)
    lattice = RateLattice({"a": bucket})
    for method in (bucket.allow, bucket.preview, lattice.allow, lattice.preview):
        with pytest.raises(ValueError):
            method(now=value)
    assert bucket.tokens == 1


def test_backward_clock_cannot_mint_tokens():
    bucket = TokenBucket(2, 1)
    assert bucket.allow(2, now=100).allowed
    assert not bucket.allow(now=90).allowed
    assert not bucket.allow(now=100).allowed
    assert bucket.allow(now=101).allowed


def test_impossible_cost():
    bucket = TokenBucket(1, 1)
    assert bucket.preview(2, now=0).retry_after == inf
    assert RateLattice({"a": bucket}).allow(2, now=0).retry_after == inf
    assert bucket.tokens == 1


def test_preview_is_nonmutating_and_preserves_initial_clock():
    bucket = TokenBucket(2, 1)
    lattice = RateLattice({"a": bucket})
    assert lattice.preview(now=100).remaining == 1
    assert bucket.tokens == 2
    assert lattice.allow(2, now=0).allowed
    assert not lattice.preview(now=0).allowed
    assert lattice.preview(now=1).allowed
    assert bucket.tokens == 0


def test_denied_remaining_reports_actual_tokens():
    lattice = RateLattice({"a": TokenBucket(2, 1), "b": TokenBucket(0.5, 1)})
    result = lattice.allow(now=0)
    assert result.remaining == 0.5
    assert result.blocked_by == ("b",)
    assert lattice.limits["a"].tokens == 2


def test_duplicate_bucket_and_config_snapshot():
    bucket = TokenBucket(1, 1)
    lattice = RateLattice({"a": bucket})
    with pytest.raises(ValueError):
        lattice.add("b", bucket)
    with pytest.raises(ValueError):
        lattice.add("remote", bucket)
    lattice.limits.clear()
    assert lattice.limits == {"a": bucket}


def test_concurrent_shared_limits_are_atomic():
    shared = TokenBucket(8, 1)
    other = TokenBucket(8, 1)
    lattices = [
        RateLattice({"a": shared, "b": other}),
        RateLattice({"b": other, "a": shared}),
    ]
    barrier = Barrier(24)

    def request(i):
        barrier.wait(timeout=5)
        return lattices[i % 2].allow(now=0).allowed

    with ThreadPoolExecutor(max_workers=24) as pool:
        assert sum(pool.map(request, range(24))) == 8
    assert shared.tokens == other.tokens == 0


def test_concurrent_standalone_and_lattice_requests():
    bucket = TokenBucket(4, 1)
    lattice = RateLattice({"a": bucket})
    barrier = Barrier(12)

    def request(i):
        barrier.wait(timeout=5)
        return (bucket if i % 2 else lattice).allow(now=0).allowed

    with ThreadPoolExecutor(max_workers=12) as pool:
        assert sum(pool.map(request, range(12))) == 4
    assert bucket.tokens == 0


def test_remote_cooldown_combines_with_local_limits():
    bucket = TokenBucket(1, 0.5)
    lattice = RateLattice({"api": bucket})
    assert lattice.allow(now=0).allowed
    lattice.defer(4, now=0)
    lattice.defer(1, now=1)
    result = lattice.preview(now=1)
    assert result.blocked_by == ("api", "remote")
    assert result.retry_after == 3
    assert not lattice.allow(now=3).allowed
    assert bucket.tokens == 0
    assert lattice.allow(now=4).allowed


def test_reset_and_cooldown():
    lattice = RateLattice({"a": TokenBucket(1, 1)})
    lattice.defer(10, now=100)
    lattice.reset()
    assert lattice.allow(now=0).allowed


@pytest.mark.parametrize("delay", [-1, inf, -inf, nan])
def test_invalid_cooldown(delay):
    with pytest.raises(ValueError):
        RateLattice().defer(delay, now=0)


@pytest.mark.parametrize("value", ["NaN", "inf", "-Infinity", nan, inf, "", "nonsense"])
def test_invalid_retry_after(value):
    assert parse_retry_after(value) is None


def test_retry_after_http_date():
    now = datetime(2027, 1, 1, tzinfo=UTC).timestamp()
    assert parse_retry_after("Fri, 01 Jan 2027 00:00:10 GMT", now=now) == 10
    assert parse_retry_after("Fri, 01 Jan 2027 00:00:00 GMT", now=now + 1) == 0
    assert parse_retry_after("Fri, 01 Jan 2027 00:00:10 GMT", now=nan) is None


def test_combine_delays_handles_infinite_cost():
    assert combine_delays(None, 2, inf) == inf
    with pytest.raises(ValueError):
        combine_delays(nan)
