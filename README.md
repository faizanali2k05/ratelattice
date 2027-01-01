# RateLattice

Composable, thread-safe token-bucket policies for Python API clients. Combine
local request budgets with remote cooldown signals such as HTTP `Retry-After`
without tying your application to a specific HTTP client or async framework.

Python 3.11+ · MIT · No runtime dependencies.

## Install

```bash
python -m pip install ratelattice
```

## Local budgets

```python
from ratelattice import RateLattice, TokenBucket

limiter = RateLattice({
    "burst": TokenBucket(capacity=5, refill_per_second=5),
    "sustained": TokenBucket(capacity=20, refill_per_second=1),
})

decision = limiter.allow()
if decision.allowed:
    print("Send request")
else:
    print(decision.blocked_by, decision.retry_after)
```

Token buckets permit bursts up to their capacity and refill continuously; they
do not implement strict per-minute or fixed-window quotas. Use weighted
requests with `allow(cost=2)`. The lattice reserves all budgets atomically or
none of them, even when buckets are shared across lattices or direct callers.

## Respect HTTP Retry-After

```python
from ratelattice import parse_retry_after

# Pass the Retry-After header from a real HTTP 429/503 response.
delay = parse_retry_after("2")
if delay is not None:
    limiter.defer(delay)

decision = limiter.allow()
assert not decision.allowed
assert "remote" in decision.blocked_by
```

`defer` establishes a process-local monotonic cooldown and never shortens an
existing cooldown. It does not retroactively cancel requests already allowed.
Missing or malformed headers return `None`; choose an application-specific
fallback (for example, bounded exponential backoff with jitter). HTTP dates
are interpreted against Unix wall time; numeric values are delay seconds.
Use `combine_delays(local, remote)` when you only need the larger delay.

## Inspect decisions

| API | Behavior |
| --- | --- |
| `TokenBucket.allow(cost=1, now=None)` | Check and consume tokens if allowed. |
| `TokenBucket.preview(cost=1, now=None)` | Inspect without consuming or refilling stored state. |
| `RateLattice.allow(cost=1, now=None)` | Reserve across all configured buckets atomically. |
| `RateLattice.preview(cost=1, now=None)` | Inspect budgets and cooldown without reserving. |
| `RateLattice.defer(delay, now=None)` | Extend the remote cooldown by a delay relative to now. |
| `RateLattice.add(name, bucket)` | Add or replace a named bucket. |
| `reset(now=None)` | Refill buckets and clear the lattice cooldown. |

A `Decision` contains `allowed`, `retry_after` in seconds, `remaining`
(the minimum available tokens across limits after a successful reservation,
or before any reservation when rejected), and sorted `blocked_by` names.
`"remote"` is reserved for the cooldown. A cost exceeding any bucket capacity
returns infinite `retry_after`: do **not** sleep for infinity; reject or split
the request. A preview is not a reservation, and a reported delay is just an
estimate if other callers consume tokens.

## Deterministic testing

```python
bucket = TokenBucket(1, 1)
assert bucket.allow(now=0).allowed
assert bucket.allow(now=0).retry_after == 1
assert bucket.allow(now=1).allowed
```

The first committed operation establishes the bucket time domain; subsequent
backward timestamps cannot refill a bucket twice. Use one consistent
monotonic time domain across shared buckets and lattices; do not mix
explicit simulated timestamps with the default real monotonic clock.
`reset()` starts a new time domain on next use; resetting a shared bucket
affects every lattice that uses it. The `limits` property returns a snapshot
of the configuration; use `add` rather than mutating it. The same bucket
cannot be registered under two names within a lattice.

## Scope

RateLattice is an in-memory, process-local policy library, not a distributed
limiter, request scheduler, retry engine, or HTTP client. Use a shared
service or datastore for limits across processes or machines. It never
sleeps, retries, or sends requests on your behalf. The caller must honor
decisions, apply bounded retries, and handle cancellation independently.
The library does not guarantee fairness or provider quota compliance.

## Development

```bash
python -m pip install -e ".[dev]"
python -m pytest -q
ruff check src tests
ruff format --check src tests
mypy src
```

See [CHANGELOG.md](CHANGELOG.md) for release details and [Issues](https://github.com/faizanali2k05/ratelattice/issues) for feedback.
