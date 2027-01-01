# Changelog

## 0.1.0 — Initial public release
- Original implementation (2026-10-14): deterministic token buckets, multi-limit lattices, Retry-After parsing and delay composition.

- Make multi-bucket reservations atomic across overlapping lattices and
  standalone bucket calls using consistent lock ordering.
- Harden numeric validation, clock rollback, impossible costs, and
  malformed/non-finite Retry-After values.
- Add non-consuming lattice previews and explicit remote cooldowns.
- Protect configuration from unsynchronized changes; reject duplicate
  bucket registrations and reserve the remote cooldown name.
- Document token-bucket semantics, clock domains, and process-local limits.
- Add regression and concurrency tests, typed package metadata, CI checks,
  and a manual PyPI Trusted Publishing workflow.
