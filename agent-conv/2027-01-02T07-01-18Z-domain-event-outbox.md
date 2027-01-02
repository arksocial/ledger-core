# Domain event outbox

## Request

Continue the autonomous implement → review → fix → merge flow for missing ledger-core capabilities. This task adds durable domain-event recording and RabbitMQ publication without changing command-delivery semantics.

## Files changed

- `migrations/0020_domain_event_outbox.sql`
- `src/db.rs`
- `src/config.rs`
- `src/queue.rs`
- `src/outbox.rs`
- `src/main.rs`
- `src/api.rs`
- `src/bin/domain_events_e2e_test.rs`
- `src/bin/domain_event_relay_e2e_test.rs`
- `.github/workflows/ci.yml`
- `.env.example`
- `README.md`
- `PROJECT_NOTES.md`
- `agent-conv/2027-01-02T07-01-18Z-domain-event-outbox.md`

## Summary

- Added a `domain_events` table with pending/sent state, aggregate identity, immutable event payloads, and database triggers for account creation, transaction posting, hold creation/release, and account-status changes.
- Added a separately led domain-event relay with its own PostgreSQL advisory lock, confirmed RabbitMQ publishing, batched sent-state updates, and at-least-once crash recovery behavior.
- Published messages use an envelope containing `event_id`, `event_type`, `aggregate_type`, `aggregate_id`, and `payload`.
- Added `LEDGER_EVENT_QUEUE` configuration, topology declaration, health/circuit-breaker visibility, documentation, and PostgreSQL/RabbitMQ integration tests.

## Verification

- `git diff --check` — passed.
- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — 28 passed, 0 failed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- Local PostgreSQL/RabbitMQ integration tests were not run because those services are unavailable in the sandbox; hosted CI is required for the two new e2e binaries.

## Final response

Implemented an atomic domain-event outbox and separate confirmed RabbitMQ relay. Account, transaction, hold, and account-status changes now produce durable events in the same database transaction as the ledger mutation. Events are published with typed envelopes and marked sent only after broker confirmation. Added configuration, health visibility, documentation, and integration coverage. Local compile, unit tests, Clippy, and diff checks pass; hosted PostgreSQL/RabbitMQ e2e verification is pending.
