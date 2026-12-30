# E2E API & Outbox Relay Performance Optimizations

## Request

Fix all the needed bottlenecks to optimize performance.

## Files changed

- `src/config.rs` — added `db_max_connections` (`DB_MAX_CONNECTIONS`, default `20`), `db_acquire_timeout_ms` (`DB_ACQUIRE_TIMEOUT_MS`, default `5_000`), and `outbox_confirm_window` (`OUTBOX_CONFIRM_WINDOW`, default `64`).
- `src/main.rs` — replaced hardcoded `max_connections(5)` and `acquire_timeout(5s)` with `config.db_max_connections.max(1)` and `Duration::from_millis(config.db_acquire_timeout_ms.max(100))`.
- `src/outbox.rs` — replaced serial per-message `publish_record` with pipelined publisher confirms (`publish_without_confirm`, `await_confirm`, `drain_in_flight`) using a bounded `outbox_confirm_window`. Already-confirmed IDs are flushed via `mark_outbox_sent_batch` on error before returning.
- `src/api.rs` — added HTTP/1.1 keep-alive support in `handle_connection` and `write_response` so persistent clients reuse TCP connections instead of forcing `Connection: close` and `shutdown()` on every request.
- `agent-conv/2026-12-30T08-21-27Z-performance-optimizations.md` — this audit record.

## Verification commands and results

- `cargo test --lib` — passed (`21 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s`).
- Note: Full PostgreSQL/RabbitMQ integration tests and E2E benchmarks were not run in this step.
