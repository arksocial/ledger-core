# Reliability hardening: relay single-flight, per-domain circuit breakers, admin broker reconnect

- **Recorded at:** 2026-12-30T12:34:21Z (UTC)
- **User request:** "oke please" — approved implementing the remaining reliability plan: relay claim/lease, per-domain circuit breakers, admin broker reconnect, then re-benchmarking.
- **Files changed:**
  - `src/outbox.rs` — relay single-flight: `try_acquire_relay_guard` takes a dedicated (non-pooled) `PgConnection` and `pg_try_advisory_lock`; `run_relay` only publishes while holding the guard, other instances stand by (logged once), and dropping the guard closes the session so the lock auto-releases on disconnect or failure.
  - `src/bin/relay_guard_e2e_test.rs` — new PostgreSQL integration test proving lock exclusivity and release-on-disconnect.
  - `src/main.rs` — three independent `CircuitBreaker` instances (intake, relay, consumer) instead of one shared breaker; API startup broker connection is now transient (topology setup only) and is no longer stored in `AdminContext`.
  - `src/api.rs` — `AdminContext` carries per-domain breakers and no stored broker connection; `/commands` and `/commands/batch` check the intake breaker; `/health` and `/metrics` report per-domain `circuit_breakers`; `/failsafe/resume` resets all three on confirmed resume; `/metrics` and `/dlq/replay` connect to the broker on demand (replay errors now return 503 with the error message instead of a generic 500).
  - `src/resilience.rs` — unit test proving independent breakers isolate failures.
  - `README.md` — documented relay advisory lock and per-domain breaker state.
  - This conversation record.

## Summary of changes

1. **Relay single-flight**: previously every relay instance fetched and published the same pending outbox rows (duplicate publishes; idempotency prevented double ledger effects but wasted broker/DB work). A PostgreSQL session-level advisory lock now elects a single active relay; standbys poll and take over automatically when the leader disconnects. Writer fencing is untouched and independent, as required by the relay design doc.
2. **Per-domain circuit breakers**: API intake, outbox relay, and consumer previously shared one breaker, so success in one subsystem reset another's failure count. Each domain now has its own breaker; health/metrics expose all three; the shared `WriterControl` pause remains global by design.
3. **Admin broker reconnect**: `/metrics` and `/dlq/replay` used the broker connection created once at API startup, so a broker outage at startup or a dropped connection disabled them until restart. Both now connect on demand (like the existing `check_broker_health` path), eliminating the stale-connection class entirely.

## Verification commands and results

Environment: userspace PostgreSQL 16 on localhost:5432, fresh database `ledger_rel`; no RabbitMQ available in the sandbox.

- `cargo run --bin relay_guard_e2e_test` — passed: `relay_guard_exclusive=ok`, `relay_guard_release_on_disconnect=ok`.
- PostgreSQL e2e regression suite (all passed on fresh DB): `idempotency_e2e_test`, `reversal_e2e_test`, `balance_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, `writer_fencing_e2e_test`.
- `cargo test --lib` — 24 passed; 0 failed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- `cargo check --all-targets` — passed with no warnings.
- **Not run:** RabbitMQ-backed paths (relay publishing end-to-end, `/dlq/replay`, `/metrics` broker queries, `outbox_relay_e2e_test`, `observability_e2e_test`, `fx_e2e_test`) — no broker available. Re-benchmarking the 20k/10k pipeline is likewise blocked until RabbitMQ is available.

## Full final response recorded

Implemented three reliability fixes on branch `vibe/reliability-hardening-6ba228`:

1. Relay single-flight via PostgreSQL advisory lock with a dedicated connection (auto-release on disconnect), standby polling, and a new exclusivity e2e test.
2. Per-domain circuit breakers (intake/relay/consumer) wired through `main.rs` and `api.rs`; health and metrics now report all three; confirmed failsafe resume resets all three; global writer pause unchanged.
3. Admin `/metrics` and `/dlq/replay` now connect to the broker on demand instead of using the startup connection; startup connection is transient (topology setup only).

Verified with the new guard test, 8 existing PostgreSQL e2e suites, 24 unit tests, and clean clippy/check. RabbitMQ-dependent paths and the re-benchmark remain unverified until a broker is available.
