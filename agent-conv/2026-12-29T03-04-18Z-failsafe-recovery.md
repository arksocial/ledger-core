# Failsafe and recovery flow

## Request

Implement the approved failsafe and recovery plan across ledger-core infrastructure and the core engine flow: durable command identity and idempotency, transactional outbox, bounded retries, circuit breaking, reconciliation pause/resume, and local recovery tooling.

## Files changed

- `src/commands.rs` — durable envelopes, deterministic legacy identity, payload hashes, and command outcomes
- `src/db.rs` — transaction-scoped repository internals, atomic command receipts, outbox, and retry persistence
- `src/queue.rs` — durable consumer flow, bounded retries, backoff, circuit breaking, writer pause, and reconnects
- `src/outbox.rs` — confirmed mandatory outbox relay
- `src/resilience.rs` — circuit breaker and writer controls
- `src/reconciliation.rs` — scheduled reconciliation checks and writer pause on drift or timeout
- `src/api.rs` — durable command intake, idempotency header/envelope support, failsafe health/metrics, and confirmed resume
- `src/main.rs` — relay, reconciliation, resilience, and resilient API startup wiring
- `src/config.rs`, `.env.example` — failsafe and outbox configuration
- `src/error.rs` — explicit transient error classification
- `migrations/0011_failsafe_commands.sql` — outbox, receipt, and retry tables
- `src/bin/failsafe_e2e_test.rs` — focused failsafe integration coverage
- `src/bin/balance_e2e_test.rs`, `bench_20k_mix.rs`, `bench_e2e_rmq.rs`, `bench_loans.rs`, `bench_trial_balance.rs`, `fx_e2e_test.rs`, `reversal_e2e_test.rs`, `trial_balance_e2e_test.rs` — module wiring for the shared command types
- `docker-compose.yml` — loopback-only PostgreSQL and RabbitMQ port bindings
- `scripts/recovery_drill.sh`, `Makefile`, `docs/recovery-runbook.md` — guarded local recovery tooling
- `README.md`, `PROJECT_NOTES.md`, `docs/feature-roadmap.md` — architecture, API, configuration, and roadmap documentation
- `Cargo.toml`, `Cargo.lock` — UUID v5 support for deterministic legacy command identity
- `agent-conv/2026-12-29T03-04-18Z-failsafe-recovery.md` — this record

## Summary

- Added durable command envelopes while retaining legacy RabbitMQ JSON compatibility.
- Added transactional outbox intake and confirmed relay publishing with idempotent duplicate handling.
- Refactored repository methods so command receipts and ledger mutations commit or roll back together.
- Added permanent-failure receipts without partial ledger changes and transient rollback/retry behavior.
- Added persistent retry counts, exponential backoff, retry-budget reset for DLQ replay, circuit breaking, and consumer reconnects.
- Added reconciliation-driven writer pause, health/metrics reporting, and confirmed operator resume.
- Added a loopback-only, confirmation-gated recovery drill and tightened Compose port bindings.

## Verification

- `cargo check --all-targets` — passed with existing dead-code warnings.
- `cargo test --all-targets --quiet` — passed, including command and resilience unit tests.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- `docker compose config --quiet` — passed.
- `cargo run --bin balance_e2e_test` — passed.
- `cargo run --bin reversal_e2e_test` — passed.
- `cargo run --bin fx_e2e_test` — passed.
- `cargo run --bin observability_e2e_test` — passed.
- `cargo run --bin trial_balance_e2e_test` — passed.
- `cargo run --bin failsafe_e2e_test` — passed; outbox idempotency, receipt replay, permanent receipts, retry attempts, and reconciliation pause verified.
- Isolated API/outbox smoke test — durable intake, duplicate suppression, metrics compatibility, and failsafe resume passed.
- Isolated broker-outage smoke test — API accepted durable intake during RabbitMQ downtime and the outbox recovered after reconnect.
- `bash -n scripts/recovery_drill.sh` and non-destructive guard checks — passed; missing confirmation and non-loopback URLs are rejected before database access. The destructive recovery drill was not executed; it requires explicit local confirmation and a new restore database.
- `git diff --check` — passed.

## Final response summary

Failsafe and recovery functionality is implemented and verified. Committed as `7761b08`, pushed on `vibe/failsafe-recovery-3d6ba3`, and opened as PR #9 at https://github.com/arksocial/ledger-core/pull/9. CI monitoring found no checks or Actions runs because GitHub Actions CI was removed in PR #5. The user approved marking the PR ready for review; it is open, non-draft, and has a clean merge state.
