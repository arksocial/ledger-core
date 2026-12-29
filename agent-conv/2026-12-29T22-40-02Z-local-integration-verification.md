# Local PostgreSQL/RabbitMQ integration verification

## Request

Deploy local PostgreSQL and RabbitMQ test services, rerun the writer-fencing and affected integration workflows, and report the exact results. Services must remain loopback-only and no destructive recovery drill was requested or performed.

## Infrastructure actions

- Started the local Docker daemon through its Unix socket.
- Pulled the PostgreSQL 16 Alpine and RabbitMQ 3.13 management Alpine images.
- Started `ledger-postgres` and `ledger-rabbitmq` with host publications bound only to `127.0.0.1`.
- Started the ledger engine with its API disabled for the FX and RabbitMQ workflows, then stopped it before isolated direct-database tests.
- No application source files were changed for this verification task.

## Verification commands and results

The commands below used the local loopback-only test environment; connection credentials are intentionally omitted from this record.

- `cargo run --bin writer_fencing_e2e_test` — passed: `initial_leadership=ok`, `expired_owner_write_rejected=ok`, `stale_writer_fenced=ok`, `release_and_reacquire=ok`, `simultaneous_startup=ok`, `commit_time_lease_expiry=ok`, and `writer_fencing_e2e_test=ok`.
- `cargo run --bin fx_e2e_test` — passed: FX transaction and revaluation committed, destination balance `16100000`, P&L balance `100000`, and `idempotent_replay=ok`.
- `BENCH_COUNT=20 cargo run --bin bench_e2e_rmq` — passed: 20 messages published; engine logs showed account/seed setup and all 20 deliveries processed. Three deliberate invalid cases went to the DLQ.
- `cargo run --bin observability_e2e_test` — passed: queue metrics, broker health, confirmed DLQ replay, replay marker, operational metrics, and unroutable-replay preservation.
- `cargo run --bin balance_e2e_test` — passed: hold release idempotency, held-funds enforcement, and frozen/closed states.
- `cargo run --bin reversal_e2e_test` — passed: regular and FX reversals, duplicate replay protection, and balance restoration.
- `cargo run --bin idempotency_e2e_test` — passed all account, transaction, batch, hold, FX, revaluation, and reversal checks.
- `cargo run --bin trial_balance_e2e_test` — passed reconciliation and deliberate drift detection.
- `cargo run --bin failsafe_e2e_test` — passed outbox idempotency, receipts, permanent replay, retries, reconciliation pause, and fail-closed behavior.
- `pg_isready` inside the PostgreSQL container — accepting connections.
- `rabbitmq-diagnostics -q ping` inside the RabbitMQ container — `Ping succeeded`.
- `rabbitmqctl list_queues name messages consumers` — main queue had zero messages and zero consumers after engine shutdown; DLQ had the three expected benchmark failure messages.
- `cargo check --all-targets`, `cargo test --all-targets --quiet`, and `make clippy` — passed on the current code; 20 unit tests passed.

## Full final response

PostgreSQL and RabbitMQ were deployed locally and remain healthy with loopback-only published ports. The new writer-fencing integration test passed, including the commit-time lease-expiry scenario. FX, RabbitMQ benchmark, observability, balance, reversal, idempotency, trial-balance, and failsafe integration workflows also passed.

The engine used for the service workflows was stopped afterward. The main RabbitMQ queue is empty; the three DLQ messages are the expected expired, insufficient-funds, and unbalanced benchmark cases. No destructive recovery drill was run.

Remaining work is operational rather than a failed test: keep the services isolated, perform the documented old-writer drain during upgrades, and continue the separate global-failsafe and multi-relay follow-ups.
