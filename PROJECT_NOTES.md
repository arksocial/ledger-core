# ledger-core — Project Notes

## Purpose

`ledger-core` is a minimalist **double-entry ledger engine** written in Rust. It is a core accounting service, not a full banking application, REST API, or UI.

Producers publish JSON commands to RabbitMQ. A single-writer Rust engine consumes them and persists the results to PostgreSQL.

## Architecture

```text
Producers -> RabbitMQ (ledger.commands) -> Single-Writer Engine -> PostgreSQL
                                                  |
                                                  +-> permanent errors -> DLQ
                                                  +-> transient errors -> nack + requeue
```

- The engine runs database migrations at startup.
- The default RabbitMQ prefetch is `1`, preserving strict sequential processing.
- When `AMQP_PREFETCH > 1`, regular `PostTransaction` commands can be micro-batched with a 10 ms flush window.
- Account creation and FX transactions flush pending batches first to preserve ordering.

## Supported Commands

### `create_account`

Creates an account with:

- unique `code`
- three-letter ISO `currency`
- optional `allow_negative`

### `post_transaction`

Posts a regular double-entry transaction with:

- unique `idempotency_key`
- transaction `currency`
- optional `description`, `metadata`, and `expires_at`
- at least two entries
- signed amounts in minor units

Validation enforces non-zero amounts, checked arithmetic, zero-sum entries, account existence, currency matching, and sufficient funds unless the account allows negative balances.

### `post_fx_transaction`

Posts a cross-currency transaction with:

- source and destination accounts/currencies/amounts
- positive decimal `exchange_rate`
- optional fee amount and fee account
- optional clearing-account prefix

FX commands expand into per-currency entries using clearing accounts such as `fx:clearing:USD`. Each currency must independently sum to zero. Clearing accounts are auto-provisioned with `allow_negative = true`, and FX audit data is stored in transaction metadata.

### `set_fx_rate`

Stores a time-stamped exchange rate in `fx_rates` with base currency, quote currency, decimal rate, source, and optional effective time.

### `revalue_fx_transaction`

Revalues an existing FX transaction at a new rate and posts an idempotent correction transaction. The correction adjusts the destination account, records P&L, and offsets the FX clearing account. Revaluation uses a single currency — the target currency — so the P&L account must use that currency.

### `reverse_transaction`

Reverses any existing transaction by posting an atomic correction that negates the original entries. The correction metadata links to the original transaction, and attempting to reverse the same transaction again returns the existing reversal.

## Database Model

The schema has five main tables:

- `accounts`: account identity, ISO currency, minor-unit balance, overdraft flag, and optimistic `version`.
- `transactions`: immutable journal header with a unique `idempotency_key` and JSONB metadata.
- `entries`: immutable double-entry legs with non-zero signed amounts, per-entry currency, and `balance_after` snapshots.
- `fx_rates`: time-stamped exchange rates by base/quote currency, source, and effective time.
- `transaction_reversals`: one-to-one mapping between an original transaction and its reversal, enforced by a primary-key constraint.

Deferred database triggers also require every transaction to have entries and each transaction/currency group to sum to zero, including direct entry inserts in later transactions.

Important invariants:

- Entries for each transaction and currency must sum to zero.
- Transaction and entry tables are append-only through database triggers.
- Account updates and ledger inserts happen in atomic database transactions.
- Accounts are locked in deterministic order to reduce deadlock risk.
- Duplicate idempotency keys return the existing transaction as a replay.
- Optional `expires_at` values are rejected once expired.

## Error Handling

- Permanent validation and business errors are nacked without requeue, routing messages to the DLQ.
- Transient database and infrastructure errors are nacked with requeue for retry.
- Invalid JSON messages are sent to the DLQ.
- In batch mode, invalid commands are isolated to their own result without rolling back valid commands.

## Observability and DLQ administration

- `GET /metrics` returns queue and DLQ message/consumer depths as JSON, plus an `operational` object.
- Operational counters cover received, succeeded, failed, permanently failed, transiently failed, invalid-payload, and replayed commands.
- `error_rate` is failed divided by received attempts; processing latency reports count, total, average, and maximum milliseconds.
- Metrics are process-local, count transient retries as separate attempts, and contain no command payloads or secrets.
- `POST /dlq/replay` requires `{"confirm":true}` and optionally accepts `limit` (maximum 100 messages per request).
- Replay uses isolated admin channels, serialized replay requests, mandatory routing, and broker-confirmed publishes before acknowledging DLQ messages.
- Replay requests time out after 30 seconds; queue topology is initialized before the API starts.
- Replay is at-least-once; commands must remain idempotent if a failure occurs after publish.
- All API endpoints remain authenticated and loopback-only.

## Trial Balance and Reconciliation

- `GET /reports/trial-balance?currency=USD` returns a read-only report for one currency.
- Account rows compare entry-derived balances with stored ledger balances and include held and available balances.
- Currency totals include debits, credits, net amount, entry count, and currency mismatches.
- The report never posts entries or changes account state.
- All report queries share one repeatable-read, read-only transaction with a five-second statement timeout.
- The API applies a ten-second report timeout.
- Migrations `0007`–`0010` add concurrent indexes for currency, account, and report date lookups.

## Configuration

Configuration is environment-driven. See `.env.example` and `src/config.rs` for defaults.

Important variables:

- `DATABASE_URL`
- `AMQP_URL`
- `LEDGER_QUEUE`
- `LEDGER_DLQ`
- `LEDGER_EXCHANGE`
- `AMQP_PREFETCH`
- `TX_TTL_SECS` — used by benchmark workloads to create expiring commands
- `RUST_LOG`
- `API_ADDR` — loopback-only API bind address, default `127.0.0.1:8080`
- `API_TOKEN` — bearer token required by every API endpoint; API is disabled when unset

## Project Structure

- `src/main.rs` — application startup, migrations, API startup, and shutdown
- `src/api.rs` — authenticated loopback-only HTTP command, query, metrics, and DLQ administration API
- `src/admin.rs` — queue metrics and confirmed DLQ replay
- `src/config.rs` — environment configuration
- `src/domain.rs` — command types, validation, FX expansion, and unit tests
- `src/db.rs` — PostgreSQL repository, single transactions, FX transactions, reversals, and batch processing
- `src/queue.rs` — RabbitMQ topology, single-writer consumer loop, and command outcome instrumentation
- `src/metrics.rs` — process-local operational counters and latency snapshots
- `src/reports.rs` — read-only trial-balance and reconciliation reports
- `src/error.rs` — ledger errors and permanent/transient classification
- `migrations/` — initial schema, cross-currency extension, FX rate management, and ledger integrity constraints
- `src/bin/` — benchmark binaries
- `docker-compose.yml` — local PostgreSQL and RabbitMQ services
- `Makefile` — common development commands

## Benchmarks

- `bench_loans` — measures sequential versus batched loan-repayment processing and runs audit checks.
- `bench_20k_mix` — runs a mixed workload containing valid, expired, overdraft, and unbalanced commands, then checks ledger invariants.
- `bench_e2e_rmq` — publishes mixed commands to RabbitMQ for end-to-end testing with a running engine.
- `fx_e2e_test` — publishes `set_fx_rate`, `post_fx_transaction`, and `revalue_fx_transaction` through RabbitMQ, then verifies balances and idempotent replay.
- `reversal_e2e_test` — verifies regular and FX reversals, balance restoration, and duplicate-reversal protection.
- `observability_e2e_test` — verifies queue metrics, confirmed DLQ replay, operational replay counters, and preservation after unroutable replay using temporary RabbitMQ queues.
- `trial_balance_e2e_test` — verifies trial-balance reconciliation, currency filtering, holds, drift detection, report indexes, and snapshot isolation.
- `bench_trial_balance` — measures trial-balance latency over a bounded transaction workload; defaults to 1,000 transactions and caps automatic runs at 100,000.

The benchmark audit checks look for unbalanced transactions, balance drift, trial-balance errors, and invalid overdrafts.

## Quick Start

```bash
cp .env.example .env
make up
make run
```

Verification:

```bash
make test
make clippy
```

Operational warning: `make down` runs `docker compose down -v`, which removes Docker volumes, including local PostgreSQL data.
