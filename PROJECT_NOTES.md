# ledger-core — Project Notes

## Purpose

`ledger-core` is a minimalist **double-entry ledger engine** written in Rust. It is a core accounting service, not a full banking application, REST API, or UI.

API commands are persisted in a PostgreSQL transactional outbox before RabbitMQ publication. A database-elected, fenced single-writer Rust engine consumes them and atomically persists ledger mutations and command receipts.

## Architecture

```text
API -> PostgreSQL outbox -> Relay -> RabbitMQ -> Durable single-writer -> PostgreSQL ledger + receipts
```

- The engine runs database migrations at startup.
- The default RabbitMQ prefetch is `1`, preserving strict sequential processing. When prefetch is greater than `1`, the consumer can collect up to `min(prefetch, 1000)` consecutive regular `post_transaction` deliveries within `CONSUMER_BATCH_TIMEOUT_MS` (default `10` ms) and commit them in one outer database transaction.
- The singleton `writer_leadership` row elects one lease holder across processes. Fenced write transactions revalidate that owner and lease when they start and again immediately before commit while holding the row lock; takeovers advance the fencing token. The shared `writer_failsafe` row persists reconciliation pause state and is checked at transaction start and commit.
- `LedgerRepository::new` enables fencing by default. `new_unfenced` is reserved for isolated tests and benchmarks and bypasses leader election; it is not a production writer mode. Drain old unfenced consumers before upgrading, and keep isolated unfenced workloads on a separate database with no active engine.
- Single and mixed-command deliveries execute one command per database transaction with receipt tracking. Regular-post batches retain per-command savepoints, receipts, idempotency checks, and ordered results inside the outer batch transaction.
- The repository batch API remains available for benchmarks and direct callers. The durable consumer uses its bounded regular-post batch executor when batching is enabled.
- The relay keeps sequential confirmed publishes and batches outbox status updates up to the existing fetch bound. A crash before the flush leaves rows pending for idempotent republishing; delivery remains at-least-once.
- Database triggers write domain events in the same PostgreSQL transaction as account, transaction, hold, and account-status changes. A separately led domain-event relay publishes them to `LEDGER_EVENT_QUEUE` and marks them sent only after broker confirmation; event delivery is at-least-once.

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

Validation enforces non-zero amounts, checked arithmetic, zero-sum entries, account existence, and currency matching. Regular single and batch posting preserve repeated account entries and ordered transaction-local snapshots. Closed and frozen-account status checks apply to every original entry; held-funds and non-negative-balance checks apply to each account’s final net balance. Only that final balance is committed. Batch commands remain sequential, and each touched account’s version increments once per accepted journal.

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

Revalues an existing FX transaction at a new rate and posts an idempotent correction transaction. The correction adjusts the destination account, records P&L, and offsets the FX clearing account. Revaluation uses a single currency — the target currency — so the P&L account must use that currency. Repeated revaluations apply only the incremental change since the current valuation basis. The basis is derived on read from the original rate plus active verified correction rate transitions in the immutable `fx_revaluation_corrections` registry (migration 0015); a recursive reversal walk determines which corrections are active. Only the revaluation path writes new registry rows. Migration 0015 backfills legacy corrections after validating their rates, deltas, original FX transaction, currencies, journal shape, and a successful non-replay revaluation receipt bound to the correction id and idempotency key. Outbox rows are not required for legacy broker commands. Migration 0016 marks existing registry rows verified only with durable provenance for both the original FX transaction and the correction; new direct FX posts use a server-controlled `fx_provenance_verified` flag rather than trusting metadata. Unverified legacy FX, correction, and reversal rows fail closed and are recorded in review tables for manual review. Metadata and journal shape alone are not correction identity. `fx_valuation_state` (migration 0014) remains for compatibility but is not read or written. Existing per-correction rounding is preserved; the basis is transition state rather than a balance-derived rate.

### `reverse_transaction`

Reverses any existing transaction by posting an atomic correction that negates the original entries. The correction metadata links to the original transaction, and attempting to reverse the same transaction again returns the existing verified reversal. Revaluation corrections and reversals of them are supported through the correction registry rather than caller-controlled metadata; reversing a correction toggles its contribution to the derived basis, and reversing that reversal toggles it back. Replay checks are repeated after locking the original FX transaction so concurrent reversals cannot both post. New reversals are provenance-verified; unverified legacy reversal replay or classification fails closed and is recorded for manual review. Original FX transaction reversal behavior is unchanged when provenance is verified.

## Database Model

The schema includes these ledger, durability, and coordination tables:

- `accounts`: account identity, ISO currency, minor-unit balance, overdraft flag, and optimistic `version`.
- `transactions`: immutable journal header with a unique `idempotency_key`, payload hash for new records, and JSONB metadata.
- `entries`: immutable double-entry legs with non-zero signed amounts, per-entry currency, and `balance_after` snapshots.
- `fx_rates`: time-stamped exchange rates by base/quote currency, source, and effective time.
- `transaction_reversals`: one-to-one mapping between an original transaction and its reversal, enforced by a primary-key constraint.
- `fx_revaluation_corrections`: append-only revaluation event registry written atomically by the revaluation path and backfilled from receipt-provenanced legacy corrections by migration 0015.
- `fx_revaluation_correction_review`: correction-shaped legacy rows without trustworthy receipt provenance, requiring manual review before any registry import.
- `fx_valuation_state`: legacy basis table retained by migration 0014; current revaluation derives basis from correction history instead.
- `fund_holds`: idempotent fund reservations with held/released states and payload hash for new records.
- `writer_leadership`: singleton owner, fencing token, lease expiry, and heartbeat used for cross-process writer exclusion.
- `writer_failsafe`: shared database-backed reconciliation pause state checked by fenced writers.
- `fx_transaction_provenance_review` and `transaction_reversal_review`: manual-review records for legacy rows without durable provenance.

Deferred database triggers also require every transaction to have entries and each transaction/currency group to sum to zero, including direct entry inserts in later transactions. Migration 0017 enforces entry/account currency agreement on inserts and prevents truncation of immutable transactions and entries.

Important invariants:

- Entries for each transaction and currency must sum to zero.
- Transaction and entry tables are append-only through database triggers.
- Account updates and ledger inserts happen in atomic database transactions.
- Regular journal funds constraints use the final net balance per account; intermediate snapshots are not committed account states.
- Accounts are locked in deterministic order to reduce deadlock risk.
- Duplicate idempotency keys return the existing transaction as a replay.
- Optional `expires_at` values are rejected once expired.

## Error Handling

- Permanent validation and business errors preserve a permanent receipt and are nacked without requeue, routing messages to the DLQ.
- Ordinary duplicate commands return the stored receipt. A confirmed DLQ replay adds `x-ledger-replay: true`, allowing a permanently failed command to be retried after its cause is fixed.
- New transaction and hold records bind domain idempotency keys to payload hashes; changed payloads are rejected. Legacy rows without hashes fail closed with a validation error requiring manual review instead of retaining replay behavior.
- API commands without an explicit identity receive a deterministic UUID derived from the payload hash; nil command and header IDs are rejected.
- Transient database and infrastructure errors use persistent retry counts, exponential backoff, and bounded requeue attempts before DLQ routing.
- Invalid JSON messages are sent to the DLQ.
- Writer leadership loss requeues the current delivery and returns the consumer to election; an expired owner cannot mutate ledger or retry state without explicitly reacquiring leadership.
- The direct repository batch API and the durable regular-post batch path isolate permanent command failures without rolling back valid commands. A transient batch failure rolls back the outer transaction and falls back to the existing single-command retry flow.

## Observability and DLQ administration

- `GET /metrics` returns queue and DLQ message/consumer depths as JSON, plus an `operational` object.
- Operational counters cover received, succeeded, failed, permanently failed, transiently failed, invalid-payload, and replayed commands.
- `error_rate` is failed divided by received attempts; processing latency reports count, total, average, and maximum milliseconds.
- Metrics are process-local, count transient retries as separate attempts, and contain no command payloads or secrets.
- The top-level `failsafe` object reports writer pause and circuit-breaker state.
- Reconciliation drift, query errors, or report timeouts pause the writer; confirmed `/failsafe/resume` requests perform a fresh reconciliation with a 30-second timeout and a bounded broker health check, resuming only when both are clean.
- `POST /failsafe/resume` requires `{"confirm":true}` and remains authenticated and loopback-only.
- While the writer is paused or the circuit breaker is open, `POST /commands` returns `503` and the outbox relay stops publishing.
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
- `LEDGER_EVENT_QUEUE` — durable domain-event queue, default `ledger.events`
- `LEDGER_EXCHANGE`
- `AMQP_PREFETCH` — RabbitMQ unacked-delivery bound and maximum consumer batch size (capped at `1000`)
- `CONSUMER_BATCH_TIMEOUT_MS` — maximum time to collect additional regular-post deliveries for a consumer batch; default `10`
- `TX_TTL_SECS` — used by benchmark workloads to create expiring commands
- `RUST_LOG`
- `API_ADDR` — loopback-only API bind address, default `127.0.0.1:8080`
- `API_TOKEN` — bearer token required by every API endpoint; API is disabled when unset
- `OUTBOX_POLL_MS`, `OUTBOX_BATCH_SIZE` — outbox relay polling and batch bounds
- `RELAY_PHASE_METRICS` — opt-in relay phase latency summaries; default `false`
- `MAX_RETRIES`, `RETRY_BACKOFF_MS` — transient retry limit and backoff base
- `CIRCUIT_BREAKER_THRESHOLD`, `CIRCUIT_BREAKER_RESET_MS` — infrastructure failure protection
- `WRITER_LEASE_MS`, `WRITER_HEARTBEAT_MS` — database writer lease and renewal interval; heartbeat must be positive and shorter than the lease
- `RECONCILIATION_ENABLED`, `RECONCILIATION_INTERVAL_MS` — scheduled drift checks

## Project Structure

- `src/main.rs` — application startup, migrations, fenced repository construction, API startup, and shutdown
- `src/api.rs` — authenticated loopback-only HTTP command, query, metrics, and DLQ administration API
- `src/admin.rs` — queue metrics and confirmed DLQ replay
- `src/config.rs` — environment configuration
- `src/domain.rs` — command types, validation, FX expansion, and unit tests
- `src/commands.rs` — durable command envelopes, identity hashing, and outcome types
- `src/db.rs` — PostgreSQL repository, leadership/fencing, transaction-scoped command execution, outbox, receipts, and retries
- `src/queue.rs` — RabbitMQ topology, election loop, bounded consumer batching, reconnecting fenced writer, retry, and circuit-breaker flow
- `src/outbox.rs` — confirmed command and domain-event transactional-outbox relays
- `src/resilience.rs` — circuit breakers; shared writer failsafe controls live in `src/db.rs` and `src/reconciliation.rs`
- `src/reconciliation.rs` — scheduled drift checks and writer pause
- `src/metrics.rs` — process-local operational counters and latency snapshots
- `src/reports.rs` — read-only trial-balance and reconciliation reports
- `src/error.rs` — ledger errors and permanent/transient classification
- `migrations/` — ledger schema, report indexes, and durable command/outbox/retry/domain-event tables
- `scripts/recovery_drill.sh` — confirmed loopback-only backup/restore drill
- `docs/recovery-runbook.md` — recovery procedure and operator safeguards
- `src/bin/` — benchmark binaries
- `docker-compose.yml` — local PostgreSQL and RabbitMQ services
- `Makefile` — common development commands

## Benchmarks

- `.github/workflows/benchmark.yml` — opt-in manual full-pipeline benchmark; set repository variable `BENCHMARK_ENABLED=true` to enable its job.
- `bench_loans` — measures sequential versus batched loan-repayment processing and runs audit checks.
- `bench_20k_mix` — runs a mixed workload containing valid, expired, overdraft, and unbalanced commands, then checks ledger invariants.
- `bench_e2e_rmq` — publishes account setup, seed data, and mixed commands to RabbitMQ for end-to-end testing with a running engine.
- `fx_e2e_test` — publishes `set_fx_rate`, `post_fx_transaction`, and `revalue_fx_transaction` through RabbitMQ, then verifies balances and idempotent replay.
- `scripts/rest_api_e2e.py` — exercises the running engine’s REST API over HTTP, including authentication, health, batch and single-command intake, receipts, account/transaction reads, and validation errors.
- `fx_revaluation_legacy_e2e_test` — verifies pre-0015 receipt-provenanced backfill, forged/replayed/oversized row exclusion, old unverified registry-row exclusion, review records, and post-backfill basis derivation.
- `reversal_e2e_test` — verifies regular and FX reversals, balance restoration, and duplicate-reversal protection.
- `observability_e2e_test` — verifies queue metrics, confirmed DLQ replay, operational replay counters, and preservation after unroutable replay using temporary RabbitMQ queues.
- `failsafe_e2e_test` — verifies outbox deduplication, receipt replay, permanent receipts, retry persistence, and reconciliation pause/resume.
- `outbox_relay_e2e_test` — verifies crash recovery before batched outbox status flushing, duplicate publication, and idempotent ledger execution.
- `idempotency_e2e_test` — verifies account-configuration conflicts and payload binding for regular, batch, hold, FX, revaluation, and reversal commands.
- `atomic_journal_e2e_test` — verifies final-net validation for repeated accounts, ordered snapshots, invalid-final rollback, sequential batches, frozen-entry checks, version increments, and overflow isolation.
- `writer_fencing_e2e_test` — verifies leader election, lease expiry, stale-writer fencing, token growth, release/reacquisition, and simultaneous startup.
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
