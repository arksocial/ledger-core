# ledger-core

Minimalist double-entry ledger core engine using the **Single-Writer Principle**, **RabbitMQ**, **PostgreSQL**, and **Rust**.

## Architecture

```
API -> PostgreSQL command outbox -> Outbox relay -> RabbitMQ -> Durable single-writer -> PostgreSQL ledger + receipts
                                      |                         |
                                      +-> confirmed publish     +-> permanent failure -> DLQ
                                                                  transient failure -> bounded retry
```

The engine election is backed by the PostgreSQL `writer_leadership` row. Only the current lease holder consumes commands, and every fenced ledger mutation revalidates ownership while holding the leadership row lock through commit.

## Core Schema (6 ledger tables + 8 durability/coordination tables)

1. `accounts` — account identity, ISO currency, minor-unit `BIGINT` balance, `held_balance`, `available_balance = balance - held_balance`, `status`, `allow_negative`, optimistic `version`.
2. `transactions` — immutable journal header with `UNIQUE(idempotency_key)` and payload hash for new records.
3. `entries` — immutable double-entry legs (`amount <> 0`, signed sum per transaction = 0) with ordered, transaction-local `balance_after` snapshots. For repeated account references, funds constraints are evaluated against the journal’s final net balance; intermediate snapshots are not committed account states.
4. `fx_rates` — time-stamped exchange rates by base/quote currency, source, and effective time.
5. `transaction_reversals` — one-to-one mapping between an original transaction and its reversal.
6. `fund_holds` — idempotent fund reservations with `held` and `released` states and payload hash for new records.
7. `command_outbox` — durable API commands awaiting confirmed RabbitMQ publication.
8. `command_receipts` — atomic command outcomes and permanent-failure receipts.
9. `command_attempts` — persistent transient retry counts.
10. `writer_leadership` — singleton writer owner, monotonically increasing fencing token, lease expiry, and heartbeat.
11. `command_sequence` — transactional singleton allocator for contiguous committed outbox sequences.
12. `consumer_state` — durable next-sequence watermark protected by writer fencing.
13. `relay_leadership` — independent relay owner, fencing token, lease expiry, and heartbeat.
14. `command_publish_attempts` — durable publish attempt counts and last errors without locking outbox rows.

Accounts can be `active`, `frozen`, or `closed`. Frozen accounts reject debits but accept credits. Closed accounts reject all entries and are terminal. An account can close only when its ledger balance and held balance are both zero.

## Quick Start

```bash
cp .env.example .env
make up
make run
```

## Sample Commands (JSON command bodies)

Create account:
```json
{
  "type": "create_account",
  "code": "user:alice",
  "currency": "USD",
  "allow_negative": false
}
```

Post balanced transaction:
```json
{
  "type": "post_transaction",
  "idempotency_key": "tx-0001",
  "currency": "USD",
  "description": "Alice pays Bob",
  "metadata": { "order_id": "ord-42" },
  "entries": [
    { "account_code": "user:alice", "amount": -1000 },
    { "account_code": "user:bob", "amount": 1000 }
  ]
}
```

Set an FX rate:
```json
{
  "type": "set_fx_rate",
  "base_currency": "USD",
  "quote_currency": "IDR",
  "rate": "16100.00",
  "source": "treasury"
}
```

Post an FX transaction:
```json
{
  "type": "post_fx_transaction",
  "idempotency_key": "fx-0001",
  "from_account_code": "user:alice:usd",
  "from_currency": "USD",
  "from_amount": 1000,
  "to_account_code": "user:budi:idr",
  "to_currency": "IDR",
  "to_amount": 16000000,
  "exchange_rate": "16000.00",
  "fee_amount": 0
}
```

Revalue an FX transaction:
```json
{
  "type": "revalue_fx_transaction",
  "idempotency_key": "fx-reval-0001",
  "transaction_id": "<original-fx-transaction-uuid>",
  "new_rate": "16100.00",
  "pnl_account_code": "asset:fx_pnl:idr"
}
```

Revaluation posts a single-currency correction in the target currency. The P&L account must use the target currency.

Reverse a transaction:
```json
{
  "type": "reverse_transaction",
  "idempotency_key": "reversal-0001",
  "transaction_id": "<original-transaction-uuid>"
}
```

Reversal posts an atomic correction that negates the original entries and records the original transaction ID in metadata. Reversing the same transaction again returns the existing reversal.

Hold funds against an available balance:
```json
{
  "type": "hold_funds",
  "idempotency_key": "hold-0001",
  "account_code": "user:alice",
  "amount": 400
}
```

Release a hold by its ID (repeating the release is idempotent):
```json
{
  "type": "release_hold",
  "hold_id": "<hold-uuid>"
}
```

Change an account state:
```json
{
  "type": "set_account_status",
  "account_code": "user:alice",
  "status": "frozen"
}
```

Holds require an `active` account and cannot exceed `available_balance`. A transaction cannot reduce an account below its held balance, even when `allow_negative` is enabled.

Regular single and batch posting aggregate repeated account deltas with checked arithmetic. Closed and frozen-account status checks apply to every original entry, while held-funds and non-negative-balance checks apply to each account’s final net balance. Entry order and transaction-local snapshots are preserved, and only the final net balance is committed. Batch commands remain sequential, and each touched account’s version increments once per accepted journal.

## HTTP API

The API is disabled unless `API_TOKEN` is set. `API_ADDR` defaults to `127.0.0.1:8080` and must be a loopback address. All endpoints require `Authorization: Bearer <API_TOKEN>`.

- `POST /commands` — durably enqueue a JSON `LedgerCommand` through the transactional outbox; returns `command_id`.
- `GET /health` — includes writer pause and circuit-breaker state.
- `GET /metrics` — queue and DLQ depths, operational command counters, latency, and failsafe state.
- `POST /failsafe/resume` — confirmed operator resume after reconciliation and broker health checks; requires `{"confirm":true}`.
- `GET /reports/trial-balance?currency=USD` — read-only account and currency reconciliation report.
- `POST /dlq/replay` — compatibility-mode replay up to 100 DLQ messages; requires `{"confirm":true}` and accepts an optional `limit`. Disabled when `SEQUENCING_ENABLED=true`.
- `POST /sequence/replay` — strict-mode same-sequence operator replay; requires `{"sequence":1,"command_id":"<uuid>","confirm":true}` and is available only when sequencing is enabled.
- `GET /accounts/{code}` — includes `balance`, `held_balance`, `available_balance`, and `status`.
- `GET /transactions/{id}`
- `GET /fx-rates?base=USD&quote=IDR`

Example:

```bash
curl -H "Authorization: Bearer $API_TOKEN" http://127.0.0.1:8080/health
```

Replay confirmed DLQ messages:

```bash
curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" \
  -d '{"confirm":true,"limit":100}' http://127.0.0.1:8080/dlq/replay
```

Replay uses isolated admin channels, serialized replay requests, mandatory routing, and broker-confirmed publishes before acknowledging DLQ messages. Replay requests time out after 30 seconds. Replay is at-least-once; a failure after publish can produce a duplicate, so ledger commands must remain idempotent by their idempotency keys.

### Durable command flow and failsafes

`POST /commands` accepts the existing command JSON and optionally an `Idempotency-Key` UUID header. Without an explicit ID, the API derives a deterministic UUID from the command payload hash so retries without the header remain idempotent. Nil UUIDs are rejected. The API also accepts an envelope with an explicit non-nil identity:

```json
{
  "command_id": "<command-uuid>",
  "command": {
    "type": "create_account",
    "code": "user:alice",
    "currency": "USD"
  }
}
```

The API stores the envelope in `command_outbox` before returning `202`. The relay publishes sequentially with broker confirmation and mandatory routing, collects confirmed command IDs, and marks them `sent` in one bounded batch (up to the existing outbox fetch limit, capped at `1,000`), flushing on batch completion, pause, or error. A crash after publish but before that flush can cause duplicate deliveries for the unmarked batch; the command ID and payload hash make processing idempotent. Delivery remains at-least-once. Reusing an ID with a different payload is rejected. Ordinary duplicate requests return the original receipt; a confirmed DLQ replay adds `x-ledger-replay: true` so a permanently failed command can be retried after correcting its cause.

New transaction and hold records also bind their domain idempotency keys to payload hashes. Reusing one of those keys with a different payload is rejected. Legacy rows without a stored hash retain their previous replay behavior.

The consumer stores each outcome in `command_receipts` in the same database transaction as the ledger mutation. Permanent failures preserve a receipt without committing partial changes; transient failures roll back for retry. `MAX_RETRIES` bounds retries, `RETRY_BACKOFF_MS` controls exponential backoff, and the circuit breaker pauses consumption after repeated infrastructure failures. Business validation outcomes do not reset infrastructure breaker health. Reconciliation query or report errors also pause the writer. While the writer is paused or the circuit is open, `POST /commands` returns `503` and the outbox relay stops publishing to provide backpressure. The confirmed `/failsafe/resume` endpoint performs a fresh reconciliation with a 30-second timeout and a bounded broker health check, and resumes only when both are clean.

When `AMQP_PREFETCH` is greater than `1`, the consumer can collect up to `min(prefetch, 1000)` consecutive regular `post_transaction` deliveries within `CONSUMER_BATCH_TIMEOUT_MS` (default `10` ms) and commit them in one outer PostgreSQL transaction. Each command retains its own savepoint, receipt, idempotency check, and ordered result. Mixed command types and single-delivery batches use the existing per-command path. A transient batch failure rolls back the outer transaction and falls back to the existing single-command retry flow; no delivery is acknowledged before its durable outcome is known.

Writer leadership uses a database lease rather than a process-local consumer flag. The leader renews its lease while idle and before command processing; contenders do not consume until they win election. Each fenced ledger or retry-metadata transaction locks the singleton leadership row, requires the same owner with an unexpired lease when the transaction starts, and checks ownership and lease again immediately before commit while retaining the lock. An expired owner must explicitly re-enter election, and each takeover advances `fence_token`, so a stale writer cannot commit after another owner takes over. API outbox intake and relay status updates remain available independently of writer leadership. Failsafe pause state and multi-relay coordination remain separate follow-ups.

`WRITER_LEASE_MS` defaults to `30000`; `WRITER_HEARTBEAT_MS` defaults to `10000`. Startup rejects a non-positive lease or heartbeat, or a heartbeat that is not shorter than the lease. `LedgerRepository::new` defaults to fenced mode with a 30-second lease; isolated tests and benchmarks explicitly use `new_unfenced` and must not be used as production writers.

During an upgrade, drain old unfenced consumers before starting fenced instances; old binaries do not participate in leader election. Isolated unfenced tests and benchmarks require a separate database with no active engine.

### Optional strict-order sequencing

`SEQUENCING_ENABLED` defaults to `false`, preserving the existing compatibility consumer and raw-producer behavior. When enabled, migration `0014_command_sequencing.sql` allocates contiguous sequences transactionally, backfills existing rows, initializes the consumer watermark, and creates independent relay leadership and durable publish-attempt state. The relay still uses sequential publisher confirmations and adds `x-ledger-sequence` to each message; confirmation pipelining is not enabled.

The sequenced consumer uses a bounded in-memory reorder buffer and executes sequentially. It validates future deliveries against the retained outbox identity, uses confirmed tail republication when the buffer is full, and drains late buffered deliveries after watermark advancement. It commits each ledger outcome, receipt or resolution, and `consumer_state.next_sequence` update atomically. Pending resolutions block automatic publication and execution until the explicit same-sequence replay protocol completes. Retry exhaustion leaves the watermark blocked for operator action; unverified malformed payloads also remain pending rather than skipping a command. Terminal skip and existing DLQ/skipped-outbox replay are not enabled.

Use `POST /sequence/replay` with the current sequence, matching command ID, and `{"confirm":true}` to request a controlled replay. Repeating the request while it is `replay_requested` is idempotent; after the watermark advances, the same sequence is rejected. Rollout requires draining old producers/consumers, reconciling existing outbox rows and receipts, and deploying sequenced producers and consumers together.

### Operational metrics

`GET /metrics` preserves the existing `queue` and `dlq` objects and adds an `operational` object. Its counters are process-local and reset when the engine restarts:

- `commands_received`, `commands_succeeded`, `commands_failed`, `commands_failed_permanent`, and `commands_failed_transient` count consumer delivery attempts.
- `invalid_payloads` counts malformed JSON deliveries; their sequence resolution depends on retained-payload verification and may be pending rather than permanent.
- `dlq_replayed` counts messages whose confirmed replay publish and DLQ acknowledgement completed.
- `error_rate` is `commands_failed / commands_received`, or `0` before any commands are received.
- `processing_latency` contains `count`, `total_ms`, `average_ms`, and `max_ms`; latency values are milliseconds for completed delivery attempts, including failed attempts.

Transient retries are counted as separate attempts. The top-level `failsafe` object reports `writer_paused` and circuit-breaker state. Metrics contain no command payloads, tokens, or other secrets.

Set `RELAY_PHASE_METRICS=true` to emit process-local relay phase latency summaries every five seconds. The summaries cover outbox fetches, publish calls, publisher-confirmation waits, batched outbox status updates, and polling sleeps. Each status-update sample represents one batch. Each phase retains only the latest 4,096 samples and reports count, average, p50, p95, p99, and maximum latency in milliseconds. The flag defaults to `false` and does not log command payloads.

## Verification

```bash
make test
make clippy
```

With PostgreSQL, RabbitMQ, and the ledger engine running, execute the FX end-to-end test:

```bash
cargo run --bin fx_e2e_test
```

It publishes account setup, `set_fx_rate`, `post_fx_transaction`, and `revalue_fx_transaction` through RabbitMQ, then verifies balances and idempotent replay.

With PostgreSQL running, execute the reversal integration test:

```bash
cargo run --bin reversal_e2e_test
```

It verifies regular and FX reversals, balance restoration, and duplicate-reversal protection.

With PostgreSQL running, execute the balance semantics integration test:

```bash
cargo run --bin balance_e2e_test
```

It verifies holds, available-balance enforcement, idempotent release, frozen/closed account rules, and batch enforcement.

With RabbitMQ running, execute the observability integration test:

```bash
cargo run --bin observability_e2e_test
```

It verifies queue metrics, confirmed DLQ replay, operational replay counters, and DLQ preservation after an unroutable replay using temporary queues.

With PostgreSQL running, execute the trial-balance integration test:

```bash
cargo run --bin trial_balance_e2e_test
```

It verifies currency filtering, debit/credit totals, held and available balances, entry reconciliation, deliberate balance-drift detection, report indexes, and repeatable-read consistency.

With PostgreSQL running, execute the failsafe integration test:

```bash
cargo run --bin failsafe_e2e_test
```

It verifies outbox deduplication, receipt replay, permanent-failure receipts, retry persistence, and reconciliation pause/resume.

With PostgreSQL and RabbitMQ running, execute the outbox relay integration test:

```bash
cargo run --bin outbox_relay_e2e_test
```

It verifies confirmed-publish crash recovery before a batched status flush, batched `sent_at` updates, duplicate publication, and idempotent ledger execution.

With PostgreSQL running, execute the idempotency integration test:

```bash
cargo run --bin idempotency_e2e_test
```

It verifies account-configuration conflicts, payload binding for regular and batch transactions, holds, FX, revaluation, and reversal replay behavior.

With PostgreSQL running, execute the atomic-journal integration test:

```bash
cargo run --bin atomic_journal_e2e_test
```

It verifies final-net validation for repeated accounts in single and batch posting, ordered snapshots, invalid-final rollback, sequential batch state, frozen-entry checks, version increments, and batch overflow isolation.

With PostgreSQL running, execute the consumer batch integration test:

```bash
cargo run --bin consumer_batch_e2e_test
```

It verifies ordered batch execution, per-command permanent-failure isolation, shared batch transaction receipts, replay and idempotency-key misuse, transient rollback, expired-writer fencing, account-version increments, and the regular-post batch scope guard.

With PostgreSQL running and no other active writer, execute the writer-fencing integration test:

```bash
cargo run --bin writer_fencing_e2e_test
```

It verifies initial election, contender rejection, expired-owner fencing, stale-writer rejection, monotonically increasing tokens, release/reacquisition, and simultaneous startup with exactly one leader.

The local recovery drill is available through `make recovery-drill`; see [the recovery runbook](docs/recovery-runbook.md). It requires explicit confirmation and loopback-only database URLs.

With PostgreSQL running, execute the bounded trial-balance scale benchmark:

```bash
TRIAL_BALANCE_SCALE_COUNT=1000 cargo run --bin bench_trial_balance
```

The benchmark defaults to 1,000 transactions and caps automatic runs at 100,000. Larger production-scale tests require a separately approved environment. Run `cargo check --all-targets`, `cargo test --all-targets`, and `cargo clippy --all-targets` locally for verification.
