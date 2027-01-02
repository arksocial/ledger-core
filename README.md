# ledger-core

A compact, durable double-entry ledger engine written in Rust.

`ledger-core` is the accounting core for systems that need reliable money movement without embedding an entire banking application inside the ledger. It exposes a command-oriented interface for account management, journal posting, holds, reversals, and foreign-exchange operations. PostgreSQL is the accounting source of truth; RabbitMQ provides durable command delivery; a database-elected, fenced single writer applies ledger mutations.

> **Design priority:** accounting correctness and recoverability first, then throughput. The engine does not claim exactly-once message delivery. It uses at-least-once delivery, durable receipts, idempotency, and atomic database transactions to prevent duplicate accounting effects.

## At a glance

| Area | Implementation |
| --- | --- |
| Language | Rust 2021 (minimum Rust 1.80) |
| Ledger database | PostgreSQL |
| Command transport | RabbitMQ |
| Persistence model | Immutable double-entry journal, integer minor units |
| Writer coordination | PostgreSQL lease, fencing token, shared failsafe |
| API | Authenticated HTTP JSON API (optional) |
| Local environment | Docker Compose |
| Tests | Rust unit/integration tests, end-to-end binaries, REST API E2E |

## What it is — and what it is not

**It is:**
- A low-level ledger engine that owns journal integrity, balances, idempotency, and durable command execution.
- A foundation that a bank, fintech, or other financial system can integrate behind its own product, customer, and workflow layers.
- Designed around explicit accounting operations and database-enforced invariants.

**It is not:**
- A complete core banking system, customer-management platform, payment switch, or banking product.
- A general accounting-policy or regulatory-compliance package. Institution- and jurisdiction-specific accounting policy belongs in an integration or policy layer.
- A horizontally parallel ledger writer. The current execution model deliberately serializes ledger commands through one elected writer.

## Architecture

```text
                         command intake
Client ──HTTP──> API ──transaction──> PostgreSQL command_outbox
                                         │
                                         ▼
                                   Outbox relay
                                         │ confirmed publish
                                         ▼
                                      RabbitMQ
                                         │
                                         ▼
                              Elected single writer
                                         │
                              fenced DB transaction
                                         ▼
                         PostgreSQL ledger + receipt
                                         │
                                  ACK / DLQ
```

The API writes a command to the PostgreSQL outbox before acknowledging intake. The relay publishes pending commands to RabbitMQ and marks them sent only after broker confirmation. The consumer executes commands against PostgreSQL and stores the command receipt in the same database transaction as the ledger mutation.

### Why a single writer?

The current design favors a simple, globally ordered mutation path over concurrent writers contending on shared accounts. Leadership is coordinated through a singleton `writer_leadership` row:

1. Engine instances compete for a database-backed lease.
2. Only the current lease holder consumes ledger commands.
3. Each ledger write transaction validates the owner and lease while holding the leadership row lock, then validates again immediately before commit.
4. A takeover advances a monotonically increasing fencing token. A stale owner cannot commit after a newer owner takes over.
5. A shared `writer_failsafe` row pauses writes when reconciliation or infrastructure health requires intervention.

This is a database-enforced cross-process guarantee, not merely a sequential loop or an in-memory mutex. `LedgerRepository::new` enables fencing. `new_unfenced` is for isolated tests and benchmarks only; it must not be used as a production writer.

### Delivery and recovery model

- Command intake is durable before the API returns `202 Accepted`.
- Outbox publication uses broker confirmations and mandatory routing.
- Delivery is **at least once**. A crash between broker confirmation and outbox status update can cause a duplicate publish.
- Command IDs, payload hashes, domain idempotency keys, and atomic receipts make duplicate execution safe.
- Permanent business/validation failures are recorded and routed to the dead-letter queue (DLQ).
- Transient infrastructure failures use persistent retry counts, bounded retries, backoff, and circuit breakers.
- Reconciliation failures pause the writer. Resume is an explicit authenticated operator action after checks pass.

## Ledger capabilities

### Accounts and balances

- Create accounts with a unique account code and three-letter ISO currency.
- Track ledger balance, held balance, available balance, account status, and optimistic version.
- Support optional negative balances through explicit account configuration.
- Freeze an account to reject debits while still accepting credits.
- Close an account only when its ledger and held balances are both zero; closed accounts are terminal.

Amounts are signed 64-bit integers in the currency's minor units. Money arithmetic uses checked integer operations, not floating point.

### Double-entry transactions

- Post a journal with at least two non-zero entries.
- Require entries to balance to zero within each transaction currency.
- Enforce account existence and currency agreement.
- Keep transaction headers and entries immutable.
- Use deterministic account-lock ordering for multi-account operations.
- Support single and sequential batch posting.

Repeated references to the same account in one journal are supported. The engine aggregates each account's deltas using checked arithmetic and validates funds against the **final net balance**. Original entry order and transaction-local `balance_after` snapshots are retained, but intermediate snapshots are not treated as committed account states. Each touched account version increments once per accepted journal.

### Holds

- Reserve funds against an active account's available balance.
- Release a hold idempotently.
- Prevent transactions from consuming held funds, including when negative balances are enabled.
- Bind new hold idempotency keys to payload hashes.

### Foreign exchange

- Store time-stamped FX rates with source and optional effective time.
- Post cross-currency transactions using per-currency clearing entries.
- Revalue an existing FX transaction by posting a target-currency correction with a P&L leg.
- Reverse regular and verified FX transactions.

FX revaluation applies only the incremental rate change since the current valuation basis. The basis is derived from the immutable, verified correction registry rather than repeatedly applying the original-to-current cumulative difference. Reversal parity determines whether a correction contributes to that basis. Legacy rows without sufficient durable provenance fail closed and are recorded for manual review.

### Reversals and idempotency

Posted journals are not edited or deleted. A reversal creates a new balanced journal that negates the original entries and links back to the original transaction. Repeated reversal requests return the existing verified reversal rather than posting a second one.

Idempotency is enforced at both command and domain levels. Reusing a key with a different payload is rejected. Rows without a stored payload hash fail closed for manual review instead of being treated as verified replays. A duplicate command with a verified matching payload returns its durable receipt.

## Command examples

Commands are JSON objects sent through `POST /commands`. The API accepts a command directly or an envelope with an explicit `command_id`.

Create an account:

```json
{
  "type": "create_account",
  "code": "customer:alice",
  "currency": "USD",
  "allow_negative": false
}
```

Post a balanced transaction (amounts are minor units):

```json
{
  "type": "post_transaction",
  "idempotency_key": "transfer-0001",
  "currency": "USD",
  "description": "Alice pays Bob",
  "entries": [
    { "account_code": "customer:alice", "amount": -1250 },
    { "account_code": "customer:bob", "amount": 1250 }
  ]
}
```

Place a hold:

```json
{
  "type": "hold_funds",
  "idempotency_key": "hold-0001",
  "account_code": "customer:alice",
  "amount": 500
}
```

Reverse a posted transaction:

```json
{
  "type": "reverse_transaction",
  "idempotency_key": "reversal-0001",
  "transaction_id": "00000000-0000-0000-0000-000000000000"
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
  "from_account_code": "customer:alice:usd",
  "from_currency": "USD",
  "from_amount": 1000,
  "to_account_code": "customer:alice:idr",
  "to_currency": "IDR",
  "to_amount": 16000000,
  "exchange_rate": "16000.00",
  "fee_amount": 0
}
```

The examples are illustrative command shapes. Use unique identifiers and account codes that exist in your environment.

## HTTP API

The HTTP API is optional and is disabled unless `API_TOKEN` is configured. It binds to `127.0.0.1:8080` by default and requires a loopback address. All routes require:

```http
Authorization: Bearer <API_TOKEN>
```

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `POST` | `/commands` | Durably enqueue a ledger command; returns a command ID |
| `GET` | `/commands/{command_id}` | Read command status and its durable result or error |
| `GET` | `/health` | Engine, writer-pause, and circuit-breaker state |
| `GET` | `/metrics` | Queue/DLQ depth and operational counters/latency |
| `POST` | `/failsafe/resume` | Confirmed operator resume after reconciliation |
| `GET` | `/reports/trial-balance?currency=USD` | Read-only currency reconciliation report |
| `POST` | `/dlq/replay` | Confirmed, bounded DLQ replay |
| `GET` | `/accounts/{code}` | Account balance, holds, availability, and status |
| `GET` | `/accounts/{code}/balance?as_of=<rfc3339>` | Journal-derived and stored account balance at an optional inclusive recording-time cutoff |
| `GET` | `/accounts/{code}/statement?as_of=<rfc3339>&limit=50&before=<entry_id>` | Account read model and keyset-paginated statement entries |
| `GET` | `/accounts/{code}/entries?limit=50&before=<entry_id>` | Keyset-paginated account journal history |
| `GET` | `/holds/{hold_id}` | Hold details and lifecycle state |
| `GET` | `/transactions/{id}` | Transaction header and journal entries |
| `GET` | `/fx-rates?base=USD&quote=IDR` | FX rate lookup |

### Account statements and point-in-time balances

- `GET /accounts/{code}/balance` returns `balance` derived from immutable entries in the account's currency, plus the current `stored_balance`, `current_entry_balance`, `current_reconciled`, and `currency_mismatches` fields.
- The optional `as_of` parameter is an inclusive RFC3339 filter on `entries.created_at` (recording time). It does not implement economic effective dates, value dates, or accounting periods.
- `balance` excludes entries whose currency differs from the account currency. `currency_mismatches` counts those excluded entries at the requested cutoff. `stored_balance` and `current_entry_balance` always describe the current snapshot; `current_reconciled` compares the current stored and entry-derived balances and requires zero current currency mismatches.
- `GET /accounts/{code}/statement` returns the same account read model followed by entries in descending entry-ID order and a `next_before` cursor. The existing `/entries` response shape is unchanged and now uses the same repeatable-read snapshot boundary.
- Balance, statement, and account-entry reads use one repeatable-read, read-only transaction with a five-second statement timeout and a ten-second API timeout. Pagination uses descending entry IDs and an exclusive `before` cursor.

Enqueue a command:

```bash
curl -X POST http://127.0.0.1:8080/commands \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "type": "create_account",
    "code": "customer:alice",
    "currency": "USD"
  }'
```

Check its outcome using the returned command ID:

```bash
curl http://127.0.0.1:8080/commands/<command_id> \
  -H "Authorization: Bearer $API_TOKEN"
```

A command can be `pending`, `processing`, `succeeded`, or `failed_permanent`. An accepted command is not necessarily already posted; poll its status to obtain the durable outcome.

DLQ replay is an administrative action. It requires `{"confirm":true}`, supports a bounded limit, and remains at-least-once. Commands must retain their idempotency keys.

## Run locally

### Prerequisites

- Rust toolchain (Rust 1.80 or newer)
- Docker Engine and Docker Compose
- PostgreSQL and RabbitMQ are provided by the Compose environment

### Start dependencies and engine

```bash
git clone https://github.com/arksocial/ledger-core.git
cd ledger-core

cp .env.example .env
make up
make run
```

To enable the HTTP API, set a non-empty `API_TOKEN` in `.env` before running the engine. Keep the API bound to loopback for the local setup.

Stop the local dependencies:

```bash
make down
```

**Warning:** `make down` runs `docker compose down -v` and removes Compose-managed volumes, including local database data. Do not use it when you need to preserve your local ledger.

### Configuration

The complete set of example variables and defaults is maintained in [`.env.example`](.env.example). Important settings:

| Variable | Purpose |
| --- | --- |
| `DATABASE_URL` | PostgreSQL connection string |
| `AMQP_URL` | RabbitMQ connection string |
| `LEDGER_EVENT_QUEUE` | Durable domain-event queue (default `ledger.events`) |
| `API_ADDR` | Loopback HTTP bind address (default `127.0.0.1:8080`) |
| `API_TOKEN` | Enables and authenticates the HTTP API when non-empty |
| `AMQP_PREFETCH` | Consumer prefetch; default `1` preserves strict sequential processing |
| `WRITER_LEASE_MS` | Writer lease duration (default `30000`) |
| `WRITER_HEARTBEAT_MS` | Writer heartbeat interval (default `10000`, must be shorter than lease) |
| `MAX_RETRIES` | Maximum transient retry attempts |
| `RETRY_BACKOFF_MS` | Base retry backoff |
| `RECONCILIATION_ENABLED` | Enables periodic reconciliation |
| `RECONCILIATION_INTERVAL_MS` | Reconciliation interval |

When `AMQP_PREFETCH` is greater than one, the consumer may batch consecutive regular `post_transaction` deliveries into one outer PostgreSQL transaction. Each command still has its own savepoint, receipt, idempotency check, and ordered result. This does not turn the engine into a multi-writer design.

Database triggers atomically record account, transaction, hold, and account-status changes in `domain_events`. A separate relay publishes pending events to `LEDGER_EVENT_QUEUE` after broker confirmation using an envelope containing `event_id`, `event_type`, `aggregate_type`, `aggregate_id`, and `payload`. Event delivery is at least once, and event identity and payloads are immutable.

## Development and verification

Format, compile, lint, and run the Rust test suite:

```bash
cargo fmt --all -- --check
cargo check
cargo clippy --all-targets -- -D warnings
cargo test
```

Or use the Makefile targets:

```bash
make check
make clippy
make test
```

The repository also includes dedicated end-to-end binaries for FX, FX revaluation legacy migration, reversals, balance semantics, observability/DLQ, trial balance, failsafe, command and domain-event outbox relays, idempotency, atomic journal behavior, consumer batching, writer fencing, and related recovery paths. Run the relevant binary with `cargo run --bin <binary_name>` after starting its required local dependencies. The REST API E2E test is:

```bash
python3 scripts/rest_api_e2e.py
```

A local backup/restore recovery drill is available through `make recovery-drill`. Read [the recovery runbook](docs/recovery-runbook.md) before running it; it creates a separate local restore database and deliberately retains it for inspection.

Documentation-only changes do not require application tests. Do not interpret a successful compile or benchmark as proof of ledger correctness. For accounting, concurrency, or recovery changes, run the relevant integration tests against the supported PostgreSQL and RabbitMQ environment.

## Repository guide

- [`AGENTS.md`](AGENTS.md) — engineering constraints and agent workflow.
- [`PROJECT_NOTES.md`](PROJECT_NOTES.md) — detailed implemented behavior and invariants.
- [`docs/recovery-runbook.md`](docs/recovery-runbook.md) — local recovery drill and operational recovery notes.
- [`docs/phase-4-scalability-design.md`](docs/phase-4-scalability-design.md) — proposed scalability direction and its approval gates; this is a design document, not a description of the current deployed architecture.
- [`docs/asset-journal-migration.md`](docs/asset-journal-migration.md) — asset identity and generalized journal plan; migration `0021` adds the expand-only registry/mapping foundation, while generalized posting remains proposed.
- [`docs/ledger-book-isolation.md`](docs/ledger-book-isolation.md) — ledger/book scope and compatibility design; migrations `0022`–`0023` add expand-only registry, review-mapping, and scoped-idempotency foundations, while scoped execution and authorization remain proposed.
- [`docs/time-policy-provenance.md`](docs/time-policy-provenance.md) — proposed temporal, versioned-policy, accounting-period, and structured-provenance design; not implemented policy behavior.
- [`docs/operations-rbac-audit.md`](docs/operations-rbac-audit.md) — proposed scoped RBAC, sensitive-action approvals, and append-only operator audit design; not implemented authorization.
- [`docs/accounting-policy-decisions.md`](docs/accounting-policy-decisions.md) — consolidated accounting-policy decisions and activation gates; no policy is selected by this document.
- [`docs/implementation-roadmap.md`](docs/implementation-roadmap.md) — subtask breakdown, policy gates, and required review/test/merge flow.
- [`migrations/`](migrations) — versioned PostgreSQL schema and invariant migrations.
- [`src/`](src) — engine, API, database, queue, outbox, reconciliation, and reporting implementation.
- [`scripts/`](scripts) — local E2E, verification, and recovery utilities.

## Current architecture boundary

The implemented engine uses one globally elected writer and one PostgreSQL ledger database. The Phase 4 scalability document explores a currency-sharded design, but that design is not the current execution model. Do not infer that cross-shard atomicity, online resharding, or multi-writer ledger execution is implemented.

The project is evolving. Treat the code, migrations, tests, and current operational documentation as the source of truth for behavior; treat design documents as proposals until their approval gates and implementation work are complete.
