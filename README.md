# ledger-core

Minimalist double-entry ledger core engine using the **Single-Writer Principle**, **RabbitMQ**, **PostgreSQL**, and **Rust**.

## Architecture

```
Producers -> RabbitMQ (ledger.commands, prefetch=1) -> Single-Writer Engine (Rust) -> PostgreSQL (5 tables)
                                                              |
                                                 permanent err -> ledger.commands.dlq
                                                 transient err -> nack + requeue
```

## Core Schema (5 Tables)

1. `accounts` — account identity, ISO currency, minor-unit `BIGINT` balance, `allow_negative`, optimistic `version`.
2. `transactions` — immutable journal header with `UNIQUE(idempotency_key)`.
3. `entries` — immutable double-entry legs (`amount <> 0`, signed sum per transaction = 0) with `balance_after` snapshot.
4. `fx_rates` — time-stamped exchange rates by base/quote currency, source, and effective time.
5. `transaction_reversals` — one-to-one mapping between an original transaction and its reversal.

## Quick Start

```bash
cp .env.example .env
make up
make run
```

## Sample Commands (JSON payloads to `ledger.commands`)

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

## HTTP API

The API is disabled unless `API_TOKEN` is set. `API_ADDR` defaults to `127.0.0.1:8080` and must be a loopback address. All endpoints require `Authorization: Bearer <API_TOKEN>`.

- `POST /commands` — publish a JSON `LedgerCommand`.
- `GET /health`
- `GET /accounts/{code}`
- `GET /transactions/{id}`
- `GET /fx-rates?base=USD&quote=IDR`

Example:

```bash
curl -H "Authorization: Bearer $API_TOKEN" http://127.0.0.1:8080/health
```

## Verification

```bash
make test
make clippy
```

With PostgreSQL, RabbitMQ, and the ledger engine running, execute the FX end-to-end test:

```bash
cargo run --bin fx_e2e_test
```

It publishes `set_fx_rate`, `post_fx_transaction`, and `revalue_fx_transaction`, then verifies balances and idempotent replay.

With PostgreSQL running, execute the reversal integration test:

```bash
cargo run --bin reversal_e2e_test
```

It verifies regular and FX reversals, balance restoration, and duplicate-reversal protection. Run `cargo check --all-targets`, `cargo test --all-targets`, and `cargo clippy --all-targets` locally for verification.
