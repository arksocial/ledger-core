# Bulk UNNEST Fast Path & 20k/10k E2E Benchmark (863.7 tx/sec)

## Request

Implement the bulk `UNNEST` fast path inside `execute_post_transaction_batch_tx` in `src/db.rs` and re-run the 20k/10k full-pipeline E2E benchmark.

## Files changed

- `src/db.rs` — added a bulk `UNNEST` fast path in `LedgerRepository::execute_post_transaction_batch_tx`:
  - Prefetches `command_receipts` with `WHERE command_id = ANY($1)`.
  - When all commands in the batch are fresh valid `PostTransaction`s (no duplicate `command_id`/`idempotency_key`, no existing receipt/transaction, all validation passes in memory against `accounts`), flushes in bulk `UNNEST` queries (`transactions`, `entries`, `accounts`, `command_receipts`) plus one `DELETE FROM command_attempts WHERE command_id = ANY($1)`, eliminating ~3,600+ per-row SQL round-trips and all `SAVEPOINT` subtransactions.
  - Falls back to the existing `execute_command_in_tx` loop for any batch with conflicts, duplicates, or validation errors.
- `agent-conv/2026-12-30T09-24-35Z-bulk-unnest-20k-10k-benchmark.md` — this audit record.

## Verification commands and results

- `cargo test --lib && cargo build --release --bin ledger-core` — passed (`21 passed; 0 failed; 0 ignored`; release build in `27.96s`).
- `BENCH_WORKERS=64 AMQP_PREFETCH=500 OUTBOX_BATCH_SIZE=500 OUTBOX_CONFIRM_WINDOW=128 python3 /home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/9b9d6000-4d90-41f3-86c4-255dbb47f5f7/scratch/e2e_20k_10k_bench.py` — exited `0`.
- Isolated DB: `ledger_e2e_20k_c82386cc0f6a`

### Before vs. After (64 workers, 20k tx / 10k accounts)

| Metric | Before (`13e27588e2fb`) | After (`c82386cc0f6a`) |
|---|---:|---:|
| **E2E Throughput (`tx_tps`)** | `175.17 tx/sec` | **`863.70 tx/sec`** (**4.93×**) |
| Total tx time (`tx_total_s`) | `114.176s` | **`23.156s`** |
| Tx intake time (`tx_intake_s`) | `20.717s` | `20.792s` |
| **Downstream drain after intake** | `93.459s` | **`2.364s`** (**39.5×**) |
| `db_ms` per tx (consumer batch) | `6.14 ms/tx` | **`0.60 ms/tx`** (`196.519 ms` / `329` tx) |
| `ack_ms` (329 tx batch) | — | **`0.776 ms`** |
| Accounting invariants | `0 / 0 / 0` | **`0 / 0 / 0`** (`40,000` entries) |
