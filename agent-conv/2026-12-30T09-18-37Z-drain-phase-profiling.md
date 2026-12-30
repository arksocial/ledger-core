# Consumer Drain Phase Profiling (4k/2k, 64 Workers)

## Request

Add drain-phase timing logs to `src/queue.rs` and run a profile benchmark to pinpoint where the downstream drain time is spent.

## Files changed

- `src/queue.rs` — added lightweight per-batch timing logs (`fetch_ms`, `db_ms`, `ack_ms`, `exec_ms`) under target `ledger_core::queue::phase_metrics`.
- `agent-conv/2026-12-30T09-18-37Z-drain-phase-profiling.md` — this audit record.

## Verification commands and results

- `cargo build --release --bin ledger-core` — passed (`27.16s`).
- `BENCH_ACCOUNTS=2000 BENCH_TXS=4000 BENCH_WORKERS=64 AMQP_PREFETCH=500 OUTBOX_BATCH_SIZE=500 OUTBOX_CONFIRM_WINDOW=128 python3 .../e2e_20k_10k_bench.py` — exited `0`.
- Isolated DB: `ledger_e2e_20k_cc75db8cccf1`
- `tx_intake_s = 4.245s`, `tx_total_s = 25.042s`, `tx_tps = 159.73`, invariants `0 / 0 / 0`.

## Exact breakdown from `ledger_core::queue::phase_metrics`

| Path | Batches | Items | `fetch_ms` (total) | `db_ms` / `exec_ms` (total) | `ack_ms` (total) | Share in DB |
|---|---:|---:|---:|---:|---:|---:|
| `PostTransaction` (batched) | `11` (avg `363.6`) | `4,000` | `170.3 ms` | **`24,564.7 ms`** (`6.14 ms/tx`) | `10.3 ms` | **99.3%** |
| `CreateAccount` (single) | `6` | `2,000` | `80.5 ms` | **`24,278.9 ms`** (`12.14 ms/acct`) | — | **99.7%** |

## Key finding

RabbitMQ delivery, outbox relay, and ACKs are negligible (`< 1%`). **99.3%** of the `PostTransaction` drain time is spent inside `LedgerRepository::execute_post_transaction_batch` in `src/db.rs`.
