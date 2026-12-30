# API Intake Micro-Batcher & 20k/10k E2E Benchmark

## Request

Implement the API intake micro-batcher (group commit) in front of `command_outbox` and re-run the 20k/10k full-pipeline E2E benchmark.

## Files changed

- `src/config.rs` — added `intake_batch_size` (`INTAKE_BATCH_SIZE`, default `128`) and `intake_batch_timeout_ms` (`INTAKE_BATCH_TIMEOUT_MS`, default `5`).
- `src/db.rs` — added `LedgerRepository::enqueue_commands_batch` to insert a batch into `command_outbox` via a single `UNNEST` statement and one `COMMIT`, preserving per-command idempotency and payload-hash conflict checks (including in-batch duplicates).
- `src/api.rs` — added `IntakeItem`, `spawn_intake_batcher`, `AdminContext::intake_tx`, and routed `POST /commands` through the batcher so `202 Accepted` is only returned after the batch commits.
- `src/main.rs` — spawned the intake batcher and passed `intake_tx` into `AdminContext`.
- `agent-conv/2026-12-30T08-48-39Z-intake-micro-batcher-benchmark.md` — this audit record.

## Verification commands and results

- `cargo test --lib && cargo build --release --bin ledger-core` — passed (`21 passed; 0 failed; 0 ignored`; release build in `27.37s`).
- `python3 /home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/9b9d6000-4d90-41f3-86c4-255dbb47f5f7/scratch/e2e_20k_10k_bench.py` — exited `0`.
- Isolated DB: `ledger_e2e_20k_6ceb1f0ea23e`
- Results comparison:

| Metric | Before (1 commit/req) | After (intake micro-batcher) |
|---|---:|---:|
| E2E Throughput (`tx_tps`) | **150.34 tx/sec** | **148.58 tx/sec** |
| Total tx time (`tx_total_s`) | `133.028s` | `134.603s` |
| Tx intake time (`tx_intake_s`) | `67.339s` | `72.280s` |
| Tx intake mean / p50 / p95 | `53.793 / 51.939 / 66.896 ms` | `57.761 / 56.433 / 66.073 ms` |
| `mark_sent` avg / p95 | `4.919 / 7.859 ms` | `4.212 / 6.378 ms` |
| `confirm` p50 | `0.000 ms` | `0.001 ms` |
| Accounting invariants | `0` unbalanced / `0` drift / `0` sum | `0` unbalanced / `0` drift / `0` sum |

## Analysis

- All correctness and accounting invariants passed (`10,000` accounts, `20,000` transactions, `40,000` entries).
- Intake already finished in `72.28s`, while the downstream pipeline (`outbox relay → RabbitMQ → single-writer consumer`) took an additional **`62.32s`** to drain.
- With only 16 concurrent HTTP workers, the 5 ms batch timer added ~4 ms to mean intake latency while the true E2E ceiling remained the downstream drain (~149–150 tx/sec in this single-VM Docker setup).
