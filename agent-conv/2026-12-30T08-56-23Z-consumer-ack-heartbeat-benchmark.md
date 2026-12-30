# Downstream Consumer Optimizations & 20k/10k E2E Benchmark

## Request

Optimize the downstream consumer drain path (batch ACKs, heartbeat throttling, larger prefetch/confirm window) and re-run the 20k/10k E2E benchmark.

## Files changed

- `src/queue.rs`:
  - Throttled `repo.acquire_writer_leadership()` in `run_writer` to run at `writer_heartbeat_ms` intervals instead of on every batch loop iteration (transactional fencing inside `begin_write_tx` remains unchanged).
  - Used a single `delivery.ack(BasicAckOptions { multiple: true })` on the last delivery when every result in a `PostTransaction` batch is `Ok(_)`, falling back to per-delivery ack/nack when any item fails.
- `agent-conv/2026-12-30T08-56-23Z-consumer-ack-heartbeat-benchmark.md` — this audit record.

## Verification commands and results

- `cargo test --lib && cargo build --release --bin ledger-core` — passed (`21 passed; 0 failed; 0 ignored`; release build in `26.49s`).
- `AMQP_PREFETCH=500 OUTBOX_BATCH_SIZE=500 OUTBOX_CONFIRM_WINDOW=128 python3 /home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/9b9d6000-4d90-41f3-86c4-255dbb47f5f7/scratch/e2e_20k_10k_bench.py` — exited `0`.
- Isolated DB: `ledger_e2e_20k_07cebb442667`

### Progression across runs (20k tx / 10k accounts, 16 keep-alive workers)

| Metric | Run 1 (keep-alive + DB pool + pipelined confirms) | Run 2 (+ intake micro-batcher) | Run 3 (+ batch ACKs + heartbeat throttle + prefetch 500 / window 128) |
|---|---:|---:|---:|
| **E2E Throughput (`tx_tps`)** | `150.34 tx/sec` | `148.58 tx/sec` | **`164.88 tx/sec`** |
| Total tx time (`tx_total_s`) | `133.028s` | `134.603s` | **`121.304s`** |
| Tx intake time (`tx_intake_s`) | `67.339s` | `72.280s` | `70.743s` |
| Downstream drain after intake | `65.689s` | `62.323s` | **`50.561s`** |
| Account total time | `110.700s` | `124.451s` | **`100.969s`** |
| Tx intake p95 / p99 / max | `66.896 / 84.102 / 498.601 ms` | `66.073 / 81.018 / 223.993 ms` | **`63.998 / 69.490 / 155.713 ms`** |
| Relay `mark_sent` avg / p95 / max | `4.919 / 7.859 / 225.096 ms` | `4.212 / 6.378 / 160.944 ms` | **`3.899 / 5.793 / 11.915 ms`** |
| Accounting invariants | `0` unbalanced / `0` drift / `0` sum | `0` unbalanced / `0` drift / `0` sum | `0` unbalanced / `0` drift / `0` sum |
