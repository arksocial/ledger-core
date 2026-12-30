# Benchmark harness: await publisher confirms + reliable benchmark run

- **Recorded at:** 2026-12-30T17:04:56Z (UTC)
- **User request:** "can we do the benchmark test" — run the benchmark on merged main; the documented tail-loss flake required fixing the harness first.
- **Files changed:**
  - `src/bin/bench_e2e_rmq.rs` — the channel now uses `confirm_select`; every publish (account creation, seed, and the main command loop) collects its `PublisherConfirm`, and before exit all confirmations are awaited, requiring broker ack and no unroutable returns. Publishes remain pipelined (confirmations awaited in batch at the end), so publish throughput measurement is preserved while delivery is guaranteed.
  - This conversation record.

## Summary of changes

The benchmark previously published fire-and-forget and exited immediately, intermittently losing tail messages (observed on main and change branches). It now awaits all publisher confirmations before exiting, making every benchmark run delivery-complete and verifiable. No production code changed.

## Reliable benchmark results (merged main + fixed bench)

Environment: userspace RabbitMQ 4.1.3 + PostgreSQL 16, fresh database and broker, engine with `AMQP_PREFETCH=500`, `BENCH_COUNT=10000` mixed commands (85% valid posts, 15% intentional permanent failures).

- **Publish:** 10,000 messages in 0.480 s (20,820 msg/sec pipelined); **all 10,007 publishes (10,000 commands + 6 accounts + 1 seed) confirmed acked by the broker, zero unroutable**.
- **Drain:** complete in ~15 s end-to-end (~667 commands/sec): 8,501 transactions committed (8,500 valid + 1 seed) and 1,500 permanent failures routed to DLQ — exactly the expected outcome split.
- **Accounting verification:** command receipts 8,507 succeeded + 1,500 failed_permanent = 10,007 (exactly matches confirmed publishes; no loss, no duplicates); entries table holds exactly 34,002 rows (8,500 × 4 + seed 2).
- **Batch phase metrics:** 500-command batches, db_ms ~854 ms, ack_ms ~78 ms.

## Verification commands and results

- `cargo check --all-targets` and `cargo clippy --all-targets -- -D warnings` — clean.
- Benchmark run: `BENCH_COUNT=10000 cargo run --release --bin bench_e2e_rmq` against the engine — exited 0 with all confirms acked and exact final counts (above).

## Full final response recorded

Fixed the benchmark harness to await all publisher confirmations before exit (pipelined, so publish-rate measurement is preserved), then ran a reliable 10,000-command benchmark on merged main: all 10,007 publishes broker-confirmed, complete drain in ~15 s (~667 commands/sec), and exact accounting verification (8,507 succeeded + 1,500 failed_permanent receipts = 10,007; 34,002 entries). The previous tail-loss flake is eliminated.
