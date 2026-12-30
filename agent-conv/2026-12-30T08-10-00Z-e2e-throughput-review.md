# E2E API Request Transaction Throughput Review

## Request

Review the codebase and explain why end-to-end API request transaction throughput is low in the benchmark.

## Files changed

- `agent-conv/2026-12-30T08-10-00Z-e2e-throughput-review.md` — this audit record.
- No implementation, configuration, or migration files were modified.

## Summary of findings

1. **Outbox relay awaits RabbitMQ publisher confirms serially (biggest relay bottleneck)**
   - `src/outbox.rs:176-210` (`publish_record`) calls `basic_publish` and immediately awaits `confirmation.await?` for each record one at a time inside the batch loop (`src/outbox.rs:292-305`).
   - In the 20k/10k sequencing benchmark (`agent-conv/2026-12-30T07-46-13Z-sequencing-20k-10k-benchmark.md`), `confirm` averaged `2.094 ms` (p95 `3.246 ms`), hard-capping a serial relay at roughly `477 msg/sec` before any DB or consumer overhead.
   - `mark_outbox_sent_batch` (`src/outbox.rs:306`) only runs after the full batch finishes confirming sequentially, adding `22.221 ms` avg (p95 `49.946 ms`) per batch.

2. **Database connection pool hardcoded to `max_connections(5)`**
   - `src/main.rs:39-43` configures a single `PgPool` with `max_connections(5)` shared across HTTP intake (`POST /commands`), the outbox relay, the single-writer consumer, and reconciliation.
   - With 16 concurrent API workers in the benchmark, intake requests queue behind those 5 connections (~`30.5 ms` mean / `42 ms` p95 REST intake latency).

3. **No HTTP keep-alive in the custom TCP API server**
   - `src/api.rs:611-617` (`write_response`) always sends `Connection: close` and calls `stream.shutdown().await?`, forcing a new TCP handshake and task spawn (`src/api.rs:40`) per request.

4. **Sequential consumer defaults and per-command overhead**
   - `src/config.rs:39-42`: `AMQP_PREFETCH` defaults to `1`.
   - `src/queue.rs:285`: `run_writer` calls `repo.acquire_writer_leadership().await?` on every loop iteration.
   - `src/queue.rs:353-360`: `execute_post_transaction_batch` is skipped whenever any command in the batch is not `PostTransaction`.
   - `src/queue.rs:132`, `src/queue.rs:226`: every delivery is acknowledged individually.
   - `src/queue.rs:428-453`: every succeeded transaction logs a JSON `info!` line.

5. **Outbox polling floor and per-request transaction in `enqueue_command`**
   - `src/config.rs:50`: `OUTBOX_POLL_MS` defaults to `100` ms (`.max(10)` in `src/outbox.rs:222`).
   - `src/db.rs:303-341`: `enqueue_command` wraps each insert in an explicit `BEGIN`/`COMMIT` transaction even on the normal single-statement insert path.

## Verification commands and results

- Inspected `src/main.rs`, `src/config.rs`, `src/api.rs`, `src/outbox.rs`, `src/queue.rs`, `src/db.rs`, `src/bin/bench_e2e_rmq.rs`, `src/bin/bench_20k_mix.rs`, and `agent-conv/2026-12-30T07-46-13Z-sequencing-20k-10k-benchmark.md`.
- No code changes were made, and no tests or benchmarks were executed for this review.
