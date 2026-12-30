# Direct PostgreSQL 20k mix benchmark

## Request

The user asked what to fix next and requested another direct RabbitMQ or PostgreSQL benchmark using an existing script, mentioning `bench_20k_mix`.

## Files changed

- `agent-conv/2026-12-30T02-40-17Z-direct-postgres-benchmark.md` — this audit record.
- No implementation, configuration, migration, or generated repository files were changed.

## Summary

- Inspected `src/bin/bench_20k_mix.rs` and `src/bin/bench_e2e_rmq.rs`.
- Ran `bench_20k_mix` with `BENCH_COUNT=20000`, `BATCH_SIZE=100`, and `UNIQUE_USERS=1` against fresh local database `ledger_bench_20k_mix_20261230T023946Z`.
- The benchmark uses direct `LedgerRepository::post_transactions_batch` calls with an unfenced repository. It bypasses the HTTP API, transactional outbox, RabbitMQ, publisher confirmations, command receipts, and writer fencing.
- The fresh database was retained for audit. PostgreSQL and RabbitMQ remain healthy and loopback-only.

## Verification commands and results

- Created the isolated database with `sudo -n docker exec ledger-postgres createdb -U ledger ledger_bench_20k_mix_20261230T023946Z` — passed.
- Ran `BENCH_COUNT=20000 BATCH_SIZE=100 UNIQUE_USERS=1 cargo run --bin bench_20k_mix` with the isolated local database URL — passed with exit code `0`.
- Result: **1,958.4 transactions/sec** in **10.212 seconds**.
- Outcome counts: 17,000 succeeded, 1,000 expired, 1,000 insufficient-funds, 1,000 validation failures, and 0 other errors.
- Benchmark audit output: zero unbalanced transactions, zero balance drift, zero trial-balance errors, and zero bad overdrafts; the broke-user balance was zero.
- Independent SQL count check: 6 accounts, 17,001 transactions (the seed plus 17,000 successful mixed commands), 68,002 entries, **0 outbox rows**, and **0 command receipts**.
- The post-merge full API/outbox/RabbitMQ pipeline measured **274.638 transactions/sec** in the previous run.

## Comparison limitations

This is directional evidence, not a controlled A/B comparison. The direct benchmark uses six accounts with one hot user and direct batches of 100, while the full-pipeline benchmark uses 10,000 accounts and the complete asynchronous path. The direct path also omits outbox/receipt and fencing work. Therefore, the throughput ratio must not be presented as a pure RabbitMQ or PostgreSQL speedup factor.

`bench_e2e_rmq` was not run. It requires a running engine for account/seed readiness and measures direct publish-call rate without waiting for publisher confirmations or receipts. Its retained 20-message logs are not a valid committed-throughput comparison. A meaningful direct RabbitMQ confirmation benchmark needs a separate harness.

## Full final response

The direct PostgreSQL `bench_20k_mix` run passed at **1,958.4 transactions/sec** with all reported accounting audits clean. The full merged pipeline measured **274.638 transactions/sec**. This supports the existing phase-metrics finding that the relay path—not raw batched PostgreSQL execution—is the current bottleneck.

The comparison is not workload-matched: the direct benchmark uses six hot accounts and bypasses the outbox, broker, receipts, and fencing. It should be treated as evidence about the direct database path, not as a precise capacity ratio.

Prioritized next fix:

1. Design bounded, ordering-preserving publisher-confirmation pipelining for the outbox relay. Confirmation wait is the largest remaining per-message relay cost after status batching.
2. Preserve sequential command ordering or explicitly define and test a replacement ordering policy; do not publish concurrently without that design.
3. Test crash recovery, duplicate delivery, and idempotency for the confirmation pipeline before implementing it.
4. If a direct RabbitMQ measurement is required, build a separate confirmed-publish harness rather than relying on `bench_e2e_rmq`'s publish-only result.
