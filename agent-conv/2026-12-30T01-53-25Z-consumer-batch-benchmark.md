# Consumer batch performance benchmark

## Request

"test the performanc benhcmark first"

## Files changed

- `agent-conv/2026-12-30T01-53-25Z-consumer-batch-benchmark.md` — this audit record.
- No implementation, configuration, migration, or generated files were changed.

## Summary

- Built the PR #20 release binary with `cargo build --release --bin ledger-core`.
- Ran the same isolated 20,000-transaction/10,000-unique-account workload through the real API → outbox → RabbitMQ → single-writer → PostgreSQL path with consumer batching enabled.
- Used a fresh database, `ledger_e2e_20k_20261230T015032Z6959eaf8`, and unique queue `ledger.e2e.20k.20261230T015032Z6959eaf8`; existing data was not modified or deleted.
- Used the new default `CONSUMER_BATCH_TIMEOUT_MS=10` and `AMQP_PREFETCH=100` from the benchmark harness.
- Stopped only the ledger engine afterward. PostgreSQL and RabbitMQ remain healthy and loopback-only. The fresh test database and queue were retained for audit.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo build --release --bin ledger-core` — passed.
- Temporary benchmark harness `/tmp/e2e_20k_10k_consumer_batch.py` — passed.
- Previous release baseline: `136.418919` transactions/sec; processing time `146.607s`.
- PR #20 consumer-batch result: `243.267442` transactions/sec; processing time `82.214s`.
- Relative improvement: `78.32%`, or `1.783x` speedup.
- Both runs passed the same verification: 10,000 accounts, 20,000 transactions, 40,000 entries, 30,000 successful receipts, zero unbalanced transactions, zero balance-drift accounts, zero forbidden negative balances, zero incorrect snapshots, and account versions `2` through `2`.
- Duplicate delivery left the transaction count at `20,000`.
- Batch verification: 20,000 post receipts formed `201` distinct transaction timestamps; all `201` timestamps contained shared batches, and the maximum batch size was `100` receipts.
- Independent SQL audits confirmed zero unbalanced journals, zero balance drift, zero trial-balance sum, zero forbidden overdrafts, and versions `2` through `2`.
- This is one benchmark pair against the prior release baseline, not a current-code no-batch control or a statistically controlled capacity study. Latency percentiles and reliable memory measurements remain unavailable.

## Full final response

The PR #20 consumer-batch performance benchmark passed at **243.27 transactions/sec**, compared with the previous release baseline of **136.42 transactions/sec**.

- Improvement: **78.32% (1.783×)**
- Processing time: **82.214s**, down from **146.607s**
- Workload: 10,000 unique accounts and 20,000 transactions
- Batch evidence: 201 transaction timestamps, all shared by multiple receipts; maximum 100 receipts per batch
- Accounting: all counts and invariants matched the baseline, with zero drift, unbalanced journals, forbidden overdrafts, or snapshot errors
- Duplicate delivery did not duplicate accounting effects

The result confirms that the consumer batch path is active and improves this workload’s committed throughput. It does not resolve the previously reviewed pause/coordination and message-byte resource-bound risks, and it is not a current-code no-batch controlled comparison.

Prioritized follow-ups:

1. Review the benchmark result together with the pause/coordination and resource-bound findings in [PR #20](https://github.com/arksocial/ledger-core/pull/20).
2. If a controlled attribution is needed, run a separately approved current-code `AMQP_PREFETCH=1` control against the same workload.
3. Add real latency percentiles and reliable resource measurements before making a production capacity claim.
