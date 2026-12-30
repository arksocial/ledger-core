# Full-pipeline 20k/10k benchmark

## Request

"have do the benchmark 20k/10k" — request to run the existing 20,000-transaction/10,000-unique-account full-pipeline benchmark.

## Files changed

- `agent-conv/2026-12-30T03-37-46Z-full-pipeline-benchmark.md` — this audit record.
- No implementation, configuration, migration, or generated repository files were changed for the benchmark.
- Temporary artifacts outside the repository:
  - `/tmp/e2e_20k_10k_post_status_batch.py`
  - `/tmp/e2e_20k_10k_post_status_batch_result.json`
  - `/tmp/e2e_20k_10k_post_status_batch_result.previous.json`
  - `/tmp/e2e_20k_10k_post_status_batch.driver.log`
  - `/tmp/e2e_20k_10k_post_status_batch_engine.log`

## Summary

- Rebuilt the current release engine and ran the real API → durable outbox → RabbitMQ → single-writer → PostgreSQL path.
- Used a fresh isolated database `ledger_e2e_20k_20261230T033508Z34ccab25` and unique loopback queue `ledger.e2e.20k.20261230T033508Z34ccab25`.
- Used 16 concurrent request workers, `AMQP_PREFETCH=100`, `OUTBOX_POLL_MS=10`, and `OUTBOX_BATCH_SIZE=500`.
- The harness stopped only its own engine afterward. PostgreSQL and RabbitMQ remained running and loopback-only; the fresh test database and queue were retained for audit.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo build --release --bin ledger-core` — passed.
- `python3 /tmp/e2e_20k_10k_post_status_batch.py` — passed with exit code `0`.
- Run ID: `20261230T033508Z34ccab25`.
- Throughput: **277.720653 transactions/sec**; processing time `72.014810s`; transaction intake `25.777433s`; account intake `12.963325s`.
- Receipts: **30,000 succeeded** (10,000 account commands plus 20,000 transactions).
- Full E2E verification passed: 10,000 accounts, 10,000 distinct accounts, 20,000 transactions, 40,000 entries, zero unbalanced transactions, zero balance-drift accounts, zero forbidden negative balances, zero incorrect snapshots, account versions `2` through `2`, and trial-balance sum `0`.
- Duplicate delivery left the transaction count at `20,000`.
- All 10,000 account requests and 20,000 transaction requests returned HTTP `202`.
- REST intake latency (not ledger commit latency):

| Operation | Mean | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| Account creation | 20.093 ms | 18.950 ms | 34.371 ms | 42.581 ms | 79.314 ms |
| Transaction posting | 20.007 ms | 18.984 ms | 33.740 ms | 42.482 ms | 74.651 ms |

- Final relay phase sample: publisher confirmation average `1.898 ms`, p95 `3.425 ms`; batched status update average `19.612 ms` per batch, p95 `42.106 ms`; publish call average `0.102 ms`; outbox fetch average `0.789 ms`.
- End-of-run CPU samples were PostgreSQL `46.32%` and RabbitMQ `22.46%`; container memory measurements remained unavailable (`0B / 0B`).
- The previous identical harness run measured `274.638264 transactions/sec`; this run is `1.1223%` higher. These are separate runs, not a controlled A/B study, so this is run variation rather than proof of an improvement.

## Full final response

The approved 20k/10k full-pipeline benchmark passed at **277.72 transactions/sec** with all accounting, receipt, snapshot, and idempotency checks clean. The result is consistent with the previous `274.64 transactions/sec` run; the `1.12%` difference is not a controlled performance claim.

The final relay phase sample still shows batched status updates as the largest measured relay database cost, while publisher confirmations remain a smaller per-message cost. This benchmark does not implement or validate the proposed consumer sequencing design; it only measures the current merged pipeline.

Prioritized follow-ups:

1. Use controlled A/B runs at in-flight `1`, `8`, `16`, and `32` only after the sequencing and replay policies are approved.
2. Preserve the current accounting, ordering, idempotency, and recovery checks in any optimization.
3. Keep the fresh benchmark database and queue for audit; do not treat REST intake latency as end-to-end commit latency.
