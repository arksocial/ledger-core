# REST response-time benchmark for consumer batching

## Request

"yes like the pxx somethings" — approval to measure response-time percentiles in addition to the consumer-batch throughput benchmark.

## Files changed

- `agent-conv/2026-12-30T01-59-57Z-rest-latency-benchmark.md` — this audit record.
- No implementation, configuration, migration, or generated files were changed.

## Summary

- Rebuilt the PR #20 release binary and ran the same isolated 20,000-transaction/10,000-unique-account workload with consumer batching enabled.
- Used a temporary harness, `/tmp/e2e_20k_10k_latency.py`, to measure each HTTP attempt with `time.perf_counter()` around `POST /commands`.
- Used 16 concurrent request workers and the default `CONSUMER_BATCH_TIMEOUT_MS=10`; `AMQP_PREFETCH=100` was set by the harness.
- Percentiles use linear interpolation over successful HTTP `202` responses. Attempt and status counts are retained separately so retries are visible.
- Used fresh database `ledger_e2e_20k_20261230T015725Z8f64bd91` and unique queue `ledger.e2e.20k.20261230T015725Z8f64bd91`; existing data was not modified or deleted.
- Stopped only the ledger engine afterward. PostgreSQL and RabbitMQ remain healthy and loopback-only. The fresh test database and queue were retained for audit.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo build --release --bin ledger-core` — passed.
- Temporary latency harness `/tmp/e2e_20k_10k_latency.py` — passed.
- Full E2E verification passed: 10,000 accounts, 20,000 transactions, 40,000 entries, 30,000 successful receipts, zero unbalanced transactions, zero balance-drift accounts, zero forbidden negative balances, zero incorrect snapshots, and account versions `2` through `2`.
- Duplicate delivery left the transaction count at `20,000`.
- Batch verification: 20,000 post receipts formed `201` distinct transaction timestamps; all `201` timestamps contained shared batches, with a maximum of `100` receipts per batch.
- Independent SQL audits confirmed zero unbalanced journals, zero balance drift, zero trial-balance sum, zero forbidden overdrafts, and versions `2` through `2`.
- Current run throughput: `252.797663` transactions/sec; processing time `79.115s`.
- Previous release baseline: `136.418919` transactions/sec; current run is `85.31%` higher (`1.853x`).
- Previous consumer-batch run: `243.267442` transactions/sec; current run is `3.92%` higher (`1.039x`), which is run-to-run variation rather than a controlled improvement estimate.

### REST `POST /commands` response times

All requests returned HTTP `202`; there were no retries or non-202 responses.

| Request type | Successful responses | Mean | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| Account creation | 10,000 | 20.208 ms | 19.056 ms | 34.856 ms | 43.983 ms | 70.936 ms |
| Transaction posting | 20,000 | 19.486 ms | 18.468 ms | 32.908 ms | 40.792 ms | 84.870 ms |

- The single duplicate-request check returned in `3.329 ms`.
- These are client-observed REST intake response times, not end-to-end ledger commit latency. The API returns `202` after durable outbox intake, before the single writer commits the ledger transaction.
- Reliable container memory measurements remain unavailable in the sandbox.

## Full final response

The response-time benchmark passed. For the PR #20 release consumer-batch run:

| REST request | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|
| Create account | **19.056 ms** | **34.856 ms** | **43.983 ms** | **70.936 ms** |
| Post transaction | **18.468 ms** | **32.908 ms** | **40.792 ms** | **84.870 ms** |

All 30,000 command requests returned `202` without retries. The run also achieved **252.80 committed transactions/sec** in **79.115s**, with actual consumer batches of up to 100 receipts and all accounting checks passing.

These response times measure the REST `202` intake path only. They do not measure the time until PostgreSQL commits the ledger transaction. The previous pause/coordination and message-byte resource-bound review findings remain separate and unresolved.

Prioritized follow-ups:

1. Review these latency results with [PR #20](https://github.com/arksocial/ledger-core/pull/20), without treating them as commit latency.
2. If controlled attribution is required, run a separately approved current-code `AMQP_PREFETCH=1` control with the same client-side latency capture.
3. Address the pause/coordination and resource-bound findings and add automated broker-level regression coverage before merge.
