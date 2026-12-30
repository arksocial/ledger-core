# Relay phase latency benchmark

## Request

"yes please" — approval to run the same loopback 20,000-transaction/10,000-unique-account benchmark with `RELAY_PHASE_METRICS=true` and identify which relay phase contributes to the remaining slowness.

## Files changed

- `agent-conv/2026-12-30T02-23-01Z-relay-phase-benchmark.md` — this audit record.
- No implementation, configuration, migration, or generated repository files were changed for this benchmark.
- Temporary harness and artifacts outside the repository:
  - `/tmp/e2e_20k_10k_relay_metrics.py`
  - `/tmp/e2e_20k_10k_relay_metrics_result.json`
  - `/tmp/e2e_20k_10k_relay_metrics_engine.log`
  - `/tmp/e2e_20k_10k_relay_phase_analysis.json`

## Summary

- Built the PR #20 release binary and ran the isolated workload through the real API → outbox → RabbitMQ → single-writer → PostgreSQL path with relay phase metrics enabled.
- Used fresh database `ledger_e2e_20k_20261230T022019Z4adab107` and unique queue `ledger.e2e.20k.20261230T022019Z4adab107`; existing data was not modified or deleted.
- Used 16 concurrent request workers, `AMQP_PREFETCH=100`, `OUTBOX_POLL_MS=10`, and `OUTBOX_BATCH_SIZE=500`.
- Enabled the `ledger_core::outbox::phase_metrics` tracing target while retaining `warn` for other logs.
- Stopped only the ledger engine afterward. PostgreSQL and RabbitMQ remain healthy and loopback-only. The fresh test database and queue were retained for audit.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo build --release --bin ledger-core` — passed.
- Temporary harness `/tmp/e2e_20k_10k_relay_metrics.py` — passed.
- Run ID: `20261230T022019Z4adab107`.
- Throughput: `246.323122` transactions/sec; processing time `81.194s`; transaction intake `24.907s`; account intake `12.913s`.
- Full E2E verification passed: 10,000 accounts, 20,000 transactions, 40,000 entries, 30,000 successful receipts, zero unbalanced transactions, zero balance-drift accounts, zero forbidden negative balances, zero incorrect snapshots, and account versions `2` through `2`.
- Duplicate delivery left the transaction count at `20,000`.
- All 30,000 command requests returned HTTP `202`; transaction intake p95 was `32.982 ms`, p99 was `41.041 ms`, and account intake p95 was `34.773 ms`. These are REST intake times, not ledger commit latency.
- The previous PR #20 latency run measured `252.797663` transactions/sec. This run is `2.56%` lower, but it is not a controlled A/B comparison and includes instrumentation overhead; treat the difference as run variation until a controlled comparison is performed.
- Container memory measurements remained unavailable. The final RabbitMQ CPU sample was `52.07%`; PostgreSQL was `8.32%` at the end-of-run sample.

## Relay phase findings

The engine emitted 27 five-second phase summaries. The final summary covered 30,000 relayed records and used the bounded recent-sample window:

| Phase | Average | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| Publisher confirmation wait | 2.013 ms | 1.821 ms | 3.310 ms | 5.873 ms | 14.162 ms |
| `mark_outbox_sent` database update | 1.215 ms | 1.048 ms | 2.078 ms | 4.521 ms | 11.070 ms |
| RabbitMQ publish call | 0.136 ms | 0.106 ms | 0.284 ms | 0.665 ms | 5.288 ms |
| Outbox fetch | 0.766 ms | 0.450 ms | 2.316 ms | 7.375 ms | 12.574 ms |
| Polling sleep while empty | 10.915 ms | 11.117 ms | 11.402 ms | 11.875 ms | 16.854 ms |

Across the five-second summaries, average confirmation wait ranged from `1.937` to `3.077 ms`, average status-update time ranged from `1.169` to `3.086 ms`, and average publish-call time ranged from `0.134` to `0.219 ms`. These are summaries of overlapping recent-sample windows, not exact whole-run totals.

The polling sleep is an idle wait and occurs only when no outbox records are available; its larger value must not be compared directly with per-record publish or database costs. Under load, publisher confirmation and per-row status updates are the material relay costs. Batching only `mark_outbox_sent` would address just one of them; pipelining only confirmations would address the other.

## Full final response

The approved benchmark passed at **246.32 transactions/sec** with all accounting and idempotency checks passing. Phase instrumentation shows that the remaining relay cost is shared between **RabbitMQ publisher-confirmation waits** and **per-row `mark_outbox_sent` PostgreSQL updates**. Publish-call execution and outbox fetches are substantially cheaper in the final window.

Therefore, the earlier hypothesis that status-update batching alone is the complete fix is not supported. A safe optimization needs an explicit design for both phases, including ordering, bounded in-flight work, crash windows, duplicate delivery, and idempotency. Do not remove confirmations or mark rows sent before confirmation.

Prioritized follow-ups:

1. Review a bounded relay optimization design with [PR #20](https://github.com/arksocial/ledger-core/pull/20), covering either ordered pipelined confirmations, batched status updates, or a combination.
2. Preserve sequential command ordering or explicitly define and test the ordering policy before concurrent publishing.
3. Test crash recovery and duplicate delivery for any larger unmarked-outbox window.
4. Run a controlled A/B benchmark after the design is approved; the current run is diagnostic, not proof of a performance regression or improvement.
