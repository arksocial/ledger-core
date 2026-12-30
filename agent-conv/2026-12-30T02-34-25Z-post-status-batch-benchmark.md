# Post-merge outbox status-batch benchmark

## Request

"merge this first and run the test, and compare it to the rabbitmq test benchmark" — approval to merge PR #20, run the post-merge relay integration test and 20k/10k pipeline benchmark, and compare the result with the retained direct RabbitMQ benchmark.

## Files changed

- `agent-conv/2026-12-30T02-34-25Z-post-status-batch-benchmark.md` — this audit record.
- No implementation, configuration, migration, or generated repository files were changed for this post-merge measurement.

## Summary

- Merged PR #20 as merge commit `ae45583b4148b50e1d77662288aea80762fb7b18`; the local PR head tree and `origin/main` tree matched after fetching.
- Rebuilt the release binary and ran `outbox_relay_e2e_test` against the merged code; crash recovery, batched status flushing, duplicate publication, and idempotent execution passed.
- Ran the same isolated 20,000-transaction/10,000-unique-account workload through API → outbox → RabbitMQ → single-writer → PostgreSQL with `RELAY_PHASE_METRICS=true`.
- Used run ID `20261230T023141Za264cfe3`; temporary artifacts are under `/tmp/e2e_20k_10k_post_status_batch*`.
- Stopped only the ledger engine afterward. PostgreSQL and RabbitMQ remain healthy and loopback-only. The fresh benchmark database and queue were retained for audit.

## Verification commands and results

- `gh pr ready 20 --repo arksocial/ledger-core && gh pr merge 20 --repo arksocial/ledger-core --merge` — PR #20 merged as `ae45583b4148b50e1d77662288aea80762fb7b18`.
- `git fetch origin main` and tree comparison — local PR head and `origin/main` trees matched.
- `cargo run --bin outbox_relay_e2e_test` — passed after merge.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo build --release --bin ledger-core` — passed.
- Temporary harness `/tmp/e2e_20k_10k_post_status_batch.py` — passed.
- Full E2E verification passed: 10,000 accounts, 20,000 transactions, 40,000 entries, 30,000 successful receipts, zero unbalanced transactions, zero balance-drift accounts, zero forbidden negative balances, zero incorrect snapshots, and account versions `2` through `2`.
- Duplicate delivery left the transaction count at `20,000`.
- Throughput: `274.638264` transactions/sec; processing time `72.823s`; transaction intake `26.667s`; account intake `13.950s`.
- Transaction REST intake p95 was `34.899 ms`, p99 was `44.763 ms`; account intake p95 was `35.934 ms`. These are intake times, not ledger commit latency.

## Full-pipeline comparisons

| Comparison | Throughput | Relative result |
|---|---:|---:|
| Post-merge status-batch run | **274.638 tx/sec** | — |
| Pre-fix relay-metrics diagnostic | 246.323 tx/sec | **11.50% higher** |
| Previous PR #20 latency run | 252.798 tx/sec | **8.64% higher** |
| Previous release baseline | 136.419 tx/sec | **101.32% higher** |

These are separate runs, not a controlled A/B study. The post-fix run includes phase instrumentation, so the differences are measurements rather than proof of a controlled speedup.

### Direct RabbitMQ benchmark caveat

The retained `bench_e2e_rmq` logs report **6,107.9 msg/sec** and **8,113.8 msg/sec** for only **20 messages**. That binary publishes directly to RabbitMQ, does not use the API/outbox path, does not wait for publisher confirmations or receipts, and exits after publishing. Its publish-call rate is therefore not comparable with the post-merge **274.638 committed transactions/sec** full-pipeline result. A matched direct-RabbitMQ committed-throughput benchmark would require a separate harness and approval.

## Relay phase findings

The final recent-sample window showed:

| Phase | Average | p95 |
|---|---:|---:|
| Publisher confirmation wait | **1.983 ms** | 3.546 ms |
| Batched status update | 19.839 ms per batch | 36.056 ms |
| RabbitMQ publish call | 0.112 ms | 0.289 ms |
| Outbox fetch | 0.767 ms | 1.543 ms |
| Polling sleep while empty | 10.723 ms | 11.358 ms |

The final summary contained 69 status-batch samples across 30,000 records, approximately **435 records per batch**. The batched update's amortized cost was approximately **0.046 ms per record**, compared with the pre-fix per-row measurement of approximately **1.215 ms**. This is an approximate derivation from bounded recent-sample metrics, not an exact whole-run measurement.

Publisher confirmation is now the largest remaining per-message relay cost. The next optimization should be an explicitly ordered, bounded confirmation pipeline; concurrent publishing without an ordering policy is not approved.

## Full final response

PR #20 was merged first as `ae45583b4148b50e1d77662288aea80762fb7b18`. The post-merge relay integration test and the 20k/10k full-pipeline benchmark passed. The run achieved **274.638 committed transactions/sec**, **11.50% above** the pre-fix diagnostic run and **8.64% above** the previous PR #20 latency run, with all accounting and duplicate-delivery checks passing.

The direct RabbitMQ logs are not an apples-to-apples comparison: they measured only 20 publish calls at **6,107.9** and **8,113.8 msg/sec**, without the API, outbox, confirmation, or receipt-completion path. The valid comparison is between full-pipeline runs, and the phase metrics show that status batching reduced the database cost while publisher confirmations became the primary remaining relay bottleneck.

Prioritized follow-ups:

1. Design bounded, ordering-preserving publisher-confirmation pipelining and test its crash/recovery behavior before implementation.
2. Keep the existing pause/breaker coordination, consumer byte-bound, timeout-documentation, and automated broker regression findings visible for follow-up.
3. If a direct RabbitMQ comparison is required, build a matched harness that measures committed outcomes rather than publish-call rate.
