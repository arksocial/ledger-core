# Sequencing-enabled 20k/10k full-pipeline benchmark

## Request

The user approved CI monitoring and requested the benchmark test, then selected **Sequencing 20k/10k** from the benchmark-scope choices. Run the existing 20,000-transaction/10,000-unique-account full-pipeline workload with `SEQUENCING_ENABLED=true` on isolated loopback services.

PR #25 CI was checked before the benchmark: `gh pr checks 25 --repo arksocial/ledger-core` reported `no checks reported`.

## Files changed

- `agent-conv/2026-12-30T07-46-13Z-sequencing-20k-10k-benchmark.md` — this audit record.
- No implementation, configuration, migration, or generated repository files were changed for the benchmark.
- Temporary artifacts outside the repository:
  - `/tmp/e2e_20k_10k_sequencing.py`
  - `/tmp/e2e_20k_10k_sequencing_result.json`
  - `/tmp/e2e_20k_10k_sequencing_driver.log`
  - `/tmp/e2e_20k_10k_sequencing_engine.log`

## Summary

- Rebuilt the current release engine with `cargo build --release --bin ledger-core` and ran the real API → durable outbox → RabbitMQ → sequenced single-writer → PostgreSQL path with `SEQUENCING_ENABLED=true`.
- Used fresh isolated database `ledger_e2e_20k_20261230T073919Z7d02f3e3` and unique loopback queue `ledger.e2e.20k.20261230T073919Z7d02f3e3`; existing data was not modified or deleted.
- Used 16 concurrent request workers, `AMQP_PREFETCH=100`, `OUTBOX_POLL_MS=10`, `OUTBOX_BATCH_SIZE=500`, and relay phase metrics. The API listener was loopback-only on port `18081`.
- The harness stopped only its own engine afterward. PostgreSQL and RabbitMQ remained healthy and loopback-only.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo build --release --bin ledger-core` — passed.
- `python3 /tmp/e2e_20k_10k_sequencing.py` — passed with exit code `0`.
- Run ID: `20261230T073919Z7d02f3e3`.
- Throughput: **79.431981 transactions/sec**; processing time `251.787753s`; transaction intake `39.264100s`; account intake `19.663497s`.
- Receipts: **30,000 succeeded** (10,000 account commands plus 20,000 transactions).
- Full E2E verification passed: 10,000 accounts, 10,000 distinct accounts, 20,000 transactions, 40,000 entries, zero unbalanced transactions, zero balance-drift accounts, zero forbidden negative balances, zero incorrect snapshots, account versions `2` through `2`, and trial-balance sum `0`.
- Duplicate delivery left the transaction count at `20,000`.
- All 10,000 account requests and 20,000 transaction requests returned HTTP `202`.
- REST intake latency (not ledger commit latency):

| Operation | Mean | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| Account creation | 30.557 ms | 29.748 ms | 41.775 ms | 49.785 ms | 75.366 ms |
| Transaction posting | 30.575 ms | 29.647 ms | 42.135 ms | 51.319 ms | 88.941 ms |

- Final relay phase sample: publisher confirmation average `2.094 ms`, p95 `3.246 ms`; batched status update average `22.221 ms` per batch, p95 `49.946 ms`; publish call average `0.131 ms`; outbox fetch average `0.645 ms`; poll sleep average `10.707 ms`.
- End-of-run CPU samples were PostgreSQL `2.19%` and RabbitMQ `114.62%`; container memory measurements remained unavailable (`0B / 0B`).
- The previous compatibility-mode run measured `277.720653 transactions/sec` in `72.014810s`. This sequencing-enabled run is `71.3986%` lower throughput and `3.4963x` the processing time. These are separate modes and code states, not a controlled A/B comparison, so this is directional evidence rather than proof of a regression.

## Full final response

The sequencing-enabled 20k/10k benchmark **passed all correctness, accounting, receipt, snapshot, and idempotency checks** at **79.43 transactions/sec**. All 30,000 commands succeeded and duplicate delivery did not change the transaction count.

Throughput was substantially lower than the previous compatibility-mode result (`277.72 transactions/sec`), but that comparison is not controlled: the current run enabled sequencing and includes the PR #25 fixes, while the earlier run used the compatibility consumer. Do not claim a performance regression or a sequencing speedup from this single run.

Prioritized follow-ups:

1. Run a controlled A/B comparison with the same code and workload at in-flight `1`, `8`, `16`, and `32`, measuring committed throughput and p50/p95/p99 latency, allocator contention, and resource use.
2. Investigate the sequential consumer path and relay costs shown by the phase metrics, especially per-batch status updates and confirmation waits, without weakening ordering or fencing.
3. Keep PR #25 separate from this benchmark record and do not merge it without explicit approval.

## Delivery

- Benchmark record: [PR #27](https://github.com/arksocial/ledger-core/pull/27) — open draft, head `5e43862`; no CI checks reported.
- PR #25 remains separate and unmerged.
