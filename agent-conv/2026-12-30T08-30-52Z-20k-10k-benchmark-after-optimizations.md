# 20k/10k Full-Pipeline E2E Benchmark (After Optimizations)

## Request

Run the 20k/10k full-pipeline E2E benchmark.

## Files changed

- `agent-conv/2026-12-30T08-30-52Z-20k-10k-benchmark-after-optimizations.md` — this audit record.
- No repository source files were modified.

## Environment & Configuration

- Services: Docker Compose `postgres:16-alpine` and `rabbitmq:3.13-management-alpine` (loopback-only).
- Isolated DB: `ledger_e2e_20k_9c08f7618be9`
- Workload: `10,000` accounts (`create_account`), `20,000` transactions (`post_transaction`), `40,000` entries, `16` concurrent keep-alive HTTP workers.
- Engine flags: `DB_MAX_CONNECTIONS=20`, `AMQP_PREFETCH=100`, `OUTBOX_POLL_MS=10`, `OUTBOX_BATCH_SIZE=500`, `OUTBOX_CONFIRM_WINDOW=64`, `RELAY_PHASE_METRICS=true`.

## Verification commands and results

- `docker compose up -d --wait` — passed (`ledger-postgres` and `ledger-rabbitmq` healthy).
- `cargo build --release --bin ledger-core` — passed.
- `python3 /home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/9b9d6000-4d90-41f3-86c4-255dbb47f5f7/scratch/e2e_20k_10k_bench.py` — exited `0`.
- Results:
  - Throughput: **150.34 tx/sec** (`tx_total_s = 133.028s`, `tx_intake_s = 67.339s`).
  - Account creation: `account_intake_s = 33.357s`, `account_total_s = 110.700s`.
  - REST intake latency (`POST /commands`, keep-alive):
    - Account creation: mean `53.258 ms`, p50 `51.929 ms`, p95 `65.495 ms`, p99 `82.973 ms`, max `142.481 ms`.
    - Transaction posting: mean `53.793 ms`, p50 `51.939 ms`, p95 `66.896 ms`, p99 `84.102 ms`, max `498.601 ms`.
  - Last relay phase metrics (`records = 30000`):
    - `fetch`: avg `1.250 ms`, p50 `1.008 ms`, p95 `2.925 ms`, p99 `4.967 ms`, max `13.863 ms`
    - `publish`: avg `0.153 ms`, p50 `0.095 ms`, p95 `0.475 ms`, p99 `0.830 ms`, max `4.591 ms`
    - `confirm`: avg `2.032 ms`, p50 `0.000 ms`, p95 `8.563 ms`, p99 `21.647 ms`, max `91.963 ms`
    - `mark_sent`: avg `4.919 ms`, p50 `4.228 ms`, p95 `7.859 ms`, p99 `11.926 ms`, max `225.096 ms`
    - `poll_sleep`: avg `10.873 ms`, p50 `10.860 ms`, p95 `11.543 ms`, p99 `12.001 ms`, max `19.593 ms`
  - Accounting invariants: `unbalanced_tx = 0`, `balance_drift = 0`, `trial_balance_sum = 0`, `entries = 40000`.
