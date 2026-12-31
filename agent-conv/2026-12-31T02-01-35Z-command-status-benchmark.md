# Command status endpoint benchmark

- **Recorded at:** 2026-12-31T02:01:35Z (UTC)
- **User request:** "yes please" — approved benchmarking `GET /commands/{command_id}` separately from the earlier full-pipeline benchmark.
- **Files changed:** this conversation record only. The benchmark driver was sandbox-local and is not a committed application file.

## Workload and environment

- Fresh userspace PostgreSQL 16 database and RabbitMQ 4.1.3 queue on loopback; release `ledger-core` engine with bearer authentication.
- Setup: 20,000 real `create_account` commands submitted through `POST /commands` with 64 keep-alive workers. Setup took **18.728s** (**1,067.9 req/s**), with zero errors; all 20,000 commands drained to `succeeded` receipts. Drain took **55.782s** and is excluded from the measured query phase.
- Measured phase: **20,000 randomized `GET /commands/{command_id}` requests** against those succeeded receipts, using **64 authenticated keep-alive workers**. Randomization avoided a single-row hotspot. Setup and drain were excluded.
- Latency percentiles use the nearest-rank-style index used by the existing benchmark script (`int(p * N)`, capped at `N - 1`).

## Results

- Wall time: **15.139971658s**
- Throughput: **1,321.006 req/s**
- Successful requests: **20,000 / 20,000**; errors: **0**
- Latency mean: **47.673 ms**
- Latency p50: **46.746 ms**
- Latency p95: **56.619 ms**
- Latency p99: **69.020 ms**

Raw result JSON was captured as:

```json
{
  "requests": 20000,
  "workers": 64,
  "benchmark_seconds": 15.139971658001741,
  "throughput_req_s": 1321.0064359288049,
  "successful_requests": 20000,
  "errors": 0,
  "mean_ms": 47.672902391156725,
  "p50_ms": 46.74564699962502,
  "p95_ms": 56.619252000018605,
  "p99_ms": 69.01952700172842
}
```

## Verification command and result

- `python3 /tmp/ledger_status_bench.py` — **passed** with the workload and results above. The script used `requests` sessions with `trust_env=False` and loopback API `127.0.0.1:18081`.
- This is an isolated succeeded-receipt query benchmark, **not** another full-pipeline intake benchmark and not a measurement of the pending/outbox fallback path. The earlier full-pipeline result remains `916.05 tx/s` on merged main and is not substituted for these numbers.

## Full final response recorded

Benchmarked `GET /commands/{command_id}` with 20,000 randomized authenticated requests and 64 keep-alive workers against real succeeded receipts. The measured phase completed in 15.140s at 1,321.006 req/s with zero errors; mean/p50/p95/p99 latency was 47.673/46.746/56.619/69.020 ms. Setup and drain were excluded, and the result is specific to the succeeded-receipt path rather than the full command pipeline.
