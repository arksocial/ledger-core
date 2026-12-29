# Independent ledger-core review — suggestions

- **Recorded at:** 2026-12-30 (UTC; exact time unavailable)
- **User request:** “nice please record this suggestion to the agent-conv”
- **Files changed:** Added this conversation record only. No application code, configuration, schema, or infrastructure files were changed.
- **Summary:** Recorded the independent review findings and prioritized suggestions for ledger-core.

## Review conclusion

The project currently demonstrates that it can execute balanced, durable ledger commands. It has not yet demonstrated that its accounting remains correct across every sequence of retries, repeated valuations, concurrent instances, and partial failures.

The repository has a strong foundation: integer minor-unit amounts rather than floating point, deterministic account locking, checked arithmetic, immutable transaction/entry records, database-enforced balancing, idempotency payload hashes, atomic command receipts, and reconciliation/trial-balance support.

## Prioritized suggestions

### P0 — Correctness before production

1. **Fix the FX revaluation lifecycle.** The current revaluation path reads the original FX transaction's exchange rate on every revaluation and calculates each delta against that original rate. It does not persist and use the latest valuation basis. Example: an original rate of 16,000 revalued to 16,100 posts +100,000; a subsequent revaluation to 16,200 should post another +100,000, but calculating again from 16,000 posts +200,000, overstating cumulative revaluation by 100,000. Model valuation state/events explicitly, calculate incremental changes from the last committed valuation, serialize competing revaluations, and make retries idempotent.
2. **Enforce exclusive writer ownership across processes.** Sequential processing in one consumer process is not a global single-writer guarantee. Multiple application instances consuming the same RabbitMQ queue can each process a message concurrently. Add database-backed writer leadership with a robust fencing mechanism; a process that loses leadership must stop executing commands. Validate fencing as part of the database transaction, not merely as an in-memory flag.
3. **Prove crash/retry semantics with failure-injection tests.** Test database commit followed by process death before RabbitMQ ack; broker confirm followed by death before the outbox row is marked published; database disconnect during commit; duplicate delivery; simultaneous application startup; writer loss; and races involving reversals, holds, debits, account closure, and transfers. Verify that every case has one deterministic accounting outcome.

### P1 — Reliability and operational clarity

4. **Separate circuit breakers by failure domain.** A single breaker shared by API intake, outbox publishing, and command consumption can have successes in one subsystem reset failures in another. Use independent breakers/health state for each subsystem.
5. **Close the admin RabbitMQ reconnect gap.** The API/admin broker connection should have reconnection and failure handling comparable to the writer/outbox paths.
6. **Coordinate reconciliation and failsafe resume.** Ensure reconciliation/failsafe operations cannot race with each other or with normal ledger processing in a way that produces misleading state or unsafe recovery.
7. **Add operational metrics.** Expose outbox backlog and oldest-row age, queue lag/depth, publish/consume rates, retry and DLQ counts, database pool saturation, writer leadership/fencing state, and reconciliation status. Process-local JSON metrics are not sufficient for multi-instance production operations.
8. **Define retention and archival.** Specify safe retention/archival policies for command receipts, outbox rows, and attempt history without weakening idempotency, auditability, or recovery.
9. **Bound retry head-of-line blocking.** A command waiting through retry/backoff can delay later work in a sequential consumer. Define bounded retry behavior and test its impact while preserving per-ledger ordering requirements.

### P1 — Architecture validation

10. **Benchmark the current PostgreSQL outbox → RabbitMQ → PostgreSQL ledger pipeline against a PostgreSQL-backed queue.** A PostgreSQL queue using FOR UPDATE SKIP LOCKED may remove broker/relay complexity, but do not replace RabbitMQ without realistic throughput, latency, recovery, and operational comparisons. Keep a single exclusive writer in either design.
11. **Run realistic end-to-end load and recovery tests.** Existing benchmark binaries do not by themselves establish production capacity. Measure sustained throughput, p50/p95/p99 latency, queue growth, database contention, and recovery time under failures and realistic account hot-spot distributions.
12. **Improve maintainability after correctness.** src/db.rs concentrates a large amount of ledger behavior. Split it along clear domain/transaction boundaries only after protecting behavior with tests. Avoid refactoring for abstraction's sake.

## Accounting-policy qualification

The current FX revaluation journal legs appear to post the destination account and P&L account in the same direction, with a clearing leg balancing the journal. The entries sum to zero, but balancing alone does not establish that the treatment is correct. Confirm the intended account classifications and accounting policy for unrealized FX gains/losses before changing the posting logic; do not assume the current treatment is invalid without that policy context.

## Recommended direction

Keep Rust and PostgreSQL. PostgreSQL must remain the ultimate authority for ledger correctness regardless of RabbitMQ behavior, process failure, or the number of application instances. Do not introduce microservices, sharding, Kafka, or object-storage-only ledger persistence before resolving the correctness and single-writer guarantees. Keep RabbitMQ for now and benchmark alternatives before making a queue decision.

## Verification

- No code or configuration changes were made, so no build, test, lint, or benchmark commands were run for this record.
- Confirmed repository instructions by reading AGENTS.md.
- This record documents findings from the preceding independent source review; it does not claim that the findings were re-tested in this recording step.

## Full final response recorded

The project currently demonstrates that it can execute balanced, durable ledger commands. It has not yet demonstrated that its accounting remains correct across every sequence of retries, repeated valuations, concurrent instances, and partial failures.

Priorities:
- Fix the FX valuation lifecycle (P0): repeated revaluations currently appear to calculate from the original rate instead of the latest committed valuation, which can double-count adjustments.
- Enforce exclusive writer ownership (P0): one consumer is sequential only within one process; multiple instances can still consume concurrently. Add database-backed leadership and fencing.
- Prove transaction recovery semantics (P0): test all important crash windows, duplicate deliveries, writer loss, and concurrent ledger operations.
- Separate infrastructure health domains (P1): independent circuit breakers for API, outbox publishing, and command consumption.
- Benchmark RabbitMQ against a PostgreSQL-backed queue (P1), using realistic load and failure scenarios.

Do not introduce microservices or sharding, replace PostgreSQL with object storage, add Kafka, rewrite Rust, or optimize small functions before correctness is established. Preserve Rust and PostgreSQL; defer the RabbitMQ decision until benchmarks justify a change.

The key principle is that PostgreSQL must remain the final authority for ledger correctness regardless of RabbitMQ behavior, process failure, or the number of application instances.
