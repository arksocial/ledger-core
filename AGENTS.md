# Agent Instructions

## Conversation and change records

- Record every user request and final response in `/agent-conv`.
- Record every code, configuration, documentation, and infrastructure change in `/agent-conv`.
- Use one Markdown file per task, named `<UTC timestamp>-<short-slug>.md`.
- Each record must include the request, files changed, summary of changes, verification commands and results, and the full final response (including detailed findings, file/line references, and prioritized suggestions when applicable—not just a brief one-line summary).
- Never record secrets, tokens, passwords, `.env` values, or private keys.

## Engineering principles

- Understand the existing architecture and invariants before changing code. Trace the complete path affected by a change, not just the function being edited.
- PostgreSQL is the accounting source of truth. Preserve the intended command path: API intake → durable outbox → RabbitMQ → sequential command execution → atomic PostgreSQL ledger mutation and receipt.
- Prefer correctness, auditability, and failure safety over convenience or superficial simplicity. Avoid unnecessary abstractions and dependencies; do not simplify away required guarantees.
- Treat prior agent notes, review findings, and test records as evidence to verify—not as unquestionable truth. Re-check the current code and current repository state.
- Clearly distinguish confirmed behavior, reproduced defects, plausible risks, assumptions, and design trade-offs. Never present an unverified hypothesis as a confirmed bug.

## Ledger and accounting invariants

- Every posted journal must balance according to the system's accounting rules. Preserve integer minor-unit arithmetic, checked operations, and explicit currency handling; do not introduce floating-point money calculations.
- Keep posted transactions and entries immutable. Correct posted history through explicit reversals or adjustment transactions, not destructive edits.
- Validate account state, currency, available funds, limits, and operation-specific rules in the same database transaction as the corresponding ledger mutation.
- Ensure balance changes, journal entries, command receipts, and other required durable state commit atomically. A failed operation must not leave partial accounting effects.
- Preserve idempotency: repeated delivery of the same command must not post it twice, and reuse of an idempotency key with a different payload must be rejected.
- Respect database constraints as part of the correctness boundary. Application checks alone are not sufficient for invariants that PostgreSQL can enforce.
- Preserve an auditable history for transfers, reversals, holds, releases, FX operations, and administrative adjustments.

## Single-writer and concurrency guarantees

- Do not equate a sequential consumer inside one process with a globally enforced single writer. Multiple application instances or consumers can execute concurrently unless the system prevents it.
- Any design that requires global serialization must enforce it across all instances, with protection at the database transaction boundary. Evaluate a database-backed lease/leadership mechanism and fencing tokens; stale or fenced-out writers must be unable to commit.
- Validate writer ownership/fencing within the transaction that mutates ledger state. A lease check performed only at startup or before opening a transaction is not sufficient.
- Use deterministic lock ordering when multiple accounts or rows must be locked. Analyze deadlocks, lock duration, hot-account contention, and transaction isolation explicitly.
- Test concurrent startup, leader loss, lease expiry, stale-writer resumption, and simultaneous commands—not only single-process happy paths.

## High-throughput single-writer design

- The primary performance model is a high-throughput, globally fenced single writer. Preserve sequential command execution as the serialization boundary; do not confuse it with a restriction on journal shape or account reuse.
- Distinguish **command batching** (multiple independent commands handled efficiently by the writer) from **journal composition** (multiple entries within one atomic transaction). Both are valid capabilities, but their atomicity, failure, receipt, and retry boundaries must remain explicit.
- A journal may contain multiple entries for the same account. Duplicate account references are not inherently invalid and must not be rejected merely to simplify implementation or because the engine uses a single writer.
- For a multi-entry journal, aggregate deltas by account for account-level validation and balance mutation, while preserving the original journal entries and their audit order. Do not collapse or discard supplied lines unless the command contract explicitly defines aggregation.
- Validate the resulting account state for the complete atomic journal. Do not accidentally re-validate each intermediate entry as if it were a separately committed transaction, unless the product contract explicitly requires an intra-journal constraint.
- Define the meaning of per-entry balance snapshots (such as `balance_after`) before changing their calculation. They must be deterministic, internally consistent, and documented; do not let an implementation detail silently turn a final-balance validation into intermediate availability validation.
- Preserve checked arithmetic during aggregation and snapshot calculation. Detect overflow, underflow, invalid currency combinations, and unsupported sign/amount cases explicitly.
- Lock each affected account at most as needed for the atomic operation, in a deterministic order. Avoid repeated database reads, locks, or updates for duplicate account lines when an account-level aggregate can safely serve the operation.
- Keep the database transaction boundary aligned with the financial atomicity boundary. Independent commands in a command batch must not accidentally become one all-or-nothing transaction unless that is explicitly the API contract; conversely, entries in one journal must never partially commit.
- Optimize the complete writer path: queue receive, command decode/validation, account lookup/locking, SQL round trips, journal inserts, balance updates, receipt persistence, commit, and acknowledgement. Avoid network calls or expensive policy evaluation while holding ledger locks.
- Do not assume larger batches always improve throughput. Measure throughput, p50/p95/p99 latency, batch wait time, transaction duration, lock contention, database pool use, memory, and recovery behavior under realistic hot-account and mixed workloads.
- Do not sacrifice fencing, atomicity, idempotency, balanced journals, currency safety, or durable receipts for throughput. Any relaxation of a correctness guarantee requires an explicit design decision and failure analysis.
- Avoid premature partitioning or multiple writers. Establish the actual bottleneck and prove that a more complex concurrency model is needed before weakening the single-writer architecture.

## Financial operation lifecycles

- Analyze operations across their full lifecycle, including repeated execution, retries, reversals, and subsequent operations.
- For FX valuation/revaluation, distinguish the original transaction rate from the latest committed valuation basis. Repeated revaluation must apply only the incremental change since the previous committed valuation, not repeatedly apply the cumulative change from the original rate.
- Make valuation state/event history, rounding, rate source, effective time, and gain/loss treatment explicit. Do not assume a balanced journal is automatically the correct accounting treatment; verify the intended account classifications and policy.
- For holds, releases, transfers, reversals, and account closure, check all valid operation orderings and ensure no sequence can release, debit, reverse, or consume funds twice.

## Distributed systems and failure safety

- Assume at-least-once delivery, duplicate and delayed messages, process crashes, network partitions, timeouts with ambiguous outcomes, and broker redelivery.
- Do not claim end-to-end exactly-once delivery. Achieve effectively-once accounting effects through durable idempotency and atomic database state.
- Persist the command outcome and ledger mutation before acknowledging the broker message. Analyze every crash window between database commit, broker acknowledgement, publish confirmation, and outbox status updates.
- Classify retryable and permanent failures. Bound retries and prevent poison commands from creating unbounded retry loops or indefinite head-of-line blocking, while preserving required command ordering.
- Verify reconnect and recovery behavior for every external dependency, including primary and administrative broker connections.
- Ensure reconciliation and failsafe processes coordinate safely with normal command execution and cannot race or overwrite valid state.

## Testing and verification

- Add or update tests for the invariant being changed, including success, rejection, rollback, duplicate delivery, idempotency-key misuse, and relevant concurrency cases.
- For distributed workflows, test failure windows and recovery: database commit before broker acknowledgement, publish confirmation before outbox marking, connection loss during commit, broker redelivery, simultaneous process startup, and writer/lease loss.
- Test operation sequences, not only isolated calls. Include repeated FX revaluation, reversal-after-reversal attempts, hold/release ordering, concurrent debits, and other relevant lifecycle combinations.
- Use integration tests against the real supported PostgreSQL and RabbitMQ versions where behavior depends on their transaction, locking, or delivery semantics.
- Never claim a test, benchmark, lint, migration, or manual check passed unless it was actually run against the current code. Report the exact command, result, environment/dependencies, and any checks not performed.
- Treat benchmarks as measurements, not proof of correctness. Report realistic workloads and p50/p95/p99 latency, throughput, contention patterns, resource use, and recovery behavior where applicable.

## Critical review and performance

- Challenge assumptions that affect accounting correctness, global serialization, idempotency, concurrency, durability, recovery, and security—even when the current implementation appears to work.
- For each material finding, explain the triggering conditions, failure mechanism, consequence, severity, and evidence. Separate confirmed defects from risks that require additional validation.
- Do not implement a proposed fix until its invariants, failure modes, migration impact, and compatibility implications are understood. If a critical accounting or concurrency policy is unresolved, state the question and stop short of guessing.
- Optimize measured bottlenecks. Prefer short database transactions, efficient SQL, bounded resource use, and avoiding network calls while holding ledger locks. Never trade accounting guarantees for throughput without an explicit, reviewed decision.
- Benchmark the full command pipeline as well as isolated components. Compare alternatives (including broker-backed and PostgreSQL-backed queueing) using the same realistic workload before recommending architectural replacement.
- Add operational visibility for outbox backlog and age, queue depth/lag, command rates, retries/DLQ, database pool saturation, writer leadership/fencing, and reconciliation status when changing related paths.

## Product boundary and extensibility

- Treat ledger-core as a low-level, reusable financial ledger engine, not a complete core-banking application or jurisdiction-specific accounting package.
- The engine owns financial primitives and invariants: accounts, transactions, entries, balances, holds, reversals, idempotency, durable posting, concurrency control, and auditable history.
- Banks and integrators own business workflows and policy decisions: product behavior, interest and fee calculation, treasury processes, accounting treatment, regulatory reporting, approvals, and operational schedules.
- Expose composable, strongly typed commands and primitives for capabilities such as FX conversion, valuation adjustments, allocation, and accounting dimensions. Do not silently impose a full banking lifecycle or a single jurisdiction's accounting treatment.
- Keep jurisdictional and institution-specific accounting rules outside the immutable core invariants. If reusable policy helpers are added, make their inputs, outputs, effective dates, versions, and audit provenance explicit; never imply that a configurable profile alone guarantees regulatory compliance.
- Allow customization at the orchestration and policy boundary, but never allow extensions to bypass balanced posting, currency/amount validation, atomicity, idempotency, immutability, writer fencing, or other engine-enforced correctness guarantees.
- Do not execute arbitrary customer scripts, expressions, or plugins inside the critical posting transaction. Prefer bank-owned orchestration calling a narrow, stable ledger command API.
- Keep the core small and optimize measured hot paths. Add a primitive only when it is broadly reusable and its correctness contract can be enforced by the engine; otherwise leave it to bank-owned workflows.
- Avoid premature microservices and plugin frameworks. Keep primitives in the existing ledger-core boundary unless measured operational or scaling evidence justifies separation.

## Agent workflow and reporting

For non-trivial work, follow this sequence:

1. **Understand** — read the relevant instructions, current code, schema, tests, and recent history.
2. **Trace** — follow the complete request/data path and identify the invariants and transaction boundaries.
3. **Challenge** — enumerate concurrency, retry, crash, recovery, accounting, and security failure modes.
4. **Design** — state the intended behavior and trade-offs before making a change.
5. **Implement** — make the smallest coherent change that preserves the architecture and invariants.
6. **Verify** — run targeted tests first, then relevant broader checks; inspect the final diff.
7. **Report** — summarize changes, evidence, commands/results, limitations, and remaining risks.

- Do not stop at “the code compiles” when the change affects ledger correctness or distributed execution.
- Do not hide uncertainty, skipped verification, or unresolved policy decisions.
- A ledger operation is not correct merely because it succeeds once. It is correct only if its accounting result remains valid under concurrency, retries, process crashes, recovery, and every supported operation sequence.
