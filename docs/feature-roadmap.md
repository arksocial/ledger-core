# Feature Roadmap and Workflow Managers

## Scope

`ledger-core` is a generic double-entry ledger engine. It is not a complete banking system.

Loan origination, interest calculation, repayment schedules, collateral, and other bank-specific workflows are outside this repository's scope. `bench_loans` is only a transaction benchmark and is not a loan feature.

## Current Workflow Managers

| Manager | Responsibility | Current capabilities |
| --- | --- | --- |
| Command API | Authenticate requests and publish commands | Loopback-only bearer-token API and JSON command intake |
| Queue manager | Preserve command ordering and reliability | RabbitMQ single writer, micro-batching, retry, and DLQ routing |
| Ledger repository | Persist atomic double-entry transactions | Idempotency, deterministic locking, constraints, and immutable entries |
| Balance manager | Manage ledger and available balances | Holds, releases, available balance, and account states |
| FX manager | Manage currency conversion | Rates, clearing accounts, FX posting, revaluation, and P&L |
| Observability manager | Expose operational health | Queue/DLQ depths, command counters, latency, error rate, and confirmed DLQ replay |
| Report manager | Provide read-only reconciliation | Trial-balance and drift reporting implemented in phase 1 |
| Scaling manager | Distribute write capacity safely | Planned in phase 3 |

## Phased Implementation Plan

### Phase 0 — Delivered foundations

- Double-entry posting and per-currency balance validation
- Idempotent commands and transaction replay protection
- Account creation and balance controls
- Holds, releases, and active/frozen/closed states
- FX posting, revaluation, and reversals
- PostgreSQL integrity constraints and triggers
- RabbitMQ retry and DLQ handling
- Queue/DLQ metrics and confirmed DLQ administration

### Phase 1 — Trial Balance and Reconciliation

**Owner:** Report manager
**Status:** Implemented in this change

Steps:

1. Add a read-only report model for account rows and currency totals.
2. Aggregate entries by account and currency without changing ledger data.
3. Compare entry-derived balances with stored account balances.
4. Include ledger, held, available, debit, credit, and reconciliation fields.
5. Expose `GET /reports/trial-balance?currency=USD` through the authenticated API.
6. Add PostgreSQL integration coverage for balanced, held, and drifted accounts.
7. Update API and project documentation.
8. Use a repeatable-read read-only snapshot, report indexes, and query timeouts.
9. Add consistency checks and a bounded scale benchmark.

Definition of done:

- The report is read-only.
- Every account row identifies whether its stored balance matches its entries.
- Currency totals identify unbalanced entry groups.
- Holds do not alter ledger balances.
- Invalid currency requests are rejected.
- Report queries share a consistent snapshot and have bounded execution time.
- Unit, integration, consistency, scale-benchmark, and API smoke checks pass.

### Phase 2 — Operational Observability

**Owner:** Observability manager
**Status:** Implemented in this change

Steps:

1. Add processed, failed, and replayed command counters.
2. Add processing latency and error-rate measurements.
3. Preserve existing queue and DLQ depth metrics.
4. Add alerts-ready metric names and documentation.
5. Verify that metrics do not expose command payloads or secrets.

Definition of done:

- Metrics have explicit names and units.
- Existing queue metrics remain compatible.
- Unit, RabbitMQ integration, and authenticated API smoke checks cover counter behavior and failure cases.
- Operational metrics expose no command payloads or secrets.

### Phase 3 — Scalability

**Owner:** Scaling manager
**Status:** Planned; requires a separate design and approval

Steps:

1. Define shard routing by account or currency.
2. Preserve per-account ordering and atomic multi-account transactions.
3. Define coordination for FX clearing accounts and reversals.
4. Add shard-aware integration and failure tests.
5. Document migration and rollback procedures.

Definition of done:

- No cross-shard transaction can violate double-entry invariants.
- Ordering guarantees are explicit and tested.
- Rollback does not lose or duplicate ledger entries.

## Delivery Workflow

1. Record the plan and conversation notes.
2. Create a task branch from the latest remote `main`.
3. Keep each phase focused and reviewable.
4. Run the narrowest useful tests, then the full sandbox suite.
5. Update documentation and conversation records.
6. Push the task branch and open a draft pull request.
7. Review findings before marking the pull request ready or merging.

## Explicit Non-Goals

- Loan origination or loan management features
- Interest or repayment-schedule calculation
- Collateral management
- A complete banking application or user interface
- Direct pushes to protected `main` branches
