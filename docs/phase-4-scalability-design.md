# Phase 4 — Scalability and Sharding Design

**Status:** Draft for review; design only, not approved for implementation

## Current readiness assessment — 2027-01-02

- The implemented execution model remains one fenced writer and one PostgreSQL ledger database. No sharded, multi-writer, or two-phase-commit implementation is present.
- The latest application-code `main` CI run in this trajectory, run `53342546454` for merge commit `327c34bd5912ef13237ff5441da4a5d2ecba3bb6` (PR #58), passed. Documentation-only PRs #59–#62 did not trigger the current CI path filters.
- Historical benchmark run `52959640739` is not a fresh measurement of current `main`. No fresh 20,000-transaction/10,000-account benchmark or multi-instance failover test has been run in this trajectory.
- Before any scalability implementation, require the approved asset/journal and ledger/book designs, resolution of the documented accounting-policy gates, a fresh authorized benchmark on current code, multi-instance failover evidence, and explicit approval of the two-phase-commit/read-barrier/cutover/rollback design.
- Until those gates pass, retain the current single-writer architecture. Do not infer production capacity or approve sharding from the historical benchmark.

**Owner:** Scaling manager

**Scope:** Horizontal scaling of the ledger engine while preserving its existing accounting and durability semantics

## 1. Goals and non-goals

### Goals

- Scale PostgreSQL storage and single-currency write capacity by currency shard.
- Preserve per-account ordering, atomic multi-account transactions, idempotency, and the existing API command semantics.
- Preserve atomic FX, revaluation, and reversal behavior across currency shards.
- Retain the transactional outbox, receipts, bounded retries, DLQ replay, circuit breaking, reconciliation, and recovery safeguards.

### Non-goals

- Loan origination, interest calculation, repayment schedules, collateral, or a banking UI.
- Independent per-currency commits that merely make each currency balance locally while weakening the existing all-or-nothing command semantics.
- Arbitrary account-hash sharding without a transaction coordination design.
- Production-scale or 100-million-row claims without a separately approved benchmark environment.

## 2. Constraints found in the current engine

The current implementation has several constraints that a sharding design must preserve:

- RabbitMQ has one command queue and one single-writer consumer. Each command executes in one PostgreSQL transaction, with account rows locked in sorted order.
- `post_transaction` is single-currency. FX commands expand into entries whose source and target currencies each sum to zero independently, using per-currency clearing accounts.
- Revaluation and reversal derive new entries from the original transaction. Reversal also has a one-to-one `transaction_reversals` mapping.
- Database triggers require a transaction header and entries, and enforce zero sum for each transaction/currency group. Foreign keys connect entries to their transaction and account rows.
- Idempotency keys are currently unique in the ledger database. Command outbox rows, receipts, and retry attempts provide durable intake and recovery state.
- API reads and trial-balance reports query PostgreSQL directly. Reconciliation already checks each currency independently.

Consequently, simply splitting the existing database by account or independently committing each currency leg is not semantics-preserving. It would break local triggers/foreign keys or allow a partially applied FX/reversal command.

## 3. Recommended architecture

Use **currency-owned PostgreSQL shards plus a coordinated transaction manager**.

### Shard ownership

- Initially assign one ISO currency to one shard. A shard contains only accounts and entries for its owned currency.
- A logical transaction header is written to every shard participating in that transaction, using the same global transaction ID and idempotency key.
- Each shard writes only its local currency's entries and account updates. The existing local transaction/currency zero-sum triggers and local foreign keys therefore remain valid.
- A regular single-currency transaction touches one shard. An FX transaction touches its source and target currency shards; fee and clearing accounts belong to their respective currency shards.
- Revaluation uses the target currency shard for its correction. Reversal uses the original transaction's complete shard set and negates entries per currency.

### Metadata and coordination

A separate metadata database is the authoritative control plane, not another ledger write shard. It contains:

- Account directory: `account_code -> currency, shard, hold/release metadata`.
- Global command and transaction registries: command ID, idempotency key, payload hash, global transaction ID, shard set, and state.
- Reversal and FX metadata needed to route later commands without scanning every shard.
- Coordinator decision log and participant states.
- The existing durable outbox, receipts, and retry state, or references to their migrated equivalents.

The metadata database must be strongly consistent for routing. Account creation and automatic FX clearing-account provisioning are coordinated writes to the metadata directory and the target shard; they cannot be eventually consistent directory updates.

Global idempotency and reversal lookup move to the metadata registry. Shard-local foreign keys remain between local entries, local accounts, and replicated local transaction headers. No cross-database foreign keys are introduced.

### Processing roles

- **Ordered router:** assigns the central sequence and publishes a command to every required shard queue in sequence order, waiting for confirmed publication before marking the outbox row sent.
- **Shard worker:** one active consumer per shard queue with prefetch `1`. It executes local work and preserves the order of deliveries for that shard.
- **Transaction coordinator:** one active, fenced coordinator for multi-shard commands. It serializes cross-shard decisions while allowing unrelated single-shard commands to proceed independently.
- **Metadata/API read barrier:** prevents reads from observing a partially committed cross-shard command.

All publishers, including API outbox relay, DLQ replay, benchmarks, and direct callers, must use the same router. Direct publication to shard queues is forbidden.

## 4. Routing rules

| Command | Required shard set / coordination |
| --- | --- |
| `create_account` | Metadata directory plus the account's currency shard |
| `post_transaction` | The transaction currency shard |
| `post_fx_transaction` | Source and target currency shards, including fee and clearing accounts |
| `set_fx_rate` | Metadata registry; any shard replicas are derived data |
| `revalue_fx_transaction` | Target currency shard for the correction; original metadata comes from the registry |
| `reverse_transaction` | Every shard participating in the original transaction |
| `hold_funds`, `set_account_status` | The account's currency shard |
| `release_hold` | The shard identified by the hold directory entry |

The router sorts and deduplicates shard IDs before coordination. Missing accounts, currency mismatches, invalid clearing accounts, and invalid P&L accounts are permanent validation failures before any participant prepares.

## 5. Ordering and atomicity

### Ordering

1. The metadata outbox assigns a monotonically increasing sequence to every command before publication.
2. The router publishes to all required shard queues in that sequence and confirms every publication before advancing.
3. Each shard has one consumer. A participant in a multi-shard command holds its delivery and local transaction until the coordinator makes a decision, so later commands for that shard cannot overtake it.
4. DLQ replay receives a new sequence through the same router. Reusing a command ID remains idempotent and cannot mutate a ledger twice.
5. Ordering is guaranteed per shard/account. Disjoint shards may process unrelated commands concurrently; a global ordering guarantee is not claimed.

### Multi-shard commit protocol

Multi-shard commands use PostgreSQL prepared transactions (two-phase commit):

1. **Route:** persist a durable routing intent containing command ID, sequence, payload hash, global transaction ID, and sorted shard set.
2. **Prepare:** each participant starts its local database transaction, writes its replicated header, local entries, and account updates, then calls `PREPARE TRANSACTION` with a deterministic transaction ID. The participant sends a prepared acknowledgement and holds its RabbitMQ delivery.
3. **Decision:** the coordinator durably logs `COMMIT` only after every participant is prepared. It logs `ROLLBACK` if any participant fails or times out before the commit decision.
4. **Finish:** after a commit decision, each participant calls `COMMIT PREPARED`; after a rollback decision, each calls `ROLLBACK PREPARED`. The coordinator then releases deliveries and writes the final command receipt.
5. **Recovery:** on startup, the coordinator reconciles its decision log with `pg_prepared_xacts` on every shard. A logged commit decision is always completed; an undecided prepared transaction is rolled back. Participant commit acknowledgements are idempotent.

A timeout never changes an already logged commit decision into a rollback. A failure after the commit decision follows the commit recovery path, not the DLQ retry path.

### Read consistency

Prepared transactions are invisible until commit, but PostgreSQL does not provide a single cross-database commit visibility boundary. The design therefore requires a read barrier:

- Account and transaction reads consult the coordinator/registry for in-flight commands affecting the requested shard or transaction.
- A read waits for the global decision, or returns a bounded unavailable/conflict response, rather than returning a partially committed cross-shard result.
- Trial-balance reads use the same barrier for the affected currency shard and retain their existing repeatable-read snapshot and timeout.
- The registry must not report a transaction as committed until the coordinator has finished the commit protocol.

This read barrier is an explicit availability trade-off and must be approved before sharded writes are enabled.

## 6. Failure and failsafe behavior

- A permanent validation error before preparation produces no ledger changes and follows the existing permanent-receipt/DLQ path.
- A transient failure before the commit decision rolls back every prepared participant. The command can then be retried with the same identity or routed to DLQ after its retry budget is exhausted.
- A shard or broker outage pauses affected workers and applies intake/outbox backpressure. Durable commands remain pending; no command is silently discarded.
- A coordinator crash is recovered by a fenced replacement using the durable decision log. There is no active-active coordinator.
- Reconciliation checks local currency reports, registry state, and unresolved prepared transactions. Any error or unresolved participant pauses the affected writer/coordinator until a confirmed clean resume.
- Backups and recovery drills must cover metadata and every shard together, including prepared transactions and coordinator decisions.
- Each shard must be configured with sufficient `max_prepared_transactions`; prepared transactions hold locks and must be monitored and included in recovery procedures.
- A metadata database outage pauses routing and cross-shard decisions while durable intake remains pending.

## 7. Migration and rollback

### Initial cutover

1. Deploy metadata tables, routers in observe-only mode, and registry backfill while the existing single-writer remains authoritative.
2. Confirm and drain intake, stop the legacy writer, and take a consistent backup/snapshot.
3. Backfill each currency shard from that snapshot and verify account directory, idempotency registry, reversal mappings, and all ledger invariants.
4. Cut over to sharded mode with the legacy writer stopped. Do not run dual writers.
5. Run the complete integration and recovery suite before decommissioning the legacy path.

Adding, removing, or merging currency shards uses the same quiesce, snapshot, backfill, verification, and cutover procedure. Online resharding is not part of the initial design.

### Rollback

- Before cutover, stop the observe-only routers and resume the legacy writer; no sharded ledger writes have occurred.
- After cutover, stop intake and resolve every prepared transaction using the coordinator decision log. Restore the chosen consistent legacy snapshot, then replay committed commands since cutover in sequence through the idempotent legacy path, preserving their original global transaction IDs or a verified ID mapping so FX and reversal references remain valid. Verify all invariants before resuming writes.
- Never delete prepared or committed shard data blindly during rollback. The detailed rollback runbook is a required implementation deliverable.

## 8. Verification plan

### Unit tests

- Routing for every command, currency normalization, missing accounts, fee/clearing/P&L accounts, sorted shard sets, and deterministic identities.
- Coordinator state transitions and crash-recovery decision rules.

### Integration tests with at least two loopback PostgreSQL shards

- Single-currency commit, duplicate replay, and atomic multi-account rollback.
- FX commit with independent zero-sum currency groups and clearing accounts.
- FX revaluation and reversal across shards, including idempotent replay.
- Failure before prepare, after prepare before decision, after commit decision before participant commit, coordinator crash, shard crash, and broker outage.
- Per-shard ordering for overlapping commands and cross-shard commands.
- Read barrier behavior during commit and reconciliation detection of drift or unresolved prepared transactions.
- Outbox duplicate publication, DLQ replay, retry exhaustion, and recovery after reconnect.
- Migration, backup/restore, and rollback drills.

All existing integration binaries must continue to pass. New shard tests must use isolated loopback services and must not claim production scale without a separate approved benchmark.

## 9. Approval gates

Before implementation, approve:

1. Currency-owned shards and the metadata registry as the authoritative routing/control plane.
2. Two-phase commit and a single active coordinator for multi-shard commands.
3. The cross-shard read barrier and its availability trade-off.
4. The quiesced cutover and explicit rollback procedure.

If these semantics are not acceptable, the correct next step is to keep the current single-writer architecture rather than introduce independent per-currency commits.
