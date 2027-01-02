# General ledger architecture and migration specification

**Status:** Proposal for review. This document does not implement the target model.

The detailed asset and generalized-journal expansion plan is in [asset-journal-migration.md](asset-journal-migration.md). Companion designs are [ledger-book-isolation.md](ledger-book-isolation.md), [time-policy-provenance.md](time-policy-provenance.md), and [operations-rbac-audit.md](operations-rbac-audit.md). The consolidated [accounting policy decision checklist](accounting-policy-decisions.md) lists the activation gates.

## 1. Purpose

Define a jurisdiction-neutral, low-level ledger engine that can support banks, wallets, payment providers, exchanges, lending platforms, and other financial systems without hardcoding one institution's products or one jurisdiction's accounting rules.

The engine should provide deterministic primitives for recording financial positions and movements, enforcing invariants, and preserving history. Integrations and accounting-policy layers should decide what those movements mean.

## 2. Current confirmed boundary

The current implementation is a strong transactional ledger foundation, but its command and account model is specialized:

- `CreateAccountCmd` and `PostTransactionCmd` use a three-letter currency rather than a general asset identity (`src/domain.rs`).
- Regular journal entries do not carry an asset identifier; the transaction currency is copied to every entry (`src/db.rs`).
- Account codes and transaction idempotency keys are globally unique (`migrations/0001_init.sql`).
- Holds support place and full release only (`migrations/0006_balance_semantics.sql`).
- FX commands implement a specialized two-currency conversion, revaluation, clearing, and reversal path.
- Transaction headers have creation time but no explicit economic effective date or accounting period.
- Transaction and account journal reads are available, but entry payloads still expose legacy currency and account fields rather than generalized asset identity (`src/api.rs`).

These are architecture boundaries, not reasons to replace the durable execution foundation.

## 3. Target principles

1. Preserve immutable journals, atomic PostgreSQL mutations, idempotency, deterministic locking, durable command delivery, and fenced single-writer execution.
2. Separate ledger mechanics from financial definitions and accounting policy.
3. Use typed columns and constrained structures for accounting identity and relationships; JSON metadata is supplementary.
4. Do not hardcode customer, loan, card, payment, regulatory, or other product workflows into the core.
5. Preserve existing commands through compatibility adapters while the generalized model is introduced.
6. Do not edit already-applied migrations. Use new expand/contract migrations with verification and rollback procedures.

## 4. Target model

### Asset and asset unit

- Stable asset ID.
- Flexible asset code and asset type.
- Atomic-unit scale or exponent.
- Status and version.
- Optional issuer and extension metadata.

Asset precision must be immutable once used in a posted journal. A precision change requires a new asset definition or version.

### Ledger, book, and account

- Optional tenant boundary.
- Ledger or accounting-book boundary.
- Optional legal-entity or external ownership references.
- Account ID with account code unique within the ledger/book scope.
- Account asset identity and configurable position constraints.
- Optional account classification and hierarchy metadata without hardcoded accounting classifications.

### Journal and entry

- Journal ID and ledger scope.
- Entry account reference, asset reference, and signed integer amount in atomic units.
- Explicit transaction relationships for reversals, adjustments, corrections, and external references.
- Creation, receipt, posting, effective-date, value-date, and accounting-period semantics as separate fields.
- Policy version governing the posting.

### Reservation

- Account and asset reference.
- Reserved quantity and lifecycle state.
- Reserve, consume, partial consume, partial release, release, and expire operations.
- Atomic linkage to the consuming journal where applicable.
- Held-balance invariant maintained in PostgreSQL and checked by reconciliation.

### Policy and provenance

- Versioned policy profiles for rounding, position restrictions, correction treatment, valuation treatment, and period controls.
- Structured source, actor, correlation, business-event, approval, original-transaction, rate-observation, and policy references where applicable.

## 5. Balancing and clearing rules

The default rule is independent zero-sum balancing for each asset group. A generalized journal must also define explicit clearing and valuation groups so valid cross-asset operations are not rejected merely because their economic relationship is not independently zero-sum.

No journal may be committed with an unexplained unbalanced asset group. Clearing and valuation relationships must be explicit, deterministic, and covered by tests.

## 6. Identity and idempotency

- Command IDs remain globally unique UUIDs.
- Domain idempotency keys are scoped to the appropriate ledger/book.
- Payload hashes bind idempotency keys to command payloads.
- Command and schema versioning must preserve replay behavior when fields are added or commands are generalized.
- Legacy rows without payload hashes require an explicit backfill, fail-closed review, or compatibility policy; they must not silently accept arbitrary different payloads.

## 7. FX boundary

The generic journal engine should understand entries, asset identities, balancing rules, clearing relationships, and atomic commit.

FX rate sourcing, valuation policy, revaluation treatment, and P&L classification may be provided by an extension or accounting-policy layer. Existing FX commands should initially remain as compatibility wrappers while they are moved onto generalized journal primitives.

Existing FX correction registries, provenance records, legacy review tables, and reversal behavior must be preserved during migration.

## 8. Migration strategy

1. Complete correctness fixes and regression tests that do not require the target schema.
2. Approve this architecture and the detailed migration plan.
3. Add read/query capabilities that do not require ledger mutation changes.
4. Introduce asset and generalized journal primitives with compatibility adapters.
5. Introduce ledger/book isolation with scoped identities and backfill.
6. Introduce policy, temporal, constraint, and reservation lifecycle changes.
7. Migrate FX onto generalized primitives while preserving existing behavior and history.
8. Add domain events, operational tooling, and scalability work after measurement.

Each schema change must include upgrade, verification, and rollback steps. Existing posted history must never be rewritten to make a migration appear successful.

## 9. Open policy decisions

The following decisions require explicit product or accounting-policy input before the corresponding implementation:

1. Should reversals or adjustments be allowed against frozen or closed accounts, and under what authorization, provenance, and period controls?
2. Should legacy idempotency rows without payload hashes be backfilled, fail closed with review records, or retain a documented compatibility exception?
3. Should FX conversion enforce a rate/amount relationship with explicit rounding and tolerance, or retain caller-supplied converted amounts?
4. Should clearing accounts be server-controlled rather than selected through caller-provided prefixes?
5. How should existing currencies receive reviewed asset-scale metadata during migration rather than guessed precision?

## 10. Verification requirements

Each implementation phase must include the narrowest useful tests followed by relevant broader checks:

- Rust unit tests, compile checks, and Clippy where applicable.
- PostgreSQL integration tests for accounting invariants, rollback, idempotency, locking, and migration behavior.
- RabbitMQ or full-pipeline tests where delivery, retry, replay, or recovery behavior changes.
- Migration upgrade and rollback verification.
- API end-to-end tests for new read and command surfaces.
- Documentation distinguishing implemented behavior from proposed behavior.

No test, benchmark, migration, or CI result may be claimed unless it was actually run and its environment and result are recorded.

## 11. Non-goals

The core is not intended to become a complete banking or accounting application. Loan origination, interest calculation, KYC/AML, card authorization workflows, payment routing, customer management, regulatory report formatting, and UI remain outside the core. A policy scripting engine, multiple writers, and sharding are not prerequisites for this architecture.
