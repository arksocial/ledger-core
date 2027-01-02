# Accounting policy decisions and activation gates

**Status:** Decision required. This document records required inputs; it does not select accounting policy or implement policy-dependent behavior.

## Purpose

The expand-only asset, ledger/book, and scoped-idempotency foundations are implemented. The remaining runtime work must not guess accounting treatment, clearing ownership, asset precision, period controls, or authorization rules.

This checklist consolidates the decisions needed before activation. Detailed designs remain in:

- [Asset and generalized journal migration](asset-journal-migration.md)
- [Ledger and book isolation](ledger-book-isolation.md)
- [Time, policy, and provenance](time-policy-provenance.md)
- [Operations, scoped RBAC, and operator audit](operations-rbac-audit.md)

## Required decisions

| ID | Decision required | Blocked implementation | Evidence required before activation |
| --- | --- | --- | --- |
| D1 | Reversal and partial-adjustment treatment for frozen and closed accounts | Reversal/adjustment lifecycle changes and any exception to current account-status checks | Allowed, denied, or conditional treatment; eligible operation types; actor and approval requirements; provenance; interaction with accounting periods |
| D2 | FX conversion validation and clearing ownership | Generalized FX posting, valuation, correction, and clearing-account changes | Rate/amount relationship; rounding and tolerance; valuation/P&L treatment; server-controlled clearing-account selection and ownership; cross-book rules |
| D3 | Asset precision and legacy currency mapping | Generalized amount interpretation and activation of reviewed asset mappings | Asset type/code/version; atomic-unit exponent and its source; reviewed mapping for each existing currency; conversion and immutability rules |
| D4 | Accounting-period boundaries and closed-period adjustments | Period assignment, closing, and adjustments into closed periods | Calendar/timezone and boundary rules; allowed, denied, or conditional closed-period treatment; adjustment-period rules; authorization and provenance |
| D5 | Default legacy scope and idempotency boundary | Scoped command execution, backfill, and legacy global constraint contraction | Default legacy ledger/book owner and stable IDs; tenant/legal-entity mappings; book versus unified idempotency domain; cross-book and FX-rate scope rules |
| D6 | Actor, approval, and scoped authorization policy | Scoped RBAC, sensitive approvals, policy administration, and operator audit activation | Role/permission matrix; maker/checker and self-approval rules; actor/source/approval evidence; legacy token mapping; audit retention and safe state representation |

Current reversal behavior that D1 and D5 must preserve or explicitly change: `ReverseTransactionCmd` uses its own idempotency key, and `transaction_reversals` links the original and reversal transactions. Reversal replay currently looks up the original transaction first, while partial reversals require a schema change because `transaction_reversals.original_transaction_id` is a primary key.

No default is implied by listing an option. Each decision must identify its owner, selected treatment, effective policy version, approval reference, and verification requirements.

## Activation sequence after decisions

1. **Generalized asset/journal activation:** activate only reviewed asset definitions and mappings behind compatibility adapters in legacy/default-book compatibility mode. Cross-book activation requires the scoped identity design in step 2. Preserve legacy command JSON, payload hashes, replay behavior, and posted history. Run targeted PostgreSQL migration, balancing, overflow, repeated-account, and replay tests.
2. **Scoped identity and idempotency execution:** activate scoped command paths only after default-scope approval. Contract legacy global uniqueness constraints only when scoped uniqueness is active in the same transactional cutover and replay/concurrency tests pass.
3. **Temporal, policy, and provenance activation:** enable effective dates, value dates, periods, policy versions, and structured provenance only under the selected D1–D6 rules. Preserve recording-time `as_of` semantics and fail closed on missing or ambiguous policy/provenance data.
4. **Lifecycle primitives:** implement approved partial reversals, adjustments, hold capture, partial release, expiration, and atomic reservation consumption with operation-sequence and failure-window tests.
5. **Scoped RBAC and operator audit:** activate the approved permission matrix, bound approvals, and append-only audit records with cross-scope, self-approval, stale-approval, crash-recovery, and secret-redaction tests.

The subtask breakdown and required per-PR verification flow are in the [implementation roadmap](implementation-roadmap.md).

Each implementation PR must follow focused review → targeted tests rather than full local e2e → hosted CI where applicable → review and merge. Rollback must not delete or rewrite posted history or remove the only active uniqueness safeguard.

## Decision record format

For every decision, record:

- decision ID and selected treatment;
- accountable owner and approval reference;
- effective date and policy/profile version;
- affected ledgers, books, assets, and command families;
- compatibility and migration requirements;
- required tests and actual verification results; and
- rollback or review conditions.

Do not record tokens, passwords, database or broker credentials, private keys, full command payloads, or other secrets in this record.

## Explicit exclusions

- Multi-writer execution, active-active coordinators, and sharding are excluded from the current plan.
- Performance work and additional feature work are excluded from the current scope. Fresh benchmarks, multi-instance failover testing, and production-scale claims require separate authorization and measurement; they are not prerequisites for the current single-writer foundation.
- Policy-dependent writes and period closing remain blocked until the corresponding decisions are explicit.
