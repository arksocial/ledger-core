# Ledger and book isolation design

**Status:** Proposal for review. Migrations `0022_ledger_book_foundation.sql` and `0023_scoped_idempotency_foundation.sql` implement only expand-only registry, scope-mapping, and scoped-idempotency foundations. Scoped command execution, legacy constraint contraction, API authorization, and multi-writer execution remain unimplemented.

## Implementation status

Migrations `0022_ledger_book_foundation.sql` and `0023_scoped_idempotency_foundation.sql` add:

- `ledgers` and `books` with stable identities, optional tenant/legal-entity references, lifecycle states, and identity guards;
- `account_book_mappings`, `transaction_book_mappings`, and `hold_book_mappings` for reviewed scope relationships;
- `transaction_idempotency_mappings` and `hold_idempotency_mappings` for reviewed scoped key/payload-hash relationships.

The migrations do not backfill existing rows, add `book_id` columns to existing ledger tables, change global uniqueness constraints, or activate scoped command execution. Approved mappings require an active book and ledger plus reviewer/reason/timestamp metadata. Approved and rejected mappings are append-only; `needs_review` mappings can be completed without changing their natural identity. Scoped idempotency mappings must match the original key and payload hash, require an approved payload hash for approval, and require an approved corresponding book mapping. Later ledger or book retirement does not rewrite historical mappings.

Legacy global constraint contraction, scoped command execution, command/API changes, tenant authorization, and multi-writer execution remain proposed.

## 1. Purpose

Define how accounts, journals, holds, and domain idempotency keys can be isolated by ledger/book while preserving the current single-database, fenced-writer architecture and all existing compatibility behavior.

This document builds on [asset-journal-migration.md](asset-journal-migration.md). It does not define sharding, multiple writers, tenant authorization, or cross-book accounting policy.

## 2. Confirmed current constraints

- Account codes are globally unique through `accounts.code UNIQUE`.
- Transaction idempotency keys are globally unique through `transactions.idempotency_key UNIQUE`.
- Hold idempotency keys are independently globally unique through `fund_holds.idempotency_key UNIQUE`; the current schema permits the same key in the transaction and hold domains.
- Repository lookups, batch read caches, and advisory locks use bare account codes and idempotency keys. A scoped implementation must include scope in every one of those paths, not only in the unique constraints.
- `transactions` and `entries` are immutable. Backfilling scope by updating their posted rows would violate the migration constraint.
- Command IDs, command outbox rows, and command receipts are globally identified by command UUID. Domain idempotency and command-delivery idempotency are related but distinct boundaries.
- FX clearing accounts are ordinary account rows, and FX/reversal/provenance records refer to transaction IDs. Their scope must be derived from the relevant journal/account rather than trusted from caller metadata.

## 3. Scope model

Use three distinct concepts:

1. **Tenant reference:** an optional security/administrative boundary. It is not inferred from an account code or legal-entity string and is not an authorization decision by itself.
2. **Ledger:** an accounting ledger with a stable internal ID and a code unique within its optional tenant context.
3. **Book:** an accounting book within a ledger. Book ID is the proposed finest scope for account codes and domain idempotency keys.

A legal-entity or external ownership reference is supplementary metadata. It must not silently merge or split books, and it must not replace tenant/RBAC authorization.

Proposed logical registry fields are:

- ledger ID, ledger code, optional tenant reference, optional legal-entity reference, status, and creation/audit metadata;
- book ID, ledger ID, book code, status, and creation/audit metadata; and
- a unique `(ledger_id, book_code)` relationship and deterministic parent/child foreign keys.

Scope status is an administrative lifecycle state, not an accounting-period closed state. Period controls remain a separate policy milestone.

## 4. Default legacy scope

Every existing account, journal, hold, reversal, correction, and related record must map to one explicitly reviewed default legacy ledger/book. The default scope must have stable IDs and a documented owner; it must not be inferred from tenant or legal-entity metadata.

During compatibility operation:

- a legacy request without a scope uses that default book;
- existing account codes and idempotency keys resolve exactly as they do today;
- no tenant or legal-entity value is guessed during backfill; and
- new scoped requests must identify their book explicitly through a versioned command/API contract.

The default-scope mapping is an approval gate, not a silent data migration.

## 5. Scoped identity and idempotency

### 5.1 Account identity

The target account identity is `(book_id, account_code)`, while the internal account UUID remains stable. Account code or book reassignment after entries exist must be rejected, extending the current account identity guard rather than weakening it.

The global account-code uniqueness constraint cannot simply be dropped before a scoped uniqueness mechanism is active. The migration must activate scoped uniqueness first and remove the global constraint in a separately verified contract step.

### 5.2 Domain idempotency

The proposed uniqueness domain is `(book_id, idempotency_key)` within each existing command family:

- transaction/journal idempotency remains separate from hold idempotency, preserving current cross-family key reuse;
- payload hashes remain bound to the key within its book;
- reusing a key with a different payload in the same book is rejected; and
- the same key in a different book has an independent receipt and payload-hash domain after scoped writes are enabled.

Command UUIDs remain globally unique. Outbox and receipt replay continues to use the command UUID and its existing payload hash; scoping must not make command delivery accidentally idempotent across different command IDs.

Legacy rows without payload hashes retain the current fail-closed/manual-review behavior. A backfill or compatibility exception requires a separate approved policy.

### 5.3 Locks and caches

Advisory locks and batch read caches must use the same scoped identity as the database constraints:

- transaction/hold idempotency locks include book ID and the existing domain;
- account locks include book ID and account code, or stable account ID with deterministic ordering;
- batch account and transaction caches are keyed by `(book_id, code)` and `(book_id, idempotency_key)`; and
- legacy default-scope lock names remain deterministic during expansion.

Changing only the SQL uniqueness clause while leaving bare-key locks or caches would create incorrect replay and concurrency behavior.

## 6. Aggregate scope propagation

| Aggregate or record | Proposed scope derivation |
| --- | --- |
| Account and account/asset position | Explicit book at creation; inherited by positions and account reads |
| Journal/transaction and entries | Explicit book at journal creation; entries inherit the journal book and must reference accounts in that book |
| Hold/reservation | Derive from its account; hold idempotency uses the account's book |
| Reversal, correction, and provenance | Derive from the original/reversal journal; never trust an unscoped caller-supplied scope |
| Domain event | Derive from the aggregate and include scope in a versioned event payload |
| Command outbox/receipt | Retain global command UUID; optional scope metadata is versioned and does not replace command-ID idempotency |
| FX rate observations | Remain global reference data in this milestone unless a separate book-scoped rate policy is approved |
| Writer leadership/failsafe | Global control-plane records; logical book isolation does not create multiple writers |

The initial scoped journal rule is same-book only. Cross-book or cross-tenant journals require a separate approved atomicity, clearing, and authorization design; they must not be allowed accidentally through unscoped account lookups.

## 7. Expand, backfill, and contract

### 7.1 Expand

1. Record the current global constraints, row counts, invariant results, and backup/recovery state.
2. Add ledger/book registries and reviewed default-scope mappings.
3. Add scoped account/journal/hold identity registries and side mappings. Use side tables for immutable transaction and entry rows; do not `UPDATE` posted history to attach scope.
4. Add scoped uniqueness and lock/cache support behind a versioned write path. Keep legacy global constraints and the legacy writer active during expansion.
5. Preserve existing API routes as default-book compatibility routes. Add scoped fields or routes only through an explicit versioned contract.

### 7.2 Backfill and verify

Backfill is bounded and rerunnable. Verification must cover:

- every existing row has exactly one reviewed scope mapping, or a review record;
- account, journal, entry, hold, reversal, correction, provenance, and domain-event relationships remain intact;
- default-scope counts and legacy payload hashes are unchanged;
- no orphan or cross-book account reference exists in a same-book journal; and
- global command UUID/outbox/receipt relationships remain unchanged.

Ambiguous rows stop cutover and produce an auditable review record. They are not silently assigned to a book.

### 7.3 Contract

A separate approved contract migration makes scoped registries authoritative and removes legacy global uniqueness only after scoped uniqueness is active in the same transactional cutover. There must be no interval with neither global nor scoped enforcement.

During expansion, duplicate account codes or idempotency keys across books may remain temporarily rejected by the legacy global constraints. That limitation must be documented; it must not be solved by weakening legacy checks.

Legacy API adapters remain until their own versioned removal decision. Posted history is retained even if old physical columns or tables are later contracted.

### 7.4 Rollback

- Before scoped writes exist, disable the new path and remove only unused expansion objects.
- After scoped writes exist, do not delete scoped journals, accounts, holds, or mappings. Roll forward or use the approved backup/restore procedure while reconciling both histories.
- Never roll back by updating or deleting immutable posted rows or by dropping the only active uniqueness safeguard.

## 8. Compatibility and security requirements

- Legacy command JSON and payload hashes remain stable unless a new command schema version explicitly changes them.
- Scope supplied by a caller must be resolved and authorized by the server; it must not be accepted as an unchecked metadata assertion.
- Existing API response fields remain available. New ledger/book/tenant fields require a versioned response decision.
- Tenant and legal-entity references do not replace scoped RBAC, which is a later milestone.
- Domain events retain existing aggregate IDs and event types while adding scoped payload fields through a compatible event-version strategy.
- FX clearing-account resolution must use the journal's book. Server-controlled clearing-account ownership remains an explicit policy gate.

## 9. Verification matrix

Each implementation phase must record actual results for:

- PostgreSQL upgrade and rerunnable backfill tests;
- default-legacy-scope compatibility and replay tests;
- same-book duplicate account/key rejection and cross-book independent-key tests after contract;
- payload-hash mismatch and missing-hash fail-closed tests;
- scoped advisory-lock and batch-cache concurrency tests;
- same-book journal/hold/reversal/provenance relationship tests and cross-book rejection tests;
- API default-scope compatibility and versioned scoped-read/write tests;
- domain-event/outbox scope propagation and command-UUID replay tests;
- writer fencing and migration rollback/recovery tests; and
- relevant Rust unit, compile, formatting, Clippy, PostgreSQL, RabbitMQ, and hosted CI checks.

No scoped migration or authorization behavior is claimed implemented by this document.

## 10. Open decisions and delivery gates

The following require explicit review before the corresponding implementation:

1. Ownership and approval of the default legacy ledger/book and any tenant/legal-entity mappings.
2. Whether book scope is the final idempotency boundary for every command family, or whether a separately approved unified domain is required.
3. Cross-book/cross-tenant journal and FX clearing semantics.
4. Whether FX rates remain global reference data or become book-scoped.
5. Tenant authorization and scoped RBAC rules.
6. Account/book reassignment and archive/retention policy after entries exist.

The expand-only design and default-scope compatibility work may proceed independently of those decisions; scoped cross-book behavior and authorization may not be guessed.
