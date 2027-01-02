# Asset and generalized journal migration specification

**Status:** Proposal for review. Migration `0021_asset_foundation.sql` implements only the expand-only asset registry and side-mapping foundation. Generalized posting, compatibility activation, and policy-dependent behavior remain proposed.

## Implementation status

Migration `0021_asset_foundation.sql` adds:

- `assets` for stable asset identity, versioned definitions, nullable review-time precision, and active/retired lifecycle guards;
- `legacy_asset_mappings` for reviewed currency-to-asset relationships with `needs_review`, `approved`, and `rejected` states;
- `account_asset_mappings` and `entry_asset_mappings` for active-asset side relationships without altering posted rows.

The migration does not backfill legacy currencies, add asset columns to `accounts`, `entries`, or `transactions`, or change commands and APIs. Unreviewed assets cannot be activated without precision or used in mappings. Approved legacy mappings require an active asset at approval time. Legacy account and entry side mappings additionally require an approved mapping for the row's currency and are append-only; later asset retirement does not rewrite those historical relationships.

These are schema primitives, not a complete asset approval workflow or operator API. Generalized journal writes, structured approval provenance, RBAC, and policy-dependent activation remain proposed.

## 1. Purpose and scope

This document defines the next migration milestone after the read-only reporting work: a stable asset identity and a generalized journal model that can represent multiple assets without weakening the existing ledger guarantees.

It covers:

- an asset registry with explicit atomic-unit precision;
- per-entry asset identity and generalized journal balancing groups;
- account/asset position identity;
- compatibility adapters for existing commands and read APIs; and
- expand, verify, and contract migration gates that preserve posted history.

Ledger/book/tenant isolation, temporal accounting periods, reservation lifecycle changes, and scoped RBAC are separate milestones. Multi-writer execution and sharding are excluded from the current plan. They must not be silently folded into this migration.

## 2. Confirmed current boundary

The current schema and implementation have the following properties:

- `accounts.currency` and `entries.currency` are `CHAR(3)` columns. Amounts are signed `BIGINT` minor units.
- `accounts.code` and transaction idempotency keys are globally unique in the current schema.
- Regular `PostTransactionCmd` entries inherit the transaction currency; entries do not have an independent asset ID.
- Existing balance triggers require each transaction/currency group to sum to zero. The entry currency guard also requires the entry currency to match the account currency.
- `transactions` and `entries` have immutability triggers. Account identity changes are restricted after entries exist.
- Existing commands, payload hashes, receipts, FX provenance, reversal links, domain events, and fenced writer behavior are part of the compatibility surface.
- Transaction and account journal reads are available, but their entry payloads still expose legacy currency and account fields rather than generalized asset identity.

These are migration constraints, not reasons to rewrite or disable immutability protections.

## 3. Proposed logical model

The names below are logical design names. Physical table and column names will be fixed in an implementation migration after review.

### 3.1 Asset registry

Each asset definition has:

- a stable asset ID;
- an asset code and asset type;
- an atomic-unit exponent or scale;
- lifecycle status and version;
- optional issuer and supplementary metadata; and
- an explicit relationship to any legacy currency code used by compatibility commands.

Amounts must remain signed integers in atomic units. Floating-point money arithmetic is not permitted.

Asset precision is immutable once an asset definition is referenced by a posted journal or position. Changing precision requires a new asset definition/version and an explicit conversion or migration policy; it must not be an in-place update of historical meaning.

No exponent is inferred from a currency code. Existing currencies require a reviewed mapping before they can be treated as generalized assets. A mapping row may be marked `needs_review`, but it must not be used for posting until it is approved.

### 3.2 Account and asset position

The existing `accounts` row remains the compatibility identity for account code, status, and legacy balance fields during expansion. A separate logical account/asset position records:

- account ID and asset ID;
- signed integer balance in the asset's atomic units;
- reserved/held quantity and lifecycle state where applicable;
- position-specific constraints and version; and
- a unique account/asset relationship.

Initially, each legacy account maps to one reviewed position for its legacy currency. A generalized account may later have multiple positions without changing the meaning of the legacy row.

Balance and hold invariants must be enforced per account/asset position. Repeated entries for the same account and asset are aggregated with checked arithmetic using final-net semantics, while original entry order and legacy transaction-local snapshots remain available to compatibility readers.

### 3.3 Journal and entry identity

The existing transaction ID remains the journal ID during the expand phase. Generalized journal metadata is stored in a side table keyed by transaction ID, rather than updating the immutable transaction header.

Each generalized entry references:

- the existing entry ID and account ID;
- an asset ID;
- a signed integer amount in that asset's atomic units;
- an explicit balancing group; and
- optional clearing, valuation, reversal, adjustment, or provenance relationships required by the approved policy.

For legacy rows, asset and group relationships are represented in side mapping tables keyed by entry ID. New generalized writes insert the entry and its mapping in the same database transaction. No posted entry or transaction header is updated merely to add migration metadata.

## 4. Balancing and clearing rules

The compatibility default remains independent zero-sum balancing for each legacy currency/asset group.

A generalized journal must declare its balancing groups explicitly. A group may not be committed with an unexplained nonzero sum. Cross-asset clearing or valuation relationships must be explicit, deterministic, versioned, and covered by tests; they must not be inferred from account codes or metadata.

The following remain policy gates rather than implementation guesses:

- whether and how FX rate and converted amount relationships are validated, including rounding and tolerance;
- which clearing accounts are server-controlled and how they are owned; and
- how valuation and P&L relationships are represented.

Existing FX commands remain compatibility wrappers until those decisions are made. The generic migration does not automatically convert caller-supplied amounts or select clearing accounts.

## 5. Compatibility adapters

| Legacy surface | Expand-phase mapping | Required compatibility behavior |
| --- | --- | --- |
| `CreateAccountCmd { code, currency }` | Resolve a reviewed legacy asset and create the legacy account plus its initial position | Preserve account code, currency, status, and position constraint behavior |
| `PostTransactionCmd { currency, entries }` | Map every entry to the same reviewed asset and the legacy zero-sum group | Preserve entry order, repeated-account handling, final-net validation, and replay behavior |
| `PostFxTransactionCmd` | Use the existing specialized expansion initially | Do not change rate validation, clearing-prefix ownership, fees, revaluation, or correction behavior in this milestone |
| Existing account/transaction/statement reads | Resolve legacy fields through reviewed mappings | Preserve existing JSON field names and response shapes; add generalized fields only through a versioned API decision |
| Command payload and idempotency | Bind the existing payload hash and command version | Legacy payload hashing and replay behavior must remain stable; new optional fields require an explicit schema-version rule |

Adding an optional command field must not silently change the hash or replay interpretation of an existing payload. Legacy rows without a payload hash continue to use the current fail-closed/manual-review behavior unless a separately approved compatibility policy says otherwise. Generalized writes must initially preserve legacy/default-book scope; cross-book activation requires the scoped identity design.

## 6. Expand, verify, and contract migration

### 6.1 Expand without rewriting posted rows

1. Take the approved backup and record the current schema, row counts, invariant results, and migration version.
2. Add the asset registry and reviewed legacy-asset mapping structures. Do not assign guessed precision or activate unreviewed mappings.
3. Add side mapping structures for legacy account positions, entry asset/group relationships, and generalized journal metadata. Use foreign keys and appropriate immutability/audit guards.
4. Add the generalized write path behind an explicit command/schema version and compatibility gate. The legacy writer remains the default until the new path passes its verification suite.
5. Keep existing readers working through compatibility views or adapters. Do not drop legacy columns, tables, triggers, or API fields in this phase.

Because `transactions` and `entries` are immutable, backfill must not `UPDATE` their posted rows to attach migration metadata. Side tables keyed by the existing IDs are the preferred expansion mechanism.

### 6.2 Backfill and verify

Backfill in bounded, rerunnable batches. Each batch must verify:

- every legacy entry has exactly one reviewed asset/group mapping, or an explicit review record;
- every legacy account has the expected initial position mapping;
- entry counts, transaction IDs, account IDs, currencies, and signed amounts are unchanged;
- legacy per-transaction/currency zero-sum checks still pass;
- asset precision and amount interpretation have been explicitly approved; and
- idempotency, reversal, FX provenance, and domain-event relationships remain intact.

A failed or ambiguous row must stop the affected cutover and produce a review record. It must not be silently skipped or assigned a default asset.

### 6.3 Contract in a separate approved change

Contract only after all writers and readers have been switched and the verification matrix passes. Existing API compatibility adapters remain until their own versioned removal decision.

Do not drop posted history to make the old schema disappear. If a legacy table or column cannot be removed without losing history or audit information, retain it as an archival/compatibility structure. Any destructive contract requires a separate reviewed migration and recovery plan.

### 6.4 Rollback

- Before generalized writes exist, disable the new write path and remove only unused expansion objects according to the migration runbook.
- After generalized writes exist, do not delete those journals or mappings. Roll forward, or use the approved backup/restore procedure while preserving and reconciling both histories.
- Never roll back by updating or deleting posted entries, transaction headers, receipts, or provenance to make counts appear equal.

## 7. Required verification matrix

Each implementation phase must include the narrowest useful tests and record the environment and actual result:

- Rust unit tests, compile checks, formatting, and Clippy.
- PostgreSQL migration upgrade tests on the supported PostgreSQL version, including rerunnable backfill and failure/review cases.
- Legacy command replay, payload-hash misuse, repeated accounts, final-net balance, overflow, and rollback tests.
- Generalized single-asset and multi-asset journal tests, explicit balancing-group tests, and rejection of unexplained imbalances.
- Asset precision immutability and reviewed-mapping activation tests.
- Account/asset position invariant tests, including holds where applicable.
- Compatibility API response tests and idempotency/replay tests.
- Writer fencing and concurrent-write tests when the write path changes.
- Migration rollback/recovery verification without loss of posted history.

Documentation-only changes do not require application tests. No PostgreSQL, RabbitMQ, migration, benchmark, or hosted CI result may be claimed until it has actually run.

## 8. Policy and approval gates

Implementation remains blocked for the corresponding behavior until explicit accounting/product decisions are recorded:

1. Reversal and adjustment treatment for frozen and closed accounts, including authorization and period controls.
2. FX conversion validation, rounding/tolerance, and server-controlled clearing-account ownership.
3. Reviewed asset-scale/exponent mapping for every existing currency.
4. Adjustments into closed accounting periods and the associated policy-version semantics.
5. Any legacy idempotency backfill or compatibility exception beyond the current fail-closed behavior.

These gates do not block the expand-only design work or read-only compatibility tests.

## 9. Definition of done for the implementation milestone

- Reviewed asset registry and mapping migrations are applied without modifying posted history.
- Legacy commands retain their verified behavior through adapters.
- Generalized entries carry stable asset identity and explicit balancing semantics.
- Account/asset balances and holds satisfy their database invariants.
- Compatibility reads and idempotency behavior remain stable.
- Upgrade, verification, rollback, and policy-gate evidence is recorded in the task conversation record.
