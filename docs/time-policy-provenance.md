# Time, accounting policy, and provenance design

**Status:** Proposal for review. This document does not implement temporal commands, period closing, policy selection, approval workflow, or provenance migration.

## 1. Purpose

Define separate recording-time, economic-time, value-date, accounting-period, policy-version, and provenance semantics for the ledger. The design must preserve existing commands, payload hashes, immutable journals, FX/revaluation behavior, and review records while making future policy decisions explicit.

This document complements [asset-journal-migration.md](asset-journal-migration.md) and [ledger-book-isolation.md](ledger-book-isolation.md). It does not choose the accounting policies that remain blocked.

## 2. Confirmed current boundary

- `transactions.created_at` and `entries.created_at` are recording timestamps; PostgreSQL `NOW()` is transaction-start time, not a commit-time or economic-date guarantee.
- `fx_rates.effective_at` is an FX observation timestamp, and `SetFxRateCmd` has an optional `effective_at`; this is not a general journal effective date.
- Regular journals, reversals, corrections, and holds have no general effective date, value date, accounting period, or policy version.
- FX, revaluation, and reversal relationships are partly represented in JSON metadata and dedicated tables. Provenance verification is mostly boolean state plus review tables.
- There is no structured actor, source-system, approval, correlation, business-event, or policy-profile model.
- Command hashing serializes the complete command value. Adding a serialized field can change legacy command identity unless the field is omitted for legacy values or a versioned hash adapter is used.
- The read API's `as_of` cutoff is an inclusive filter on entry recording time. It must not be reinterpreted as an economic or accounting-period cutoff.

## 3. Time semantics

Use distinct fields and meanings:

| Concept | Proposed representation | Meaning and compatibility rule |
| --- | --- | --- |
| Recorded at | `TIMESTAMPTZ` in UTC | When the system recorded the journal/entry; existing `created_at` remains authoritative for legacy recording-time reads |
| Posted at | `TIMESTAMPTZ` in UTC | When the durable ledger mutation committed; may differ from recording time and is not inferred from entry `created_at` |
| Effective at | optional `TIMESTAMPTZ` in UTC | Economic effectiveness of the journal; required or defaulted only by an explicit versioned command/policy contract |
| Value date | optional `DATE` | Economic value date used by the receiving accounting policy; it is not a timestamp and has no implied timezone conversion |
| Accounting period | period ID/reference | An explicit period assignment or a deterministic result of an approved period-assignment policy |
| Policy version | immutable policy reference | The exact policy profile/version used to validate and interpret the journal |

Do not overload one field for several meanings. In particular:

- the existing entry `created_at` and read API `as_of` remain recording-time concepts;
- an FX rate's `effective_at` remains rate-observation time unless a separately approved mapping says otherwise;
- a legacy journal without economic fields remains legacy; reads may derive a compatibility recording-time view, but migration must not invent an economic effective date or value date; and
- commit visibility cannot be reconstructed from `entries.created_at` after the fact.

### 3.1 Period model

Accounting periods should be explicit registry records with:

- stable period ID and book/ledger scope;
- start and end boundaries with an explicit timezone/calendar rule;
- open/closed/adjustment-allowed administrative state;
- policy version and audit metadata; and
- deterministic ordering and non-overlap constraints within the applicable scope.

A period code such as `2027-01` is only a display label, not the identity or boundary rule. Period assignment must be deterministic and must not depend on caller-controlled metadata.

No adjustment into a closed period is allowed or rejected by this design document; that behavior requires an explicit accounting-policy decision, including authorization, provenance, and whether a separate adjustment period is required.

## 4. Versioned accounting policy

Use an immutable policy-profile registry rather than scattered metadata flags. A logical profile contains:

- stable profile ID and version;
- profile type and applicable book/ledger scope;
- canonical policy document or structured rules and a content hash;
- status, effective interval, supersedes relationship, and audit metadata; and
- references for rounding, position constraints, reversal/correction treatment, valuation/FX treatment, period controls, and provenance/approval requirements as applicable.

Rules:

1. Published policy versions are immutable. A rule change creates a new version.
2. Journal/provenance records reference the exact profile ID and version used at execution.
3. Policy selection is deterministic from scope, command type, and the approved effective-time/period rules. Ambiguous or conflicting selection fails closed.
4. A caller cannot select an arbitrary policy merely by adding metadata. Any caller-visible policy choice requires server-side authorization and validation.
5. Legacy commands use an explicitly reviewed compatibility profile. Existing rows are not silently reinterpreted under a new policy.
6. Rounding and conversion remain integer/decimal-exact operations with checked arithmetic; no floating-point money calculation is introduced.

The default legacy policy profile, effective-date defaults, rounding rules, and correction treatment are approval gates, not assumptions in this document.

## 5. Structured provenance

Store generalized provenance in side tables keyed by the existing transaction/journal ID. Do not update immutable transaction headers to add provenance. Existing JSON metadata remains readable for compatibility, while new structured records are authoritative only after their verification rules are active.

A logical provenance record includes:

- journal ID and book/ledger scope;
- actor ID/type and actor reference;
- source system and source reference;
- correlation ID and business-event ID where applicable;
- approval reference and approval state;
- original journal, reversal, adjustment, correction, and rate-observation references where applicable;
- policy profile ID/version;
- recording timestamp and a content/evidence hash; and
- review status/reason separate from verification status.

### 5.1 Relationship records

Existing `transaction_reversals` and `fx_revaluation_corrections` relationships must be mapped, not duplicated into conflicting authoritative registries. A generalized relationship record can represent reversal, adjustment, correction, and original-transaction links with explicit type and policy version. Migration must verify one unambiguous relationship per existing row and preserve provenance review state.

### 5.2 Approvals and actor assertions

- Actor, source, and approval references are structured and validated; they are not accepted as proof merely because they appear in JSON metadata.
- An approval record identifies its subject, approver, decision, timestamp, policy version, and evidence hash.
- Required approvals are checked in the same database transaction as the ledger mutation. Missing, stale, mismatched, or unauthorized approvals fail closed.
- Server-derived provenance/verification flags cannot be set by callers.
- Provenance corrections are new linked records; posted provenance is not destructively edited.
- Existing FX/reversal review tables remain available until a reviewed migration reconciles them with the generalized model.

## 6. Expand, backfill, and compatibility

1. Add temporal, policy, provenance, relationship, and approval side tables with explicit scope and foreign keys.
2. Add versioned command/envelope fields behind a compatibility gate. Legacy command JSON and payload hashes must remain byte-for-byte compatible; optional fields must be omitted for legacy values or handled by a versioned hash adapter.
3. Keep existing metadata and review tables readable. Do not update immutable transaction or entry rows to backfill temporal or provenance fields.
4. Backfill only with reviewed mapping rules and rerunnable verification. Unknown economic dates, periods, actors, approvals, or policy versions produce review records rather than guessed values.
5. Enable new temporal/policy/provenance writes only after their validation and replay tests pass. Contract legacy metadata/review paths separately after reconciliation.

Rollback follows the same rule as the other migration designs: disable unused expansion paths before new writes, and never delete or rewrite posted journals or provenance after generalized writes exist.

## 7. Verification matrix

Implementation must record actual results for:

- recording/effective/value/period distinction and timezone/DST boundary tests;
- period assignment, non-overlap, opening/closing, and explicitly approved closed-period behavior;
- policy version immutability, deterministic selection, conflict rejection, and legacy compatibility-profile tests;
- actor/source/approval validation, forged-metadata rejection, missing/stale approval rollback, and audit immutability tests;
- reversal/correction/rate-observation relationship and provenance migration tests;
- legacy command hash, idempotency replay, missing-hash fail-closed, and API compatibility tests;
- repeatable-read reports demonstrating that recording-time `as_of` is not economic-time reporting;
- PostgreSQL migration upgrade/backfill/rollback tests and relevant Rust, RabbitMQ, and hosted CI checks.

No temporal, period-closing, policy, or approval behavior is claimed implemented by this document.

## 8. Open policy decisions

The consolidated [accounting policy decision checklist](accounting-policy-decisions.md) records the required owners, evidence, and activation gates. The following remain explicit blockers for the corresponding implementation:

1. Reversal and partial-adjustment treatment for frozen and closed accounts, including approval and provenance requirements.
2. FX conversion validation, rounding/tolerance, valuation treatment, and server-controlled clearing-account ownership.
3. Reviewed asset precision mapping required before generalized amount interpretation.
4. Adjustments into closed accounting periods, period boundary/timezone rules, and adjustment-period treatment.
5. Default legacy policy selection, economic-date defaults, and legacy provenance/approval backfill rules.
6. Tenant/RBAC rules for actors, approvals, policy administration, and period closing.

Expand-only schema design and compatibility tests may proceed without guessing these decisions; policy-dependent writes and period closing may not.
