# Phase 0 architecture and migration specification

- **Recorded at:** 2027-01-01T17:56:37Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/phase0-correctness-6ba228`.
- **User request:** “oke please” following the proposed safe next step of Phase 0 correctness work plus an architecture and migration specification, without immediately implementing the entire generalized model.

## Changes

- `docs/general-ledger-architecture.md` — adds a proposed target model for assets, ledgers/books, accounts, journals, entries, reservations, policies, provenance, balancing, idempotency, FX boundaries, and expand/contract migrations.
- `agent-conv/2027-01-01T17-56-37Z-phase0-architecture-spec.md` — records this task.

## Scope

Documentation only. No Rust code, schema migration, command behavior, or CI configuration was changed. The specification explicitly leaves reversal treatment, legacy idempotency compatibility, FX conversion validation, clearing-account ownership, and asset-scale backfill as open policy decisions rather than guessing them.

## Verification

- `git diff --cached --check` — passed after staging the specification.
- Inspected the final staged file list to confirm that only the architecture specification and this required record were added.
- No Rust tests, PostgreSQL/RabbitMQ e2e tests, migrations, benchmarks, or CI runs were performed because this is a documentation-only change.

## Final response

Drafted `docs/general-ledger-architecture.md` as the Phase 1 architecture and migration specification. It preserves the current durability and single-writer foundation, defines the proposed generalized model and migration boundaries, and identifies the accounting policy decisions required before implementation. Delivery is through `vibe/phase0-correctness-6ba228` as a separate draft pull request; no merge is authorized by this record.
