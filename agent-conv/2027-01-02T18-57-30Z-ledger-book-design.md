# Ledger and book isolation design

- **Recorded at:** 2027-01-02T18:57:30Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/ledger-book-design-6ba228`.
- **User request:** Continue reviewing, verifying, and merging the approved roadmap without further approval prompts. The current subtask is the ledger/book isolation design; scoped authorization and cross-book accounting policy remain gated.

## Files changed

- `docs/ledger-book-isolation.md` — adds the proposed tenant/ledger/book model, default legacy scope, scoped account and idempotency identity, lock/cache requirements, aggregate propagation, expand/backfill/contract/rollback plan, verification matrix, and open decisions.
- `docs/general-ledger-architecture.md` — links the companion isolation design.
- `README.md` — links the proposed isolation design from the repository guide.
- `agent-conv/2027-01-02T18-55-50Z-asset-journal-spec.md` — records PR #59's merge result and documentation-only verification context.
- `agent-conv/2027-01-02T18-57-30Z-ledger-book-design.md` — records this task.

## Summary

- Distinguishes optional tenant references, accounting ledgers, books, and legal-entity metadata rather than treating them as interchangeable.
- Proposes book-scoped account codes and domain idempotency while retaining globally unique command UUIDs and separate transaction/hold idempotency families.
- Requires scope-aware advisory locks and batch caches, same-book journal references, derived hold/reversal/provenance scope, and versioned domain-event/API compatibility.
- Uses reviewed default legacy scope and side mappings for immutable history; scoped uniqueness must be active before legacy global constraints are contracted.
- Leaves default-scope ownership, cross-book/tenant operations, FX rate scope, account reassignment, and tenant RBAC as explicit approval gates.

## Verification

- Documentation review traced current global uniqueness constraints, repository lookups, batch caches, advisory locks, command receipts/outbox, holds, FX/reversal/provenance records, and domain events.
- `git diff --check` — passed.
- Custom local Markdown link check over the architecture, asset/journal, ledger/book, and README documents — passed (`markdown_local_links=ok`).
- No application test, migration, e2e test, benchmark, or hosted CI result is claimed for this documentation-only subtask.

## Final response

Added a detailed proposed ledger/book isolation design covering scoped identity, idempotency, locks/caches, aggregate propagation, compatibility, safe backfill and contraction, rollback, and verification. Updated the architecture guide and repository links, and recorded PR #59's completed merge. No schema, authorization, command, or runtime behavior was changed in this subtask. Delivery is through `vibe/ledger-book-design-6ba228`; no direct `main` push or merge has been performed for this design.

## Post-delivery update

- [PR #60](https://github.com/arksocial/ledger-core/pull/60) was reviewed and merged at `2027-01-02T18:58:02Z` as merge commit `f40eada9f221b185b93d38a8b17840491647c0dd`.
- The documentation-only PR had no hosted checks because the current CI path filters do not include these documentation paths. Local diff and Markdown-link checks passed before merge.
- Final delivered result: the ledger/book isolation design is merged into `main`; no direct push to `main` was performed.
