# Phase 4 scalability design

## Request

Merge targeted PR #9 first, then prepare the Phase 4 scalability/sharding design without implementing it. The user selected “Both, in order” after being asked to choose between merging PR #9 and preparing the design.

## Files changed

- `docs/phase-4-scalability-design.md` — draft currency-shard architecture, routing, ordering, two-phase commit, read consistency, failure recovery, migration/rollback, verification, and approval gates
- `docs/feature-roadmap.md` — link the design and mark Phase 4 as design-only pending approval
- `agent-conv/2026-12-29T11-02-23Z-phase-4-scalability-design.md` — this record

## Summary

- Merged PR #9 into `main` as merge commit `c9b5230b730d40709d517caa20e827e733d479dd`; its branch was not deleted.
- Created the design-only branch `vibe/phase-4-scalability-design-3d6ba3` from the updated remote `main`.
- Recommended currency-owned PostgreSQL shards with a metadata control plane and coordinated two-phase commit for multi-shard commands.
- Documented why independent per-currency commits are not semantics-preserving, including existing transaction triggers, FX clearing accounts, reversals, idempotency, and API read behavior.
- Specified per-shard ordering, coordinator crash recovery, read barriers, failsafe backpressure, cutover, rollback, and shard-aware verification.
- Added no application code, configuration, infrastructure, or Phase 4 implementation.

## Verification

- `gh pr view 9 --repo arksocial/ledger-core` — confirmed state `MERGED`, merged at `2026-12-29T11:00:09Z`, merge commit `c9b5230b730d40709d517caa20e827e733d479dd`.
- `git fetch origin main` and branch creation — confirmed the design branch starts at merge commit `c9b5230`.
- `git diff --check` — passed for the documentation changes.
- Rust tests were not rerun because this task changes documentation only.

## Final response summary

PR #9 was merged first as requested. The Phase 4 design is a documentation-only draft on `vibe/phase-4-scalability-design-3d6ba3`, intended for draft review. It requires explicit approval of the coordination, read-consistency, and cutover decisions before any implementation begins.
