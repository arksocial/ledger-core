# Plan review corrections

- **Recorded at:** 2027-01-02T20:51:57Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/plan-review-corrections-6ba228`.
- **User request:** "oke please merge", following the request to review the complete plan for necessity, correctness, activation dependencies, and scope exclusions.

## Files changed

- `docs/implementation-roadmap.md` — makes implementation requirement-driven, adds reversal replay and partial-reversal gates, clarifies S2/S3 dependencies, and excludes performance/additional feature work.
- `docs/accounting-policy-decisions.md` — records current reversal key/link/replay behavior and the partial-reversal schema constraint; limits generalized activation to legacy/default-book compatibility until scoped identity is active; adds current exclusions.
- `docs/general-ledger-architecture.md` — aligns open decisions with the consolidated D1–D6 checklist and removes scalability work from the current plan.
- `docs/asset-journal-migration.md` — marks multi-writer/sharding as excluded and requires legacy/default-book scope for initial generalized writes.
- `agent-conv/2027-01-02T20-51-57Z-plan-review-corrections.md` — records this task.

## Summary

- Confirmed that current reversal commands use a new idempotency key and link the original transaction separately; reuse of the original key for a different reversal operation is not required.
- Documented that reversal replay currently looks up the original transaction first and that partial reversals require a schema change because `transaction_reversals.original_transaction_id` is a primary key.
- Clarified that closed accounts reject all entry deltas while frozen accounts reject negative deltas, so D1 must define exact behavior rather than assuming a blanket rule.
- Prevented generalized cross-book activation before scoped identity design is approved.
- Excluded performance work, additional features, multi-writer execution, and sharding from the current plan.

## Verification

- `git diff --check` — passed.
- Custom local Markdown-link validation over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- Documentation-only change; no application test, migration, e2e test, benchmark, or hosted CI result is claimed.

## Final response

Corrected the implementation plan to be requirement-driven and to distinguish confirmed behavior from proposed behavior. Added reversal replay and partial-reversal schema gates, clarified S2/S3 dependencies, aligned the architecture document with D1–D6, and excluded performance and additional feature work. No runtime behavior was changed and no accounting policy was selected. Delivery is through `vibe/plan-review-corrections-6ba228`; no direct `main` push was performed.
