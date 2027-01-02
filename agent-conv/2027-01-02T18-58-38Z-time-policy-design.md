# Time, policy, and provenance design

- **Recorded at:** 2027-01-02T18:58:38Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/time-policy-design-6ba228`.
- **User request:** Continue reviewing, verifying, and merging the approved roadmap without further approval prompts. The current subtask is the time, policy, and provenance design; policy-dependent writes remain gated.

## Files changed

- `docs/time-policy-provenance.md` — adds the proposed recording/effective/value/period model, immutable policy profiles, structured provenance and approvals, compatibility migration, verification matrix, and open policy decisions.
- `docs/general-ledger-architecture.md` — links the companion temporal/policy/provenance design.
- `README.md` — links the proposed design from the repository guide.
- `agent-conv/2027-01-02T18-57-30Z-ledger-book-design.md` — records PR #60's merge result and documentation-only verification context.
- `agent-conv/2027-01-02T18-58-38Z-time-policy-design.md` — records this task.

## Summary

- Separates recording time, commit time, economic effective time, value date, accounting period, and policy version instead of overloading entry `created_at` or FX `effective_at`.
- Proposes immutable versioned policy profiles with deterministic selection and explicit legacy compatibility behavior.
- Proposes side-table provenance for actors, sources, approvals, relationships, rate observations, evidence hashes, and review state without updating immutable journals.
- Requires versioned command hashing so adding fields cannot silently change legacy command identity.
- Leaves frozen/closed-account reversal treatment, FX conversion/clearing policy, asset precision, closed-period adjustments, legacy policy defaults, and tenant RBAC as explicit blockers.

## Verification

- Reviewed current timestamp fields, FX rate observations, metadata-based reversal/revaluation relationships, provenance review tables, command hashing, and read API `as_of` semantics.
- `git diff --check` — passed.
- Custom local Markdown link check over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- No application test, migration, e2e test, benchmark, or hosted CI result is claimed for this documentation-only subtask.

## Final response

Added a detailed proposed time, accounting-policy, and structured-provenance design with explicit temporal semantics, immutable policy versions, approval/provenance records, compatibility migration, and verification gates. Updated documentation links and recorded PR #60's completed merge. No schema, command, period-closing, approval, or runtime behavior was changed in this subtask. Delivery is through `vibe/time-policy-design-6ba228`; no direct `main` push or merge has been performed for this design.

## Post-delivery update

- [PR #61](https://github.com/arksocial/ledger-core/pull/61) was reviewed and merged at `2027-01-02T18:59:11Z` as merge commit `f12e1f4eae24bdb317b915496feb19d748784c95`.
- The documentation-only PR had no hosted checks because the current CI path filters do not include these documentation paths. Local diff and Markdown-link checks passed before merge.
- Final delivered result: the time, policy, and provenance design is merged into `main`; no direct push to `main` was performed.
