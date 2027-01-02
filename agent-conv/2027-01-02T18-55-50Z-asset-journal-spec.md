# Asset and generalized journal migration specification

- **Recorded at:** 2027-01-02T18:55:50Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/asset-journal-spec-6ba228`.
- **User request:** Review and merge completed work without further approval prompts, and continue the approved roadmap. The current subtask is the asset/journal migration specification; policy-sensitive implementation remains gated.

## Files changed

- `docs/asset-journal-migration.md` — adds the detailed proposed asset registry, account/asset position, generalized journal, compatibility, balancing, expand/verify/contract, rollback, verification, and policy-gate plan.
- `docs/general-ledger-architecture.md` — links the detailed plan and corrects the stale statement that transaction journal entries are not exposed.
- `README.md` — links the proposed migration specification from the repository guide.
- `agent-conv/2027-01-02T18-46-04Z-read-reporting.md` — records PR #58's hosted verification and merge result.
- `agent-conv/2027-01-02T18-55-50Z-asset-journal-spec.md` — records this task.

## Summary

- Defines stable asset identity, explicit atomic-unit precision, account/asset positions, per-entry asset references, and explicit balancing groups as proposed logical models.
- Requires side mapping tables keyed by existing IDs so expansion does not update immutable posted entries or transaction headers.
- Preserves legacy command, API, idempotency, FX, provenance, and reversal compatibility through explicit adapters and versioned gates.
- Leaves asset-scale mapping, FX conversion/clearing policy, frozen/closed-account reversal treatment, closed-period adjustments, and legacy idempotency exceptions as explicit approval blockers.
- Corrects the architecture document's current read-API boundary to reflect the already merged journal read endpoints.

## Verification

- `git diff --check` — passed.
- Custom local Markdown link check over `README.md`, `docs/general-ledger-architecture.md`, and `docs/asset-journal-migration.md` — passed (`markdown_local_links=ok`).
- Final scope inspection confirmed documentation and conversation-record changes only; no schema, Rust, command, or CI configuration change was made for this subtask.
- No application tests, PostgreSQL/RabbitMQ e2e tests, migrations, benchmarks, or hosted CI runs were performed for this documentation-only subtask.

## Final response

Added a detailed, explicitly proposed asset and generalized-journal migration specification with compatibility adapters, immutable-history-safe side mappings, expand/verify/contract and rollback gates, and a verification matrix. Updated the architecture document and repository guide, and recorded PR #58's completed hosted verification and merge. No schema or runtime behavior was changed in this subtask; policy-sensitive implementation remains blocked pending the documented accounting decisions. Delivery is through `vibe/asset-journal-spec-6ba228`; no direct `main` push or merge has been performed for this specification.

## Post-delivery update

- [PR #59](https://github.com/arksocial/ledger-core/pull/59) was reviewed and merged at `2027-01-02T18:56:42Z` as merge commit `79e2b0b6f6ead49a80103b36e55cbe23a531c5a7`.
- The documentation-only PR had no hosted checks because the current CI path filters do not include these documentation paths. Local diff and Markdown-link checks passed before merge.
- Final delivered result: the asset/journal migration specification is merged into `main`; no direct push to `main` was performed.
