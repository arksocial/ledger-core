# Accounting policy decision checklist

- **Recorded at:** 2027-01-02T19:55:14Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/accounting-policy-decisions-6ba228`.
- **User request:** Continue the next plan using review → test → review → merge/push and immediate fixes without further approval prompts, while preserving single-writer and excluding multi-writer, sharding, and unapproved benchmarks/failover.

## Files changed

- `docs/accounting-policy-decisions.md` — adds the consolidated D1–D6 decision checklist, required evidence, activation sequence, decision-record format, and explicit exclusions.
- `docs/general-ledger-architecture.md` — links the consolidated decision checklist from the architecture guide.
- `docs/time-policy-provenance.md` — links the checklist from the open-policy-decisions section.
- `README.md` — links the checklist from the repository guide.
- `agent-conv/2027-01-02T19-55-14Z-accounting-policy-decisions.md` — records this task.

## Summary

- Consolidates the required decisions for frozen/closed-account reversals, FX validation and clearing, asset precision, closed-period adjustments, default legacy scope/idempotency, and scoped authorization/provenance.
- Identifies the evidence and approval required before each activation step rather than selecting a policy default.
- Preserves the implemented expand-only foundations and leaves scoped command execution, legacy constraint contraction, temporal/policy/provenance activation, lifecycle primitives, and RBAC as gated work.
- Explicitly excludes multi-writer execution, sharding, and unapproved benchmarks/failover.

## Verification

- `git diff --check` — passed.
- Custom local Markdown link check over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- No application test, migration, e2e test, benchmark, or hosted CI result is claimed for this documentation-only subtask.

## Final response

Added a consolidated accounting-policy decision checklist with D1–D6 decisions, required evidence, activation sequence, decision-record format, and explicit exclusions. Linked it from the architecture guide, temporal/policy design, and repository guide. No accounting policy was selected and no runtime behavior was changed. Delivery is through `vibe/accounting-policy-decisions-6ba228`; no direct `main` push or merge has been performed for this record.
