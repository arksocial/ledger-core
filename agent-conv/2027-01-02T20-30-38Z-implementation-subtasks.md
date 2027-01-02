# Implementation subtask breakdown

- **Recorded at:** 2027-01-02T20:30:38Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/implementation-subtasks-6ba228`.
- **User request:** "oke whats our plan, from that plan create subtask for it then each flow just need to check /review the code and formal veriviation, re-review -> appropiate test not full test e2e -> review -> merge push" followed by "ah oke then please carry to the next plan like usual just review - test - review and merge push without asking me if therean ything need to be fix, fix imidiately".

## Files changed

- `docs/implementation-roadmap.md` — adds subtasks S1–S6, policy gates, the required per-PR verification flow, completed foundations, and explicit exclusions.
- `docs/accounting-policy-decisions.md` — links the implementation roadmap from the activation sequence.
- `README.md` — links the implementation roadmap from the repository guide.
- `agent-conv/2027-01-02T20-30-38Z-implementation-subtasks.md` — records this task.

## Summary

- Break the roadmap into S1 policy decisions, S2 generalized asset/journal activation, S3 scoped identity/idempotency execution, S4 temporal/policy/provenance activation, S5 lifecycle primitives, and S6 scoped RBAC/operator audit.
- Require focused review, targeted tests rather than full local e2e by default, immediate fixes, re-review, hosted CI where applicable, PR review, and merge for every implementation subtask.
- Keep S1 blocked until actual D1–D6 accounting decisions are supplied; do not guess policy.
- Preserve the single fenced writer and exclude multi-writer execution, active-active coordinators, sharding, and unapproved benchmarks/failover.

## Verification

- `git diff --check` — passed.
- Custom local Markdown-link validation over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- Documentation-only change; no application test, migration, e2e test, benchmark, or hosted CI result is claimed.

## Final response

Added `docs/implementation-roadmap.md` with subtasks S1–S6, explicit policy gates, the required review → targeted test → re-review → hosted CI → PR merge flow, completed foundations, and exclusions. Linked it from `README.md` and `docs/accounting-policy-decisions.md`. The next runtime activation remains blocked on actual D1–D6 accounting-policy choices; no policy was selected and no runtime behavior changed. Delivery is through `vibe/implementation-subtasks-6ba228`; no direct `main` push was performed.
