# Implementation roadmap and subtasks

**Status:** Planning. Policy-dependent subtasks remain blocked until the D1–D6 decisions in [accounting policy decisions](accounting-policy-decisions.md) are explicit.

## Required flow for each implementation subtask

1. Review the current code, migrations, tests, and nearby patterns; trace the affected invariants and compatibility requirements.
2. Implement the smallest coherent change on a focused `vibe/` branch.
3. Run targeted tests appropriate to the change; do not substitute a full local e2e run for focused verification.
4. Re-review the diff, fix findings immediately, and rerun the affected checks.
5. Run hosted CI where applicable, review the final pull request, and merge through the pull request. Record the request, changes, verification, and final response in `agent-conv/`.

## Subtasks

| ID | Subtask | Gate and required verification | Status |
| --- | --- | --- | --- |
| S1 | Select D1–D6 accounting policies | Explicit accountable owner, selected treatment, effective policy version, approval reference, and verification requirements | **Blocked:** decisions required |
| S2 | Activate generalized asset/journal writes | S1 decisions as applicable; compatibility adapters, expand-only migrations, targeted balancing, overflow, repeated-account, and replay tests | Pending |
| S3 | Activate scoped identity and idempotency execution | S1 D5 decision; transactional legacy-constraint cutover with replay and concurrency verification | Pending |
| S4 | Activate temporal, policy, and provenance behavior | S1 decisions as applicable; preserve recording-time `as_of` semantics and fail closed on missing or ambiguous data | Pending |
| S5 | Implement lifecycle primitives | Approved reversal, period, and provenance rules; operation-sequence and failure-window tests for reversals, adjustments, holds, expiration, and reservation consumption | Pending |
| S6 | Activate scoped RBAC and operator audit | S1 D6 decision; cross-scope, self-approval, stale-approval, crash-recovery, and secret-redaction tests | Pending |

Safe technical hardening may proceed independently only when it does not select accounting policy or change policy-dependent behavior. Checked report aggregation was completed through PR #71 under that boundary.

## Completed foundations

- Read-only accounting views and consistent snapshots: PR #58.
- Expand-only asset, ledger/book, and scoped-idempotency foundations: PRs #64–#66.
- Checked report aggregation without API success-shape or idempotency changes: PR #71.

## Exclusions

- The single fenced-writer architecture remains unchanged.
- Multi-writer execution, active-active coordinators, and sharding are excluded.
- Fresh benchmarks and multi-instance failover testing require separate authorization and measurement.
- Applied migrations and posted history must not be rewritten; use expand/contract migrations and explicit correction history.
