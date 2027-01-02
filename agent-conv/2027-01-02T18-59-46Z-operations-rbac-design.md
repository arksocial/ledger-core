# Operations, scoped RBAC, and operator audit design

- **Recorded at:** 2027-01-02T18:59:46Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/operations-rbac-design-6ba228`.
- **User request:** Continue reviewing, verifying, and merging the approved roadmap without further approval prompts. The current subtask is the operations, scoped-RBAC, and operator-audit design.

## Files changed

- `docs/operations-rbac-audit.md` — adds the proposed verified actor/scope model, permission matrix, sensitive-action approvals, append-only operator audit, compatibility migration, verification matrix, and open decisions.
- `docs/general-ledger-architecture.md` — links the companion operations/RBAC/audit design.
- `README.md` — links the proposed design from the repository guide.
- `agent-conv/2027-01-02T18-58-38Z-time-policy-design.md` — records PR #61's merge result and documentation-only verification context.
- `agent-conv/2027-01-02T18-59-46Z-operations-rbac-design.md` — records this task.

## Summary

- Distinguishes verified actor identity from caller-supplied actor, tenant, book, or legal-entity assertions.
- Proposes least-privilege permissions, scope-local role assignments, and bound approvals for sensitive operations without enabling those operations by design.
- Defines an append-only operator audit stream with safe state references, atomic database audit writes, durable recovery for external side effects, and explicit secret/payload redaction.
- Preserves loopback-only API binding, static-token compatibility pending review, durable command identity, writer fencing, and existing domain events.
- Leaves role mapping, self-approval rules, identity-provider/tenant semantics, audit retention, and policy-specific authorization as approval gates.

## Verification

- Reviewed the current static bearer-token check, loopback listener enforcement, confirmed failsafe resume and DLQ replay paths, writer failsafe, domain events, metrics, and recovery documentation.
- `git diff --check` — passed.
- Custom local Markdown link check over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- No application test, migration, e2e test, benchmark, or hosted CI result is claimed for this documentation-only subtask.

## Final response

Added a detailed proposed operations, scoped-RBAC, sensitive-approval, and append-only operator-audit design with compatibility and verification gates. Updated documentation links and recorded PR #61's completed merge. No authentication, authorization, audit schema, command, or runtime behavior was changed in this subtask. Delivery is through `vibe/operations-rbac-design-6ba228`; no direct `main` push or merge has been performed for this design.

## Post-delivery update

- [PR #62](https://github.com/arksocial/ledger-core/pull/62) was reviewed and merged at `2027-01-02T19:00:22Z` as merge commit `ac332b1e9b20d8bb2d74ba1d5b639352d90ff8a9`.
- The documentation-only PR had no hosted checks because the current CI path filters do not include these documentation paths. Local diff and Markdown-link checks passed before merge.
- Final delivered result: the operations, scoped-RBAC, and operator-audit design is merged into `main`; no direct push to `main` was performed.
