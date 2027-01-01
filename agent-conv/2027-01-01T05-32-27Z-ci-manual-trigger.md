# Manual CI workflow trigger

- **Recorded at:** 2027-01-01T05:32:27Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/ci-manual-trigger-6ba228`.
- **User request:** Prepare a safe way to run the REST API E2E test from GitHub CI without bypassing the integration’s dispatch permission refusal.

## Changes

- `.github/workflows/ci.yml` — adds the `workflow_dispatch` trigger while retaining push-to-`main` and pull-request triggers.
- `README.md` — documents manual dispatch through **GitHub Actions → CI → Run workflow**.
- This conversation record.

## Summary

Authorized GitHub users can now dispatch the CI workflow manually after this change is merged. Manual dispatch runs the same Rust and full-e2e jobs, including the REST API E2E script. This change does not grant permissions or bypass GitHub App authorization; the current integration still cannot dispatch or rerun workflows itself.

## Verification

- Parsed `.github/workflows/ci.yml` with PyYAML and asserted the `workflow_dispatch` trigger — passed.
- Ran `bash -n` on all seven embedded CI run scripts — passed.
- `git diff --check` — passed.
- No workflow was dispatched locally or through the refused integration operation.

## Final response

Added the manual CI workflow trigger and documentation. YAML, trigger assertion, shell syntax, and diff checks passed. Delivery is through `vibe/ci-manual-trigger-6ba228` as a separate draft pull request; an authorized GitHub user must dispatch it after merge.
