# Remove GitHub Actions CI

## Request

Run the project checks in the sandbox instead of GitHub Actions and remove the GitHub CI workflow from `arksocial/ledger-core`.

## Files changed

- `.github/workflows/ci.yml` — removed
- `README.md` — replaced the GitHub Actions verification statement with local commands
- `PROJECT_NOTES.md` — removed the workflow from the project structure
- `agent-conv/2026-12-28T22-58-48Z-remove-github-ci.md` — this record

## Summary

- Removed the push/pull-request GitHub Actions workflow.
- Kept verification available through the sandbox Rust toolchain.
- Used a separate `vibe/remove-github-ci-3d6ba3` branch from remote `main`, leaving the balance-semantics PR #4 unchanged.

## Verification

- `cargo check --all-targets` — passed in the sandbox.
- `cargo test --all-targets --quiet` — passed in the sandbox; 10 tests per target.
- `cargo clippy --all-targets` — passed in the sandbox with existing dead-code warnings.
- `git diff --check` — passed.

## Final response summary

GitHub Actions CI has been removed locally and the equivalent checks pass in the sandbox. Committed as `dc64c5c`, pushed on `vibe/remove-github-ci-3d6ba3`, and opened as draft PR #5 at https://github.com/arksocial/ledger-core/pull/5. PR #4 was left unchanged. CI monitoring was offered and is pending user approval.
