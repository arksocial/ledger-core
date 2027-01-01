# Optional manual benchmark guard

- **Recorded at:** 2027-01-01T02:39:57Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/optional-benchmark-guard-6ba228`.
- **User request:** Add an opt-in workflow guard so the manual benchmark does not run when a specific variable is absent, and implement the approved guard as a separate change.

## Changes

- `.github/workflows/benchmark.yml` — adds a job-level condition, `if: ${{ vars.BENCHMARK_ENABLED == 'true' }}`, so the benchmark job is skipped unless the repository variable is explicitly `true`.
- `PROJECT_NOTES.md` — documents how to enable the manual benchmark.
- This conversation record.

## Summary

The manual 20k/10k benchmark is now opt-in through the repository variable `BENCHMARK_ENABLED`. This does not change workflow-dispatch permissions or bypass GitHub App authorization; dispatching the workflow still requires the appropriate Actions permission.

## Verification

- Parsed `.github/workflows/benchmark.yml` with PyYAML and asserted the exact job-level guard — passed.
- Ran `bash -n` on all four embedded benchmark run scripts — passed.
- `git diff --check` — passed.
- No Rust tests or benchmark load test were run because this is a workflow/documentation-only change and no load test was requested.

## Final response

Added the opt-in `BENCHMARK_ENABLED` guard to the manual benchmark workflow and documented how to enable it. Workflow YAML, guard assertion, shell syntax, and diff checks passed. Delivery is through `vibe/optional-benchmark-guard-6ba228` as a separate draft pull request; no merge is authorized by this record.
