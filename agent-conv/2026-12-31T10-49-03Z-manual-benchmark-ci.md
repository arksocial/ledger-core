# Manual benchmark GitHub Actions workflow

- **Recorded at:** 2026-12-31T10:49:03Z (UTC).
- **User request:** “yes” — approved adding a separate manual benchmark CI workflow without executing the benchmark.
- **Files changed:**
  - `.github/workflows/benchmark.yml` — adds a `workflow_dispatch`-only benchmark workflow with configurable workers, account count, and transaction count.
  - This conversation record.

## Summary

The regular `ci.yml` full-e2e workflow is unchanged. The new benchmark workflow has no push or pull-request trigger and must be explicitly dispatched from GitHub Actions. It provides fresh PostgreSQL 16 and RabbitMQ 4.1.3 service containers, builds the release engine, installs the benchmark Python dependencies in an isolated virtual environment, validates input bounds, starts the authenticated loopback API and writer/relay pipeline with a runtime-generated token, runs `scripts/e2e_20k_10k_bench.py`, and uploads the output and engine log as an artifact. Defaults are 64 workers, 10,000 accounts, and 20,000 transactions. A shared concurrency group prevents simultaneous benchmark runs. No benchmark was dispatched or executed during this change.

## Local verification

- Parsed `.github/workflows/benchmark.yml` with PyYAML and checked every embedded shell script with `bash -n` — **passed**.
- Verified the workflow contains `workflow_dispatch` and no `push` or `pull_request` trigger — **passed**.
- `cargo build --release --bin ledger-core` — **passed**.
- `git diff --check` — **passed**.
- The sandbox reset removed the earlier untracked draft; the latest PR #41 remote head `378c88b` was restored by fast-forward before recreating the workflow.
- Regular GitHub Actions run [52951287129](https://github.com/arksocial/ledger-core/actions/runs/52951287129) — **passed**: Rust checks completed in 33s and full-e2e in 1m17s. GitHub lists only `ci.yml`; `benchmark.yml` is not yet on `main`. Since `workflow_dispatch` requires the default branch, manual dispatch becomes available after PR #41 is merged. No benchmark run was created or executed.

## Full final response

Added a separate manual-only benchmark workflow to PR #41. It does not run on pushes or pull requests and no benchmark was executed. YAML, shell syntax, manual-trigger checks, the release engine build, diff validation, and regular full-e2e CI passed. GitHub only exposes `workflow_dispatch` workflows from the default branch, so the manual benchmark becomes dispatchable after PR #41 is merged to `main`; it is not currently dispatchable from the PR branch.
