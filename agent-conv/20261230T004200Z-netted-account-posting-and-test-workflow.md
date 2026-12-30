# Netted account posting and test workflow

## User request

The user asked to fix the recommendations from the prior review and explain what repeated account references mean in single and batch posting.

## Files changed

- `src/db.rs`
- `src/domain.rs`
- `src/bin/balance_e2e_test.rs`
- `Makefile`
- `scripts/integration_test.sh` (new)
- `README.md`
- `PROJECT_NOTES.md`
- `docs/feature-roadmap.md`
- This `agent-conv` record.

## Summary of changes

### Repeated account references

- Single posting already aggregated net account deltas for the final balance check, but then called `next_balance` for every entry in order. Changed it to validate the final aggregate account movement once, preserve all entry rows and input order, and calculate deterministic per-entry running `balance_after` projections without treating intermediate projections as separately committed account states.
- Batch posting previously validated every entry sequentially and mutated in-memory account state per entry. Changed it to aggregate net movement per account for each command, validate each account once, preserve original journal lines and their order, compute running per-entry projections, then apply one final balance mutation and one version bump per distinct account per successful command.
- Account-level currency, closed-account and insufficient-funds checks remain enforced. Frozen-account debit restrictions are still checked for each supplied journal leg, so a debit leg is rejected even if another entry offsets it and the net movement is a credit.
- Added domain and README documentation for the repeated-account contract.
- Expanded `balance_e2e_test` with single and batch repeated-account cases, including an intermediate negative projection that is valid because the atomic transaction's final balance is valid, and a frozen-account offsetting-debit rejection case.

### Previous architecture recommendations

- Clarified in `PROJECT_NOTES.md` and `docs/feature-roadmap.md` that existing FX conversion and revaluation commands are optional convenience/reference workflows, not mandatory accounting policy or universal bank workflows.
- Kept the existing FX commands for compatibility; did not remove them or change their accounting behavior. Future work should expose/strengthen reusable generic posting primitives rather than expand a prescribed clearing-account convention or revaluation lifecycle.

### Test workflow and Docker safety

- Changed `make down` to preserve named volumes.
- Added `make stop` for stopping containers without deleting data and `make reset` as the explicitly destructive `docker compose down -v`.
- Added `make integration-test` and `scripts/integration_test.sh`, which starts PostgreSQL/RabbitMQ with Compose health waits, runs formatting/check/clippy/unit-target checks, and then invokes the existing E2E binaries.
- The integration runner leaves services running and preserves the PostgreSQL volume.

## Verification commands and results

- Confirmed branch and diff using GitHub repository APIs.
- Confirmed the expected files and new repeated-account test cases are present on the feature branch.
- Confirmed the available execution environment has neither `docker` nor `cargo` installed and no repository checkout. Therefore the following were **not run**:
  - `cargo fmt --all -- --check`
  - `cargo check --all-targets`
  - `cargo clippy --all-targets -- -D warnings`
  - `cargo test --all-targets`
  - `make integration-test`
  - PostgreSQL/RabbitMQ E2E scenarios
- No runtime or test pass is claimed. The code changes require execution in a Docker- and Rust-enabled checkout before merge.

## Full final response

I fixed the recommendations on a separate branch: `fix/netted-account-posting-and-test-workflow`. The branch is based on `docs/ledger-engine-primitives-boundary`; `main` was not modified.

Repeated account references mean the same account appears multiple times in one journal. For example, account A can have entries of -150 and +50 in the same transaction. The account's net movement is -100, but both original journal lines remain in the audit history.

The posting code now aggregates each account's net movement for final balance validation in both single and batch posting. It preserves each original entry and order, computes deterministic per-entry running `balance_after` projections, and applies one final account balance update per distinct account per command. An intermediate projection can cross a balance limit because the journal is atomic; only the final aggregate balance is a committed account state. Frozen accounts still reject any debit leg even if another leg offsets it.

The E2E balance test now covers repeated account references in single and batch posting, including intermediate negative projections and the frozen-account rule.

I also clarified that the existing FX conversion/revaluation commands are optional convenience workflows, not mandatory accounting policy. I did not remove them or alter their accounting behavior. The Makefile now preserves database volumes on normal shutdown, and has an explicit destructive `reset` target. A new integration runner covers format, check, clippy, Rust tests, and the existing PostgreSQL/RabbitMQ E2E binaries.

I could not execute the test suite in this environment because neither Docker nor Cargo is installed and there is no local repository checkout. No tests are claimed as passing. The changes need runtime verification in a Docker- and Rust-enabled environment before merge.
