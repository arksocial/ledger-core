# Ledger-core environment test and product-boundary review

## User request

The user asked to test and review the latest ledger-core architectural direction in the available environment, starting PostgreSQL and RabbitMQ with Docker if necessary.

## Files changed

- Added this verification record only. No application source, schema, Compose, or runtime configuration was changed.

## Repository state checked

- Default branch `main`: `e8bd390305221828b5c0c16a364f8fe68e2ff8f6`.
- Review branch: `docs/ledger-engine-primitives-boundary`, HEAD `b25e19a96f51e988bfbf20ffdba78c841846095f`.
- The review branch is four commits ahead of `main`, with changes limited to `AGENTS.md` and two `agent-conv` records.
- No Rust source or migration changes are present in the branch diff.
- `docker-compose.yml` defines PostgreSQL 16 Alpine and RabbitMQ 3.13 management Alpine. Both published host ports are bound to loopback.
- The available execution container has no Docker CLI/daemon and no checkout of the repository. Therefore services could not be started and current-code tests could not be executed from this environment.

## Static review findings

1. **Product-boundary alignment is incomplete in the implementation.** The new guidance correctly says banks own their accounting/business workflows, but the current command model still exposes `revalue_fx_transaction` as a first-class command and the repository contains `revalue_fx_transaction_tx`. This operation makes policy decisions about revaluation lifecycle and P&L treatment. It should be treated as a legacy/convenience workflow or moved to a bank-owned orchestration/extension layer over lower-level posting primitives, rather than expanded as a universal core capability.
2. **The FX conversion command is a higher-level convenience operation.** `post_fx_transaction` performs clearing-account expansion and fee handling. It may remain as an optional reference workflow, but the core contract should also expose generic atomic multi-currency journal primitives without requiring a specific clearing-account naming convention or automatic account provisioning.
3. **The automated test entrypoints need clearer separation.** E2E checks are executable binaries under `src/bin` (including writer-fencing, FX, balance, reversal, idempotency, observability, failsafe, and trial-balance checks). `make test` invokes only `cargo test`; it does not run those E2E binaries. A repeatable integration target/script should start services, wait for health, run the E2E binaries in a safe order, and clean up without deleting persistent data by default.
4. **No current CI workflow file was found at `.github/workflows/ci.yml` on `main`.** GitHub Actions history contains successful runs, but the newest visible run is from 2026-12-28 on an older commit, not current HEAD. Those historical results do not verify current HEAD.
5. **Compose teardown is destructive.** The Makefile's `down` target uses `docker compose down -v`, which deletes the PostgreSQL named volume. This is acceptable only as an explicitly destructive reset target; a normal stop target should preserve data. No teardown command was run.

These are static review findings, not reproduced runtime defects.

## Verification performed

- Confirmed branch heads and compared the review branch against `main`.
- Read the branch's `AGENTS.md`, product-boundary conversation record, Compose configuration, Makefile, Cargo manifest, README, core command/domain definitions, repository implementation, queue consumer, roadmap, and project notes.
- Inspected existing E2E harnesses and historical Actions runs.
- Checked the available execution container: `docker` is not installed; no repository checkout is mounted.
- Not run: `cargo fmt`, `cargo check`, `cargo test`, `cargo clippy`, E2E binaries, PostgreSQL migrations, RabbitMQ integration, load tests, or recovery drills. No pass is claimed for these checks.

## Full final response

I reviewed the current repository and the new product-boundary direction.

The documentation branch is four commits ahead of `main`, and its diff contains documentation/agent records only. No Rust code or migrations changed, so there is no new executable behavior to test from that branch.

I could not start PostgreSQL or RabbitMQ here: the execution environment has no Docker CLI/daemon and no repository checkout. I did not claim any tests passed. Historical verification records and old GitHub Actions successes are not substitutes for running the current HEAD.

The main architectural finding is that the new boundary is not yet fully reflected in the existing API. In particular, `revalue_fx_transaction` is a policy-specific workflow that chooses a revaluation lifecycle and P&L treatment. It should not become a mandatory universal ledger-core feature. `post_fx_transaction` also embeds a clearing-account convention and automatic clearing-account behavior; keep it, if useful, as an optional convenience/reference workflow while exposing generic atomic multi-currency posting primitives beneath it.

The test setup also needs improvement: `make test` runs `cargo test`, not the executable E2E binaries under `src/bin`. There is no current `.github/workflows/ci.yml` on `main`, and the latest visible Actions run is from an older commit. Finally, `make down` deletes the PostgreSQL volume because it runs `docker compose down -v`; this should be clearly marked destructive, with a non-destructive stop target.

No source or infrastructure changes were made. To complete runtime verification, the project needs to be run in an environment with Docker and a checkout of the current branch. The exact commands should include formatting, all-target check/test/clippy, PostgreSQL/RabbitMQ health checks, each relevant E2E binary, and a bounded mixed-workload benchmark. A normal stop must preserve the database volume.
