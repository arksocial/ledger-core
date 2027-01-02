# Expand-only scoped idempotency foundation

- **Recorded at:** 2027-01-02T19:44:04Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/scoped-idempotency-foundation-6ba228`.
- **User request:** Continue the next plan using review → test → review → merge/push, fixing issues immediately without further approval prompts, while preserving single-writer and excluding multi-writer, sharding, and unapproved benchmarks/failover.

## Files changed

- `migrations/0023_scoped_idempotency_foundation.sql` — adds transaction and hold scoped-idempotency registries with key/hash validation, review states, scoped unique indexes, and mutation guards.
- `src/bin/scoped_idempotency_foundation_e2e_test.rs` — adds focused PostgreSQL coverage for key/hash matching, active-book and approved-book-mapping requirements, review immutability, indexes, and unchanged legacy balances/schema.
- `.github/workflows/ci.yml` — adds `scoped_idempotency_foundation_e2e_test` to the PostgreSQL e2e sequence.
- `docs/ledger-book-isolation.md` — distinguishes the implemented scoped-idempotency foundation from scoped command execution and legacy constraint contraction.
- `README.md` — updates the isolation-design repository-guide description.
- `agent-conv/2027-01-02T19-40-29Z-ledger-book-foundation.md` — records PR #65's hosted verification and merge result.
- `agent-conv/2027-01-02T19-44-04Z-scoped-idempotency-foundation.md` — records this task.

## Summary

- Adds transaction and hold idempotency mapping tables keyed by aggregate and book, with review states and reviewer/reason/timestamp metadata for terminal review states.
- Validates that each mapping matches the original aggregate's idempotency key and payload hash; approved mappings require a non-null payload hash.
- Requires an approved corresponding transaction/hold book mapping and an active book/ledger before idempotency approval.
- Adds partial unique indexes on approved `(book_id, idempotency_key)` pairs without changing existing global uniqueness constraints or command execution.
- Does not backfill existing rows, add scope columns to existing tables, or change commands, APIs, balances, holds, or writer behavior.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed; library result `30 passed; 0 failed`; binary suites compiled and reported zero unit tests.
- `cargo clippy --all-targets -- -D warnings` — passed.
- `rustfmt --edition 2021 --check src/bin/scoped_idempotency_foundation_e2e_test.rs` — passed.
- Custom local Markdown link check over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- `git diff --check` — passed.
- PostgreSQL e2e, including `scoped_idempotency_foundation_e2e_test`, was **not run locally** because PostgreSQL/RabbitMQ services are unavailable. Hosted CI must execute the migration and new integration binary; no local migration or e2e success is claimed.

## Final response

Implemented the expand-only scoped-idempotency foundation with transaction/hold registries, original key/hash validation, approved book-scope prerequisites, review-state guards, scoped unique indexes, focused PostgreSQL coverage, CI wiring, and accurate implementation-status documentation. Local compile, unit tests, Clippy, formatting, Markdown-link, and diff checks passed. The new migration and PostgreSQL integration binary remain subject to hosted CI. Legacy global constraint contraction, scoped command execution, authorization, and policy-dependent behavior remain separate work; single-writer architecture is unchanged. Delivery is through `vibe/scoped-idempotency-foundation-6ba228`; no direct `main` push or merge has been performed yet.

## Post-delivery update

- [PR #66](https://github.com/arksocial/ledger-core/pull/66) was reviewed and merged at `2027-01-02T19:46:17Z` as merge commit `b95f36d76479c72fc8df4a5600f45b81fe06b682`.
- Hosted CI run `53348461488` passed Rust checks and full PostgreSQL/RabbitMQ e2e. Logs confirmed `scoped_idempotency_foundation_e2e_test=ok`.
- Final delivered result: the expand-only scoped-idempotency foundation is merged into `main`; no direct push to `main` was performed.
