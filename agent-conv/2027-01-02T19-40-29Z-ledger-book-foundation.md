# Expand-only ledger and book foundation

- **Recorded at:** 2027-01-02T19:40:29Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/ledger-book-foundation-6ba228`.
- **User request:** Continue the next plan using review → test → review → merge/push, fixing issues immediately without further approval prompts, while preserving single-writer and excluding multi-writer, sharding, and unapproved benchmarks/failover.

## Files changed

- `migrations/0022_ledger_book_foundation.sql` — adds `ledgers`, `books`, and reviewed account/transaction/hold book-mapping tables with constraints, indexes, and guards.
- `src/bin/ledger_book_foundation_e2e_test.rs` — adds focused PostgreSQL coverage for registry identity, active-parent requirements, review states, mapping immutability, and unchanged legacy balances/holds/columns.
- `.github/workflows/ci.yml` — adds `ledger_book_foundation_e2e_test` to the PostgreSQL e2e sequence.
- `docs/ledger-book-isolation.md` — distinguishes the implemented expand-only registry/mappings from scoped idempotency, authorization, and other proposed behavior.
- `README.md` — updates the isolation-design repository-guide description.
- `agent-conv/2027-01-02T19-36-37Z-asset-foundation.md` — records PR #64's hosted verification and merge result.
- `agent-conv/2027-01-02T19-40-29Z-ledger-book-foundation.md` — records this task.

## Summary

- Adds ledger and book registries with stable identities, optional tenant/legal-entity references, lifecycle states, and identity guards.
- Adds account, transaction, and hold book mappings with `needs_review`, `approved`, and `rejected` states and reviewer/reason/timestamp requirements for terminal review states.
- Requires an active book and ledger for approved mappings; approved/rejected mappings are append-only and natural mapping identities are immutable.
- Does not backfill existing rows, add `book_id` columns to existing tables, change global uniqueness constraints, activate scoped idempotency, or change commands/APIs/writer behavior.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed; library result `30 passed; 0 failed`; binary suites compiled and reported zero unit tests.
- `cargo clippy --all-targets -- -D warnings` — passed.
- `rustfmt --edition 2021 --check src/bin/ledger_book_foundation_e2e_test.rs` — passed.
- Custom local Markdown link check over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- `git diff --check` — passed.
- PostgreSQL e2e, including `ledger_book_foundation_e2e_test`, was **not run locally** because PostgreSQL/RabbitMQ services are unavailable. Hosted CI must execute the migration and new integration binary; no local migration or e2e success is claimed.

## Final response

Implemented the expand-only ledger/book foundation with registry tables, reviewed account/transaction/hold scope mappings, active-parent and review-state guards, focused PostgreSQL coverage, CI wiring, and accurate implementation-status documentation. Local compile, unit tests, Clippy, formatting, Markdown-link, and diff checks passed. The new migration and PostgreSQL integration binary remain subject to hosted CI. Scoped idempotency activation, legacy constraint contraction, authorization, and policy-dependent behavior remain separate work; single-writer architecture is unchanged. Delivery is through `vibe/ledger-book-foundation-6ba228`; no direct `main` push or merge has been performed yet.

## Post-delivery update

- [PR #65](https://github.com/arksocial/ledger-core/pull/65) was reviewed and merged at `2027-01-02T19:42:47Z` as merge commit `cf9576aa13b92d3013691052ed6d770c7b974518`.
- Hosted CI run `53348035929` passed Rust checks and full PostgreSQL/RabbitMQ e2e. Logs confirmed `ledger_book_foundation_e2e_test=ok`.
- Final delivered result: the expand-only ledger/book foundation is merged into `main`; no direct push to `main` was performed.
