# Expand-only asset foundation

- **Recorded at:** 2027-01-02T19:36:37Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/asset-foundation-6ba228`.
- **User request:** Continue the next plan using review → test → review → merge/push, fix issues immediately without further approval prompts, while preserving single-writer and excluding multi-writer, sharding, and unapproved benchmarks/failover.

## Files changed

- `migrations/0021_asset_foundation.sql` — adds `assets`, `legacy_asset_mappings`, `account_asset_mappings`, and `entry_asset_mappings`, plus constraints, indexes, and mutation guards.
- `src/bin/asset_foundation_e2e_test.rs` — adds focused PostgreSQL coverage for review states, precision and identity immutability, active/approved mapping requirements, append-only side mappings, and unchanged legacy balances/currencies/columns.
- `.github/workflows/ci.yml` — adds `asset_foundation_e2e_test` to the PostgreSQL e2e sequence.
- `docs/asset-journal-migration.md` — distinguishes the implemented expand-only foundation from the remaining proposed generalized model and policy workflow.
- `README.md` — updates the asset-plan repository-guide description.
- `agent-conv/2027-01-02T19-36-37Z-asset-foundation.md` — records this task.

## Summary

- Adds an expand-only asset registry with nullable review-time precision, versioned identity, lifecycle states, and guards against identity/precision changes after review.
- Adds legacy-currency review mappings with `needs_review`, `approved`, and `rejected` states and reviewer/reason/timestamp requirements for terminal review states.
- Adds account and entry side mappings without adding asset columns to `accounts`, `entries`, or `transactions` and without backfilling or changing posted rows.
- Requires active assets and approved legacy-currency mappings before side mappings can be inserted; side mappings are append-only.
- Does not change commands, APIs, writer behavior, or generalized posting. Structured approval provenance, RBAC, and policy-dependent activation remain separate work.

## Review findings and fixes

- Tightened side mappings to require an approved legacy-currency mapping in addition to an active asset, preventing arbitrary active-asset associations.
- Fixed a review-found direct-insert bypass by extending the legacy mapping guard to `INSERT` as well as `UPDATE`/`DELETE`; added a regression assertion for direct approved insertion with an unreviewed asset.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed; library result `30 passed; 0 failed`; binary suites compiled and reported zero unit tests.
- `cargo clippy --all-targets -- -D warnings` — passed.
- `rustfmt --edition 2021 --check src/bin/asset_foundation_e2e_test.rs` — passed.
- Custom local Markdown link check over `README.md` and all `docs/*.md` files — passed (`markdown_local_links=ok`).
- `git diff --check` — passed.
- PostgreSQL e2e, including `asset_foundation_e2e_test`, was **not run locally** because PostgreSQL/RabbitMQ services are unavailable. Hosted CI must execute the migration and new integration binary; no local migration or e2e success is claimed.

## Final response

Implemented the expand-only asset foundation with reviewed asset and legacy-mapping tables, active/approved mapping guards, append-only account/entry side mappings, focused PostgreSQL coverage, CI wiring, and accurate implementation-status documentation. Local compile, unit tests, Clippy, formatting, Markdown-link, and diff checks passed. The new migration and PostgreSQL integration binary remain subject to hosted CI. No posted history, command behavior, API behavior, or single-writer architecture was changed; policy-dependent generalized posting remains blocked. Delivery is through `vibe/asset-foundation-6ba228`; no direct `main` push or merge has been performed yet.

## Post-delivery update

- [PR #64](https://github.com/arksocial/ledger-core/pull/64) was reviewed and merged at `2027-01-02T19:38:42Z` as merge commit `d9eeb041be28a77ceb38ce3dabffcb78a4777936`.
- Hosted CI run `53347589142` passed Rust checks and full PostgreSQL/RabbitMQ e2e. Logs confirmed `asset_foundation_e2e_test=ok`.
- Final delivered result: the expand-only asset foundation is merged into `main`; no direct push to `main` was performed.
