# Atomic journal account validation

## Request

User approved proceeding with Phase 1 of the ledger-core architecture roadmap: correct single and batch journal posting so repeated account references are valid, account-level funds checks use the final net effect of each atomic journal, and original journal entries remain intact.

## Files changed

- `src/db.rs`
- `src/bin/balance_e2e_test.rs`
- `README.md`

## Findings confirmed in current main

- `post_transaction_tx()` aggregated net deltas for account locking/final validation, but then called `next_balance()` for each entry in order. This could reject a valid atomic journal when an intermediate running snapshot crossed a funds threshold even though the final net account balance was valid.
- `post_transactions_batch_tx()` used sequential per-entry `next_balance()` calls during dry-run validation, causing the same issue for repeated account references.
- Batch version bumps were incremented per entry, while the single posting path incremented an account version once per transaction touching that account.

## Changes

### `src/db.rs`

- Split per-entry account status validation from final account balance validation.
- Preserve per-entry checks for closed accounts and frozen-account debits.
- Aggregate each journal's account deltas using checked arithmetic and deterministic account-code ordering.
- Validate held-funds and non-negative-balance constraints against the complete journal's final net balance.
- Preserve every original entry and input order.
- Continue storing ordered, transaction-local `balance_after` snapshots. These may cross a funds threshold temporarily; they are not intermediate committed account states. Only the validated final net balance is persisted to `accounts`.
- In batch posting, validate a complete command before mutating shared in-memory batch state. Each successful command updates the state used by later commands in the same batch.
- Increment an account's version once per accepted journal touching it, rather than once per entry.

### `src/bin/balance_e2e_test.rs`

Added PostgreSQL-backed E2E coverage for:
- Repeated account references in single posting where an intermediate snapshot becomes negative but the final balance is valid.
- Repeated account references in batch posting.
- Preservation of ordered per-entry snapshots.
- Rejection of single and batch journals whose final net balance is invalid.
- No account-balance mutation on rejected journals.
- One account version increment per journal despite repeated entries.
- Frozen-account debit rejection remains per-entry even when the journal's aggregate delta is positive, in both single and batch paths.
- Batch commands remain sequential: a later command sees an earlier accepted command's final balance and can fail independently.

### `README.md`

Documented the ordered, transaction-local meaning of `balance_after` for repeated account references and clarified that account funds constraints apply to the journal's final net balance.

## Verification

- Inspected the current `main` implementation and the full affected single/batch posting paths.
- Inspected the resulting GitHub PR patches for all three changed files.
- Compared branch `fix/atomic-journal-account-validation` against `main`: 6 commits ahead, 0 behind; 3 changed files.
- `cargo fmt --check`: not run; `cargo` is not installed in the available environment.
- `cargo check --all-targets`: not run; `cargo` is not installed.
- `cargo run --bin balance_e2e_test`: not run; no Rust toolchain or PostgreSQL-backed execution environment is available.
- No benchmark was run and no performance claim is made.

## Pull request

Draft PR: https://github.com/arksocial/ledger-core/pull/17

## Full final response

Implemented the Phase 1 journal-posting correction on branch `fix/atomic-journal-account-validation` and opened draft PR #17.

The single and batch posting paths now accept repeated account references within one journal. They still validate every entry's account status and currency, but apply held-funds and non-negative-balance checks to the final net balance per account. All original entry rows and their input order are preserved, with ordered transaction-local `balance_after` snapshots. Batch commands remain sequential, and account versions now increment once per journal touching the account.

Added E2E coverage for valid repeated-account journals, ordered snapshots, invalid final balances, rollback/no mutation, and version increments. Updated the README to define snapshot semantics.

Verification is incomplete: the available environment has no `cargo` or `rustc`, so formatting, compilation, and PostgreSQL-backed E2E tests were not run. Before merging, run `cargo fmt --check`, `cargo check --all-targets`, and `cargo run --bin balance_e2e_test`. PR #17 remains draft and unmerged.
