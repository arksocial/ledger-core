use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, HoldFundsCmd, PostTransactionCmd};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let repo = LedgerRepository::new_unfenced(pool.clone());
    repo.run_migrations().await?;

    let run_id = Uuid::now_v7();
    let run_key = run_id.simple().to_string();
    let ledger_code = format!("idempotency-ledger:{run_key}");
    let book_code = format!("idempotency-book:{run_key}");
    let inactive_book_code = format!("idempotency-book:inactive:{run_key}");
    let account_a = format!("idempotency:a:{run_key}");
    let account_b = format!("idempotency:b:{run_key}");
    let transaction_key = format!("idempotency:tx:{run_key}");
    let hold_key = format!("idempotency:hold:{run_key}");

    let ledger_id: Uuid =
        sqlx::query_scalar("INSERT INTO ledgers (code, status) VALUES ($1, 'active') RETURNING id")
            .bind(&ledger_code)
            .fetch_one(&pool)
            .await?;
    let book_id: Uuid = sqlx::query_scalar(
        "INSERT INTO books (ledger_id, code, status) VALUES ($1, $2, 'active') RETURNING id",
    )
    .bind(ledger_id)
    .bind(&book_code)
    .fetch_one(&pool)
    .await?;
    let inactive_book_id: Uuid = sqlx::query_scalar(
        "INSERT INTO books (ledger_id, code, status) VALUES ($1, $2, 'needs_review') RETURNING id",
    )
    .bind(ledger_id)
    .bind(&inactive_book_code)
    .fetch_one(&pool)
    .await?;

    let account_a_id = repo
        .create_account(&CreateAccountCmd {
            code: account_a.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    let account_b_id = repo
        .create_account(&CreateAccountCmd {
            code: account_b.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    let posted = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: transaction_key.clone(),
            currency: "USD".into(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: account_a.clone(),
                    amount: 100,
                },
                EntryInput {
                    account_code: account_b.clone(),
                    amount: -100,
                },
            ],
        })
        .await?;
    let hold_id = repo
        .hold_funds(&HoldFundsCmd {
            idempotency_key: hold_key.clone(),
            account_code: account_a.clone(),
            amount: 40,
        })
        .await?;
    let transaction_hash: Uuid =
        sqlx::query_scalar("SELECT payload_hash FROM transactions WHERE id = $1")
            .bind(posted.transaction_id)
            .fetch_one(&pool)
            .await?;
    let hold_hash: Uuid = sqlx::query_scalar("SELECT payload_hash FROM fund_holds WHERE id = $1")
        .bind(hold_id)
        .fetch_one(&pool)
        .await?;

    let inactive_book_approval = sqlx::query(
        "INSERT INTO transaction_idempotency_mappings
         (transaction_id, book_id, idempotency_key, payload_hash, status, reviewed_by, reviewed_at, review_reason)
         VALUES ($1, $2, $3, $4, 'approved', 'idempotency-test', NOW(), 'test approval')",
    )
    .bind(posted.transaction_id)
    .bind(inactive_book_id)
    .bind(&transaction_key)
    .bind(transaction_hash)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        inactive_book_approval.is_err(),
        "approved idempotency mapping must require an active book and ledger"
    );

    let wrong_hash = sqlx::query(
        "INSERT INTO transaction_idempotency_mappings
         (transaction_id, book_id, idempotency_key, payload_hash)
         VALUES ($1, $2, $3, $4)",
    )
    .bind(posted.transaction_id)
    .bind(book_id)
    .bind(&transaction_key)
    .bind(Uuid::now_v7())
    .execute(&pool)
    .await;
    anyhow::ensure!(
        wrong_hash.is_err(),
        "mapping payload hash must match the transaction"
    );

    sqlx::query(
        "INSERT INTO transaction_idempotency_mappings
         (transaction_id, book_id, idempotency_key, payload_hash)
         VALUES ($1, $2, $3, $4)",
    )
    .bind(posted.transaction_id)
    .bind(book_id)
    .bind(&transaction_key)
    .bind(transaction_hash)
    .execute(&pool)
    .await?;
    let mapping_status: String = sqlx::query_scalar(
        "SELECT status FROM transaction_idempotency_mappings WHERE transaction_id = $1",
    )
    .bind(posted.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        mapping_status == "needs_review",
        "mapping should start under review"
    );

    let direct_hold_approval = sqlx::query(
        "INSERT INTO hold_idempotency_mappings
         (hold_id, book_id, idempotency_key, payload_hash, status, reviewed_by, reviewed_at, review_reason)
         VALUES ($1, $2, $3, $4, 'approved', 'idempotency-test', NOW(), 'test approval')",
    )
    .bind(hold_id)
    .bind(book_id)
    .bind(&hold_key)
    .bind(hold_hash)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        direct_hold_approval.is_err(),
        "approved hold mapping must require an approved hold book mapping"
    );

    sqlx::query(
        "INSERT INTO hold_idempotency_mappings
         (hold_id, book_id, idempotency_key, payload_hash)
         VALUES ($1, $2, $3, $4)",
    )
    .bind(hold_id)
    .bind(book_id)
    .bind(&hold_key)
    .bind(hold_hash)
    .execute(&pool)
    .await?;

    let approve_before_book_mapping = sqlx::query(
        "UPDATE transaction_idempotency_mappings
         SET status = 'approved', reviewed_by = 'idempotency-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE transaction_id = $1",
    )
    .bind(posted.transaction_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        approve_before_book_mapping.is_err(),
        "idempotency approval must require an approved transaction book mapping"
    );

    sqlx::query(
        "INSERT INTO transaction_book_mappings (transaction_id, book_id, review_reason)
         VALUES ($1, $2, 'transaction scope test')",
    )
    .bind(posted.transaction_id)
    .bind(book_id)
    .execute(&pool)
    .await?;
    sqlx::query(
        "INSERT INTO hold_book_mappings (hold_id, book_id, review_reason)
         VALUES ($1, $2, 'hold scope test')",
    )
    .bind(hold_id)
    .bind(book_id)
    .execute(&pool)
    .await?;
    sqlx::query(
        "UPDATE transaction_book_mappings
         SET status = 'approved', reviewed_by = 'idempotency-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE transaction_id = $1",
    )
    .bind(posted.transaction_id)
    .execute(&pool)
    .await?;
    sqlx::query(
        "UPDATE hold_book_mappings
         SET status = 'approved', reviewed_by = 'idempotency-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE hold_id = $1",
    )
    .bind(hold_id)
    .execute(&pool)
    .await?;

    sqlx::query(
        "UPDATE transaction_idempotency_mappings
         SET status = 'approved', reviewed_by = 'idempotency-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE transaction_id = $1",
    )
    .bind(posted.transaction_id)
    .execute(&pool)
    .await?;
    sqlx::query(
        "UPDATE hold_idempotency_mappings
         SET status = 'approved', reviewed_by = 'idempotency-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE hold_id = $1",
    )
    .bind(hold_id)
    .execute(&pool)
    .await?;

    let change_approved_key = sqlx::query(
        "UPDATE transaction_idempotency_mappings SET idempotency_key = 'changed' WHERE transaction_id = $1",
    )
    .bind(posted.transaction_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        change_approved_key.is_err(),
        "approved idempotency mapping must be immutable"
    );

    let delete_hold_mapping =
        sqlx::query("DELETE FROM hold_idempotency_mappings WHERE hold_id = $1")
            .bind(hold_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        delete_hold_mapping.is_err(),
        "idempotency mappings must be append-only"
    );

    let scoped_indexes: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_indexes
         WHERE schemaname = current_schema()
           AND indexname IN ('idx_transaction_idempotency_scoped', 'idx_hold_idempotency_scoped')",
    )
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        scoped_indexes == 2,
        "scoped idempotency indexes are missing"
    );

    let balance_a: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE id = $1")
        .bind(account_a_id)
        .fetch_one(&pool)
        .await?;
    let balance_b: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE id = $1")
        .bind(account_b_id)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(
        balance_a == 100 && balance_b == -100,
        "legacy balances changed"
    );

    let posted_scope_columns: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name IN ('accounts', 'transactions', 'fund_holds')
           AND column_name = 'book_id'",
    )
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        posted_scope_columns == 0,
        "expand-only migration must not alter existing ledger tables"
    );

    println!("scoped_idempotency_foundation_e2e_test=ok");
    Ok(())
}
