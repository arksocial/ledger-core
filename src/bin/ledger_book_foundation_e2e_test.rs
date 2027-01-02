use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, Row};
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
    let ledger_code = format!("ledger-foundation:{run_key}");
    let book_code = format!("book-foundation:{run_key}");
    let account_a = format!("ledger-book:a:{run_key}");
    let account_b = format!("ledger-book:b:{run_key}");

    let ledger_id: Uuid = sqlx::query_scalar(
        "INSERT INTO ledgers (code, status) VALUES ($1, 'needs_review') RETURNING id",
    )
    .bind(&ledger_code)
    .fetch_one(&pool)
    .await?;
    let ledger_status: String = sqlx::query_scalar("SELECT status FROM ledgers WHERE id = $1")
        .bind(ledger_id)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(
        ledger_status == "needs_review",
        "ledger should start under review"
    );

    let book_id: Uuid = sqlx::query_scalar(
        "INSERT INTO books (ledger_id, code, status) VALUES ($1, $2, 'needs_review') RETURNING id",
    )
    .bind(ledger_id)
    .bind(&book_code)
    .fetch_one(&pool)
    .await?;

    let activate_book_before_ledger =
        sqlx::query("UPDATE books SET status = 'active' WHERE id = $1")
            .bind(book_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        activate_book_before_ledger.is_err(),
        "active book must require an active ledger"
    );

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
            idempotency_key: format!("ledger-book:tx:{run_key}"),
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
            idempotency_key: format!("ledger-book:hold:{run_key}"),
            account_code: account_a.clone(),
            amount: 40,
        })
        .await?;

    sqlx::query(
        "INSERT INTO account_book_mappings (account_id, book_id, review_reason)
         VALUES ($1, $2, 'ledger book foundation test')",
    )
    .bind(account_a_id)
    .bind(book_id)
    .execute(&pool)
    .await?;
    let mapping_row = sqlx::query(
        "SELECT status, reviewed_by, reviewed_at FROM account_book_mappings WHERE account_id = $1",
    )
    .bind(account_a_id)
    .fetch_one(&pool)
    .await?;
    let mapping_status: String = mapping_row.get("status");
    let reviewed_by: Option<String> = mapping_row.get("reviewed_by");
    let reviewed_at: Option<chrono::DateTime<chrono::Utc>> = mapping_row.get("reviewed_at");
    anyhow::ensure!(
        mapping_status == "needs_review",
        "mapping should start under review"
    );
    anyhow::ensure!(
        reviewed_by.is_none() && reviewed_at.is_none(),
        "unreviewed mapping must not have approval metadata"
    );

    let approve_before_active = sqlx::query(
        "UPDATE account_book_mappings
         SET status = 'approved', reviewed_by = 'ledger-book-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE account_id = $1",
    )
    .bind(account_a_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        approve_before_active.is_err(),
        "inactive book must not be approved for a scope mapping"
    );

    let direct_approval = sqlx::query(
        "INSERT INTO account_book_mappings
         (account_id, book_id, status, reviewed_by, reviewed_at, review_reason)
         VALUES ($1, $2, 'approved', 'ledger-book-test', NOW(), 'test approval')",
    )
    .bind(account_b_id)
    .bind(book_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        direct_approval.is_err(),
        "direct approved mapping must require an active book and ledger"
    );

    sqlx::query("UPDATE ledgers SET status = 'active' WHERE id = $1")
        .bind(ledger_id)
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE books SET status = 'active' WHERE id = $1")
        .bind(book_id)
        .execute(&pool)
        .await?;

    let change_ledger_identity = sqlx::query("UPDATE ledgers SET code = $1 WHERE id = $2")
        .bind(format!("ledger-foundation:changed:{run_key}"))
        .bind(ledger_id)
        .execute(&pool)
        .await;
    anyhow::ensure!(
        change_ledger_identity.is_err(),
        "ledger identity must be immutable"
    );

    let change_book_identity = sqlx::query("UPDATE books SET code = $1 WHERE id = $2")
        .bind(format!("book-foundation:changed:{run_key}"))
        .bind(book_id)
        .execute(&pool)
        .await;
    anyhow::ensure!(
        change_book_identity.is_err(),
        "book identity must be immutable"
    );

    sqlx::query(
        "UPDATE account_book_mappings
         SET status = 'approved', reviewed_by = 'ledger-book-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE account_id = $1",
    )
    .bind(account_a_id)
    .execute(&pool)
    .await?;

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

    for table in ["transaction_book_mappings", "hold_book_mappings"] {
        let id = if table == "transaction_book_mappings" {
            posted.transaction_id
        } else {
            hold_id
        };
        let query = format!(
            "UPDATE {table} SET status = 'approved', reviewed_by = 'ledger-book-test', reviewed_at = NOW(), review_reason = 'test approval' WHERE {} = $1",
            if table == "transaction_book_mappings" {
                "transaction_id"
            } else {
                "hold_id"
            }
        );
        sqlx::query(&query).bind(id).execute(&pool).await?;
    }

    let change_approved_mapping = sqlx::query(
        "UPDATE account_book_mappings SET review_reason = 'changed' WHERE account_id = $1",
    )
    .bind(account_a_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        change_approved_mapping.is_err(),
        "approved scope mapping must be immutable"
    );

    let change_mapping_identity =
        sqlx::query("UPDATE account_book_mappings SET account_id = $1 WHERE account_id = $2")
            .bind(account_b_id)
            .bind(account_a_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        change_mapping_identity.is_err(),
        "scope mapping identity must be immutable"
    );

    let delete_mapping =
        sqlx::query("DELETE FROM transaction_book_mappings WHERE transaction_id = $1")
            .bind(posted.transaction_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        delete_mapping.is_err(),
        "scope mappings must be append-only"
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

    let hold_amount: i64 = sqlx::query_scalar("SELECT amount FROM fund_holds WHERE id = $1")
        .bind(hold_id)
        .fetch_one(&pool)
        .await?;
    let hold_status: String = sqlx::query_scalar("SELECT status FROM fund_holds WHERE id = $1")
        .bind(hold_id)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(
        hold_amount == 40 && hold_status == "held",
        "legacy hold changed"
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

    println!("ledger_book_foundation_e2e_test=ok");
    Ok(())
}
