use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, PostTransactionCmd};
use ledger_core::reports;

fn transaction(key: String, entries: Vec<EntryInput>) -> PostTransactionCmd {
    PostTransactionCmd {
        idempotency_key: key,
        currency: "QAA".into(),
        description: String::new(),
        metadata: serde_json::json!({}),
        expires_at: None,
        entries,
    }
}

fn entry(account_code: String, amount: i64) -> EntryInput {
    EntryInput {
        account_code,
        amount,
    }
}

async fn entry_timestamp(
    pool: &sqlx::PgPool,
    transaction_id: Uuid,
) -> anyhow::Result<DateTime<Utc>> {
    Ok(sqlx::query_scalar(
        "SELECT created_at FROM entries WHERE transaction_id = $1 ORDER BY id LIMIT 1",
    )
    .bind(transaction_id)
    .fetch_one(pool)
    .await?)
}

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

    let run_id = Uuid::now_v7().simple().to_string();
    let a = format!("account-reports:a:{run_id}");
    let b = format!("account-reports:b:{run_id}");
    for code in [&a, &b] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "QAA".into(),
            allow_negative: true,
        })
        .await?;
    }

    let first = repo
        .post_transaction(&transaction(
            format!("account-reports:first:{run_id}"),
            vec![entry(a.clone(), 100), entry(b.clone(), -100)],
        ))
        .await?;
    let first_at = entry_timestamp(&pool, first.transaction_id).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let second = repo
        .post_transaction(&transaction(
            format!("account-reports:second:{run_id}"),
            vec![entry(a.clone(), -40), entry(b.clone(), 40)],
        ))
        .await?;
    let second_at = entry_timestamp(&pool, second.transaction_id).await?;
    anyhow::ensure!(second_at > first_at, "test timestamps must be ordered");

    let current = reports::account_balance(&pool, &a, None)
        .await?
        .expect("current account balance should exist");
    anyhow::ensure!(current.balance == 60, "current journal balance mismatch");
    anyhow::ensure!(
        current.stored_balance == 60,
        "current stored balance mismatch"
    );
    anyhow::ensure!(
        current.current_entry_balance == 60,
        "current entry balance mismatch"
    );
    anyhow::ensure!(
        current.current_reconciled,
        "current account should reconcile"
    );
    anyhow::ensure!(
        current.as_of.is_none(),
        "current balance should not have as_of"
    );
    anyhow::ensure!(
        current.currency_mismatches == 0,
        "unexpected currency mismatch"
    );

    let historical = reports::account_balance(&pool, &a, Some(first_at))
        .await?
        .expect("historical account balance should exist");
    anyhow::ensure!(
        historical.balance == 100,
        "as_of must include the exact timestamp"
    );
    anyhow::ensure!(
        historical.stored_balance == 60,
        "historical read changed stored balance"
    );
    anyhow::ensure!(
        historical.current_entry_balance == 60,
        "current entry balance changed"
    );
    anyhow::ensure!(
        historical.current_reconciled,
        "current reconciliation should remain visible"
    );

    let before_first = first_at - ChronoDuration::microseconds(1);
    let empty = reports::account_balance(&pool, &a, Some(before_first))
        .await?
        .expect("balance before first entry should exist");
    anyhow::ensure!(
        empty.balance == 0,
        "as_of before first entry should be zero"
    );

    let at_second = reports::account_balance(&pool, &a, Some(second_at))
        .await?
        .expect("second timestamp balance should exist");
    anyhow::ensure!(
        at_second.balance == 60,
        "second timestamp should include both entries"
    );

    sqlx::query("UPDATE accounts SET balance = balance + 1 WHERE code = $1")
        .bind(&a)
        .execute(&pool)
        .await?;
    let drifted = reports::account_balance(&pool, &a, None).await;
    sqlx::query("UPDATE accounts SET balance = balance - 1 WHERE code = $1")
        .bind(&a)
        .execute(&pool)
        .await?;
    let drifted = drifted?.expect("drifted account balance should exist");
    anyhow::ensure!(
        drifted.balance == 60,
        "journal balance must not follow stored drift"
    );
    anyhow::ensure!(
        drifted.stored_balance == 61,
        "stored drift should be visible"
    );
    anyhow::ensure!(
        !drifted.current_reconciled,
        "stored drift should fail reconciliation"
    );

    let first_page = reports::account_statement(&pool, &a, None, 1, None)
        .await?
        .expect("statement should exist");
    anyhow::ensure!(first_page.entries.len() == 1, "statement limit mismatch");
    anyhow::ensure!(
        first_page.entries[0].transaction_id == second.transaction_id,
        "statement should return newest entry first"
    );
    let cursor = first_page
        .next_before
        .expect("statement should have a next page");
    let second_page = reports::account_statement(&pool, &a, None, 1, Some(cursor))
        .await?
        .expect("second statement page should exist");
    anyhow::ensure!(
        second_page.entries.len() == 1,
        "second statement page mismatch"
    );
    anyhow::ensure!(
        second_page.entries[0].transaction_id == first.transaction_id,
        "statement cursor returned the wrong entry"
    );
    anyhow::ensure!(
        second_page.next_before.is_none(),
        "unexpected third statement page"
    );

    let historical_statement = reports::account_statement(&pool, &a, Some(first_at), 10, None)
        .await?
        .expect("historical statement should exist");
    anyhow::ensure!(
        historical_statement.account.balance == 100,
        "historical statement balance mismatch"
    );
    anyhow::ensure!(
        historical_statement.entries.len() == 1,
        "historical statement entry mismatch"
    );
    anyhow::ensure!(
        historical_statement.entries[0].transaction_id == first.transaction_id,
        "historical statement included a later entry"
    );

    anyhow::ensure!(
        reports::account_balance(&pool, "account-reports:missing", None)
            .await?
            .is_none(),
        "missing account balance should return None"
    );
    anyhow::ensure!(
        reports::account_statement(&pool, &a, None, 0, None)
            .await
            .is_err(),
        "zero statement limit should be rejected"
    );
    anyhow::ensure!(
        reports::account_statement(&pool, &a, None, 10, Some(0))
            .await
            .is_err(),
        "non-positive statement cursor should be rejected"
    );

    println!("account_reports_e2e_test=ok");
    Ok(())
}
