use std::time::Duration;

use sqlx::postgres::PgPoolOptions;

use ledger_core::reports;
use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, HoldFundsCmd, PostTransactionCmd};

fn transaction(key: String, entries: Vec<EntryInput>) -> PostTransactionCmd {
    PostTransactionCmd {
        idempotency_key: key,
        currency: "XXX".into(),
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
    let baseline = reports::trial_balance(&pool, "XXX").await?;
    anyhow::ensure!(
        baseline.totals.balanced,
        "test currency should start balanced"
    );
    for index in [
        "idx_entries_currency_account",
        "idx_entries_account_created",
        "idx_entries_currency_created",
        "idx_transactions_created",
    ] {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1)",
        )
        .bind(index)
        .fetch_one(&pool)
        .await?;
        anyhow::ensure!(exists, "missing report index: {index}");
    }

    let run_id = uuid::Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];
    let a = format!("user:trial:a:{short_id}");
    let b = format!("user:trial:b:{short_id}");
    let other_currency = format!("user:trial:other:{short_id}");

    for (code, currency, allow_negative) in [
        (&a, "XXX", false),
        (&b, "XXX", true),
        (&other_currency, "EUR", true),
    ] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: currency.into(),
            allow_negative,
        })
        .await?;
    }

    repo.post_transaction(&transaction(
        format!("trial:fund:{short_id}"),
        vec![entry(a.clone(), 1000), entry(b.clone(), -1000)],
    ))
    .await?;
    repo.hold_funds(&HoldFundsCmd {
        idempotency_key: format!("trial:hold:{short_id}"),
        account_code: a.clone(),
        amount: 400,
    })
    .await?;
    repo.post_transaction(&transaction(
        format!("trial:spend:{short_id}"),
        vec![entry(a.clone(), -600), entry(b.clone(), 600)],
    ))
    .await?;

    let report = reports::trial_balance(&pool, "xxx").await?;
    anyhow::ensure!(report.currency == "XXX");
    anyhow::ensure!(report.accounts.len() >= 2, "currency filter failed");
    anyhow::ensure!(
        !report
            .accounts
            .iter()
            .any(|account| account.account_code == other_currency),
        "other currency account leaked into report"
    );
    anyhow::ensure!(report.totals.balanced, "currency should balance");
    anyhow::ensure!(report.totals.debits == baseline.totals.debits + 1600);
    anyhow::ensure!(report.totals.credits == baseline.totals.credits + 1600);
    anyhow::ensure!(report.totals.net == baseline.totals.net);
    anyhow::ensure!(report.totals.entry_count == baseline.totals.entry_count + 4);
    anyhow::ensure!(report.totals.currency_mismatches == baseline.totals.currency_mismatches);

    let account_a = report
        .accounts
        .iter()
        .find(|account| account.account_code == a)
        .expect("account A should be reported");
    anyhow::ensure!(account_a.ledger_balance == 400);
    anyhow::ensure!(account_a.entry_balance == 400);
    anyhow::ensure!(account_a.held_balance == 400);
    anyhow::ensure!(account_a.available_balance == 0);
    anyhow::ensure!(account_a.debits == 600);
    anyhow::ensure!(account_a.credits == 1000);
    anyhow::ensure!(account_a.entry_count == 2);
    anyhow::ensure!(account_a.reconciled);

    let account_b = report
        .accounts
        .iter()
        .find(|account| account.account_code == b)
        .expect("account B should be reported");
    anyhow::ensure!(account_b.ledger_balance == -400);
    anyhow::ensure!(account_b.entry_balance == -400);
    anyhow::ensure!(account_b.reconciled);

    sqlx::query("UPDATE accounts SET balance = balance + 1 WHERE code = $1")
        .bind(&a)
        .execute(&pool)
        .await?;
    let drifted = reports::trial_balance(&pool, "XXX").await?;
    let drifted_a = drifted
        .accounts
        .iter()
        .find(|account| account.account_code == a)
        .expect("account A should be reported after drift");
    anyhow::ensure!(!drifted_a.reconciled, "drift should be detected");
    anyhow::ensure!(!drifted.reconciled, "report should fail reconciliation");
    anyhow::ensure!(drifted.totals.balanced, "entries should remain balanced");
    sqlx::query("UPDATE accounts SET balance = balance - 1 WHERE code = $1")
        .bind(&a)
        .execute(&pool)
        .await?;
    let restored = reports::trial_balance(&pool, "XXX").await?;
    anyhow::ensure!(restored.reconciled, "drift fixture should be cleaned up");

    sqlx::query(
        "UPDATE fund_holds SET amount = amount + 1
         WHERE account_id = (SELECT id FROM accounts WHERE code = $1)
           AND status = 'held'",
    )
    .bind(&a)
    .execute(&pool)
    .await?;
    let hold_drifted = reports::trial_balance(&pool, "XXX").await?;
    anyhow::ensure!(
        hold_drifted.totals.hold_mismatches >= 1,
        "hold drift should be detected"
    );
    anyhow::ensure!(
        !hold_drifted.reconciled,
        "hold drift should fail reconciliation"
    );
    anyhow::ensure!(
        hold_drifted.totals.balanced,
        "hold drift should not change journal balancing"
    );
    sqlx::query(
        "UPDATE fund_holds SET amount = amount - 1
         WHERE account_id = (SELECT id FROM accounts WHERE code = $1)
           AND status = 'held'",
    )
    .bind(&a)
    .execute(&pool)
    .await?;
    let hold_restored = reports::trial_balance(&pool, "XXX").await?;
    anyhow::ensure!(
        hold_restored.reconciled,
        "hold drift fixture should be cleaned up"
    );
    println!("trial_balance_hold_drift_detected=ok");

    let snapshot_account = format!("user:trial:snapshot:{short_id}");
    repo.create_account(&CreateAccountCmd {
        code: snapshot_account.clone(),
        currency: "XXX".into(),
        allow_negative: true,
    })
    .await?;
    let mut snapshot = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *snapshot)
        .await?;
    let before: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(&snapshot_account)
        .fetch_one(&mut *snapshot)
        .await?;
    sqlx::query("UPDATE accounts SET balance = 1 WHERE code = $1")
        .bind(&snapshot_account)
        .execute(&pool)
        .await?;
    let during: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(&snapshot_account)
        .fetch_one(&mut *snapshot)
        .await?;
    anyhow::ensure!(before == 0 && during == before, "snapshot isolation failed");
    snapshot.commit().await?;
    let after: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(&snapshot_account)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(after == 1, "concurrent update was not visible after commit");
    sqlx::query("UPDATE accounts SET balance = 0 WHERE code = $1")
        .bind(&snapshot_account)
        .execute(&pool)
        .await?;

    let transaction_id: uuid::Uuid = sqlx::query_scalar(
        "SELECT id FROM transactions ORDER BY created_at LIMIT 1",
    )
    .fetch_one(&pool)
    .await?;
    let account_id: uuid::Uuid = sqlx::query_scalar("SELECT id FROM accounts WHERE code = $1")
        .bind(&a)
        .fetch_one(&pool)
        .await?;
    let mut guard_tx = pool.begin().await?;
    let mismatch_result = sqlx::query(
        "INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after) VALUES ($1, $2, 'EUR', 1, 0)",
    )
    .bind(transaction_id)
    .bind(account_id)
    .execute(&mut *guard_tx)
    .await;
    guard_tx.rollback().await?;
    anyhow::ensure!(
        mismatch_result.is_err(),
        "database must reject entry/account currency mismatches"
    );

    let mut truncate_tx = pool.begin().await?;
    let truncate_result = sqlx::query("TRUNCATE entries").execute(&mut *truncate_tx).await;
    truncate_tx.rollback().await?;
    anyhow::ensure!(
        truncate_result.is_err(),
        "database must prevent truncation of immutable entries"
    );

    assert_eq!(reports::normalize_currency(" usd ").as_deref(), Some("USD"));
    assert!(reports::normalize_currency("US").is_none());
    assert!(reports::normalize_currency("US1").is_none());

    println!("trial_balance_reconciled=ok");
    println!("trial_balance_drift_detected=ok");
    Ok(())
}
