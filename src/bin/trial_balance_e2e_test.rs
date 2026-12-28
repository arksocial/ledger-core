#[path = "../config.rs"]
mod config;
#[path = "../db.rs"]
mod db;
#[path = "../domain.rs"]
mod domain;
#[path = "../error.rs"]
mod error;
#[path = "../reports.rs"]
mod reports;

use std::time::Duration;

use sqlx::postgres::PgPoolOptions;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::{CreateAccountCmd, EntryInput, HoldFundsCmd, PostTransactionCmd};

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
    let repo = LedgerRepository::new(pool.clone());
    repo.run_migrations().await?;
    let baseline = reports::trial_balance(&pool, "XXX").await?;
    anyhow::ensure!(
        baseline.totals.balanced,
        "test currency should start balanced"
    );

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

    assert_eq!(reports::normalize_currency(" usd ").as_deref(), Some("USD"));
    assert!(reports::normalize_currency("US").is_none());
    assert!(reports::normalize_currency("US1").is_none());

    println!("trial_balance_reconciled=ok");
    println!("trial_balance_drift_detected=ok");
    Ok(())
}
