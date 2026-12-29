#[path = "../commands.rs"]
mod commands;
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

use std::time::{Duration, Instant};

use sqlx::postgres::PgPoolOptions;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::{CreateAccountCmd, EntryInput, PostTransactionCmd};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let count: usize = std::env::var("TRIAL_BALANCE_SCALE_COUNT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1_000);
    anyhow::ensure!(count > 0, "scale count must be positive");
    anyhow::ensure!(count <= 100_000, "scale count exceeds the safe local limit");

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let repo = LedgerRepository::new(pool.clone());
    repo.run_migrations().await?;

    let run_id = uuid::Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];
    let a = format!("user:trial-scale:a:{short_id}");
    let b = format!("user:trial-scale:b:{short_id}");
    for code in [&a, &b] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "XXX".into(),
            allow_negative: true,
        })
        .await?;
    }

    let commands: Vec<PostTransactionCmd> = (0..count)
        .map(|index| PostTransactionCmd {
            idempotency_key: format!("trial-scale:{short_id}:{index}"),
            currency: "XXX".into(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: a.clone(),
                    amount: -1,
                },
                EntryInput {
                    account_code: b.clone(),
                    amount: 1,
                },
            ],
        })
        .collect();
    for result in repo.post_transactions_batch(&commands).await? {
        result?;
    }

    let started = Instant::now();
    let report = reports::trial_balance(&pool, "XXX").await?;
    let elapsed = started.elapsed();
    anyhow::ensure!(report.totals.balanced, "scale report should balance");
    let account_a = report
        .accounts
        .iter()
        .find(|account| account.account_code == a)
        .expect("scale account A should be reported");
    anyhow::ensure!(account_a.reconciled, "scale account A should reconcile");
    anyhow::ensure!(
        account_a.ledger_balance == -(count as i64),
        "scale balance mismatch"
    );

    println!("scale_transactions={count}");
    println!("trial_balance_ms={}", elapsed.as_millis());
    Ok(())
}
