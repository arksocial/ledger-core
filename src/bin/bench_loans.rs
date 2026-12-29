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

use std::time::{Duration, Instant};

use sqlx::postgres::PgPoolOptions;
use sqlx::Row;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::{CreateAccountCmd, EntryInput, PostTransactionCmd};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let count: usize = std::env::var("BENCH_COUNT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000);
    let batch_size: usize = std::env::var("BATCH_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);

    let run_id = uuid::Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;

    let repo = LedgerRepository::new(pool.clone());
    repo.run_migrations().await?;

    let treasury = format!("cash:treasury:{short_id}");
    let borrower = format!("user:budi:{short_id}");
    let penalty = format!("asset:loan_penalty:{short_id}");
    let interest = format!("asset:loan_interest:{short_id}");
    let principal = format!("asset:loan_principal:{short_id}");

    for (code, allow_negative) in [
        (&treasury, true),
        (&borrower, false),
        (&penalty, true),
        (&interest, true),
        (&principal, true),
    ] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "IDR".into(),
            allow_negative,
        })
        .await?;
    }

    // Seed borrower with enough balance for all repayments (350,000 each).
    let total_seed = (count as i64) * 350_000;
    repo.post_transaction(&PostTransactionCmd {
        idempotency_key: format!("seed:{short_id}"),
        currency: "IDR".into(),
        description: "seed borrower balance for benchmark".into(),
        metadata: serde_json::json!({ "bench": true }),
        expires_at: None,
        entries: vec![
            EntryInput {
                account_code: treasury.clone(),
                amount: -total_seed,
            },
            EntryInput {
                account_code: borrower.clone(),
                amount: total_seed,
            },
        ],
    })
    .await?;

    if batch_size > 1 {
        println!(
            "Running {count} 4-leg loan repayments with in-memory batch coalescing (batch_size={batch_size})..."
        );
    } else {
        println!("Running {count} sequential 4-leg loan repayments (single-writer path)...");
    }

    let start = Instant::now();

    if batch_size > 1 {
        let mut i = 0;
        while i < count {
            let end = (i + batch_size).min(count);
            let mut batch = Vec::with_capacity(end - i);
            for j in i..end {
                batch.push(PostTransactionCmd {
                    idempotency_key: format!("loan:{short_id}:repay:{j}"),
                    currency: "IDR".into(),
                    description: format!("Installment {j} repayment"),
                    metadata: serde_json::json!({ "bench": true, "installment": j }),
                    expires_at: None,
                    entries: vec![
                        EntryInput {
                            account_code: borrower.clone(),
                            amount: -350_000,
                        },
                        EntryInput {
                            account_code: penalty.clone(),
                            amount: 10_000,
                        },
                        EntryInput {
                            account_code: interest.clone(),
                            amount: 50_000,
                        },
                        EntryInput {
                            account_code: principal.clone(),
                            amount: 290_000,
                        },
                    ],
                });
            }
            let res = repo.post_transactions_batch(&batch).await?;
            for r in res {
                r?;
            }
            i = end;
        }
    } else {
        for i in 0..count {
            repo.post_transaction(&PostTransactionCmd {
                idempotency_key: format!("loan:{short_id}:repay:{i}"),
                currency: "IDR".into(),
                description: format!("Installment {i} repayment"),
                metadata: serde_json::json!({ "bench": true, "installment": i }),
                expires_at: None,
                entries: vec![
                    EntryInput {
                        account_code: borrower.clone(),
                        amount: -350_000,
                    },
                    EntryInput {
                        account_code: penalty.clone(),
                        amount: 10_000,
                    },
                    EntryInput {
                        account_code: interest.clone(),
                        amount: 50_000,
                    },
                    EntryInput {
                        account_code: principal.clone(),
                        amount: 290_000,
                    },
                ],
            })
            .await?;
        }
    }

    let elapsed = start.elapsed();
    let secs = elapsed.as_secs_f64();
    let tps = (count as f64) / secs;
    let avg_ms = (secs * 1000.0) / (count as f64);

    println!("--------------------------------------------------");
    println!("Completed : {count} repayments");
    println!("Elapsed   : {secs:.3}s");
    println!("Throughput: {tps:.1} tx/sec");
    println!("Avg/tx    : {avg_ms:.2} ms");
    println!("--------------------------------------------------");

    // Audit checks
    let unbalanced: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM (SELECT transaction_id FROM entries GROUP BY transaction_id, currency HAVING SUM(amount) <> 0) t",
    )
    .fetch_one(&pool)
    .await?;

    let balance_drift: i64 = sqlx::query_scalar(
        r#"SELECT COUNT(*) FROM (
            SELECT a.id FROM accounts a
            LEFT JOIN entries e ON e.account_id = a.id
            GROUP BY a.id, a.balance
            HAVING a.balance <> COALESCE(SUM(e.amount), 0)
        ) t"#,
    )
    .fetch_one(&pool)
    .await?;

    let trial_balance_err: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM (SELECT currency FROM accounts GROUP BY currency HAVING SUM(balance) <> 0) t",
    )
    .fetch_one(&pool)
    .await?;

    let bad_overdraft: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM accounts WHERE NOT allow_negative AND balance < 0",
    )
    .fetch_one(&pool)
    .await?;

    let row = sqlx::query("SELECT balance FROM accounts WHERE code = $1")
        .bind(&borrower)
        .fetch_one(&pool)
        .await?;
    let borrower_bal: i64 = row.get("balance");

    println!("Audit Check - unbalanced tx       : {unbalanced}");
    println!("Audit Check - balance drift       : {balance_drift}");
    println!("Audit Check - trial balance errors: {trial_balance_err}");
    println!("Audit Check - bad overdrafts      : {bad_overdraft}");
    println!("Final borrower balance (expect 0) : {borrower_bal}");

    Ok(())
}
