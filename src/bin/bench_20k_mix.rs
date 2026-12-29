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

use chrono::Utc;
use sqlx::postgres::PgPoolOptions;
use sqlx::Row;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::{CreateAccountCmd, EntryInput, PostTransactionCmd};
use crate::error::LedgerError;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let count: usize = std::env::var("BENCH_COUNT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20_000);
    let batch_size: usize = std::env::var("BATCH_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100);
    let unique_users: usize = std::env::var("UNIQUE_USERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
        .max(1);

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
    repo.create_account(&CreateAccountCmd {
        code: treasury.clone(),
        currency: "IDR".into(),
        allow_negative: true,
    })
    .await?;

    let mut borrowers = Vec::with_capacity(unique_users);
    let mut broke_users = Vec::with_capacity(unique_users);
    let mut penalties = Vec::with_capacity(unique_users);
    let mut interests = Vec::with_capacity(unique_users);
    let mut principals = Vec::with_capacity(unique_users);

    for u in 0..unique_users {
        let borrower = format!("user:budi:{short_id}:{u}");
        let broke_user = format!("user:broke:{short_id}:{u}");
        let penalty = format!("asset:loan_penalty:{short_id}:{u}");
        let interest = format!("asset:loan_interest:{short_id}:{u}");
        let principal = format!("asset:loan_principal:{short_id}:{u}");

        for (code, allow_negative) in [
            (&borrower, false),
            (&broke_user, false),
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

        borrowers.push(borrower);
        broke_users.push(broke_user);
        penalties.push(penalty);
        interests.push(interest);
        principals.push(principal);
    }

    let accounts_created = 1 + unique_users * 5;

    // Seed each borrower with enough funds for their share of the transactions.
    let seed_per_user = (((count / unique_users) + 2) as i64) * 350_000;
    let seed_start = Instant::now();
    let mut seed_batch = Vec::with_capacity(100);
    for (u, borrower) in borrowers.iter().enumerate() {
        seed_batch.push(PostTransactionCmd {
            idempotency_key: format!("seed:{short_id}:{u}"),
            currency: "IDR".into(),
            description: "seed borrower balance".into(),
            metadata: serde_json::json!({ "bench": "multi_account" }),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: treasury.clone(),
                    amount: -seed_per_user,
                },
                EntryInput {
                    account_code: borrower.clone(),
                    amount: seed_per_user,
                },
            ],
        });
        if seed_batch.len() == 100 || u + 1 == unique_users {
            let res = repo.post_transactions_batch(&seed_batch).await?;
            for r in res {
                r?;
            }
            seed_batch.clear();
        }
    }
    println!(
        "Created {accounts_created} unique accounts ({unique_users} borrowers) and seeded in {:.2}s",
        seed_start.elapsed().as_secs_f64()
    );

    let mut succeeded = 0usize;
    let mut expired = 0usize;
    let mut insufficient = 0usize;
    let mut validation_err = 0usize;
    let mut other_err = 0usize;

    let valid_expires_at = Utc::now() + chrono::Duration::seconds(config.tx_ttl_secs);
    let past_expires_at = Utc::now() - chrono::Duration::seconds(5);

    println!(
        "Running {count} mixed tx (85% ok, 5% expired, 5% overdraft, 5% unbalanced) in batches of {batch_size} across {accounts_created} accounts (TTL={}s)...",
        config.tx_ttl_secs
    );
    let start = Instant::now();

    let mut i = 0;
    while i < count {
        let end = (i + batch_size).min(count);
        let mut batch = Vec::with_capacity(end - i);

        for j in i..end {
            let u = j % unique_users;
            let bucket = j % 20;
            let cmd = match bucket {
                // 5% expired TTL
                17 => PostTransactionCmd {
                    idempotency_key: format!("mix:{short_id}:exp:{j}"),
                    currency: "IDR".into(),
                    description: "expired request".into(),
                    metadata: serde_json::json!({ "case": "expired" }),
                    expires_at: Some(past_expires_at),
                    entries: vec![
                        EntryInput {
                            account_code: borrowers[u].clone(),
                            amount: -350_000,
                        },
                        EntryInput {
                            account_code: principals[u].clone(),
                            amount: 350_000,
                        },
                    ],
                },
                // 5% insufficient funds (overdraft on allow_negative = false)
                18 => PostTransactionCmd {
                    idempotency_key: format!("mix:{short_id}:nsf:{j}"),
                    currency: "IDR".into(),
                    description: "insufficient funds".into(),
                    metadata: serde_json::json!({ "case": "nsf" }),
                    expires_at: Some(valid_expires_at),
                    entries: vec![
                        EntryInput {
                            account_code: broke_users[u].clone(),
                            amount: -350_000,
                        },
                        EntryInput {
                            account_code: principals[u].clone(),
                            amount: 350_000,
                        },
                    ],
                },
                // 5% unbalanced entries
                19 => PostTransactionCmd {
                    idempotency_key: format!("mix:{short_id}:bad:{j}"),
                    currency: "IDR".into(),
                    description: "unbalanced entries".into(),
                    metadata: serde_json::json!({ "case": "unbalanced" }),
                    expires_at: Some(valid_expires_at),
                    entries: vec![
                        EntryInput {
                            account_code: borrowers[u].clone(),
                            amount: -350_000,
                        },
                        EntryInput {
                            account_code: principals[u].clone(),
                            amount: 349_999,
                        },
                    ],
                },
                // 85% valid 4-leg loan repayments
                _ => PostTransactionCmd {
                    idempotency_key: format!("mix:{short_id}:ok:{j}"),
                    currency: "IDR".into(),
                    description: format!("Installment {j} repayment"),
                    metadata: serde_json::json!({ "case": "ok" }),
                    expires_at: Some(valid_expires_at),
                    entries: vec![
                        EntryInput {
                            account_code: borrowers[u].clone(),
                            amount: -350_000,
                        },
                        EntryInput {
                            account_code: penalties[u].clone(),
                            amount: 10_000,
                        },
                        EntryInput {
                            account_code: interests[u].clone(),
                            amount: 50_000,
                        },
                        EntryInput {
                            account_code: principals[u].clone(),
                            amount: 290_000,
                        },
                    ],
                },
            };
            batch.push(cmd);
        }

        let results = repo.post_transactions_batch(&batch).await?;
        for r in results {
            match r {
                Ok(_) => succeeded += 1,
                Err(LedgerError::Expired(_)) => expired += 1,
                Err(LedgerError::InsufficientFunds { .. }) => insufficient += 1,
                Err(LedgerError::Validation(_)) => validation_err += 1,
                Err(_) => other_err += 1,
            }
        }
        i = end;
    }

    let elapsed = start.elapsed();
    let secs = elapsed.as_secs_f64();
    let tps = (count as f64) / secs;

    println!("--------------------------------------------------");
    println!("Total processed   : {count}");
    println!("Elapsed           : {secs:.3}s");
    println!("Throughput        : {tps:.1} tx/sec");
    println!("  Succeeded       : {succeeded}");
    println!("  Expired (TTL)   : {expired}");
    println!("  Insufficient    : {insufficient}");
    println!("  Validation fail : {validation_err}");
    println!("  Other errors    : {other_err}");
    println!("--------------------------------------------------");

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

    let broke_bal: i64 = sqlx::query("SELECT balance FROM accounts WHERE code = $1")
        .bind(&broke_users[0])
        .fetch_one(&pool)
        .await?
        .get("balance");

    println!("Unique accounts in this run       : {accounts_created}");
    println!("Audit Check - unbalanced tx       : {unbalanced}");
    println!("Audit Check - balance drift       : {balance_drift}");
    println!("Audit Check - trial balance errors: {trial_balance_err}");
    println!("Audit Check - bad overdrafts      : {bad_overdraft}");
    println!("Broke user[0] balance (expect 0)  : {broke_bal}");

    Ok(())
}
