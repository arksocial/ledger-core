#[path = "../config.rs"]
mod config;
#[path = "../commands.rs"]
mod commands;
#[path = "../db.rs"]
mod db;
#[path = "../domain.rs"]
mod domain;
#[path = "../error.rs"]
mod error;

use std::time::{Duration, Instant};

use chrono::Utc;
use lapin::{
    options::BasicPublishOptions, BasicProperties, Connection, ConnectionProperties,
};
use sqlx::postgres::PgPoolOptions;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::{CreateAccountCmd, EntryInput, LedgerCommand, PostTransactionCmd};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let count: usize = std::env::var("BENCH_COUNT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000);

    let run_id = uuid::Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;

    let repo = LedgerRepository::new(pool.clone());
    repo.run_migrations().await?;

    let treasury = format!("cash:treasury:e2e:{short_id}");
    let borrower = format!("user:budi:e2e:{short_id}");
    let broke_user = format!("user:broke:e2e:{short_id}");
    let penalty = format!("asset:loan_penalty:e2e:{short_id}");
    let interest = format!("asset:loan_interest:e2e:{short_id}");
    let principal = format!("asset:loan_principal:e2e:{short_id}");

    for (code, allow_negative) in [
        (&treasury, true),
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

    let total_seed = (count as i64) * 350_000;
    repo.post_transaction(&PostTransactionCmd {
        idempotency_key: format!("seed:e2e:{short_id}"),
        currency: "IDR".into(),
        description: "seed e2e borrower".into(),
        metadata: serde_json::json!({ "bench": "e2e_rmq" }),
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

    let conn = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = conn.create_channel().await?;

    let valid_expires_at = Utc::now() + chrono::Duration::seconds(config.tx_ttl_secs);
    let past_expires_at = Utc::now() - chrono::Duration::seconds(5);

    println!(
        "Publishing {count} mixed commands to RabbitMQ ({} -> {})...",
        config.exchange_name, config.queue_name
    );
    let start = Instant::now();

    for j in 0..count {
        let bucket = j % 20;
        let tx_cmd = match bucket {
            17 => PostTransactionCmd {
                idempotency_key: format!("e2e:{short_id}:exp:{j}"),
                currency: "IDR".into(),
                description: "expired request".into(),
                metadata: serde_json::json!({ "case": "expired" }),
                expires_at: Some(past_expires_at),
                entries: vec![
                    EntryInput {
                        account_code: borrower.clone(),
                        amount: -350_000,
                    },
                    EntryInput {
                        account_code: principal.clone(),
                        amount: 350_000,
                    },
                ],
            },
            18 => PostTransactionCmd {
                idempotency_key: format!("e2e:{short_id}:nsf:{j}"),
                currency: "IDR".into(),
                description: "insufficient funds".into(),
                metadata: serde_json::json!({ "case": "nsf" }),
                expires_at: Some(valid_expires_at),
                entries: vec![
                    EntryInput {
                        account_code: broke_user.clone(),
                        amount: -350_000,
                    },
                    EntryInput {
                        account_code: principal.clone(),
                        amount: 350_000,
                    },
                ],
            },
            19 => PostTransactionCmd {
                idempotency_key: format!("e2e:{short_id}:bad:{j}"),
                currency: "IDR".into(),
                description: "unbalanced entries".into(),
                metadata: serde_json::json!({ "case": "unbalanced" }),
                expires_at: Some(valid_expires_at),
                entries: vec![
                    EntryInput {
                        account_code: borrower.clone(),
                        amount: -350_000,
                    },
                    EntryInput {
                        account_code: principal.clone(),
                        amount: 349_999,
                    },
                ],
            },
            _ => PostTransactionCmd {
                idempotency_key: format!("e2e:{short_id}:ok:{j}"),
                currency: "IDR".into(),
                description: format!("E2E Installment {j}"),
                metadata: serde_json::json!({ "case": "ok" }),
                expires_at: Some(valid_expires_at),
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
            },
        };

        let payload = serde_json::to_vec(&LedgerCommand::PostTransaction(tx_cmd))?;
        channel
            .basic_publish(
                &config.exchange_name,
                &config.queue_name,
                BasicPublishOptions::default(),
                &payload,
                BasicProperties::default().with_delivery_mode(2),
            )
            .await?;
    }

    let pub_elapsed = start.elapsed().as_secs_f64();
    println!(
        "Published {count} messages in {pub_elapsed:.3}s ({:.1} msg/sec) [run_id={short_id}]",
        (count as f64) / pub_elapsed
    );

    Ok(())
}
