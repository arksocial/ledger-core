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

use std::time::Duration;

use lapin::{options::BasicPublishOptions, BasicProperties, Connection, ConnectionProperties};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::{
    CreateAccountCmd, LedgerCommand, PostFxTransactionCmd, RevalueFxTransactionCmd, SetFxRateCmd,
};

async fn publish(
    channel: &lapin::Channel,
    exchange: &str,
    routing_key: &str,
    command: &LedgerCommand,
) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(command)?;
    channel
        .basic_publish(
            exchange,
            routing_key,
            BasicPublishOptions::default(),
            &payload,
            BasicProperties::default().with_delivery_mode(2),
        )
        .await?;
    Ok(())
}

async fn wait_for_transaction(pool: &PgPool, idempotency_key: &str) -> anyhow::Result<Uuid> {
    for _ in 0..100 {
        let id: Option<Uuid> =
            sqlx::query_scalar("SELECT id FROM transactions WHERE idempotency_key = $1")
                .bind(idempotency_key)
                .fetch_optional(pool)
                .await?;
        if let Some(id) = id {
            return Ok(id);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(anyhow::anyhow!("transaction not found: {idempotency_key}"))
}

async fn wait_for_rate(pool: &PgPool, source: &str) -> anyhow::Result<()> {
    for _ in 0..100 {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM fx_rates WHERE source = $1")
            .bind(source)
            .fetch_one(pool)
            .await?;
        if count > 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(anyhow::anyhow!("FX rate not found for source: {source}"))
}

async fn balance(pool: &PgPool, account_code: &str) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
            .bind(account_code)
            .fetch_one(pool)
            .await?,
    )
}

async fn transaction_count(pool: &PgPool, idempotency_key: &str) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1")
            .bind(idempotency_key)
            .fetch_one(pool)
            .await?,
    )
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

    let run_id = uuid::Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];
    let from = format!("user:fx_e2e:from:{short_id}");
    let to = format!("user:fx_e2e:to:{short_id}");
    let pnl = format!("asset:fx_e2e:pnl:{short_id}");

    for (code, currency) in [(&from, "USD"), (&to, "IDR"), (&pnl, "IDR")] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: currency.into(),
            allow_negative: true,
        })
        .await?;
    }

    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;

    let rate_source = format!("e2e:{short_id}");
    publish(
        &channel,
        &config.exchange_name,
        &config.queue_name,
        &LedgerCommand::SetFxRate(SetFxRateCmd {
            base_currency: "USD".into(),
            quote_currency: "IDR".into(),
            rate: "16100.00".into(),
            source: rate_source.clone(),
            effective_at: None,
        }),
    )
    .await?;
    wait_for_rate(&pool, &rate_source).await?;

    let fx_key = format!("fx_e2e:fx:{short_id}");
    publish(
        &channel,
        &config.exchange_name,
        &config.queue_name,
        &LedgerCommand::PostFxTransaction(PostFxTransactionCmd {
            idempotency_key: fx_key.clone(),
            from_account_code: from.clone(),
            from_currency: "USD".into(),
            from_amount: 1000,
            to_account_code: to.clone(),
            to_currency: "IDR".into(),
            to_amount: 16_000_000,
            exchange_rate: "16000.00".into(),
            fee_amount: 0,
            fee_account_code: None,
            clearing_prefix: "fx:clearing".into(),
            description: "FX end-to-end test".into(),
            metadata: serde_json::json!({}),
        }),
    )
    .await?;
    let original_id = wait_for_transaction(&pool, &fx_key).await?;

    let revalue_key = format!("fx_e2e:revalue:{short_id}");
    let revalue = RevalueFxTransactionCmd {
        idempotency_key: revalue_key.clone(),
        transaction_id: original_id,
        new_rate: "16100.00".into(),
        pnl_account_code: pnl.clone(),
        description: "FX revaluation end-to-end test".into(),
        metadata: serde_json::json!({}),
    };
    publish(
        &channel,
        &config.exchange_name,
        &config.queue_name,
        &LedgerCommand::RevalueFxTransaction(revalue.clone()),
    )
    .await?;
    let correction_id = wait_for_transaction(&pool, &revalue_key).await?;

    anyhow::ensure!(balance(&pool, &to).await? == 16_100_000);
    anyhow::ensure!(balance(&pool, &pnl).await? == 100_000);

    publish(
        &channel,
        &config.exchange_name,
        &config.queue_name,
        &LedgerCommand::RevalueFxTransaction(revalue),
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    anyhow::ensure!(transaction_count(&pool, &revalue_key).await? == 1);
    anyhow::ensure!(balance(&pool, &to).await? == 16_100_000);
    anyhow::ensure!(balance(&pool, &pnl).await? == 100_000);

    println!("fx_transaction={original_id}");
    println!("revaluation={correction_id}");
    println!("to_balance=16100000");
    println!("pnl_balance=100000");
    println!("idempotent_replay=ok");
    Ok(())
}
