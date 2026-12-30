use std::time::{Duration, Instant};

use lapin::{
    options::{BasicAckOptions, BasicGetOptions, ExchangeDeleteOptions, QueueDeleteOptions},
    types::AMQPValue,
    Connection, ConnectionProperties,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

use ledger_core::commands::{self, CommandEnvelope};
use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, LedgerCommand, PostTransactionCmd};
use ledger_core::resilience::{CircuitBreaker, WriterControl};
use ledger_core::{admin, outbox};

fn post(key: String, source: &str, destination: &str) -> PostTransactionCmd {
    PostTransactionCmd {
        idempotency_key: key,
        currency: "USD".into(),
        description: String::new(),
        metadata: serde_json::json!({}),
        expires_at: None,
        entries: vec![
            EntryInput {
                account_code: source.to_string(),
                amount: -100,
            },
            EntryInput {
                account_code: destination.to_string(),
                amount: 100,
            },
        ],
    }
}

fn envelope(command: PostTransactionCmd) -> CommandEnvelope {
    CommandEnvelope::new(LedgerCommand::PostTransaction(command))
}

fn spawn_relay(config: Config, repo: LedgerRepository) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        outbox::run_relay(
            config,
            repo,
            WriterControl::default(),
            CircuitBreaker::new(100, Duration::from_secs(60)),
        )
        .await;
    })
}

async fn wait_for_status(pool: &PgPool, ids: &[Uuid], expected: &str) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM command_outbox WHERE command_id = ANY($1) AND status = $2",
        )
        .bind(ids)
        .bind(expected)
        .fetch_one(pool)
        .await?;
        if count == ids.len() as i64 {
            return Ok(());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for outbox status {expected}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_queue(
    connection: &Connection,
    queue: &str,
    dlq: &str,
    expected: u32,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let metrics = match connection.create_channel().await {
            Ok(channel) => admin::metrics(&channel, queue, dlq).await,
            Err(err) => Err(err),
        };
        if let Ok(metrics) = metrics {
            if metrics.queue.messages >= expected {
                return Ok(());
            }
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for queue depth {expected}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_blocked_status_update(pool: &PgPool) -> anyhow::Result<i32> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let blocked = sqlx::query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND query LIKE '%UPDATE command_outbox%' \
               AND wait_event_type = 'Lock' \
             ORDER BY pid DESC LIMIT 1",
        )
        .fetch_optional(pool)
        .await?;
        if let Some(pid) = blocked {
            return Ok(pid);
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for blocked status update"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let mut config = Config::from_env();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let repo = LedgerRepository::new_unfenced(pool.clone());
    repo.run_migrations().await?;

    let run_id = Uuid::now_v7().simple().to_string();
    let source = format!("outbox-relay:source:{run_id}");
    let destination = format!("outbox-relay:destination:{run_id}");
    for code in [&source, &destination] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    }

    let mut ids = Vec::new();
    let mut keys = Vec::new();
    for index in 0..4 {
        let key = format!("outbox-relay:tx:{run_id}:{index}");
        let envelope = envelope(post(key.clone(), &source, &destination));
        repo.enqueue_command(&envelope).await?;
        ids.push(envelope.command_id);
        keys.push(key);
    }

    config.queue_name = format!("ledger.test.outbox-relay.{run_id}");
    config.dlq_name = format!("{}.dlq", config.queue_name);
    config.exchange_name = format!("{}.exchange", config.queue_name);
    config.outbox_poll_ms = 10;
    config.outbox_batch_size = 100;
    config.relay_phase_metrics = false;

    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    ledger_core::queue::setup_topology(&channel, &config).await?;
    let mut blocker = pool.begin().await?;
    sqlx::query(
        "SELECT command_id FROM command_outbox WHERE command_id = ANY($1) ORDER BY command_id FOR UPDATE",
    )
    .bind(&ids)
    .fetch_all(&mut *blocker)
    .await?;

    let relay = spawn_relay(config.clone(), repo.clone());
    wait_for_queue(
        &connection,
        &config.queue_name,
        &config.dlq_name,
        ids.len() as u32,
    )
    .await?;
    let blocked_pid = wait_for_blocked_status_update(&pool).await?;
    relay.abort();
    let _ = relay.await;
    let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
        .bind(blocked_pid)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(cancelled, "could not cancel the blocked relay update");

    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM command_outbox WHERE command_id = ANY($1) AND status = 'pending'",
    )
    .bind(&ids)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        pending == ids.len() as i64,
        "confirmed rows were marked before the batch flush"
    );
    blocker.rollback().await?;
    println!("crash_before_batch_flush=ok");

    let relay = spawn_relay(config.clone(), repo.clone());
    wait_for_queue(
        &connection,
        &config.queue_name,
        &config.dlq_name,
        (ids.len() * 2) as u32,
    )
    .await?;
    wait_for_status(&pool, &ids, "sent").await?;
    relay.abort();
    let _ = relay.await;

    let distinct_sent_at: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT sent_at) FROM command_outbox WHERE command_id = ANY($1)",
    )
    .bind(&ids)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        distinct_sent_at == 1,
        "status updates were not flushed as one batch"
    );
    println!("batched_status_flush=ok");

    let mut fresh = 0;
    let mut replayed = 0;
    while let Some(delivery) = channel
        .basic_get(&config.queue_name, BasicGetOptions::default())
        .await?
    {
        let has_sequence = delivery
            .properties
            .headers()
            .as_ref()
            .and_then(|headers| headers.inner().get("x-ledger-sequence"))
            .map(|value| matches!(value, AMQPValue::LongString(_)))
            .unwrap_or(false);
        anyhow::ensure!(has_sequence, "relayed command is missing its sequence header");
        let parsed = commands::parse_command(&delivery.data)?;
        let execution = repo.execute_command(&parsed).await?;
        if execution.replayed {
            replayed += 1;
        } else {
            fresh += 1;
        }
        delivery.ack(BasicAckOptions::default()).await?;
    }
    anyhow::ensure!(
        fresh == ids.len() && replayed == ids.len(),
        "expected each command to execute once and replay once, got fresh={fresh} replayed={replayed}"
    );

    for key in &keys {
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1")
                .bind(key)
                .fetch_one(&pool)
                .await?;
        anyhow::ensure!(
            count == 1,
            "duplicate delivery changed transaction count for {key}"
        );
    }
    let source_balance: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(&source)
        .fetch_one(&pool)
        .await?;
    let destination_balance: i64 =
        sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
            .bind(&destination)
            .fetch_one(&pool)
            .await?;
    anyhow::ensure!(
        source_balance == -(ids.len() as i64) * 100
            && destination_balance == (ids.len() as i64) * 100,
        "duplicate delivery changed account balances"
    );
    println!("duplicate_delivery_idempotency=ok");

    channel
        .queue_delete(&config.queue_name, QueueDeleteOptions::default())
        .await?;
    channel
        .queue_delete(&config.dlq_name, QueueDeleteOptions::default())
        .await?;
    channel
        .exchange_delete(&config.exchange_name, ExchangeDeleteOptions::default())
        .await?;
    println!("outbox_relay_e2e_test=ok");
    Ok(())
}
