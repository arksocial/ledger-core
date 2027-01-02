use std::time::{Duration, Instant};

use lapin::{
    options::{BasicAckOptions, BasicGetOptions, ExchangeDeleteOptions, QueueDeleteOptions},
    Connection, ConnectionProperties,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::CreateAccountCmd;
use ledger_core::resilience::CircuitBreaker;
use ledger_core::{admin, outbox};

async fn wait_for_message(connection: &Connection, queue: &str, dlq: &str) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let channel = connection.create_channel().await?;
        if let Ok(metrics) = admin::metrics(&channel, queue, dlq).await {
            if metrics.queue.messages >= 1 {
                return Ok(());
            }
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for domain event message"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_sent(pool: &PgPool, event_id: Uuid) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let sent: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM domain_events WHERE event_id = $1 AND status = 'sent' AND sent_at IS NOT NULL)",
        )
        .bind(event_id)
        .fetch_one(pool)
        .await?;
        if sent {
            return Ok(());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for domain event sent status"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let mut config = Config::from_env();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let repo = LedgerRepository::new_unfenced(pool.clone());
    repo.run_migrations().await?;
    loop {
        let pending = repo.pending_domain_events(1_000).await?;
        if pending.is_empty() {
            break;
        }
        let event_ids: Vec<Uuid> = pending.iter().map(|record| record.event_id).collect();
        repo.mark_domain_events_sent_batch(&event_ids).await?;
    }

    let run_id = Uuid::now_v7().simple().to_string();
    let account_code = format!("domain-event-relay:{run_id}");
    let account_id = repo
        .create_account(&CreateAccountCmd {
            code: account_code.clone(),
            currency: "USD".into(),
            allow_negative: false,
        })
        .await?;
    let event_id: Uuid = sqlx::query_scalar(
        "SELECT event_id FROM domain_events WHERE aggregate_id = $1 AND event_type = 'account.created'",
    )
    .bind(account_id)
    .fetch_one(&pool)
    .await?;

    config.queue_name = format!("ledger.test.domain-event-relay.commands.{run_id}");
    config.dlq_name = format!("{}.dlq", config.queue_name);
    config.event_queue_name = format!("ledger.test.domain-event-relay.events.{run_id}");
    config.exchange_name = format!("ledger.test.domain-event-relay.exchange.{run_id}");
    config.outbox_poll_ms = 10;
    config.outbox_batch_size = 100;
    config.relay_phase_metrics = false;

    let relay = tokio::spawn({
        let config = config.clone();
        let repo = repo.clone();
        async move {
            outbox::run_domain_event_relay(
                config,
                repo,
                CircuitBreaker::new(100, Duration::from_secs(60)),
            )
            .await;
        }
    });

    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    wait_for_message(&connection, &config.event_queue_name, &config.dlq_name).await?;
    let channel = connection.create_channel().await?;
    let delivery = channel
        .basic_get(&config.event_queue_name, BasicGetOptions::default())
        .await?
        .ok_or_else(|| anyhow::anyhow!("domain event message disappeared"))?;
    let payload: serde_json::Value = serde_json::from_slice(&delivery.data)?;
    anyhow::ensure!(
        payload["event_type"].as_str() == Some("account.created"),
        "domain event type mismatch"
    );
    anyhow::ensure!(
        payload["event_id"].as_str() == Some(event_id.to_string().as_str()),
        "domain event identity mismatch"
    );
    anyhow::ensure!(
        payload["payload"]["account_id"].as_str() == Some(account_id.to_string().as_str()),
        "domain event payload account mismatch"
    );
    anyhow::ensure!(
        payload["payload"]["code"].as_str() == Some(account_code.as_str()),
        "domain event payload code mismatch"
    );
    delivery.ack(BasicAckOptions::default()).await?;
    wait_for_sent(&pool, event_id).await?;
    relay.abort();
    let _ = relay.await;

    channel
        .queue_delete(&config.queue_name, QueueDeleteOptions::default())
        .await?;
    channel
        .queue_delete(&config.dlq_name, QueueDeleteOptions::default())
        .await?;
    channel
        .queue_delete(&config.event_queue_name, QueueDeleteOptions::default())
        .await?;
    channel
        .exchange_delete(&config.exchange_name, ExchangeDeleteOptions::default())
        .await?;
    println!("domain_event_relay_e2e_test=ok");
    Ok(())
}
