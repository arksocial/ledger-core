use std::time::Duration;

use lapin::{
    options::{BasicPublishOptions, ConfirmSelectOptions},
    BasicProperties, Connection, ConnectionProperties,
};
use tracing::{info, warn};

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::queue::setup_topology;
use crate::resilience::{CircuitBreaker, WriterControl};

pub async fn run_relay(
    config: Config,
    repo: LedgerRepository,
    control: WriterControl,
    breaker: CircuitBreaker,
) {
    loop {
        if control.is_paused() || breaker.is_open() {
            tokio::time::sleep(Duration::from_millis(config.outbox_poll_ms.max(10))).await;
            continue;
        }
        if let Err(err) = run_connection(&config, &repo, &control, &breaker).await {
            breaker.record_failure();
            warn!(error = %err, "outbox relay disconnected; retrying");
            tokio::time::sleep(Duration::from_millis(config.outbox_poll_ms.max(10))).await;
        }
    }
}

async fn run_connection(
    config: &Config,
    repo: &LedgerRepository,
    control: &WriterControl,
    breaker: &CircuitBreaker,
) -> anyhow::Result<()> {
    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    setup_topology(&channel, config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    info!("outbox relay connected");

    loop {
        if control.is_paused() || breaker.is_open() {
            tokio::time::sleep(Duration::from_millis(config.outbox_poll_ms.max(10))).await;
            continue;
        }
        let records = match repo.pending_outbox(config.outbox_batch_size).await {
            Ok(records) => records,
            Err(err) => {
                breaker.record_failure();
                warn!(error = %err, "failed to read outbox; retrying");
                tokio::time::sleep(Duration::from_millis(config.outbox_poll_ms.max(10))).await;
                continue;
            }
        };
        if records.is_empty() {
            tokio::time::sleep(Duration::from_millis(config.outbox_poll_ms.max(10))).await;
            continue;
        }

        for record in records {
            if control.is_paused() || breaker.is_open() {
                break;
            }
            let payload = serde_json::to_vec(&record.payload)?;
            let confirmation = channel
                .basic_publish(
                    &config.exchange_name,
                    &config.queue_name,
                    BasicPublishOptions {
                        mandatory: true,
                        ..Default::default()
                    },
                    &payload,
                    BasicProperties::default().with_delivery_mode(2),
                )
                .await?
                .await?;
            let acknowledged = confirmation.is_ack();
            let returned = confirmation.take_message();
            if !acknowledged || returned.is_some() {
                return Err(anyhow::anyhow!(
                    "outbox publish was not confirmed as routed"
                ));
            }
            repo.mark_outbox_sent(record.command_id).await?;
        }
    }
}
