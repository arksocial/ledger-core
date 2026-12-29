use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_lite::StreamExt;
use lapin::{
    message::Delivery,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicQosOptions,
        ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
    Channel, Connection, ConnectionProperties, ExchangeKind,
};
use tokio::time::timeout;
use tracing::{error, info, warn};

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::{LedgerCommand, PostTransactionCmd};
use crate::error::LedgerError;
use crate::metrics::OperationalMetrics;

const DEFAULT_FLUSH_INTERVAL_MS: u64 = 10;

/// Runs the single-writer RabbitMQ consumer loop with optional micro-batching.
///
/// Key guarantees:
/// - Single consumer loop preserves strict ordering.
/// - When `prefetch_count > 1`, `PostTransaction` commands are buffered up to
///   `prefetch_count` (or `10ms` flush timer) and flushed via `post_transactions_batch`.
/// - Permanent errors (`is_permanent()`) are rejected with `requeue = false` -> DLQ.
/// - Transient DB/infra errors are nacked with `requeue = true` for automatic retry.
pub async fn run_single_writer(
    config: &Config,
    repo: LedgerRepository,
    metrics: Arc<OperationalMetrics>,
) -> Result<(), LedgerError> {
    let conn = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel: Channel = conn.create_channel().await?;

    setup_topology(&channel, config).await?;

    let batch_size = config.prefetch_count.max(1) as usize;
    channel
        .basic_qos(batch_size as u16, BasicQosOptions::default())
        .await?;

    let mut consumer = channel
        .basic_consume(
            &config.queue_name,
            "ledger-single-writer",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;

    info!(
        queue = %config.queue_name,
        batch_size = batch_size,
        "single-writer consumer started"
    );

    let flush_window = Duration::from_millis(DEFAULT_FLUSH_INTERVAL_MS);
    let mut tx_deliveries: Vec<(Delivery, Instant)> = Vec::with_capacity(batch_size);
    let mut tx_cmds: Vec<PostTransactionCmd> = Vec::with_capacity(batch_size);

    loop {
        let next_item = if tx_cmds.is_empty() {
            consumer.next().await
        } else {
            match timeout(flush_window, consumer.next()).await {
                Ok(Some(d)) => Some(d),
                Ok(None) => None,
                Err(_) => {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                    continue;
                }
            }
        };

        let delivery = match next_item {
            Some(Ok(d)) => d,
            Some(Err(err)) => {
                error!(error = %err, "failed to receive delivery from RabbitMQ");
                continue;
            }
            None => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                break;
            }
        };

        let started = Instant::now();
        metrics.command_received();
        let cmd: LedgerCommand = match serde_json::from_slice(&delivery.data) {
            Ok(c) => c,
            Err(err) => {
                metrics.invalid_payload();
                metrics.command_failed(started.elapsed(), true);
                warn!(error = %err, "invalid JSON payload: routing to DLQ");
                delivery
                    .nack(BasicNackOptions {
                        requeue: false,
                        ..Default::default()
                    })
                    .await?;
                continue;
            }
        };

        match cmd {
            LedgerCommand::PostTransaction(tx_cmd) => {
                tx_deliveries.push((delivery, started));
                tx_cmds.push(tx_cmd);
                if tx_cmds.len() >= batch_size {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
            }
            LedgerCommand::CreateAccount(create_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.create_account(&create_cmd).await {
                    Ok(id) => {
                        info!(account_id = %id, code = %create_cmd.code, "account ready");
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
            LedgerCommand::PostFxTransaction(fx_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.post_fx_transaction(&fx_cmd).await {
                    Ok(posted) => {
                        info!(
                            tx_id = %posted.transaction_id,
                            idempotency_key = %posted.idempotency_key,
                            from_currency = %fx_cmd.from_currency,
                            to_currency = %fx_cmd.to_currency,
                            exchange_rate = %fx_cmd.exchange_rate,
                            entries = posted.entry_count,
                            replayed = posted.replayed,
                            "cross-currency transaction committed"
                        );
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
            LedgerCommand::SetFxRate(rate_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.set_fx_rate(&rate_cmd).await {
                    Ok(id) => {
                        info!(
                            rate_id = %id,
                            base = %rate_cmd.base_currency,
                            quote = %rate_cmd.quote_currency,
                            rate = %rate_cmd.rate,
                            "FX rate stored"
                        );
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
            LedgerCommand::RevalueFxTransaction(revalue_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.revalue_fx_transaction(&revalue_cmd).await {
                    Ok(posted) => {
                        info!(
                            tx_id = %posted.transaction_id,
                            original_transaction_id = %revalue_cmd.transaction_id,
                            new_rate = %revalue_cmd.new_rate,
                            idempotency_key = %posted.idempotency_key,
                            replayed = posted.replayed,
                            "FX revaluation committed"
                        );
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
            LedgerCommand::ReverseTransaction(reverse_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.reverse_transaction(&reverse_cmd).await {
                    Ok(posted) => {
                        info!(
                            tx_id = %posted.transaction_id,
                            original_transaction_id = %reverse_cmd.transaction_id,
                            idempotency_key = %posted.idempotency_key,
                            replayed = posted.replayed,
                            "transaction reversal committed"
                        );
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
            LedgerCommand::HoldFunds(hold_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.hold_funds(&hold_cmd).await {
                    Ok(hold_id) => {
                        info!(
                            hold_id = %hold_id,
                            account_code = %hold_cmd.account_code,
                            amount = hold_cmd.amount,
                            "funds held"
                        );
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
            LedgerCommand::ReleaseHold(release_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.release_hold(&release_cmd).await {
                    Ok(()) => {
                        info!(hold_id = %release_cmd.hold_id, "funds hold released");
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
            LedgerCommand::SetAccountStatus(status_cmd) => {
                if !tx_cmds.is_empty() {
                    flush_tx_batch(&repo, &metrics, &mut tx_deliveries, &mut tx_cmds).await?;
                }
                match repo.set_account_status(&status_cmd).await {
                    Ok(()) => {
                        info!(
                            account_code = %status_cmd.account_code,
                            status = %status_cmd.status,
                            "account status updated"
                        );
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?
                    }
                }
            }
        }
    }

    Ok(())
}

async fn flush_tx_batch(
    repo: &LedgerRepository,
    metrics: &OperationalMetrics,
    deliveries: &mut Vec<(Delivery, Instant)>,
    cmds: &mut Vec<PostTransactionCmd>,
) -> Result<(), LedgerError> {
    if cmds.is_empty() {
        return Ok(());
    }

    match repo.post_transactions_batch(cmds).await {
        Ok(results) => {
            for ((delivery, started), res) in deliveries.drain(..).zip(results) {
                match res {
                    Ok(_) => {
                        metrics.command_succeeded(started.elapsed());
                        delivery.ack(BasicAckOptions::default()).await?;
                    }
                    Err(err) => {
                        metrics.command_failed(started.elapsed(), err.is_permanent());
                        nack_by_error(&delivery, &err).await?;
                    }
                }
            }
        }
        Err(err) => {
            error!(error = %err, batch_len = deliveries.len(), "transient batch error: requeueing all");
            for (delivery, started) in deliveries.drain(..) {
                metrics.command_failed(started.elapsed(), false);
                delivery
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await?;
            }
        }
    }

    cmds.clear();
    Ok(())
}

async fn nack_by_error(delivery: &Delivery, err: &LedgerError) -> Result<(), LedgerError> {
    if err.is_permanent() {
        warn!(error = %err, "permanent error: routing message to DLQ");
        delivery
            .nack(BasicNackOptions {
                requeue: false,
                ..Default::default()
            })
            .await?;
    } else {
        error!(error = %err, "transient error: requeueing message for retry");
        delivery
            .nack(BasicNackOptions {
                requeue: true,
                ..Default::default()
            })
            .await?;
    }
    Ok(())
}

pub(crate) async fn setup_topology(channel: &Channel, config: &Config) -> Result<(), lapin::Error> {
    channel
        .exchange_declare(
            &config.exchange_name,
            ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    channel
        .queue_declare(
            &config.dlq_name,
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    let mut args = FieldTable::default();
    args.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString("".into()),
    );
    args.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString(config.dlq_name.clone().into()),
    );

    channel
        .queue_declare(
            &config.queue_name,
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            args,
        )
        .await?;

    channel
        .queue_bind(
            &config.queue_name,
            &config.exchange_name,
            &config.queue_name,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;

    Ok(())
}
