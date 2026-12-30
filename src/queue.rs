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
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::commands::{self, CommandExecution, CommandOutcome};
use crate::config::Config;
use crate::db::LedgerRepository;
use crate::domain::LedgerCommand;
use crate::error::LedgerError;
use crate::metrics::OperationalMetrics;
use crate::resilience::{CircuitBreaker, WriterControl};

pub async fn run_single_writer(
    config: &Config,
    repo: LedgerRepository,
    metrics: Arc<OperationalMetrics>,
    breaker: CircuitBreaker,
    writer_control: WriterControl,
) -> Result<(), LedgerError> {
    if !repo.is_fenced() {
        return Err(LedgerError::Validation(
            "single-writer requires a fenced repository".into(),
        ));
    }
    loop {
        if let Err(err) = repo.acquire_writer_leadership().await {
            if err.is_writer_leadership() {
                tokio::time::sleep(Duration::from_millis(
                    config.writer_heartbeat_ms.max(100),
                ))
                .await;
                continue;
            }
            breaker.record_failure();
            warn!(error = %err, "writer leadership acquisition failed; retrying");
            tokio::time::sleep(Duration::from_millis(config.retry_backoff_ms.max(100))).await;
            continue;
        }
        if let Some(owner) = repo.writer_owner_id() {
            info!(owner = %owner, "writer leadership acquired");
        }
        match run_writer(
            config,
            repo.clone(),
            metrics.clone(),
            breaker.clone(),
            writer_control.clone(),
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(err) if err.is_writer_leadership() => {
                warn!(error = %err, "writer leadership lost; re-entering election");
                tokio::time::sleep(Duration::from_millis(
                    config.writer_heartbeat_ms.max(100),
                ))
                .await;
            }
            Err(err) => {
                breaker.record_failure();
                warn!(error = %err, "single-writer connection failed; reconnecting");
                tokio::time::sleep(Duration::from_millis(config.retry_backoff_ms.max(100))).await;
            }
        }
    }
}

struct PendingDelivery {
    delivery: Delivery,
    parsed: Option<commands::ParsedCommand>,
    parse_error: Option<LedgerError>,
    started: Instant,
}

fn parse_pending_delivery(delivery: Delivery, metrics: &OperationalMetrics) -> PendingDelivery {
    let started = Instant::now();
    metrics.command_received();
    let replay = is_replay(&delivery);
    let (parsed, parse_error) = match commands::parse_command_with_replay(&delivery.data, replay) {
        Ok(parsed) => (Some(parsed), None),
        Err(err) => (None, Some(LedgerError::from(err))),
    };
    PendingDelivery {
        delivery,
        parsed,
        parse_error,
        started,
    }
}

async fn process_single_delivery(
    config: &Config,
    repo: &LedgerRepository,
    metrics: &OperationalMetrics,
    breaker: &CircuitBreaker,
    pending: PendingDelivery,
) -> Result<(), LedgerError> {
    let PendingDelivery {
        delivery,
        parsed,
        parse_error,
        started,
    } = pending;
    if let Some(err) = parse_error {
        metrics.invalid_payload();
        metrics.command_failed(started.elapsed(), true);
        warn!(error = %err, "invalid JSON payload: routing to DLQ");
        nack(&delivery, false).await?;
        return Ok(());
    }
    let parsed = parsed.expect("valid deliveries must have a parsed command");
    let command_id = parsed.envelope.command_id;
    let command_type = commands::command_type(&parsed.envelope.command);

    match repo.execute_command(&parsed).await {
        Ok(execution) => {
            breaker.record_success();
            metrics.command_succeeded(started.elapsed());
            log_execution(command_id, command_type, &execution);
            delivery.ack(BasicAckOptions::default()).await?;
            Ok(())
        }
        Err(err) if err.is_writer_leadership() => {
            warn!(error = %err, "writer leadership lost during command; requeueing");
            nack(&delivery, true).await?;
            Err(err)
        }
        Err(err) => {
            metrics.command_failed(started.elapsed(), err.is_permanent());
            if err.is_permanent() {
                warn!(error = %err, "permanent error: routing message to DLQ");
                nack(&delivery, false).await?;
                Ok(())
            } else {
                breaker.record_failure();
                let attempt = match repo.record_command_attempt(command_id, &err).await {
                    Ok(attempt) => attempt,
                    Err(record_err) if record_err.is_writer_leadership() => {
                        warn!(error = %record_err, "writer leadership lost while recording retry; requeueing");
                        nack(&delivery, true).await?;
                        return Err(record_err);
                    }
                    Err(record_err) => {
                        error!(error = %record_err, "failed to persist command retry attempt");
                        nack(&delivery, true).await?;
                        return Ok(());
                    }
                };
                if attempt > config.max_retries {
                    warn!(command_id = %command_id, attempt = attempt, "retry limit reached: routing to DLQ");
                    if let Err(clear_err) = repo.clear_command_attempt(command_id).await {
                        if clear_err.is_writer_leadership() {
                            warn!(error = %clear_err, "writer leadership lost while clearing retry; requeueing");
                            nack(&delivery, true).await?;
                            return Err(clear_err);
                        }
                        warn!(error = %clear_err, "failed to reset exhausted retry budget");
                    }
                    nack(&delivery, false).await?;
                    Ok(())
                } else {
                    error!(error = %err, attempt = attempt, "transient error: requeueing message for retry");
                    nack(&delivery, true).await?;
                    tokio::time::sleep(retry_backoff(config.retry_backoff_ms, attempt)).await;
                    Ok(())
                }
            }
        }
    }
}

async fn process_single_batch(
    config: &Config,
    repo: &LedgerRepository,
    metrics: &OperationalMetrics,
    breaker: &CircuitBreaker,
    writer_control: &WriterControl,
    batch: Vec<PendingDelivery>,
) -> Result<(), LedgerError> {
    let mut pending = batch.into_iter();
    while let Some(item) = pending.next() {
        if writer_control.is_paused() || breaker.is_open() {
            nack(&item.delivery, true).await?;
            for remaining in pending {
                nack(&remaining.delivery, true).await?;
            }
            return Ok(());
        }
        process_single_delivery(config, repo, metrics, breaker, item).await?;
    }
    Ok(())
}

async fn complete_batch_delivery(
    metrics: &OperationalMetrics,
    breaker: &CircuitBreaker,
    pending: PendingDelivery,
    result: Result<CommandExecution, LedgerError>,
) -> Result<(), LedgerError> {
    let PendingDelivery {
        delivery,
        parsed,
        parse_error: _,
        started,
    } = pending;
    let parsed = parsed.expect("batch deliveries must be parsed");
    let command_id = parsed.envelope.command_id;
    let command_type = commands::command_type(&parsed.envelope.command);
    match result {
        Ok(execution) => {
            breaker.record_success();
            metrics.command_succeeded(started.elapsed());
            log_execution(command_id, command_type, &execution);
            delivery.ack(BasicAckOptions::default()).await?;
            Ok(())
        }
        Err(err) if err.is_writer_leadership() => {
            warn!(error = %err, "writer leadership lost during batch command; requeueing");
            nack(&delivery, true).await?;
            Err(err)
        }
        Err(err) if err.is_permanent() => {
            metrics.command_failed(started.elapsed(), true);
            warn!(error = %err, "permanent error: routing message to DLQ");
            nack(&delivery, false).await?;
            Ok(())
        }
        Err(err) => {
            nack(&delivery, true).await?;
            Err(err)
        }
    }
}

async fn run_writer(
    config: &Config,
    repo: LedgerRepository,
    metrics: Arc<OperationalMetrics>,
    breaker: CircuitBreaker,
    writer_control: WriterControl,
) -> Result<(), LedgerError> {
    let conn = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel: Channel = conn.create_channel().await?;
    setup_topology(&channel, config).await?;

    let prefetch = config.prefetch_count.max(1) as usize;
    channel
        .basic_qos(prefetch as u16, BasicQosOptions::default())
        .await?;
    let consumer_tag = repo
        .writer_owner_id()
        .map(|owner| format!("ledger-single-writer:{owner}"))
        .unwrap_or_else(|| "ledger-single-writer".into());
    let mut consumer = channel
        .basic_consume(
            &config.queue_name,
            &consumer_tag,
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;

    info!(
        queue = %config.queue_name,
        prefetch = prefetch,
        "single-writer consumer started"
    );

    let batch_size = prefetch.min(1_000);
    let batch_timeout = Duration::from_millis(config.consumer_batch_timeout_ms.max(1));
    let heartbeat_interval = Duration::from_millis(config.writer_heartbeat_ms.max(100));
    let mut last_heartbeat = Instant::now();

    loop {
        if last_heartbeat.elapsed() >= heartbeat_interval {
            repo.acquire_writer_leadership().await?;
            last_heartbeat = Instant::now();
        }
        if writer_control.is_paused() {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        if breaker.is_open() {
            let snapshot = breaker.snapshot();
            warn!(
                retry_after_ms = snapshot.retry_after_ms,
                "circuit breaker is open"
            );
            tokio::time::sleep(Duration::from_millis(snapshot.retry_after_ms.max(100))).await;
            continue;
        }

        let first = match tokio::time::timeout(heartbeat_interval, consumer.next()).await {
            Err(_) => {
                repo.acquire_writer_leadership().await?;
                last_heartbeat = Instant::now();
                continue;
            }
            Ok(Some(Ok(delivery))) => delivery,
            Ok(Some(Err(err))) => {
                breaker.record_failure();
                error!(error = %err, "failed to receive delivery from RabbitMQ");
                continue;
            }
            Ok(None) => {
                return Err(LedgerError::Transient("RabbitMQ consumer stopped".into()));
            }
        };
        let fetch_started = Instant::now();
        let first = parse_pending_delivery(first, &metrics);
        let mut batch = vec![first];

        while batch.len() < batch_size {
            if writer_control.is_paused() || breaker.is_open() {
                break;
            }
            match tokio::time::timeout(batch_timeout, consumer.next()).await {
                Err(_) => break,
                Ok(Some(Ok(delivery))) => {
                    batch.push(parse_pending_delivery(delivery, &metrics));
                }
                Ok(Some(Err(err))) => {
                    breaker.record_failure();
                    error!(error = %err, "failed to receive delivery from RabbitMQ");
                    break;
                }
                Ok(None) => {
                    for pending in &batch {
                        nack(&pending.delivery, true).await?;
                    }
                    return Err(LedgerError::Transient("RabbitMQ consumer stopped".into()));
                }
            }
        }
        let fetch_ms = fetch_started.elapsed().as_secs_f64() * 1000.0;

        if writer_control.is_paused() || breaker.is_open() {
            for pending in &batch {
                nack(&pending.delivery, true).await?;
            }
            continue;
        }

        let can_batch = batch.len() > 1
            && batch.iter().all(|pending| {
                matches!(
                    &pending.parsed,
                    Some(parsed)
                        if matches!(&parsed.envelope.command, LedgerCommand::PostTransaction(_))
                )
            });
        if !can_batch {
            let batch_len = batch.len();
            let exec_started = Instant::now();
            process_single_batch(
                config,
                &repo,
                &metrics,
                &breaker,
                &writer_control,
                batch,
            )
            .await?;
            info!(
                target: "ledger_core::queue::phase_metrics",
                batch_len,
                batched = false,
                fetch_ms = %format!("{fetch_ms:.3}"),
                exec_ms = %format!("{:.3}", exec_started.elapsed().as_secs_f64() * 1000.0),
                "consumer batch finished"
            );
            continue;
        }

        let batch_len = batch.len();
        let parsed_commands: Vec<commands::ParsedCommand> = batch
            .iter()
            .map(|pending| {
                pending
                    .parsed
                    .clone()
                    .expect("batch deliveries must be parsed")
            })
            .collect();
        let db_started = Instant::now();
        match repo.execute_post_transaction_batch(&parsed_commands).await {
            Ok(results) => {
                let db_ms = db_started.elapsed().as_secs_f64() * 1000.0;
                if results.len() != batch.len() {
                    for pending in &batch {
                        nack(&pending.delivery, true).await?;
                    }
                    return Err(LedgerError::Transient("batch result count mismatch".into()));
                }
                let ack_started = Instant::now();
                if results.iter().all(|result| result.is_ok()) {
                    let mut last_delivery = None;
                    for (pending, result) in batch.into_iter().zip(results) {
                        let execution = result.expect("checked all Ok");
                        let PendingDelivery {
                            delivery,
                            parsed,
                            parse_error: _,
                            started,
                        } = pending;
                        let parsed = parsed.expect("batch deliveries must be parsed");
                        let command_id = parsed.envelope.command_id;
                        let command_type = commands::command_type(&parsed.envelope.command);
                        breaker.record_success();
                        metrics.command_succeeded(started.elapsed());
                        log_execution(command_id, command_type, &execution);
                        last_delivery = Some(delivery);
                    }
                    if let Some(delivery) = last_delivery {
                        delivery
                            .ack(BasicAckOptions { multiple: true })
                            .await?;
                    }
                } else {
                    for (pending, result) in batch.into_iter().zip(results) {
                        complete_batch_delivery(&metrics, &breaker, pending, result).await?;
                    }
                }
                let ack_ms = ack_started.elapsed().as_secs_f64() * 1000.0;
                info!(
                    target: "ledger_core::queue::phase_metrics",
                    batch_len,
                    batched = true,
                    fetch_ms = %format!("{fetch_ms:.3}"),
                    db_ms = %format!("{db_ms:.3}"),
                    ack_ms = %format!("{ack_ms:.3}"),
                    "consumer batch finished"
                );
            }
            Err(err) if err.is_writer_leadership() => {
                for pending in &batch {
                    nack(&pending.delivery, true).await?;
                }
                return Err(err);
            }
            Err(err) => {
                warn!(error = %err, "batched execution failed; falling back to single-command processing");
                process_single_batch(
                    config,
                    &repo,
                    &metrics,
                    &breaker,
                    &writer_control,
                    batch,
                )
                .await?;
            }
        }
    }
}

fn is_replay(delivery: &Delivery) -> bool {
    matches!(
        delivery
            .properties
            .headers()
            .as_ref()
            .and_then(|headers| headers.inner().get("x-ledger-replay")),
        Some(AMQPValue::Boolean(true))
    )
}

fn log_execution(command_id: Uuid, command_type: &str, execution: &CommandExecution) {
    match &execution.outcome {
        CommandOutcome::Id(id) => info!(
            command_id = %command_id,
            command_type,
            id = %id,
            replayed = execution.replayed,
            "command completed"
        ),
        CommandOutcome::Posted(posted) => info!(
            command_id = %command_id,
            command_type,
            tx_id = %posted.transaction_id,
            idempotency_key = %posted.idempotency_key,
            entries = posted.entry_count,
            replayed = execution.replayed,
            "transaction committed"
        ),
        CommandOutcome::Unit => info!(
            command_id = %command_id,
            command_type,
            replayed = execution.replayed,
            "command completed"
        ),
    }
}

fn retry_backoff(base_ms: u64, attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(6);
    let multiplier = 1u64.checked_shl(exponent).unwrap_or(64);
    Duration::from_millis(base_ms.saturating_mul(multiplier).min(30_000))
}

async fn nack(delivery: &Delivery, requeue: bool) -> Result<(), LedgerError> {
    delivery
        .nack(BasicNackOptions {
            requeue,
            ..Default::default()
        })
        .await?;
    Ok(())
}

pub async fn setup_topology(channel: &Channel, config: &Config) -> Result<(), lapin::Error> {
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
