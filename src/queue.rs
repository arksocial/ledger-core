use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_lite::StreamExt;
use lapin::{
    message::Delivery,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions, BasicQosOptions,
        ConfirmSelectOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
    Channel, Connection, ConnectionProperties, ExchangeKind,
};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::commands::{self, CommandExecution, CommandOutcome};
use crate::config::Config;
use crate::db::{LedgerRepository, SequenceOutcome};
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
        let result = if config.sequencing_enabled {
            run_sequenced_writer(
                config,
                repo.clone(),
                metrics.clone(),
                breaker.clone(),
                writer_control.clone(),
            )
            .await
        } else {
            run_writer(
                config,
                repo.clone(),
                metrics.clone(),
                breaker.clone(),
                writer_control.clone(),
            )
            .await
        };
        match result {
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

struct SequencedDelivery {
    pending: PendingDelivery,
    sequence: i64,
    bytes: usize,
}

struct SequencedBuffer {
    items: BTreeMap<i64, SequencedDelivery>,
    bytes: usize,
    max_count: usize,
    publisher: Channel,
}

fn sequence_header(delivery: &Delivery) -> Result<i64, LedgerError> {
    let headers = delivery.properties.headers();
    let value = headers
        .as_ref()
        .and_then(|headers| headers.inner().get("x-ledger-sequence"))
        .ok_or_else(|| {
            LedgerError::Validation("missing x-ledger-sequence header".into())
        })?;
    let text = match value {
        AMQPValue::LongString(value) => std::str::from_utf8(value.as_bytes())
            .map_err(|err| LedgerError::Validation(format!("invalid sequence header: {err}")))?,
        AMQPValue::ShortString(value) => value.as_str(),
        _ => {
            return Err(LedgerError::Validation(
                "x-ledger-sequence must be a decimal string".into(),
            ))
        }
    };
    let sequence = text.parse::<i64>().map_err(|err| {
        LedgerError::Validation(format!("invalid x-ledger-sequence header: {err}"))
    })?;
    if sequence <= 0 {
        return Err(LedgerError::Validation(
            "x-ledger-sequence must be positive".into(),
        ));
    }
    Ok(sequence)
}

fn parse_sequenced_delivery(
    delivery: Delivery,
    metrics: &OperationalMetrics,
    sequence: i64,
) -> SequencedDelivery {
    let bytes = delivery.data.len();
    let mut pending = parse_pending_delivery(delivery, metrics);
    if let Some(parsed) = pending.parsed.as_mut() {
        parsed.sequence = Some(sequence);
    }
    SequencedDelivery {
        pending,
        sequence,
        bytes,
    }
}

async fn requeue_sequenced_buffer(
    buffer: &mut SequencedBuffer,
) -> Result<(), LedgerError> {
    let pending = std::mem::take(&mut buffer.items);
    buffer.bytes = 0;
    for (_, item) in pending {
        nack(&item.pending.delivery, true).await?;
    }
    Ok(())
}

async fn process_sequenced_delivery(
    config: &Config,
    repo: &LedgerRepository,
    metrics: &OperationalMetrics,
    breaker: &CircuitBreaker,
    item: SequencedDelivery,
) -> Result<(), LedgerError> {
    let SequencedDelivery { pending, sequence, .. } = item;
    let PendingDelivery {
        delivery,
        parsed,
        parse_error,
        started,
    } = pending;
    if let Some(err) = parse_error {
        metrics.invalid_payload();
        metrics.command_failed(started.elapsed(), true);
        if let Err(resolve_err) = repo
            .resolve_invalid_sequence(sequence, &delivery.data, &err.to_string())
            .await
        {
            nack(&delivery, true).await?;
            return Err(resolve_err);
        }
        warn!(error = %err, sequence, "invalid payload: recorded sequence resolution");
        nack(&delivery, false).await?;
        return Ok(());
    }
    let parsed = parsed.expect("valid sequenced deliveries must have a parsed command");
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
            warn!(error = %err, sequence, "writer leadership lost during sequenced command");
            nack(&delivery, true).await?;
            Err(err)
        }
        Err(err) if err.is_permanent() => {
            metrics.command_failed(started.elapsed(), true);
            warn!(error = %err, sequence, "permanent error: recording sequence outcome and routing to DLQ");
            nack(&delivery, false).await?;
            Ok(())
        }
        Err(err) => {
            metrics.command_failed(started.elapsed(), false);
            breaker.record_failure();
            let attempt = match repo.record_command_attempt(command_id, &err).await {
                Ok(attempt) => attempt,
                Err(record_err) if record_err.is_writer_leadership() => {
                    nack(&delivery, true).await?;
                    return Err(record_err);
                }
                Err(record_err) => {
                    nack(&delivery, true).await?;
                    return Err(record_err);
                }
            };
            if attempt > config.max_retries {
                repo.mark_sequence_pending(sequence, command_id, &err.to_string())
                    .await?;
                warn!(command_id = %command_id, sequence, attempt, "retry limit reached: blocking sequence for operator resolution");
                nack(&delivery, false).await?;
                Ok(())
            } else {
                nack(&delivery, true).await?;
                tokio::time::sleep(retry_backoff(config.retry_backoff_ms, attempt)).await;
                Ok(())
            }
        }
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

    loop {
        repo.acquire_writer_leadership().await?;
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

        let first = match tokio::time::timeout(
            Duration::from_millis(config.writer_heartbeat_ms.max(1)),
            consumer.next(),
        )
        .await
        {
            Err(_) => {
                repo.acquire_writer_leadership().await?;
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
            process_single_batch(
                config,
                &repo,
                &metrics,
                &breaker,
                &writer_control,
                batch,
            )
            .await?;
            continue;
        }

        let parsed_commands: Vec<commands::ParsedCommand> = batch
            .iter()
            .map(|pending| {
                pending
                    .parsed
                    .clone()
                    .expect("batch deliveries must be parsed")
            })
            .collect();
        match repo.execute_post_transaction_batch(&parsed_commands).await {
            Ok(results) => {
                if results.len() != batch.len() {
                    for pending in &batch {
                        nack(&pending.delivery, true).await?;
                    }
                    return Err(LedgerError::Transient("batch result count mismatch".into()));
                }
                for (pending, result) in batch.into_iter().zip(results) {
                    complete_batch_delivery(&metrics, &breaker, pending, result).await?;
                }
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

async fn republish_to_tail(
    config: &Config,
    publisher: &Channel,
    item: &SequencedDelivery,
) -> Result<(), LedgerError> {
    let confirmation = publisher
        .basic_publish(
            &config.exchange_name,
            &config.queue_name,
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            &item.pending.delivery.data,
            item.pending.delivery.properties.clone(),
        )
        .await?;
    let confirmation = tokio::time::timeout(
        Duration::from_millis(config.relay_confirm_timeout_ms.max(1)),
        confirmation,
    )
    .await
    .map_err(|_| LedgerError::Transient("sequenced republish confirmation timed out".into()))??;
    if !confirmation.is_ack() || confirmation.take_message().is_some() {
        return Err(LedgerError::Transient(
            "sequenced republish was not confirmed as routed".into(),
        ));
    }
    item
        .pending
        .delivery
        .ack(BasicAckOptions::default())
        .await?;
    Ok(())
}

async fn drain_late_sequenced_deliveries(
    config: &Config,
    repo: &LedgerRepository,
    metrics: &OperationalMetrics,
    breaker: &CircuitBreaker,
    next_sequence: i64,
    buffer: &mut SequencedBuffer,
) -> Result<(), LedgerError> {
    let late_sequences: Vec<i64> = buffer
        .items
        .range(..next_sequence)
        .map(|(sequence, _)| *sequence)
        .collect();
    for sequence in late_sequences {
        if let Some(item) = buffer.items.remove(&sequence) {
            buffer.bytes = buffer.bytes.saturating_sub(item.bytes);
            route_sequenced_delivery(
                config,
                repo,
                metrics,
                breaker,
                item,
                next_sequence,
                buffer,
            )
            .await?;
        }
    }
    Ok(())
}

async fn run_sequenced_writer(
    config: &Config,
    repo: LedgerRepository,
    metrics: Arc<OperationalMetrics>,
    breaker: CircuitBreaker,
    writer_control: WriterControl,
) -> Result<(), LedgerError> {
    let conn = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel: Channel = conn.create_channel().await?;
    setup_topology(&channel, config).await?;
    let configured_prefetch = config.prefetch_count.max(1) as usize;
    let buffer_limit = config
        .sequence_buffer_max_count
        .max(1)
        .min(u16::MAX as usize - 1);
    let prefetch = configured_prefetch
        .max(buffer_limit + 1)
        .min(u16::MAX as usize);
    let buffer_limit = buffer_limit.min(prefetch - 1);
    channel
        .basic_qos(prefetch as u16, BasicQosOptions::default())
        .await?;
    let publisher = conn.create_channel().await?;
    publisher
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    let consumer_tag = repo
        .writer_owner_id()
        .map(|owner| format!("ledger-sequenced-writer:{owner}"))
        .unwrap_or_else(|| "ledger-sequenced-writer".into());
    let mut consumer = channel
        .basic_consume(
            &config.queue_name,
            &consumer_tag,
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;
    let mut buffer = SequencedBuffer {
        items: BTreeMap::new(),
        bytes: 0,
        max_count: buffer_limit,
        publisher,
    };
    info!(
        queue = %config.queue_name,
        prefetch = prefetch,
        buffer_limit = buffer_limit,
        "sequenced single-writer consumer started"
    );

    loop {
        repo.acquire_writer_leadership().await?;
        if writer_control.is_paused() || breaker.is_open() {
            requeue_sequenced_buffer(&mut buffer).await?;
            if writer_control.is_paused() {
                tokio::time::sleep(Duration::from_secs(1)).await;
            } else {
                let snapshot = breaker.snapshot();
                tokio::time::sleep(Duration::from_millis(snapshot.retry_after_ms.max(100))).await;
            }
            continue;
        }

        repo.advance_resolved_sequences().await?;
        let next_sequence = repo.consumer_next_sequence().await?;
        drain_late_sequenced_deliveries(
            config,
            &repo,
            &metrics,
            &breaker,
            next_sequence,
            &mut buffer,
        )
        .await?;
        if let Some(outcome) = repo.sequence_outcome(next_sequence).await? {
            if outcome.status.as_deref() == Some("pending") {
                if let Some(item) = buffer.items.remove(&next_sequence) {
                    buffer.bytes = buffer.bytes.saturating_sub(item.bytes);
                    nack(&item.pending.delivery, false).await?;
                }
                tokio::time::sleep(Duration::from_millis(config.retry_backoff_ms.max(100))).await;
                continue;
            }
        }
        if let Some(item) = buffer.items.remove(&next_sequence) {
            buffer.bytes = buffer.bytes.saturating_sub(item.bytes);
            route_sequenced_delivery(
                config,
                &repo,
                &metrics,
                &breaker,
                item,
                next_sequence,
                &mut buffer,
            )
            .await?;
            continue;
        }

        let delivery = match tokio::time::timeout(
            Duration::from_millis(config.writer_heartbeat_ms.max(1)),
            consumer.next(),
        )
        .await
        {
            Err(_) => continue,
            Ok(Some(Ok(delivery))) => delivery,
            Ok(Some(Err(err))) => {
                breaker.record_failure();
                error!(error = %err, "failed to receive sequenced delivery from RabbitMQ");
                continue;
            }
            Ok(None) => {
                return Err(LedgerError::Transient(
                    "RabbitMQ sequenced consumer stopped".into(),
                ))
            }
        };
        let sequence = match sequence_header(&delivery) {
            Ok(sequence) => sequence,
            Err(err) => {
                metrics.command_received();
                metrics.invalid_payload();
                metrics.command_failed(Duration::ZERO, true);
                warn!(error = %err, "invalid sequence metadata: routing to DLQ");
                nack(&delivery, false).await?;
                continue;
            }
        };
        let item = parse_sequenced_delivery(delivery, &metrics, sequence);
        let next_sequence = repo.consumer_next_sequence().await?;
        route_sequenced_delivery(
            config,
            &repo,
            &metrics,
            &breaker,
            item,
            next_sequence,
            &mut buffer,
        )
        .await?;
    }
}

async fn delivery_matches_outcome(
    repo: &LedgerRepository,
    sequence: i64,
    pending: &PendingDelivery,
    outcome: &SequenceOutcome,
) -> Result<bool, LedgerError> {
    if let Some(parsed) = &pending.parsed {
        return Ok(outcome.command_id == parsed.envelope.command_id
            && outcome.payload_hash == parsed.payload_hash);
    }
    if pending.parse_error.is_some() {
        return repo
            .sequence_payload_matches(sequence, &pending.delivery.data)
            .await;
    }
    Ok(false)
}

async fn route_sequenced_delivery(
    config: &Config,
    repo: &LedgerRepository,
    metrics: &OperationalMetrics,
    breaker: &CircuitBreaker,
    item: SequencedDelivery,
    next_sequence: i64,
    buffer: &mut SequencedBuffer,
) -> Result<(), LedgerError> {
    let sequence = item.sequence;
    if sequence < next_sequence {
        let outcome = repo.sequence_outcome(sequence).await?;
        if let Some(outcome) = outcome {
            if matches!(outcome.status.as_deref(), Some("succeeded" | "failed_permanent"))
                && delivery_matches_outcome(repo, sequence, &item.pending, &outcome).await?
            {
                return item
                    .pending
                    .delivery
                    .ack(BasicAckOptions::default())
                    .await
                    .map_err(Into::into);
            }
        }
        warn!(sequence, "late delivery does not match a durable terminal outcome");
        return nack(&item.pending.delivery, false).await;
    }

    if sequence > next_sequence {
        let outcome = repo.sequence_outcome(sequence).await?;
        let Some(outcome) = outcome else {
            warn!(sequence, "future delivery has no outbox row");
            return nack(&item.pending.delivery, false).await;
        };
        if !delivery_matches_outcome(repo, sequence, &item.pending, &outcome).await? {
            warn!(sequence, "future delivery does not match the outbox identity");
            return nack(&item.pending.delivery, false).await;
        }
        match outcome.status.as_deref() {
            Some("pending") => {
                warn!(sequence, "future sequence has a pending resolution");
                return nack(&item.pending.delivery, false).await;
            }
            Some("succeeded" | "failed_permanent") => {
                return item
                    .pending
                    .delivery
                    .ack(BasicAckOptions::default())
                    .await
                    .map_err(Into::into);
            }
            Some("replay_requested") if !is_replay(&item.pending.delivery) => {
                return nack(&item.pending.delivery, false).await;
            }
            _ => {}
        }
        if buffer.items.contains_key(&sequence) {
            return item
                .pending
                .delivery
                .ack(BasicAckOptions::default())
                .await
                .map_err(Into::into);
        }
        if buffer.items.len() >= buffer.max_count
            || buffer.bytes.saturating_add(item.bytes) > config.sequence_buffer_max_bytes.max(1)
        {
            republish_to_tail(config, &buffer.publisher, &item).await?;
            tokio::time::sleep(retry_backoff(config.retry_backoff_ms, 1)).await;
            return Ok(());
        }
        buffer.bytes = buffer.bytes.saturating_add(item.bytes);
        buffer.items.insert(sequence, item);
        return Ok(());
    }

    let outcome = repo.sequence_outcome(sequence).await?;
    if let Some(outcome) = outcome {
        match outcome.status.as_deref() {
            Some("pending") => {
                warn!(sequence, "sequence has a pending resolution; routing delivery to DLQ");
                return nack(&item.pending.delivery, false).await;
            }
            Some("succeeded" | "failed_permanent") => {
                if delivery_matches_outcome(repo, sequence, &item.pending, &outcome).await? {
                    return item
                        .pending
                        .delivery
                        .ack(BasicAckOptions::default())
                        .await
                        .map_err(Into::into);
                }
                return nack(&item.pending.delivery, false).await;
            }
            Some("replay_requested") if !is_replay(&item.pending.delivery) => {
                return nack(&item.pending.delivery, false).await;
            }
            _ => {}
        }
    }
    process_sequenced_delivery(config, repo, metrics, breaker, item).await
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
