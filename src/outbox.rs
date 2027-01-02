use std::collections::VecDeque;
use std::fmt;
use std::time::{Duration, Instant};

use anyhow::Context;
use lapin::{
    options::{BasicPublishOptions, ConfirmSelectOptions},
    BasicProperties, Channel, Connection, ConnectionProperties,
};
use sqlx::{Connection as _, PgConnection};
use tracing::{info, warn};
use uuid::Uuid;

use crate::config::Config;
use crate::db::{DomainEventRecord, LedgerRepository, OutboxRecord};
use crate::queue::setup_topology;
use crate::resilience::CircuitBreaker;

const RELAY_LATENCY_SAMPLES: usize = 4_096;
const RELAY_METRICS_LOG_INTERVAL: Duration = Duration::from_secs(5);
const RELAY_LEADERSHIP_LOCK_KEY: i64 = 0x4c45_4447_4552_5f01;
const DOMAIN_EVENT_RELAY_LEADERSHIP_LOCK_KEY: i64 = 0x4c45_4447_4552_5f02;

async fn try_acquire_guard(
    database_url: &str,
    lock_key: i64,
) -> anyhow::Result<Option<PgConnection>> {
    let mut connection = PgConnection::connect(database_url).await?;
    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(lock_key)
        .fetch_one(&mut connection)
        .await?;
    if acquired {
        Ok(Some(connection))
    } else {
        Ok(None)
    }
}

pub async fn try_acquire_relay_guard(database_url: &str) -> anyhow::Result<Option<PgConnection>> {
    try_acquire_guard(database_url, RELAY_LEADERSHIP_LOCK_KEY).await
}

async fn try_acquire_domain_event_relay_guard(
    database_url: &str,
) -> anyhow::Result<Option<PgConnection>> {
    try_acquire_guard(database_url, DOMAIN_EVENT_RELAY_LEADERSHIP_LOCK_KEY).await
}

#[derive(Default)]
struct PhaseLatency {
    samples: VecDeque<u64>,
}

struct PhaseSnapshot {
    count: usize,
    average_ms: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
}

impl PhaseLatency {
    fn record(&mut self, started: Option<Instant>) {
        if let Some(started) = started {
            self.record_duration(started.elapsed());
        }
    }

    fn record_duration(&mut self, elapsed: Duration) {
        let micros = elapsed.as_micros().min(u64::MAX as u128) as u64;
        if self.samples.len() == RELAY_LATENCY_SAMPLES {
            self.samples.pop_front();
        }
        self.samples.push_back(micros);
    }

    fn snapshot(&self) -> PhaseSnapshot {
        let mut samples: Vec<u64> = self.samples.iter().copied().collect();
        samples.sort_unstable();
        let count = samples.len();
        if count == 0 {
            return PhaseSnapshot {
                count: 0,
                average_ms: 0.0,
                p50_ms: 0.0,
                p95_ms: 0.0,
                p99_ms: 0.0,
                max_ms: 0.0,
            };
        }
        let total_micros = samples
            .iter()
            .fold(0.0, |total, sample| total + *sample as f64);
        PhaseSnapshot {
            count,
            average_ms: total_micros / count as f64 / 1_000.0,
            p50_ms: percentile(&samples, 0.50),
            p95_ms: percentile(&samples, 0.95),
            p99_ms: percentile(&samples, 0.99),
            max_ms: samples[count - 1] as f64 / 1_000.0,
        }
    }
}

fn percentile(samples: &[u64], percentile: f64) -> f64 {
    let index = ((samples.len() - 1) as f64 * percentile).round() as usize;
    samples[index] as f64 / 1_000.0
}

impl fmt::Display for PhaseSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "count={} average_ms={:.3} p50_ms={:.3} p95_ms={:.3} p99_ms={:.3} max_ms={:.3}",
            self.count, self.average_ms, self.p50_ms, self.p95_ms, self.p99_ms, self.max_ms
        )
    }
}

struct RelayPhaseMetrics {
    enabled: bool,
    fetch: PhaseLatency,
    publish: PhaseLatency,
    confirm: PhaseLatency,
    mark_sent: PhaseLatency,
    poll_sleep: PhaseLatency,
    records: u64,
    last_log: Instant,
}

impl RelayPhaseMetrics {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            fetch: PhaseLatency::default(),
            publish: PhaseLatency::default(),
            confirm: PhaseLatency::default(),
            mark_sent: PhaseLatency::default(),
            poll_sleep: PhaseLatency::default(),
            records: 0,
            last_log: Instant::now(),
        }
    }

    fn start(&self) -> Option<Instant> {
        if self.enabled {
            Some(Instant::now())
        } else {
            None
        }
    }

    fn maybe_log(&mut self) {
        if !self.enabled || self.last_log.elapsed() < RELAY_METRICS_LOG_INTERVAL {
            return;
        }
        let fetch = self.fetch.snapshot();
        let publish = self.publish.snapshot();
        let confirm = self.confirm.snapshot();
        let mark_sent = self.mark_sent.snapshot();
        let poll_sleep = self.poll_sleep.snapshot();
        info!(
            target: "ledger_core::outbox::phase_metrics",
            records = self.records,
            fetch = %fetch,
            publish = %publish,
            confirm = %confirm,
            mark_sent = %mark_sent,
            poll_sleep = %poll_sleep,
            "outbox relay phase latency over recent samples"
        );
        self.last_log = Instant::now();
    }
}

async fn sleep_with_metrics(duration: Duration, metrics: &mut RelayPhaseMetrics) {
    let started = metrics.start();
    tokio::time::sleep(duration).await;
    metrics.poll_sleep.record(started);
    metrics.maybe_log();
}

async fn flush_confirmed(
    repo: &LedgerRepository,
    confirmed: &mut Vec<Uuid>,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    if confirmed.is_empty() {
        return Ok(());
    }
    let started = phase_metrics.start();
    let result = repo.mark_outbox_sent_batch(confirmed).await;
    phase_metrics.mark_sent.record(started);
    result?;
    phase_metrics.records = phase_metrics
        .records
        .saturating_add(u64::try_from(confirmed.len()).unwrap_or(u64::MAX));
    confirmed.clear();
    phase_metrics.maybe_log();
    Ok(())
}

async fn publish_without_confirm(
    config: &Config,
    channel: &Channel,
    record: &OutboxRecord,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<lapin::publisher_confirm::PublisherConfirm> {
    let payload = record.payload.as_bytes();
    let publish_started = phase_metrics.start();
    let publish_result = channel
        .basic_publish(
            &config.exchange_name,
            &config.queue_name,
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            payload,
            BasicProperties::default().with_delivery_mode(2),
        )
        .await;
    phase_metrics.publish.record(publish_started);
    Ok(publish_result?)
}

async fn await_confirm(
    confirmation: lapin::publisher_confirm::PublisherConfirm,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    let confirm_started = phase_metrics.start();
    let confirmation_result = confirmation.await;
    phase_metrics.confirm.record(confirm_started);
    let confirmation = confirmation_result?;
    let acknowledged = confirmation.is_ack();
    let returned = confirmation.take_message();
    if !acknowledged || returned.is_some() {
        return Err(anyhow::anyhow!(
            "outbox publish was not confirmed as routed"
        ));
    }
    Ok(())
}

async fn drain_in_flight(
    repo: &LedgerRepository,
    in_flight: &mut Vec<(Uuid, lapin::publisher_confirm::PublisherConfirm)>,
    confirmed: &mut Vec<Uuid>,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    for (command_id, confirmation) in in_flight.drain(..) {
        if let Err(err) = await_confirm(confirmation, phase_metrics).await {
            flush_confirmed(repo, confirmed, phase_metrics)
                .await
                .with_context(|| {
                    format!("failed to flush confirmed outbox records after: {err}")
                })?;
            return Err(err);
        }
        confirmed.push(command_id);
    }
    Ok(())
}

async fn writer_paused(repo: &LedgerRepository, breaker: &CircuitBreaker) -> bool {
    match repo.writer_paused().await {
        Ok(paused) => paused,
        Err(err) => {
            breaker.record_failure();
            warn!(error = %err, "failed to read writer failsafe state; pausing relay");
            true
        }
    }
}

pub async fn run_relay(
    config: Config,
    repo: LedgerRepository,
    breaker: CircuitBreaker,
) {
    let mut phase_metrics = RelayPhaseMetrics::new(config.relay_phase_metrics);
    let mut standby_logged = false;
    loop {
        if writer_paused(&repo, &breaker).await || breaker.is_open() {
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                &mut phase_metrics,
            )
            .await;
            continue;
        }
        let guard = match try_acquire_relay_guard(&config.database_url).await {
            Ok(Some(guard)) => {
                standby_logged = false;
                guard
            }
            Ok(None) => {
                if !standby_logged {
                    info!("outbox relay standby: another relay instance holds the leadership lock");
                    standby_logged = true;
                }
                sleep_with_metrics(
                    Duration::from_millis(config.outbox_poll_ms.max(10)),
                    &mut phase_metrics,
                )
                .await;
                continue;
            }
            Err(err) => {
                breaker.record_failure();
                warn!(error = %err, "failed to acquire relay leadership lock; retrying");
                sleep_with_metrics(
                    Duration::from_millis(config.outbox_poll_ms.max(10)),
                    &mut phase_metrics,
                )
                .await;
                continue;
            }
        };
        let result = run_connection(&config, &repo, &breaker, &mut phase_metrics).await;
        drop(guard);
        if let Err(err) = result {
            breaker.record_failure();
            warn!(error = %err, "outbox relay disconnected; retrying");
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                &mut phase_metrics,
            )
            .await;
        }
    }
}

pub async fn run_domain_event_relay(
    config: Config,
    repo: LedgerRepository,
    breaker: CircuitBreaker,
) {
    let mut phase_metrics = RelayPhaseMetrics::new(config.relay_phase_metrics);
    let mut standby_logged = false;
    loop {
        if writer_paused(&repo, &breaker).await || breaker.is_open() {
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                &mut phase_metrics,
            )
            .await;
            continue;
        }
        let guard = match try_acquire_domain_event_relay_guard(&config.database_url).await {
            Ok(Some(guard)) => {
                standby_logged = false;
                guard
            }
            Ok(None) => {
                if !standby_logged {
                    info!("domain event outbox relay standby: another relay instance holds the leadership lock");
                    standby_logged = true;
                }
                sleep_with_metrics(
                    Duration::from_millis(config.outbox_poll_ms.max(10)),
                    &mut phase_metrics,
                )
                .await;
                continue;
            }
            Err(err) => {
                breaker.record_failure();
                warn!(error = %err, "failed to acquire domain event relay leadership lock; retrying");
                sleep_with_metrics(
                    Duration::from_millis(config.outbox_poll_ms.max(10)),
                    &mut phase_metrics,
                )
                .await;
                continue;
            }
        };
        let result =
            run_domain_event_connection(&config, &repo, &breaker, &mut phase_metrics).await;
        drop(guard);
        if let Err(err) = result {
            breaker.record_failure();
            warn!(error = %err, "domain event outbox relay disconnected; retrying");
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                &mut phase_metrics,
            )
            .await;
        }
    }
}

async fn run_domain_event_connection(
    config: &Config,
    repo: &LedgerRepository,
    breaker: &CircuitBreaker,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    setup_topology(&channel, config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    info!("domain event outbox relay connected");

    loop {
        if writer_paused(repo, breaker).await || breaker.is_open() {
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                phase_metrics,
            )
            .await;
            continue;
        }
        let fetch_started = phase_metrics.start();
        let records_result = repo.pending_domain_events(config.outbox_batch_size).await;
        phase_metrics.fetch.record(fetch_started);
        let records = match records_result {
            Ok(records) => records,
            Err(err) => {
                breaker.record_failure();
                warn!(error = %err, "failed to read domain event outbox; retrying");
                sleep_with_metrics(
                    Duration::from_millis(config.outbox_poll_ms.max(10)),
                    phase_metrics,
                )
                .await;
                continue;
            }
        };
        if records.is_empty() {
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                phase_metrics,
            )
            .await;
            continue;
        }

        let confirm_window = config.outbox_confirm_window.max(1);
        let mut in_flight: Vec<(Uuid, lapin::publisher_confirm::PublisherConfirm)> =
            Vec::with_capacity(confirm_window);
        let mut confirmed = Vec::with_capacity(records.len());
        for record in records {
            if writer_paused(repo, breaker).await || breaker.is_open() {
                break;
            }
            let event_id = record.event_id;
            match publish_domain_event_without_confirm(config, &channel, &record, phase_metrics)
                .await
            {
                Ok(confirmation) => {
                    in_flight.push((event_id, confirmation));
                    if in_flight.len() >= confirm_window {
                        drain_domain_events_in_flight(
                            repo,
                            &mut in_flight,
                            &mut confirmed,
                            phase_metrics,
                        )
                        .await?;
                    }
                }
                Err(err) => {
                    drain_domain_events_in_flight(
                        repo,
                        &mut in_flight,
                        &mut confirmed,
                        phase_metrics,
                    )
                    .await
                    .with_context(|| {
                        format!("failed to drain in-flight domain event confirms after: {err}")
                    })?;
                    flush_domain_events_confirmed(repo, &mut confirmed, phase_metrics)
                        .await
                        .with_context(|| {
                            format!("failed to flush confirmed domain events after: {err}")
                        })?;
                    return Err(err);
                }
            }
        }
        drain_domain_events_in_flight(repo, &mut in_flight, &mut confirmed, phase_metrics).await?;
        flush_domain_events_confirmed(repo, &mut confirmed, phase_metrics).await?;
        phase_metrics.maybe_log();
    }
}

async fn publish_domain_event_without_confirm(
    config: &Config,
    channel: &Channel,
    record: &DomainEventRecord,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<lapin::publisher_confirm::PublisherConfirm> {
    let payload: serde_json::Value = serde_json::from_str(&record.payload)?;
    let envelope = serde_json::json!({
        "event_id": record.event_id,
        "event_type": record.event_type,
        "aggregate_type": record.aggregate_type,
        "aggregate_id": record.aggregate_id,
        "payload": payload,
    });
    let body = serde_json::to_vec(&envelope)?;
    let publish_started = phase_metrics.start();
    let publish_result = channel
        .basic_publish(
            &config.exchange_name,
            &config.event_queue_name,
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            &body,
            BasicProperties::default().with_delivery_mode(2),
        )
        .await;
    phase_metrics.publish.record(publish_started);
    Ok(publish_result?)
}

async fn drain_domain_events_in_flight(
    repo: &LedgerRepository,
    in_flight: &mut Vec<(Uuid, lapin::publisher_confirm::PublisherConfirm)>,
    confirmed: &mut Vec<Uuid>,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    for (event_id, confirmation) in in_flight.drain(..) {
        if let Err(err) = await_confirm(confirmation, phase_metrics).await {
            flush_domain_events_confirmed(repo, confirmed, phase_metrics)
                .await
                .with_context(|| format!("failed to flush confirmed domain events after: {err}"))?;
            return Err(err);
        }
        confirmed.push(event_id);
    }
    Ok(())
}

async fn flush_domain_events_confirmed(
    repo: &LedgerRepository,
    confirmed: &mut Vec<Uuid>,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    if confirmed.is_empty() {
        return Ok(());
    }
    let started = phase_metrics.start();
    let result = repo.mark_domain_events_sent_batch(confirmed).await;
    phase_metrics.mark_sent.record(started);
    result?;
    phase_metrics.records = phase_metrics
        .records
        .saturating_add(u64::try_from(confirmed.len()).unwrap_or(u64::MAX));
    confirmed.clear();
    phase_metrics.maybe_log();
    Ok(())
}

async fn run_connection(
    config: &Config,
    repo: &LedgerRepository,
    breaker: &CircuitBreaker,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    setup_topology(&channel, config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    info!("outbox relay connected");

    loop {
        if writer_paused(repo, breaker).await || breaker.is_open() {
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                phase_metrics,
            )
            .await;
            continue;
        }
        let fetch_started = phase_metrics.start();
        let records_result = repo.pending_outbox(config.outbox_batch_size).await;
        phase_metrics.fetch.record(fetch_started);
        let records = match records_result {
            Ok(records) => records,
            Err(err) => {
                breaker.record_failure();
                warn!(error = %err, "failed to read outbox; retrying");
                sleep_with_metrics(
                    Duration::from_millis(config.outbox_poll_ms.max(10)),
                    phase_metrics,
                )
                .await;
                continue;
            }
        };
        if records.is_empty() {
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                phase_metrics,
            )
            .await;
            continue;
        }

        let confirm_window = config.outbox_confirm_window.max(1);
        let mut in_flight = Vec::with_capacity(confirm_window);
        let mut confirmed = Vec::with_capacity(records.len());
        for record in records {
            if writer_paused(repo, breaker).await || breaker.is_open() {
                break;
            }
            match publish_without_confirm(config, &channel, &record, phase_metrics).await {
                Ok(confirmation) => {
                    in_flight.push((record.command_id, confirmation));
                    if in_flight.len() >= confirm_window {
                        drain_in_flight(repo, &mut in_flight, &mut confirmed, phase_metrics)
                            .await?;
                    }
                }
                Err(err) => {
                    drain_in_flight(repo, &mut in_flight, &mut confirmed, phase_metrics)
                        .await
                        .with_context(|| {
                            format!("failed to drain in-flight confirms after: {err}")
                        })?;
                    flush_confirmed(repo, &mut confirmed, phase_metrics)
                        .await
                        .with_context(|| {
                            format!("failed to flush confirmed outbox records after: {err}")
                        })?;
                    return Err(err);
                }
            }
        }
        drain_in_flight(repo, &mut in_flight, &mut confirmed, phase_metrics).await?;
        flush_confirmed(repo, &mut confirmed, phase_metrics).await?;
        phase_metrics.maybe_log();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{PhaseLatency, RELAY_LATENCY_SAMPLES};

    #[test]
    fn phase_latency_retains_bounded_recent_samples() {
        let mut latency = PhaseLatency::default();
        for micros in 0..(RELAY_LATENCY_SAMPLES as u64 + 10) {
            latency.record_duration(Duration::from_micros(micros));
        }

        let snapshot = latency.snapshot();

        assert_eq!(snapshot.count, RELAY_LATENCY_SAMPLES);
        assert_eq!(
            snapshot.max_ms,
            (RELAY_LATENCY_SAMPLES as f64 + 9.0) / 1_000.0
        );
        assert!(snapshot.average_ms > 0.0);
    }
}
