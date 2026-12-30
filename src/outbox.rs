use std::collections::VecDeque;
use std::fmt;
use std::time::{Duration, Instant};

use anyhow::Context;
use lapin::{
    options::{BasicPublishOptions, ConfirmSelectOptions},
    types::{AMQPValue, FieldTable},
    BasicProperties, Channel, Connection, ConnectionProperties,
};
use tracing::{info, warn};
use uuid::Uuid;

use crate::config::Config;
use crate::db::{LedgerRepository, OutboxRecord, RelayFence};
use crate::queue::setup_topology;
use crate::resilience::{CircuitBreaker, WriterControl};

const RELAY_LATENCY_SAMPLES: usize = 4_096;
const RELAY_METRICS_LOG_INTERVAL: Duration = Duration::from_secs(5);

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
    fence: Option<RelayFence>,
) -> anyhow::Result<()> {
    if confirmed.is_empty() {
        return Ok(());
    }
    let started = phase_metrics.start();
    let result = repo.mark_outbox_sent_batch_fenced(confirmed, fence).await;
    phase_metrics.mark_sent.record(started);
    result?;
    phase_metrics.records = phase_metrics
        .records
        .saturating_add(u64::try_from(confirmed.len()).unwrap_or(u64::MAX));
    confirmed.clear();
    phase_metrics.maybe_log();
    Ok(())
}

async fn publish_record(
    config: &Config,
    channel: &Channel,
    record: &OutboxRecord,
    phase_metrics: &mut RelayPhaseMetrics,
) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(&record.payload)?;
    let mut headers = FieldTable::default();
    headers.insert(
        "x-ledger-sequence".into(),
        AMQPValue::LongString(record.sequence.to_string().into()),
    );
    let publish_started = phase_metrics.start();
    let publish_result = channel
        .basic_publish(
            &config.exchange_name,
            &config.queue_name,
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            &payload,
            BasicProperties::default()
                .with_delivery_mode(2)
                .with_headers(headers),
        )
        .await;
    phase_metrics.publish.record(publish_started);
    let confirmation = publish_result?;
    let confirm_started = phase_metrics.start();
    let confirmation_result = tokio::time::timeout(
        Duration::from_millis(config.relay_confirm_timeout_ms.max(1)),
        confirmation,
    )
    .await;
    phase_metrics.confirm.record(confirm_started);
    let confirmation = match confirmation_result {
        Ok(result) => result?,
        Err(_) => {
            return Err(anyhow::anyhow!(
                "outbox publish confirmation timed out"
            ))
        }
    };
    let acknowledged = confirmation.is_ack();
    let returned = confirmation.take_message();
    if !acknowledged || returned.is_some() {
        return Err(anyhow::anyhow!(
            "outbox publish was not confirmed as routed"
        ));
    }
    Ok(())
}

async fn heartbeat_relay_if_due(
    repo: &LedgerRepository,
    fence: &mut Option<RelayFence>,
    last_heartbeat: &mut Instant,
    config: &Config,
) -> anyhow::Result<()> {
    if let Some(current) = *fence {
        if last_heartbeat.elapsed()
            >= Duration::from_millis(config.relay_heartbeat_ms.max(1))
        {
            repo.heartbeat_relay_leadership(
                current,
                Duration::from_millis(config.relay_lease_ms.max(1)),
            )
            .await?;
            *last_heartbeat = Instant::now();
        }
    }
    Ok(())
}

pub async fn run_relay(
    config: Config,
    repo: LedgerRepository,
    control: WriterControl,
    breaker: CircuitBreaker,
) {
    let mut phase_metrics = RelayPhaseMetrics::new(config.relay_phase_metrics);
    let relay_owner = Uuid::now_v7();
    loop {
        if control.is_paused() || breaker.is_open() {
            sleep_with_metrics(
                Duration::from_millis(config.outbox_poll_ms.max(10)),
                &mut phase_metrics,
            )
            .await;
            continue;
        }
        if let Err(err) = run_connection(
            &config,
            &repo,
            &control,
            &breaker,
            &mut phase_metrics,
            relay_owner,
        )
        .await
        {
            breaker.record_failure();
            warn!(error = %err, "outbox relay disconnected; retrying");
            sleep_with_metrics(
                Duration::from_millis(config.relay_retry_backoff_ms.max(10)),
                &mut phase_metrics,
            )
            .await;
        }
    }
}

async fn run_connection(
    config: &Config,
    repo: &LedgerRepository,
    control: &WriterControl,
    breaker: &CircuitBreaker,
    phase_metrics: &mut RelayPhaseMetrics,
    relay_owner: Uuid,
) -> anyhow::Result<()> {
    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    setup_topology(&channel, config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    let mut fence = if repo.is_fenced() {
        Some(
            repo.acquire_relay_leadership(
                relay_owner,
                Duration::from_millis(config.relay_lease_ms.max(1)),
            )
            .await?,
        )
    } else {
        None
    };
    let mut last_heartbeat = Instant::now();
    info!("outbox relay connected");

    loop {
        heartbeat_relay_if_due(repo, &mut fence, &mut last_heartbeat, config).await?;
        if control.is_paused() || breaker.is_open() {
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

        let mut confirmed = Vec::new();
        for record in records {
            if control.is_paused() || breaker.is_open() {
                break;
            }
            heartbeat_relay_if_due(repo, &mut fence, &mut last_heartbeat, config).await?;
            let attempt = repo
                .record_publish_attempt(record.command_id, fence)
                .await?;
            let max_attempts = config.relay_max_publish_attempts.max(1);
            if attempt > max_attempts {
                let error = format!("publish attempt limit exceeded after {attempt} attempts");
                repo.mark_publish_resolution_pending(record.command_id, &error, fence)
                    .await?;
                continue;
            }
            if let Err(err) = publish_record(config, &channel, &record, phase_metrics).await {
                let message = err.to_string();
                repo.record_publish_error(record.command_id, &message, fence)
                    .await?;
                if attempt >= max_attempts {
                    repo.mark_publish_resolution_pending(record.command_id, &message, fence)
                        .await?;
                    flush_confirmed(repo, &mut confirmed, phase_metrics, fence).await?;
                    continue;
                }
                flush_confirmed(repo, &mut confirmed, phase_metrics, fence)
                    .await
                    .with_context(|| {
                        format!("failed to flush confirmed outbox records after: {err}")
                    })?;
                return Err(err);
            }
            confirmed.push(record.command_id);
        }
        flush_confirmed(repo, &mut confirmed, phase_metrics, fence).await?;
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
