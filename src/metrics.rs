use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::Serialize;

#[derive(Default)]
pub struct OperationalMetrics {
    commands_received: AtomicU64,
    commands_succeeded: AtomicU64,
    commands_failed_permanent: AtomicU64,
    commands_failed_transient: AtomicU64,
    invalid_payloads: AtomicU64,
    dlq_replayed: AtomicU64,
    latency_count: AtomicU64,
    latency_total_micros: AtomicU64,
    latency_max_micros: AtomicU64,
}

#[derive(Debug, Serialize)]
pub struct OperationalMetricsSnapshot {
    pub commands_received: u64,
    pub commands_succeeded: u64,
    pub commands_failed: u64,
    pub commands_failed_permanent: u64,
    pub commands_failed_transient: u64,
    pub invalid_payloads: u64,
    pub dlq_replayed: u64,
    pub error_rate: f64,
    pub processing_latency: LatencySnapshot,
}

#[derive(Debug, Serialize)]
pub struct LatencySnapshot {
    pub count: u64,
    pub total_ms: f64,
    pub average_ms: f64,
    pub max_ms: f64,
}

impl OperationalMetrics {
    pub fn command_received(&self) {
        self.commands_received.fetch_add(1, Ordering::Relaxed);
    }

    pub fn invalid_payload(&self) {
        self.invalid_payloads.fetch_add(1, Ordering::Relaxed);
    }

    pub fn command_succeeded(&self, elapsed: Duration) {
        self.commands_succeeded.fetch_add(1, Ordering::Relaxed);
        self.record_latency(elapsed);
    }

    pub fn command_failed(&self, elapsed: Duration, permanent: bool) {
        if permanent {
            self.commands_failed_permanent
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.commands_failed_transient
                .fetch_add(1, Ordering::Relaxed);
        }
        self.record_latency(elapsed);
    }

    pub fn command_replayed(&self, count: usize) {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.dlq_replayed.fetch_add(count, Ordering::Relaxed);
    }

    fn record_latency(&self, elapsed: Duration) {
        let micros = elapsed.as_micros().min(u64::MAX as u128) as u64;
        self.latency_count.fetch_add(1, Ordering::Relaxed);
        self.latency_total_micros
            .fetch_add(micros, Ordering::Relaxed);
        self.latency_max_micros.fetch_max(micros, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> OperationalMetricsSnapshot {
        let received = self.commands_received.load(Ordering::Relaxed);
        let succeeded = self.commands_succeeded.load(Ordering::Relaxed);
        let permanent = self.commands_failed_permanent.load(Ordering::Relaxed);
        let transient = self.commands_failed_transient.load(Ordering::Relaxed);
        let failed = permanent + transient;
        let latency_count = self.latency_count.load(Ordering::Relaxed);
        let total_ms = self.latency_total_micros.load(Ordering::Relaxed) as f64 / 1_000.0;
        let max_ms = self.latency_max_micros.load(Ordering::Relaxed) as f64 / 1_000.0;

        OperationalMetricsSnapshot {
            commands_received: received,
            commands_succeeded: succeeded,
            commands_failed: failed,
            commands_failed_permanent: permanent,
            commands_failed_transient: transient,
            invalid_payloads: self.invalid_payloads.load(Ordering::Relaxed),
            dlq_replayed: self.dlq_replayed.load(Ordering::Relaxed),
            error_rate: if received == 0 {
                0.0
            } else {
                failed as f64 / received as f64
            },
            processing_latency: LatencySnapshot {
                count: latency_count,
                total_ms,
                average_ms: if latency_count == 0 {
                    0.0
                } else {
                    total_ms / latency_count as f64
                },
                max_ms,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::OperationalMetrics;

    #[test]
    fn empty_snapshot_has_zero_rates_and_latency() {
        let snapshot = OperationalMetrics::default().snapshot();

        assert_eq!(snapshot.commands_received, 0);
        assert_eq!(snapshot.commands_succeeded, 0);
        assert_eq!(snapshot.commands_failed, 0);
        assert_eq!(snapshot.error_rate, 0.0);
        assert_eq!(snapshot.processing_latency.count, 0);
        assert_eq!(snapshot.processing_latency.total_ms, 0.0);
        assert_eq!(snapshot.processing_latency.average_ms, 0.0);
        assert_eq!(snapshot.processing_latency.max_ms, 0.0);
    }

    #[test]
    fn snapshot_tracks_outcomes_latency_and_replays() {
        let metrics = OperationalMetrics::default();
        for _ in 0..4 {
            metrics.command_received();
        }
        metrics.command_succeeded(Duration::from_micros(1_000));
        metrics.command_failed(Duration::from_micros(3_000), true);
        metrics.command_failed(Duration::from_micros(5_000), false);
        metrics.invalid_payload();
        metrics.command_failed(Duration::from_micros(7_000), true);
        metrics.command_replayed(2);

        let snapshot = metrics.snapshot();

        assert_eq!(snapshot.commands_received, 4);
        assert_eq!(snapshot.commands_succeeded, 1);
        assert_eq!(snapshot.commands_failed, 3);
        assert_eq!(snapshot.commands_failed_permanent, 2);
        assert_eq!(snapshot.commands_failed_transient, 1);
        assert_eq!(snapshot.invalid_payloads, 1);
        assert_eq!(snapshot.dlq_replayed, 2);
        assert_eq!(snapshot.error_rate, 0.75);
        assert_eq!(snapshot.processing_latency.count, 4);
        assert_eq!(snapshot.processing_latency.total_ms, 16.0);
        assert_eq!(snapshot.processing_latency.average_ms, 4.0);
        assert_eq!(snapshot.processing_latency.max_ms, 7.0);
    }
}
