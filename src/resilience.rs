use serde::Serialize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct CircuitBreaker {
    inner: Arc<Mutex<CircuitState>>,
    threshold: u32,
    reset: Duration,
}

struct CircuitState {
    failures: u32,
    opened_at: Option<Instant>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CircuitBreakerSnapshot {
    pub state: String,
    pub failures: u32,
    pub retry_after_ms: u64,
}

impl CircuitBreaker {
    pub fn new(threshold: u32, reset: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(CircuitState {
                failures: 0,
                opened_at: None,
            })),
            threshold,
            reset,
        }
    }

    pub fn record_success(&self) {
        let mut state = self.inner.lock().unwrap();
        state.failures = 0;
        state.opened_at = None;
    }

    pub fn record_failure(&self) {
        if self.threshold == 0 {
            return;
        }
        let mut state = self.inner.lock().unwrap();
        state.failures = state.failures.saturating_add(1);
        if state.failures >= self.threshold {
            state.opened_at.get_or_insert_with(Instant::now);
        }
    }

    pub fn is_open(&self) -> bool {
        if self.threshold == 0 {
            return false;
        }
        let mut state = self.inner.lock().unwrap();
        let Some(opened_at) = state.opened_at else {
            return false;
        };
        if opened_at.elapsed() >= self.reset {
            state.failures = 0;
            state.opened_at = None;
            return false;
        }
        true
    }

    pub fn snapshot(&self) -> CircuitBreakerSnapshot {
        let open = self.is_open();
        let state = self.inner.lock().unwrap();
        let retry_after_ms = state
            .opened_at
            .map(|opened_at| {
                self.reset
                    .saturating_sub(opened_at.elapsed())
                    .as_millis()
                    .min(u64::MAX as u128) as u64
            })
            .unwrap_or(0);
        CircuitBreakerSnapshot {
            state: if open { "open" } else { "closed" }.to_string(),
            failures: state.failures,
            retry_after_ms,
        }
    }
}

#[derive(Clone, Default)]
pub struct WriterControl {
    paused: Arc<AtomicBool>,
}

impl WriterControl {
    pub fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn circuit_breaker_opens_and_resets_after_success() {
        let breaker = CircuitBreaker::new(2, Duration::from_secs(60));
        breaker.record_failure();
        assert!(!breaker.is_open());
        breaker.record_failure();
        assert!(breaker.is_open());
        breaker.record_success();
        assert!(!breaker.is_open());
    }

    #[test]
    fn independent_breakers_isolate_failures() {
        let intake = CircuitBreaker::new(1, Duration::from_secs(60));
        let relay = CircuitBreaker::new(1, Duration::from_secs(60));
        intake.record_failure();
        assert!(intake.is_open());
        assert!(!relay.is_open());
        relay.record_success();
        assert!(intake.is_open());
    }

    #[test]
    fn writer_control_pauses_and_resumes() {
        let control = WriterControl::default();
        assert!(!control.is_paused());
        control.pause();
        assert!(control.is_paused());
        control.resume();
        assert!(!control.is_paused());
    }
}
