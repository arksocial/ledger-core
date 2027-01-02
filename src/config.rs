use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub db_max_connections: u32,
    pub db_acquire_timeout_ms: u64,
    pub amqp_url: String,
    pub queue_name: String,
    pub dlq_name: String,
    pub event_queue_name: String,
    pub exchange_name: String,
    pub prefetch_count: u16,
    pub consumer_batch_timeout_ms: u64,
    pub tx_ttl_secs: i64,
    pub api_addr: String,
    pub api_token: Option<String>,
    pub intake_batch_size: usize,
    pub intake_batch_timeout_ms: u64,
    pub outbox_poll_ms: u64,
    pub outbox_batch_size: usize,
    pub outbox_confirm_window: usize,
    pub relay_phase_metrics: bool,
    pub max_retries: u32,
    pub retry_backoff_ms: u64,
    pub circuit_breaker_threshold: u32,
    pub circuit_breaker_reset_ms: u64,
    pub writer_lease_ms: u64,
    pub writer_heartbeat_ms: u64,
    pub reconciliation_enabled: bool,
    pub reconciliation_interval_ms: u64,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            database_url: env::var("DATABASE_URL")
                .unwrap_or_else(|_| "postgres://ledger:ledger@localhost:5432/ledger".to_string()),
            db_max_connections: env_u32("DB_MAX_CONNECTIONS", 20),
            db_acquire_timeout_ms: env_u64("DB_ACQUIRE_TIMEOUT_MS", 5_000),
            amqp_url: env::var("AMQP_URL")
                .unwrap_or_else(|_| "amqp://guest:guest@localhost:5672/%2f".to_string()),
            queue_name: env::var("LEDGER_QUEUE").unwrap_or_else(|_| "ledger.commands".to_string()),
            dlq_name: env::var("LEDGER_DLQ").unwrap_or_else(|_| "ledger.commands.dlq".to_string()),
            event_queue_name: env::var("LEDGER_EVENT_QUEUE")
                .unwrap_or_else(|_| "ledger.events".to_string()),
            exchange_name: env::var("LEDGER_EXCHANGE")
                .unwrap_or_else(|_| "ledger.exchange".to_string()),
            prefetch_count: env::var("AMQP_PREFETCH")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1),
            consumer_batch_timeout_ms: env_u64("CONSUMER_BATCH_TIMEOUT_MS", 10),
            tx_ttl_secs: env::var("TX_TTL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(60),
            api_addr: env::var("API_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string()),
            api_token: env::var("API_TOKEN").ok().filter(|v| !v.is_empty()),
            intake_batch_size: env_usize("INTAKE_BATCH_SIZE", 128),
            intake_batch_timeout_ms: env_u64("INTAKE_BATCH_TIMEOUT_MS", 5),
            outbox_poll_ms: env_u64("OUTBOX_POLL_MS", 100),
            outbox_batch_size: env_usize("OUTBOX_BATCH_SIZE", 100),
            outbox_confirm_window: env_usize("OUTBOX_CONFIRM_WINDOW", 64),
            relay_phase_metrics: env_bool("RELAY_PHASE_METRICS", false),
            max_retries: env_u32("MAX_RETRIES", 5),
            retry_backoff_ms: env_u64("RETRY_BACKOFF_MS", 100),
            circuit_breaker_threshold: env_u32("CIRCUIT_BREAKER_THRESHOLD", 5),
            circuit_breaker_reset_ms: env_u64("CIRCUIT_BREAKER_RESET_MS", 5_000),
            writer_lease_ms: env_u64("WRITER_LEASE_MS", 30_000),
            writer_heartbeat_ms: env_u64("WRITER_HEARTBEAT_MS", 10_000),
            reconciliation_enabled: env_bool("RECONCILIATION_ENABLED", true),
            reconciliation_interval_ms: env_u64("RECONCILIATION_INTERVAL_MS", 30_000),
        }
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u32(name: &str, default: u32) -> u32 {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_bool(name: &str, default: bool) -> bool {
    env::var(name)
        .ok()
        .and_then(|value| match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Some(true),
            "0" | "false" | "no" | "off" => Some(false),
            _ => None,
        })
        .unwrap_or(default)
}
