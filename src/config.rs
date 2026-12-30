use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub amqp_url: String,
    pub queue_name: String,
    pub dlq_name: String,
    pub exchange_name: String,
    pub prefetch_count: u16,
    pub consumer_batch_timeout_ms: u64,
    pub tx_ttl_secs: i64,
    pub api_addr: String,
    pub api_token: Option<String>,
    pub outbox_poll_ms: u64,
    pub outbox_batch_size: usize,
    pub relay_phase_metrics: bool,
    pub max_retries: u32,
    pub retry_backoff_ms: u64,
    pub circuit_breaker_threshold: u32,
    pub circuit_breaker_reset_ms: u64,
    pub writer_lease_ms: u64,
    pub writer_heartbeat_ms: u64,
    pub reconciliation_enabled: bool,
    pub reconciliation_interval_ms: u64,
    pub sequencing_enabled: bool,
    pub sequence_buffer_max_count: usize,
    pub sequence_buffer_max_bytes: usize,
    pub relay_lease_ms: u64,
    pub relay_heartbeat_ms: u64,
    pub relay_max_publish_attempts: u32,
    pub relay_retry_backoff_ms: u64,
    pub relay_confirm_timeout_ms: u64,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            database_url: env::var("DATABASE_URL")
                .unwrap_or_else(|_| "postgres://ledger:ledger@localhost:5432/ledger".to_string()),
            amqp_url: env::var("AMQP_URL")
                .unwrap_or_else(|_| "amqp://guest:guest@localhost:5672/%2f".to_string()),
            queue_name: env::var("LEDGER_QUEUE").unwrap_or_else(|_| "ledger.commands".to_string()),
            dlq_name: env::var("LEDGER_DLQ").unwrap_or_else(|_| "ledger.commands.dlq".to_string()),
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
            outbox_poll_ms: env_u64("OUTBOX_POLL_MS", 100),
            outbox_batch_size: env_usize("OUTBOX_BATCH_SIZE", 100),
            relay_phase_metrics: env_bool("RELAY_PHASE_METRICS", false),
            max_retries: env_u32("MAX_RETRIES", 5),
            retry_backoff_ms: env_u64("RETRY_BACKOFF_MS", 100),
            circuit_breaker_threshold: env_u32("CIRCUIT_BREAKER_THRESHOLD", 5),
            circuit_breaker_reset_ms: env_u64("CIRCUIT_BREAKER_RESET_MS", 5_000),
            writer_lease_ms: env_u64("WRITER_LEASE_MS", 30_000),
            writer_heartbeat_ms: env_u64("WRITER_HEARTBEAT_MS", 10_000),
            reconciliation_enabled: env_bool("RECONCILIATION_ENABLED", true),
            reconciliation_interval_ms: env_u64("RECONCILIATION_INTERVAL_MS", 30_000),
            sequencing_enabled: env_bool("SEQUENCING_ENABLED", false),
            sequence_buffer_max_count: env_usize("SEQUENCE_BUFFER_MAX_COUNT", 100),
            sequence_buffer_max_bytes: env_usize("SEQUENCE_BUFFER_MAX_BYTES", 16 * 1024 * 1024),
            relay_lease_ms: env_u64("RELAY_LEASE_MS", 30_000),
            relay_heartbeat_ms: env_u64("RELAY_HEARTBEAT_MS", 10_000),
            relay_max_publish_attempts: env_u32("RELAY_MAX_PUBLISH_ATTEMPTS", 5),
            relay_retry_backoff_ms: env_u64("RELAY_RETRY_BACKOFF_MS", 100),
            relay_confirm_timeout_ms: env_u64("RELAY_CONFIRM_TIMEOUT_MS", 5_000),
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
