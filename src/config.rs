use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub amqp_url: String,
    pub queue_name: String,
    pub dlq_name: String,
    pub exchange_name: String,
    pub prefetch_count: u16,
    pub tx_ttl_secs: i64,
    pub api_addr: String,
    pub api_token: Option<String>,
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
            tx_ttl_secs: env::var("TX_TTL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(60),
            api_addr: env::var("API_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string()),
            api_token: env::var("API_TOKEN").ok().filter(|v| !v.is_empty()),
        }
    }
}
