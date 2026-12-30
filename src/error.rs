use thiserror::Error;

#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("validation error: {0}")]
    Validation(String),

    #[error("account not found: {0}")]
    AccountNotFound(String),

    #[error("account is frozen: {0}")]
    AccountFrozen(String),

    #[error("account is closed: {0}")]
    AccountClosed(String),

    #[error("insufficient funds for account {account_code}: balance={balance}, delta={delta}")]
    InsufficientFunds {
        account_code: String,
        balance: i64,
        delta: i64,
    },

    #[error("currency mismatch: expected {expected}, got {actual} for account {account_code}")]
    CurrencyMismatch {
        account_code: String,
        expected: String,
        actual: String,
    },

    #[error("arithmetic overflow")]
    Overflow,

    #[error("duplicate transaction (idempotent replay): {0}")]
    DuplicateTransaction(String),

    #[error("transaction request expired (TTL exceeded): {0}")]
    Expired(String),

    #[error("transient error: {0}")]
    Transient(String),

    #[error("writer leadership is held by another instance")]
    WriterNotLeader,

    #[error("writer leadership was lost or fenced")]
    WriterFenced,

    #[error("relay leadership is held by another instance")]
    RelayNotLeader,

    #[error("relay leadership was lost or fenced")]
    RelayFenced,

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("queue error: {0}")]
    Queue(#[from] lapin::Error),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

impl LedgerError {
    pub fn is_writer_leadership(&self) -> bool {
        matches!(self, Self::WriterNotLeader | Self::WriterFenced)
    }

    pub fn is_relay_leadership(&self) -> bool {
        matches!(self, Self::RelayNotLeader | Self::RelayFenced)
    }

    /// Distinguishes permanent business/validation errors (send to DLQ)
    /// from transient infrastructure errors (requeue/retry).
    pub fn is_permanent(&self) -> bool {
        matches!(
            self,
            Self::Validation(_)
                | Self::AccountNotFound(_)
                | Self::AccountFrozen(_)
                | Self::AccountClosed(_)
                | Self::InsufficientFunds { .. }
                | Self::CurrencyMismatch { .. }
                | Self::Overflow
                | Self::Expired(_)
                | Self::Serialization(_)
        )
    }
}
