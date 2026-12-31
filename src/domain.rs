use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::LedgerError;

/// A command published to RabbitMQ and processed strictly sequentially
/// by the single-writer engine.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LedgerCommand {
    CreateAccount(CreateAccountCmd),
    PostTransaction(PostTransactionCmd),
    PostFxTransaction(PostFxTransactionCmd),
    SetFxRate(SetFxRateCmd),
    RevalueFxTransaction(RevalueFxTransactionCmd),
    ReverseTransaction(ReverseTransactionCmd),
    HoldFunds(HoldFundsCmd),
    ReleaseHold(ReleaseHoldCmd),
    SetAccountStatus(SetAccountStatusCmd),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateAccountCmd {
    pub code: String,
    pub currency: String,
    #[serde(default)]
    pub allow_negative: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostTransactionCmd {
    pub idempotency_key: String,
    pub currency: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub metadata: serde_json::Value,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,
    pub entries: Vec<EntryInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntryInput {
    pub account_code: String,
    /// Signed minor units: negative = debit, positive = credit.
    pub amount: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Account {
    pub id: Uuid,
    pub code: String,
    pub currency: String,
    pub balance: i64,
    pub held_balance: i64,
    pub available_balance: i64,
    pub status: String,
    pub allow_negative: bool,
    pub version: i64,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostedTransaction {
    pub transaction_id: Uuid,
    pub idempotency_key: String,
    pub entry_count: usize,
    pub replayed: bool,
}

impl CreateAccountCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.code.trim().is_empty() {
            return Err(LedgerError::Validation(
                "account code must not be empty".into(),
            ));
        }
        if self.currency.len() != 3 || !self.currency.chars().all(|c| c.is_ascii_alphabetic()) {
            return Err(LedgerError::Validation(
                "currency must be a 3-letter ISO code".into(),
            ));
        }
        Ok(())
    }
}

impl PostTransactionCmd {
    /// Enforces double-entry and TTL invariants before hitting the database.
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.metadata.get("fx").is_some() || self.metadata.get("reversal").is_some() {
            return Err(LedgerError::Validation(
                "ordinary transactions cannot contain fx or reversal metadata".into(),
            ));
        }
        if let Some(expires_at) = self.expires_at {
            if Utc::now() > expires_at {
                return Err(LedgerError::Expired(self.idempotency_key.clone()));
            }
        }
        if self.idempotency_key.trim().is_empty() {
            return Err(LedgerError::Validation(
                "idempotency_key must not be empty".into(),
            ));
        }
        if self.currency.len() != 3 || !self.currency.chars().all(|c| c.is_ascii_alphabetic()) {
            return Err(LedgerError::Validation(
                "currency must be a 3-letter ISO code".into(),
            ));
        }
        if self.entries.len() < 2 {
            return Err(LedgerError::Validation(
                "double-entry transaction requires at least 2 entries".into(),
            ));
        }

        let mut sum: i64 = 0;
        for entry in &self.entries {
            if entry.account_code.trim().is_empty() {
                return Err(LedgerError::Validation(
                    "entry account_code must not be empty".into(),
                ));
            }
            if entry.amount == 0 {
                return Err(LedgerError::Validation(
                    "entry amount must be non-zero".into(),
                ));
            }
            sum = sum.checked_add(entry.amount).ok_or(LedgerError::Overflow)?;
        }

        if sum != 0 {
            return Err(LedgerError::Validation(format!(
                "unbalanced transaction: sum of entries is {sum}, expected 0"
            )));
        }

        Ok(())
    }
}

/// Cross-currency (FX) transaction command.
/// Uses per-currency FX clearing accounts (e.g. `fx:clearing:USD`, `fx:clearing:IDR`)
/// so that **every currency remains independently zero-sum balanced**.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostFxTransactionCmd {
    pub idempotency_key: String,
    pub from_account_code: String,
    pub from_currency: String,
    /// Positive minor units debited from `from_account_code`.
    pub from_amount: i64,
    pub to_account_code: String,
    pub to_currency: String,
    /// Positive minor units credited to `to_account_code`.
    pub to_amount: i64,
    /// String decimal rate stored in audit metadata (e.g. "16000.00").
    pub exchange_rate: String,
    /// Optional fee in `from_currency` minor units.
    #[serde(default)]
    pub fee_amount: i64,
    pub fee_account_code: Option<String>,
    #[serde(default = "default_clearing_prefix")]
    pub clearing_prefix: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub metadata: serde_json::Value,
}

fn default_clearing_prefix() -> String {
    "fx:clearing".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FxEntry {
    pub account_code: String,
    pub currency: String,
    /// Signed minor units: negative = debit, positive = credit.
    pub amount: i64,
    pub is_clearing: bool,
}

impl PostFxTransactionCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.metadata.get("fx").is_some() || self.metadata.get("reversal").is_some() {
            return Err(LedgerError::Validation(
                "FX commands cannot contain reserved fx or reversal metadata".into(),
            ));
        }
        if self.idempotency_key.trim().is_empty() {
            return Err(LedgerError::Validation(
                "idempotency_key must not be empty".into(),
            ));
        }
        let from_cur = self.from_currency.to_ascii_uppercase();
        let to_cur = self.to_currency.to_ascii_uppercase();
        if from_cur.len() != 3 || !from_cur.chars().all(|c| c.is_ascii_alphabetic()) {
            return Err(LedgerError::Validation(
                "from_currency must be a 3-letter ISO code".into(),
            ));
        }
        if to_cur.len() != 3 || !to_cur.chars().all(|c| c.is_ascii_alphabetic()) {
            return Err(LedgerError::Validation(
                "to_currency must be a 3-letter ISO code".into(),
            ));
        }
        if from_cur == to_cur {
            return Err(LedgerError::Validation(
                "cross-currency transaction requires distinct from_currency and to_currency".into(),
            ));
        }
        if self.from_amount <= 0 || self.to_amount <= 0 {
            return Err(LedgerError::Validation(
                "from_amount and to_amount must be positive".into(),
            ));
        }
        if self.fee_amount < 0 {
            return Err(LedgerError::Validation(
                "fee_amount must be non-negative".into(),
            ));
        }
        if self.fee_amount >= self.from_amount {
            return Err(LedgerError::Validation(
                "fee_amount must be strictly less than from_amount".into(),
            ));
        }
        if self.fee_amount > 0
            && self
                .fee_account_code
                .as_deref()
                .map(|s| s.trim().is_empty())
                .unwrap_or(true)
        {
            return Err(LedgerError::Validation(
                "fee_account_code is required when fee_amount > 0".into(),
            ));
        }
        parse_decimal_rate(&self.exchange_rate).map_err(|_| {
            LedgerError::Validation(
                "exchange_rate must be a positive finite decimal string".into(),
            )
        })?;
        Ok(())
    }

    /// Expands the FX command into balanced double-entry legs per currency.
    /// Source currency sum == 0 AND target currency sum == 0.
    pub fn expand_to_entries(&self) -> Result<Vec<FxEntry>, LedgerError> {
        self.validate()?;
        let from_cur = self.from_currency.to_ascii_uppercase();
        let to_cur = self.to_currency.to_ascii_uppercase();
        let from_clearing = format!("{}:{}", self.clearing_prefix, from_cur);
        let to_clearing = format!("{}:{}", self.clearing_prefix, to_cur);
        let net_from = self
            .from_amount
            .checked_sub(self.fee_amount)
            .ok_or(LedgerError::Overflow)?;

        let mut entries = vec![
            FxEntry {
                account_code: self.from_account_code.clone(),
                currency: from_cur.clone(),
                amount: -self.from_amount,
                is_clearing: false,
            },
            FxEntry {
                account_code: from_clearing,
                currency: from_cur.clone(),
                amount: net_from,
                is_clearing: true,
            },
        ];

        if self.fee_amount > 0 {
            entries.push(FxEntry {
                account_code: self.fee_account_code.clone().unwrap_or_default(),
                currency: from_cur,
                amount: self.fee_amount,
                is_clearing: false,
            });
        }

        entries.push(FxEntry {
            account_code: to_clearing,
            currency: to_cur.clone(),
            amount: -self.to_amount,
            is_clearing: true,
        });
        entries.push(FxEntry {
            account_code: self.to_account_code.clone(),
            currency: to_cur,
            amount: self.to_amount,
            is_clearing: false,
        });

        Ok(entries)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetFxRateCmd {
    pub base_currency: String,
    pub quote_currency: String,
    pub rate: String,
    #[serde(default = "default_fx_rate_source")]
    pub source: String,
    #[serde(default)]
    pub effective_at: Option<DateTime<Utc>>,
}

fn default_fx_rate_source() -> String {
    "manual".to_string()
}

impl SetFxRateCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        let base = self.base_currency.to_ascii_uppercase();
        let quote = self.quote_currency.to_ascii_uppercase();
        for currency in [&base, &quote] {
            if currency.len() != 3 || !currency.chars().all(|c| c.is_ascii_alphabetic()) {
                return Err(LedgerError::Validation(
                    "FX rate currencies must be 3-letter ISO codes".into(),
                ));
            }
        }
        if base == quote {
            return Err(LedgerError::Validation(
                "FX rate currencies must be different".into(),
            ));
        }
        parse_decimal_rate(&self.rate)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevalueFxTransactionCmd {
    pub idempotency_key: String,
    pub transaction_id: Uuid,
    pub new_rate: String,
    pub pnl_account_code: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub metadata: serde_json::Value,
}

impl RevalueFxTransactionCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.metadata.get("fx").is_some() || self.metadata.get("reversal").is_some() {
            return Err(LedgerError::Validation(
                "revaluation commands cannot contain reserved fx or reversal metadata".into(),
            ));
        }
        if self.idempotency_key.trim().is_empty() {
            return Err(LedgerError::Validation(
                "idempotency_key must not be empty".into(),
            ));
        }
        if self.transaction_id.is_nil() {
            return Err(LedgerError::Validation(
                "transaction_id must not be nil".into(),
            ));
        }
        parse_decimal_rate(&self.new_rate)?;
        if self.pnl_account_code.trim().is_empty() {
            return Err(LedgerError::Validation(
                "pnl_account_code must not be empty".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReverseTransactionCmd {
    pub idempotency_key: String,
    pub transaction_id: Uuid,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub metadata: serde_json::Value,
}

impl ReverseTransactionCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.metadata.get("fx").is_some() || self.metadata.get("reversal").is_some() {
            return Err(LedgerError::Validation(
                "reversal commands cannot contain reserved fx or reversal metadata".into(),
            ));
        }
        if self.idempotency_key.trim().is_empty() {
            return Err(LedgerError::Validation(
                "idempotency_key must not be empty".into(),
            ));
        }
        if self.transaction_id.is_nil() {
            return Err(LedgerError::Validation(
                "transaction_id must not be nil".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HoldFundsCmd {
    pub idempotency_key: String,
    pub account_code: String,
    pub amount: i64,
}

impl HoldFundsCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.idempotency_key.trim().is_empty() {
            return Err(LedgerError::Validation(
                "idempotency_key must not be empty".into(),
            ));
        }
        if self.account_code.trim().is_empty() {
            return Err(LedgerError::Validation(
                "account_code must not be empty".into(),
            ));
        }
        if self.amount <= 0 {
            return Err(LedgerError::Validation(
                "hold amount must be positive".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseHoldCmd {
    pub hold_id: Uuid,
}

impl ReleaseHoldCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.hold_id.is_nil() {
            return Err(LedgerError::Validation("hold_id must not be nil".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetAccountStatusCmd {
    pub account_code: String,
    pub status: String,
}

impl SetAccountStatusCmd {
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.account_code.trim().is_empty() {
            return Err(LedgerError::Validation(
                "account_code must not be empty".into(),
            ));
        }
        if !matches!(self.status.as_str(), "active" | "frozen" | "closed") {
            return Err(LedgerError::Validation(
                "status must be active, frozen, or closed".into(),
            ));
        }
        Ok(())
    }
}

fn parse_decimal_rate(value: &str) -> Result<(i128, u32), LedgerError> {
    let trimmed = value.trim();
    let mut parts = trimmed.split('.');
    let int_part = parts.next().unwrap_or("");
    let frac_part = parts.next();
    if parts.next().is_some()
        || int_part.is_empty()
        || !int_part.chars().all(|c| c.is_ascii_digit())
    {
        return Err(LedgerError::Validation(
            "rate must be a positive decimal string".into(),
        ));
    }
    let frac = frac_part.unwrap_or("");
    if frac.len() > 18 || !frac.chars().all(|c| c.is_ascii_digit()) {
        return Err(LedgerError::Validation(
            "rate must be a positive decimal string with at most 18 decimal places".into(),
        ));
    }
    let digits = format!("{}{}", int_part, frac);
    let numerator = digits
        .parse::<i128>()
        .map_err(|_| LedgerError::Validation("rate is too large".into()))?;
    if numerator <= 0 {
        return Err(LedgerError::Validation("rate must be positive".into()));
    }
    Ok((numerator, frac.len() as u32))
}

fn pow10(exp: u32) -> Result<i128, LedgerError> {
    10i128.checked_pow(exp).ok_or(LedgerError::Overflow)
}

fn div_round(numerator: i128, denominator: i128) -> Result<i128, LedgerError> {
    if denominator <= 0 {
        return Err(LedgerError::Overflow);
    }
    let half = denominator / 2;
    if numerator >= 0 {
        numerator
            .checked_add(half)
            .ok_or(LedgerError::Overflow)?
            .checked_div(denominator)
            .ok_or(LedgerError::Overflow)
    } else {
        let positive = numerator.checked_neg().ok_or(LedgerError::Overflow)?;
        let rounded = positive
            .checked_add(half)
            .ok_or(LedgerError::Overflow)?
            .checked_div(denominator)
            .ok_or(LedgerError::Overflow)?;
        rounded.checked_neg().ok_or(LedgerError::Overflow)
    }
}

fn format_decimal_rate(value: i128, scale: u32) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let digits = value.to_string();
    let scale = scale as usize;
    if digits.len() <= scale {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    } else {
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    }
}

pub(crate) fn fx_derived_valuation_basis(
    original_rate: &str,
    transitions: &[(String, String)],
) -> Result<String, LedgerError> {
    let (original_num, original_scale) = parse_decimal_rate(original_rate)?;
    let mut scale = original_scale;
    let mut parsed = Vec::with_capacity(transitions.len());
    for (old_rate, new_rate) in transitions {
        let (old_num, old_scale) = parse_decimal_rate(old_rate)?;
        let (new_num, new_scale) = parse_decimal_rate(new_rate)?;
        scale = scale.max(old_scale).max(new_scale);
        parsed.push((old_num, old_scale, new_num, new_scale));
    }
    let rescale = |num: i128, from_scale: u32| -> Result<i128, LedgerError> {
        num.checked_mul(pow10(scale - from_scale)?)
            .ok_or(LedgerError::Overflow)
    };
    let mut basis = rescale(original_num, original_scale)?;
    for (old_num, old_scale, new_num, new_scale) in parsed {
        let old_scaled = rescale(old_num, old_scale)?;
        let new_scaled = rescale(new_num, new_scale)?;
        let transition = new_scaled
            .checked_sub(old_scaled)
            .ok_or(LedgerError::Overflow)?;
        basis = basis.checked_add(transition).ok_or(LedgerError::Overflow)?;
    }
    if basis <= 0 {
        return Err(LedgerError::Validation(
            "derived FX valuation basis must be positive".into(),
        ));
    }
    Ok(format_decimal_rate(basis, scale))
}

pub(crate) fn fx_revaluation_delta(
    from_amount: i64,
    old_rate: &str,
    new_rate: &str,
) -> Result<i64, LedgerError> {
    if from_amount <= 0 {
        return Err(LedgerError::Validation(
            "from_amount must be positive".into(),
        ));
    }
    let (old_num, old_scale) = parse_decimal_rate(old_rate)?;
    let (new_num, new_scale) = parse_decimal_rate(new_rate)?;
    let scale = old_scale.max(new_scale);
    let old_scaled = old_num
        .checked_mul(pow10(scale - old_scale)?)
        .ok_or(LedgerError::Overflow)?;
    let new_scaled = new_num
        .checked_mul(pow10(scale - new_scale)?)
        .ok_or(LedgerError::Overflow)?;
    let diff = new_scaled
        .checked_sub(old_scaled)
        .ok_or(LedgerError::Overflow)?;
    if diff == 0 {
        return Err(LedgerError::Validation(
            "new rate must differ from the current valuation rate".into(),
        ));
    }
    let numerator = (from_amount as i128)
        .checked_mul(diff)
        .ok_or(LedgerError::Overflow)?;
    let denominator = pow10(scale)?;
    let delta = div_round(numerator, denominator)?;
    let delta = i64::try_from(delta).map_err(|_| LedgerError::Overflow)?;
    if delta == 0 {
        return Err(LedgerError::Validation(
            "revaluation delta rounds to zero".into(),
        ));
    }
    Ok(delta)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_balanced_transaction() {
        let cmd = PostTransactionCmd {
            idempotency_key: "tx-001".into(),
            currency: "USD".into(),
            description: "transfer".into(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: "user:alice".into(),
                    amount: -1000,
                },
                EntryInput {
                    account_code: "user:bob".into(),
                    amount: 1000,
                },
            ],
        };
        assert!(cmd.validate().is_ok());
    }

    #[test]
    fn rejects_unbalanced_transaction() {
        let cmd = PostTransactionCmd {
            idempotency_key: "tx-002".into(),
            currency: "USD".into(),
            description: "bad".into(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: "user:alice".into(),
                    amount: -1000,
                },
                EntryInput {
                    account_code: "user:bob".into(),
                    amount: 999,
                },
            ],
        };
        assert!(matches!(cmd.validate(), Err(LedgerError::Validation(_))));
    }

    #[test]
    fn rejects_single_entry() {
        let cmd = PostTransactionCmd {
            idempotency_key: "tx-003".into(),
            currency: "USD".into(),
            description: "single".into(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![EntryInput {
                account_code: "user:alice".into(),
                amount: -100,
            }],
        };
        assert!(matches!(cmd.validate(), Err(LedgerError::Validation(_))));
    }

    #[test]
    fn rejects_zero_amount_entry() {
        let cmd = PostTransactionCmd {
            idempotency_key: "tx-004".into(),
            currency: "USD".into(),
            description: "zero".into(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: "user:alice".into(),
                    amount: 0,
                },
                EntryInput {
                    account_code: "user:bob".into(),
                    amount: 0,
                },
            ],
        };
        assert!(matches!(cmd.validate(), Err(LedgerError::Validation(_))));
    }

    #[test]
    fn fx_expansion_balances_each_currency_independently() {
        let cmd = PostFxTransactionCmd {
            idempotency_key: "fx-001".into(),
            from_account_code: "user:alice:usd".into(),
            from_currency: "USD".into(),
            from_amount: 1000, // $10.00
            to_account_code: "user:budi:idr".into(),
            to_currency: "IDR".into(),
            to_amount: 16_000_000, // Rp 160,000.00
            exchange_rate: "16000.00".into(),
            fee_amount: 25, // $0.25 fee
            fee_account_code: Some("revenue:fx_fee:usd".into()),
            clearing_prefix: "fx:clearing".into(),
            description: "USD to IDR remittance".into(),
            metadata: serde_json::json!({}),
        };

        let entries = cmd.expand_to_entries().expect("valid FX command");
        assert_eq!(entries.len(), 5);

        let usd_sum: i64 = entries
            .iter()
            .filter(|e| e.currency == "USD")
            .map(|e| e.amount)
            .sum();
        let idr_sum: i64 = entries
            .iter()
            .filter(|e| e.currency == "IDR")
            .map(|e| e.amount)
            .sum();
        assert_eq!(usd_sum, 0);
        assert_eq!(idr_sum, 0);
    }

    #[test]
    fn fx_rejects_same_currency() {
        let cmd = PostFxTransactionCmd {
            idempotency_key: "fx-002".into(),
            from_account_code: "user:alice:usd".into(),
            from_currency: "USD".into(),
            from_amount: 1000,
            to_account_code: "user:bob:usd".into(),
            to_currency: "usd".into(),
            to_amount: 1000,
            exchange_rate: "1.0".into(),
            fee_amount: 0,
            fee_account_code: None,
            clearing_prefix: "fx:clearing".into(),
            description: "invalid same currency".into(),
            metadata: serde_json::json!({}),
        };
        assert!(matches!(cmd.validate(), Err(LedgerError::Validation(_))));
    }

    #[test]
    fn fx_revaluation_delta_matches_expected_amount() {
        assert_eq!(
            fx_revaluation_delta(1000, "16000.00", "16100.00").unwrap(),
            100_000
        );
        assert_eq!(
            fx_revaluation_delta(1000, "16100.00", "16000.00").unwrap(),
            -100_000
        );
    }

    #[test]
    fn fx_revaluation_rejects_same_rate() {
        assert!(matches!(
            fx_revaluation_delta(1000, "16000.00", "16000.00"),
            Err(LedgerError::Validation(_))
        ));
    }

    #[test]
    fn fx_derived_basis_replays_active_transitions() {
        let transitions = vec![
            ("16000.00".into(), "16100.00".into()),
            ("16100.00".into(), "16200.00".into()),
        ];
        assert_eq!(
            fx_derived_valuation_basis("16000.00", &transitions).unwrap(),
            "16200.00"
        );
        assert_eq!(
            fx_derived_valuation_basis("16000.00", &transitions[1..]).unwrap(),
            "16100.00"
        );
        assert_eq!(
            fx_derived_valuation_basis("16000.00", &[]).unwrap(),
            "16000.00"
        );
    }

    #[test]
    fn fx_derived_basis_handles_legacy_and_negative_transitions() {
        let legacy = vec![
            ("16000.00".into(), "16100.00".into()),
            ("16000.00".into(), "16200.00".into()),
        ];
        assert_eq!(
            fx_derived_valuation_basis("16000.00", &legacy).unwrap(),
            "16300.00"
        );
        let negative = vec![("16200.00".into(), "16000.00".into())];
        assert_eq!(
            fx_derived_valuation_basis("16200.00", &negative).unwrap(),
            "16000.00"
        );
        assert!(fx_derived_valuation_basis("1.00", &negative).is_err());
    }

    #[test]
    fn fx_derived_basis_preserves_fractional_rate_precision() {
        let transitions = vec![
            ("1.0000".into(), "1.0005".into()),
            ("1.0005".into(), "1.0010".into()),
        ];
        assert_eq!(
            fx_derived_valuation_basis("1.0000", &transitions).unwrap(),
            "1.0010"
        );
        assert_eq!(
            fx_derived_valuation_basis("1.0000", &transitions[1..]).unwrap(),
            "1.0005"
        );
    }

    #[test]
    fn set_fx_rate_validates_command() {
        let cmd = SetFxRateCmd {
            base_currency: "USD".into(),
            quote_currency: "IDR".into(),
            rate: "16000.00".into(),
            source: "manual".into(),
            effective_at: None,
        };
        assert!(cmd.validate().is_ok());
    }

    #[test]
    fn reverse_transaction_validates_command() {
        let cmd = ReverseTransactionCmd {
            idempotency_key: "reversal-001".into(),
            transaction_id: Uuid::now_v7(),
            description: String::new(),
            metadata: serde_json::json!({}),
        };
        assert!(cmd.validate().is_ok());

        let invalid = ReverseTransactionCmd {
            idempotency_key: String::new(),
            ..cmd.clone()
        };
        assert!(matches!(invalid.validate(), Err(LedgerError::Validation(_))));

        let forged = ReverseTransactionCmd {
            metadata: serde_json::json!({ "fx": {} }),
            ..cmd
        };
        assert!(matches!(forged.validate(), Err(LedgerError::Validation(_))));
    }
}
