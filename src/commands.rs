use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::domain::{LedgerCommand, PostedTransaction};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandEnvelope {
    pub command_id: Uuid,
    pub command: LedgerCommand,
}

#[derive(Debug, Clone)]
pub struct ParsedCommand {
    pub envelope: CommandEnvelope,
    pub payload_hash: Uuid,
    pub durable: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum CommandMessage {
    Envelope(CommandEnvelope),
    Legacy(LedgerCommand),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandOutcome {
    Id(Uuid),
    Posted(PostedTransaction),
    Unit,
}

#[derive(Debug, Clone)]
pub struct CommandExecution {
    pub outcome: CommandOutcome,
    pub replayed: bool,
}

impl CommandEnvelope {
    pub fn new(command: LedgerCommand) -> Self {
        Self {
            command_id: Uuid::now_v7(),
            command,
        }
    }
}

pub fn command_hash(command: &LedgerCommand) -> Result<Uuid, serde_json::Error> {
    let payload = serde_json::to_vec(command)?;
    Ok(Uuid::new_v5(&Uuid::NAMESPACE_OID, &payload))
}

pub fn parse_api_command(
    payload: &[u8],
    idempotency_key: Option<&str>,
) -> Result<CommandEnvelope, String> {
    if let Ok(envelope) = serde_json::from_slice::<CommandEnvelope>(payload) {
        return Ok(envelope);
    }

    let command: LedgerCommand = serde_json::from_slice(payload).map_err(|err| err.to_string())?;
    let command_id = match idempotency_key {
        Some(key) => {
            Uuid::parse_str(key).map_err(|_| "Idempotency-Key must be a UUID".to_string())?
        }
        None => Uuid::now_v7(),
    };
    Ok(CommandEnvelope {
        command_id,
        command,
    })
}

pub fn parse_command(payload: &[u8]) -> Result<ParsedCommand, serde_json::Error> {
    let message: CommandMessage = serde_json::from_slice(payload)?;
    let (mut envelope, durable) = match message {
        CommandMessage::Envelope(envelope) => (envelope, true),
        CommandMessage::Legacy(command) => (CommandEnvelope::new(command), false),
    };
    let payload_hash = command_hash(&envelope.command)?;
    if !durable {
        envelope.command_id = payload_hash;
    }
    Ok(ParsedCommand {
        envelope,
        payload_hash,
        durable,
    })
}

pub fn command_type(command: &LedgerCommand) -> &'static str {
    match command {
        LedgerCommand::CreateAccount(_) => "create_account",
        LedgerCommand::PostTransaction(_) => "post_transaction",
        LedgerCommand::PostFxTransaction(_) => "post_fx_transaction",
        LedgerCommand::SetFxRate(_) => "set_fx_rate",
        LedgerCommand::RevalueFxTransaction(_) => "revalue_fx_transaction",
        LedgerCommand::ReverseTransaction(_) => "reverse_transaction",
        LedgerCommand::HoldFunds(_) => "hold_funds",
        LedgerCommand::ReleaseHold(_) => "release_hold",
        LedgerCommand::SetAccountStatus(_) => "set_account_status",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CREATE_ACCOUNT: &str =
        r#"{"type":"create_account","code":"user:alice","currency":"USD"}"#;

    #[test]
    fn legacy_commands_get_a_deterministic_identity() {
        let parsed = parse_command(CREATE_ACCOUNT.as_bytes()).unwrap();

        assert!(!parsed.durable);
        assert_eq!(parsed.envelope.command_id, parsed.payload_hash);
        assert_eq!(
            parsed.envelope.command_id,
            command_hash(&parsed.envelope.command).unwrap()
        );
    }

    #[test]
    fn envelopes_preserve_the_supplied_identity() {
        let envelope = CommandEnvelope {
            command_id: Uuid::now_v7(),
            command: serde_json::from_str(CREATE_ACCOUNT).unwrap(),
        };
        let expected_id = envelope.command_id;
        let payload = serde_json::to_vec(&envelope).unwrap();
        let parsed = parse_command(&payload).unwrap();

        assert!(parsed.durable);
        assert_eq!(parsed.envelope.command_id, expected_id);
    }

    #[test]
    fn api_accepts_an_idempotency_key() {
        let key = Uuid::now_v7();
        let envelope =
            parse_api_command(CREATE_ACCOUNT.as_bytes(), Some(&key.to_string())).unwrap();

        assert_eq!(envelope.command_id, key);
    }
}
