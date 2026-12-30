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
    pub replay: bool,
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
        if envelope.command_id.is_nil() {
            return Err("command_id must be a non-nil UUID".to_string());
        }
        return Ok(envelope);
    }

    let command: LedgerCommand = serde_json::from_slice(payload).map_err(|err| err.to_string())?;
    let command_id = match idempotency_key {
        Some(key) => {
            let id = Uuid::parse_str(key)
                .map_err(|_| "Idempotency-Key must be a UUID".to_string())?;
            if id.is_nil() {
                return Err("Idempotency-Key must be a non-nil UUID".to_string());
            }
            id
        }
        None => command_hash(&command).map_err(|err| err.to_string())?,
    };
    Ok(CommandEnvelope {
        command_id,
        command,
    })
}

pub fn parse_api_command_batch(
    payload: &[u8],
    max_batch: usize,
) -> Result<Vec<CommandEnvelope>, String> {
    let items: Vec<serde_json::Value> =
        serde_json::from_slice(payload).map_err(|err| err.to_string())?;
    if items.is_empty() {
        return Err("batch must not be empty".to_string());
    }
    if items.len() > max_batch {
        return Err(format!("batch size exceeds maximum of {max_batch}"));
    }

    let mut envelopes = Vec::with_capacity(items.len());
    for (idx, item) in items.into_iter().enumerate() {
        let message: CommandMessage =
            serde_json::from_value(item).map_err(|err| format!("item {idx}: {err}"))?;
        let envelope = match message {
            CommandMessage::Envelope(envelope) => {
                if envelope.command_id.is_nil() {
                    return Err(format!("item {idx}: command_id must be a non-nil UUID"));
                }
                envelope
            }
            CommandMessage::Legacy(command) => CommandEnvelope {
                command_id: command_hash(&command).map_err(|err| format!("item {idx}: {err}"))?,
                command,
            },
        };
        envelopes.push(envelope);
    }
    Ok(envelopes)
}

pub fn parse_command(payload: &[u8]) -> Result<ParsedCommand, serde_json::Error> {
    parse_command_with_replay(payload, false)
}

pub fn parse_command_with_replay(
    payload: &[u8],
    replay: bool,
) -> Result<ParsedCommand, serde_json::Error> {
    let message: CommandMessage = serde_json::from_slice(payload)?;
    let (mut envelope, durable) = match message {
        CommandMessage::Envelope(envelope) => (envelope, true),
        CommandMessage::Legacy(command) => (CommandEnvelope::new(command), false),
    };
    if durable && envelope.command_id.is_nil() {
        return Err(<serde_json::Error as serde::de::Error>::custom(
            "command_id must be a non-nil UUID",
        ));
    }
    let payload_hash = command_hash(&envelope.command)?;
    if !durable {
        envelope.command_id = payload_hash;
    }
    Ok(ParsedCommand {
        envelope,
        payload_hash,
        durable,
        replay,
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

    #[test]
    fn api_defaults_to_a_deterministic_identity() {
        let first = parse_api_command(CREATE_ACCOUNT.as_bytes(), None).unwrap();
        let second = parse_api_command(CREATE_ACCOUNT.as_bytes(), None).unwrap();

        assert_eq!(first.command_id, second.command_id);
    }

    #[test]
    fn api_rejects_nil_identities() {
        let envelope = CommandEnvelope {
            command_id: Uuid::nil(),
            command: serde_json::from_str(CREATE_ACCOUNT).unwrap(),
        };
        let payload = serde_json::to_vec(&envelope).unwrap();

        assert!(parse_api_command(&payload, None).is_err());
        assert!(parse_command(&payload).is_err());
        assert!(parse_api_command(CREATE_ACCOUNT.as_bytes(), Some(&Uuid::nil().to_string())).is_err());
    }

    #[test]
    fn replay_is_explicit() {
        let parsed = parse_command_with_replay(CREATE_ACCOUNT.as_bytes(), true).unwrap();

        assert!(parsed.replay);
        assert!(!parse_command(CREATE_ACCOUNT.as_bytes()).unwrap().replay);
    }

    #[test]
    fn api_batch_accepts_envelopes_and_legacy_commands() {
        let id = Uuid::now_v7();
        let payload = serde_json::json!([
            {
                "command_id": id,
                "command": serde_json::from_str::<LedgerCommand>(CREATE_ACCOUNT).unwrap()
            },
            serde_json::from_str::<LedgerCommand>(CREATE_ACCOUNT).unwrap()
        ]);
        let bytes = serde_json::to_vec(&payload).unwrap();
        let envelopes = parse_api_command_batch(&bytes, 10).unwrap();

        assert_eq!(envelopes.len(), 2);
        assert_eq!(envelopes[0].command_id, id);
        assert_eq!(
            envelopes[1].command_id,
            command_hash(&envelopes[1].command).unwrap()
        );
    }

    #[test]
    fn api_batch_rejects_empty_oversized_and_nil_ids() {
        assert!(parse_api_command_batch(b"[]", 10).is_err());

        let single = serde_json::from_str::<serde_json::Value>(CREATE_ACCOUNT).unwrap();
        let two = serde_json::to_vec(&vec![single.clone(), single]).unwrap();
        assert!(parse_api_command_batch(&two, 1).is_err());

        let nil_envelope = serde_json::to_vec(&serde_json::json!([{
            "command_id": Uuid::nil(),
            "command": serde_json::from_str::<LedgerCommand>(CREATE_ACCOUNT).unwrap()
        }]))
        .unwrap();
        assert!(parse_api_command_batch(&nil_envelope, 10).is_err());
    }
}
