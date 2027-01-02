use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use lapin::options::ConfirmSelectOptions;
use sqlx::Row;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::admin;
use crate::commands;
use crate::db::LedgerRepository;
use crate::metrics::OperationalMetrics;
use crate::reconciliation;
use crate::reports;
use crate::resilience::CircuitBreaker;

pub async fn run(
    addr: &str,
    token: String,
    repo: LedgerRepository,
    admin_context: AdminContext,
) -> anyhow::Result<()> {
    let socket: SocketAddr = addr
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid API_ADDR"))?;
    if !socket.ip().is_loopback() {
        return Err(anyhow::anyhow!("API_ADDR must be a loopback address"));
    }

    let listener = TcpListener::bind(socket).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let token = token.clone();
        let repo = repo.clone();
        let admin_context = admin_context.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_connection(stream, token, repo, admin_context).await {
                tracing::debug!(error = %err, "API connection ended with error");
            }
        });
    }
}

struct Request {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

#[derive(serde::Deserialize)]
struct ReplayRequest {
    confirm: bool,
    limit: Option<usize>,
}

#[derive(serde::Deserialize)]
struct ResumeRequest {
    confirm: bool,
}

pub type IntakeItem = (
    commands::CommandEnvelope,
    tokio::sync::oneshot::Sender<Result<bool, crate::error::LedgerError>>,
);

pub fn spawn_intake_batcher(
    repo: LedgerRepository,
    batch_size: usize,
    batch_timeout: std::time::Duration,
) -> tokio::sync::mpsc::Sender<IntakeItem> {
    let max_batch = batch_size.max(1);
    let channel_cap = (max_batch * 8).max(1_024);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<IntakeItem>(channel_cap);
    tokio::spawn(async move {
        let mut envelopes = Vec::with_capacity(max_batch);
        let mut responders = Vec::with_capacity(max_batch);
        while let Some((first_env, first_resp)) = rx.recv().await {
            envelopes.push(first_env);
            responders.push(first_resp);
            let deadline = tokio::time::Instant::now() + batch_timeout;
            while envelopes.len() < max_batch {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, rx.recv()).await {
                    Ok(Some((env, resp))) => {
                        envelopes.push(env);
                        responders.push(resp);
                    }
                    Ok(None) | Err(_) => break,
                }
            }
            match repo.enqueue_commands_batch(&envelopes).await {
                Ok(results) => {
                    for (resp, result) in responders.drain(..).zip(results) {
                        let _ = resp.send(result);
                    }
                }
                Err(err) => {
                    let message = err.to_string();
                    for resp in responders.drain(..) {
                        let _ = resp.send(Err(crate::error::LedgerError::Transient(
                            message.clone(),
                        )));
                    }
                }
            }
            envelopes.clear();
        }
    });
    tx
}

#[derive(Clone)]
pub struct AdminContext {
    pub replay_lock: Arc<Mutex<()>>,
    pub metrics: Arc<OperationalMetrics>,
    pub intake_breaker: CircuitBreaker,
    pub relay_breaker: CircuitBreaker,
    pub domain_event_relay_breaker: CircuitBreaker,
    pub consumer_breaker: CircuitBreaker,
    pub intake_tx: tokio::sync::mpsc::Sender<IntakeItem>,
    pub amqp_url: String,
    pub exchange: String,
    pub queue: String,
    pub dlq: String,
}

async fn handle_connection(
    mut stream: TcpStream,
    token: String,
    repo: LedgerRepository,
    admin_context: AdminContext,
) -> anyhow::Result<()> {
    let mut is_first_request = true;
    loop {
        let request = match tokio::time::timeout(
            std::time::Duration::from_secs(10),
            read_request(&mut stream),
        )
        .await
        {
            Ok(Ok(request)) => request,
            Ok(Err(err)) => {
                if !is_first_request && err.to_string() == "connection closed before headers" {
                    return Ok(());
                }
                return write_response(
                    &mut stream,
                    400,
                    serde_json::json!({ "error": err.to_string() }),
                    false,
                )
                .await;
            }
            Err(_) => {
                if !is_first_request {
                    return Ok(());
                }
                return write_response(
                    &mut stream,
                    408,
                    serde_json::json!({ "error": "request timeout" }),
                    false,
                )
                .await;
            }
        };
        is_first_request = false;
        let keep_alive = !request
            .headers
            .get("connection")
            .map(|value| value.eq_ignore_ascii_case("close"))
            .unwrap_or(false);
        let authorized = request
            .headers
            .get("authorization")
            .map(|value| token_matches(value, &token))
            .unwrap_or(false);
        if !authorized {
            return write_response(
                &mut stream,
                401,
                serde_json::json!({ "error": "unauthorized" }),
                false,
            )
            .await;
        }

        let (path, query) = request
            .path
            .split_once('?')
            .unwrap_or((request.path.as_str(), ""));
        let idempotency_key = request.headers.get("idempotency-key").map(String::as_str);
        match route(
            &request.method,
            path,
            query,
            &request.body,
            idempotency_key,
            &repo,
            &admin_context,
        )
        .await
        {
            Ok((status, body)) => {
                write_response(&mut stream, status, body, keep_alive).await?;
                if !keep_alive {
                    return Ok(());
                }
            }
            Err(err) => {
                tracing::error!(error = %err, "API request failed");
                return write_response(
                    &mut stream,
                    500,
                    serde_json::json!({ "error": "internal error" }),
                    false,
                )
                .await;
            }
        }
    }
}

async fn read_request(stream: &mut TcpStream) -> anyhow::Result<Request> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(anyhow::anyhow!("connection closed before headers"));
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = find_subslice(&buffer, b"\r\n\r\n") {
            break position + 4;
        }
        if buffer.len() > 16 * 1024 {
            return Err(anyhow::anyhow!("request headers too large"));
        }
    };

    let header_text = std::str::from_utf8(&buffer[..header_end])?;
    let mut lines = header_text.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| anyhow::anyhow!("missing request line"))?;
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("missing method"))?
        .to_string();
    let path = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("missing path"))?
        .to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }

    if headers.contains_key("transfer-encoding") {
        return Err(anyhow::anyhow!("transfer encoding is not supported"));
    }

    let content_length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    if content_length > 1024 * 1024 {
        return Err(anyhow::anyhow!("request body too large"));
    }

    let mut body = buffer[header_end..].to_vec();
    while body.len() < content_length {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(anyhow::anyhow!("connection closed during body"));
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);

    Ok(Request {
        method,
        path,
        headers,
        body,
    })
}

async fn route(
    method: &str,
    path: &str,
    query: &str,
    body: &[u8],
    idempotency_key: Option<&str>,
    repo: &LedgerRepository,
    admin_context: &AdminContext,
) -> anyhow::Result<(u16, serde_json::Value)> {
    match (method, path) {
        ("POST", "/commands") => {
            if repo.writer_paused().await? || admin_context.intake_breaker.is_open() {
                return Ok((
                    503,
                    serde_json::json!({ "error": "command intake paused" }),
                ));
            }
            let envelope = match commands::parse_api_command(body, idempotency_key) {
                Ok(envelope) => envelope,
                Err(err) => {
                    return Ok((400, serde_json::json!({ "error": err })));
                }
            };
            let command_id = envelope.command_id;
            let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
            if admin_context.intake_tx.send((envelope, resp_tx)).await.is_err() {
                return Ok((
                    503,
                    serde_json::json!({ "error": "command intake unavailable" }),
                ));
            }
            match resp_rx.await {
                Ok(Ok(_)) => Ok((
                    202,
                    serde_json::json!({
                        "status": "accepted",
                        "command_id": command_id,
                    }),
                )),
                Ok(Err(err)) if err.is_permanent() => {
                    Ok((400, serde_json::json!({ "error": err.to_string() })))
                }
                Ok(Err(err)) => Err(err.into()),
                Err(_) => Ok((
                    503,
                    serde_json::json!({ "error": "command intake dropped" }),
                )),
            }
        }
        ("POST", "/commands/batch") => {
            const MAX_API_BATCH_SIZE: usize = 500;
            if repo.writer_paused().await? || admin_context.intake_breaker.is_open() {
                return Ok((
                    503,
                    serde_json::json!({ "error": "command intake paused" }),
                ));
            }
            let envelopes = match commands::parse_api_command_batch(body, MAX_API_BATCH_SIZE) {
                Ok(envelopes) => envelopes,
                Err(err) => {
                    return Ok((400, serde_json::json!({ "error": err })));
                }
            };
            let results = repo.enqueue_commands_batch(&envelopes).await?;
            let items: Vec<serde_json::Value> = envelopes
                .iter()
                .zip(results)
                .map(|(envelope, result)| match result {
                    Ok(true) => serde_json::json!({
                        "command_id": envelope.command_id,
                        "status": "accepted",
                    }),
                    Ok(false) => serde_json::json!({
                        "command_id": envelope.command_id,
                        "status": "duplicate",
                    }),
                    Err(err) => serde_json::json!({
                        "command_id": envelope.command_id,
                        "status": "rejected",
                        "error": err.to_string(),
                    }),
                })
                .collect();
            Ok((
                202,
                serde_json::json!({
                    "status": "accepted",
                    "count": items.len(),
                    "results": items,
                }),
            ))
        }
        ("GET", "/health") => {
            let intake = admin_context.intake_breaker.snapshot();
            let relay = admin_context.relay_breaker.snapshot();
            let domain_event_relay = admin_context.domain_event_relay_breaker.snapshot();
            let consumer = admin_context.consumer_breaker.snapshot();
            let any_open = intake.state == "open"
                || relay.state == "open"
                || domain_event_relay.state == "open"
                || consumer.state == "open";
            let status = if repo.writer_paused().await? {
                "paused"
            } else if any_open {
                "degraded"
            } else {
                "ok"
            };
            Ok((
                200,
                serde_json::json!({
                    "status": status,
                    "writer_paused": repo.writer_paused().await?,
                    "circuit_breakers": {
                        "intake": intake,
                        "relay": relay,
                        "domain_event_relay": domain_event_relay,
                        "consumer": consumer,
                    },
                }),
            ))
        }
        ("GET", "/metrics") => {
            let queue_metrics = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                admin::check_broker_health(
                    &admin_context.amqp_url,
                    &admin_context.queue,
                    &admin_context.dlq,
                ),
            )
            .await;
            let queue_metrics = match queue_metrics {
                Ok(Ok(health)) => health,
                Ok(Err(_)) => {
                    return Ok((503, serde_json::json!({ "error": "broker unavailable" })))
                }
                Err(_) => {
                    return Ok((
                        408,
                        serde_json::json!({ "error": "broker metrics timeout" }),
                    ))
                }
            };
            Ok((
                200,
                serde_json::json!({
                    "queue": queue_metrics.queue,
                    "dlq": queue_metrics.dlq,
                    "operational": admin_context.metrics.snapshot(),
                    "failsafe": {
                        "writer_paused": repo.writer_paused().await?,
                        "circuit_breakers": {
                            "intake": admin_context.intake_breaker.snapshot(),
                            "relay": admin_context.relay_breaker.snapshot(),
                            "domain_event_relay": admin_context
                                .domain_event_relay_breaker
                                .snapshot(),
                            "consumer": admin_context.consumer_breaker.snapshot(),
                        },
                    },
                }),
            ))
        }
        ("POST", "/failsafe/resume") => {
            let request: ResumeRequest = match serde_json::from_slice(body) {
                Ok(request) => request,
                Err(_) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "invalid resume request" }),
                    ))
                }
            };
            if !request.confirm {
                return Ok((
                    400,
                    serde_json::json!({ "error": "resume confirmation is required" }),
                ));
            }
            let reconciliation = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                reconciliation::check_once(repo),
            )
            .await;
            match reconciliation {
                Ok(Ok(true)) => {
                    let broker_health = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        admin::check_broker_health(
                            &admin_context.amqp_url,
                            &admin_context.queue,
                            &admin_context.dlq,
                        ),
                    )
                    .await;
                    match broker_health {
                        Ok(Ok(health)) if health.queue.consumers > 0 => {
                            repo.resume_writer("operator confirmed reconciliation").await?;
                            admin_context.intake_breaker.record_success();
                            admin_context.relay_breaker.record_success();
                            admin_context.domain_event_relay_breaker.record_success();
                            admin_context.consumer_breaker.record_success();
                            Ok((200, serde_json::json!({ "status": "resumed" })))
                        }
                        Ok(Ok(_)) => Ok((
                            503,
                            serde_json::json!({ "error": "writer is not consuming" }),
                        )),
                        Ok(Err(_)) => Ok((
                            503,
                            serde_json::json!({ "error": "broker health check failed" }),
                        )),
                        Err(_) => Ok((
                            408,
                            serde_json::json!({ "error": "broker health check timeout" }),
                        )),
                    }
                }
                Ok(Ok(false)) => Ok((
                    409,
                    serde_json::json!({ "error": "reconciliation still failing" }),
                )),
                Ok(Err(_)) => Ok((
                    503,
                    serde_json::json!({ "error": "reconciliation check failed" }),
                )),
                Err(_) => Ok((
                    408,
                    serde_json::json!({ "error": "reconciliation check timeout" }),
                )),
            }
        }
        ("POST", "/dlq/replay") => {
            let request: ReplayRequest = match serde_json::from_slice(body) {
                Ok(request) => request,
                Err(_) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "invalid replay request" }),
                    ))
                }
            };
            if !request.confirm {
                return Ok((
                    400,
                    serde_json::json!({ "error": "replay confirmation is required" }),
                ));
            }
            let limit = request.limit.unwrap_or(100);
            if limit == 0 {
                return Ok((
                    400,
                    serde_json::json!({ "error": "limit must be positive" }),
                ));
            }
            let replay = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                let _guard = admin_context.replay_lock.lock().await;
                let connection = lapin::Connection::connect(
                    &admin_context.amqp_url,
                    lapin::ConnectionProperties::default(),
                )
                .await?;
                let channel = connection.create_channel().await?;
                channel
                    .confirm_select(ConfirmSelectOptions::default())
                    .await?;
                admin::replay_dlq_with_callback(
                    &channel,
                    &admin_context.exchange,
                    &admin_context.queue,
                    &admin_context.dlq,
                    limit,
                    |count| {
                        admin_context.metrics.command_replayed(count);
                    },
                )
                .await
            })
            .await;
            let replayed = match replay {
                Ok(Ok(replayed)) => replayed,
                Ok(Err(err)) => {
                    return Ok((
                        503,
                        serde_json::json!({ "error": format!("replay failed: {err}") }),
                    ))
                }
                Err(_) => return Ok((408, serde_json::json!({ "error": "replay timeout" }))),
            };
            Ok((
                200,
                serde_json::json!({ "status": "replayed", "replayed": replayed }),
            ))
        }
        ("GET", "/reports/trial-balance") => {
            let Some(currency) =
                query_param(query, "currency").and_then(reports::normalize_currency)
            else {
                return Ok((
                    400,
                    serde_json::json!({ "error": "currency must be a 3-letter ISO code" }),
                ));
            };
            let report = match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                reports::trial_balance(repo.pool(), &currency),
            )
            .await
            {
                Ok(report) => report?,
                Err(_) => {
                    return Ok((
                        408,
                        serde_json::json!({ "error": "trial balance report timeout" }),
                    ))
                }
            };
            Ok((200, serde_json::to_value(report)?))
        }
        ("GET", "/fx-rates") => {
            let Some(base) = query_param(query, "base").and_then(reports::normalize_currency)
            else {
                return Ok((
                    400,
                    serde_json::json!({ "error": "base must be a 3-letter ISO code" }),
                ));
            };
            let Some(quote) = query_param(query, "quote").and_then(reports::normalize_currency)
            else {
                return Ok((
                    400,
                    serde_json::json!({ "error": "quote must be a 3-letter ISO code" }),
                ));
            };
            let rows = sqlx::query(
                r#"
                SELECT base_currency, quote_currency, rate::text AS rate, source, effective_at
                FROM fx_rates
                WHERE base_currency = $1 AND quote_currency = $2
                ORDER BY effective_at DESC
                LIMIT 100
                "#,
            )
            .bind(base)
            .bind(quote)
            .fetch_all(repo.pool())
            .await?;
            let rates: Vec<serde_json::Value> = rows
                .iter()
                .map(|row| {
                    let base: String = row.get("base_currency");
                    let quote: String = row.get("quote_currency");
                    let rate: String = row.get("rate");
                    let source: String = row.get("source");
                    let effective_at: DateTime<Utc> = row.get("effective_at");
                    serde_json::json!({
                        "base_currency": base,
                        "quote_currency": quote,
                        "rate": rate,
                        "source": source,
                        "effective_at": effective_at,
                    })
                })
                .collect();
            Ok((200, serde_json::Value::Array(rates)))
        }
        ("GET", path) if path.starts_with("/commands/") => {
            let id = match Uuid::parse_str(&path["/commands/".len()..]) {
                Ok(id) => id,
                Err(_) => {
                    return Ok((400, serde_json::json!({ "error": "invalid command id" })));
                }
            };
            let receipt = sqlx::query(
                r#"
                SELECT status, result, error, created_at, updated_at
                FROM command_receipts
                WHERE command_id = $1
                "#,
            )
            .bind(id)
            .fetch_optional(repo.pool())
            .await?;
            if let Some(row) = receipt {
                let status: String = row.get("status");
                let created_at: DateTime<Utc> = row.get("created_at");
                let updated_at: DateTime<Utc> = row.get("updated_at");
                let mut body = serde_json::json!({
                    "command_id": id,
                    "status": status,
                    "created_at": created_at,
                    "updated_at": updated_at,
                });
                if status == "succeeded" {
                    let result: serde_json::Value = row.get("result");
                    body["result"] = result;
                } else if status == "failed_permanent" {
                    let error: String = row.get("error");
                    body["error"] = serde_json::Value::String(error);
                }
                return Ok((200, body));
            }
            let outbox = sqlx::query("SELECT status FROM command_outbox WHERE command_id = $1")
                .bind(id)
                .fetch_optional(repo.pool())
                .await?;
            if let Some(row) = outbox {
                let outbox_status: String = row.get("status");
                return Ok((
                    200,
                    serde_json::json!({
                        "command_id": id,
                        "status": "pending",
                        "outbox_status": outbox_status,
                    }),
                ));
            }
            Ok((404, serde_json::json!({ "error": "command not found" })))
        }
        ("GET", path) if account_path_code(path, "/balance").is_some() => {
            let Some(code) = account_path_code(path, "/balance") else {
                return Ok((400, serde_json::json!({ "error": "invalid account code" })));
            };
            if code.is_empty() {
                return Ok((400, serde_json::json!({ "error": "invalid account code" })));
            }
            let as_of = match parse_as_of(query) {
                Ok(as_of) => as_of,
                Err(message) => {
                    return Ok((400, serde_json::json!({ "error": message })));
                }
            };
            let report = match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                reports::account_balance(repo.pool(), code, as_of),
            )
            .await
            {
                Ok(report) => report?,
                Err(_) => {
                    return Ok((
                        408,
                        serde_json::json!({ "error": "account balance report timeout" }),
                    ));
                }
            };
            match report {
                Some(report) => Ok((200, serde_json::to_value(report)?)),
                None => Ok((404, serde_json::json!({ "error": "account not found" }))),
            }
        }
        ("GET", path) if account_path_code(path, "/statement").is_some() => {
            let Some(code) = account_path_code(path, "/statement") else {
                return Ok((400, serde_json::json!({ "error": "invalid account code" })));
            };
            if code.is_empty() {
                return Ok((400, serde_json::json!({ "error": "invalid account code" })));
            }
            let as_of = match parse_as_of(query) {
                Ok(as_of) => as_of,
                Err(message) => {
                    return Ok((400, serde_json::json!({ "error": message })));
                }
            };
            let (limit, before) = match parse_pagination(query) {
                Ok(pagination) => pagination,
                Err(message) => {
                    return Ok((400, serde_json::json!({ "error": message })));
                }
            };
            let report = match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                reports::account_statement(repo.pool(), code, as_of, limit, before),
            )
            .await
            {
                Ok(report) => report?,
                Err(_) => {
                    return Ok((
                        408,
                        serde_json::json!({ "error": "account statement timeout" }),
                    ));
                }
            };
            match report {
                Some(report) => Ok((200, serde_json::to_value(report)?)),
                None => Ok((404, serde_json::json!({ "error": "account not found" }))),
            }
        }
        ("GET", path) if account_path_code(path, "/entries").is_some() => {
            let Some(code) = account_path_code(path, "/entries") else {
                return Ok((400, serde_json::json!({ "error": "invalid account code" })));
            };
            if code.is_empty() {
                return Ok((400, serde_json::json!({ "error": "invalid account code" })));
            }
            let (limit, before) = match parse_pagination(query) {
                Ok(pagination) => pagination,
                Err(message) => {
                    return Ok((400, serde_json::json!({ "error": message })));
                }
            };
            let report = match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                reports::account_entries(repo.pool(), code, limit, before),
            )
            .await
            {
                Ok(report) => report?,
                Err(_) => {
                    return Ok((
                        408,
                        serde_json::json!({ "error": "account entries timeout" }),
                    ));
                }
            };
            match report {
                Some(report) => Ok((200, serde_json::to_value(report)?)),
                None => Ok((404, serde_json::json!({ "error": "account not found" }))),
            }
        }
        ("GET", path) if path.starts_with("/holds/") => {
            let id = match Uuid::parse_str(&path["/holds/".len()..]) {
                Ok(id) => id,
                Err(_) => {
                    return Ok((400, serde_json::json!({ "error": "invalid hold id" })));
                }
            };
            let row = sqlx::query(
                r#"
                SELECT f.id, a.code AS account_code, f.idempotency_key, f.amount,
                       f.status, f.created_at, f.released_at
                FROM fund_holds f
                JOIN accounts a ON a.id = f.account_id
                WHERE f.id = $1
                "#,
            )
            .bind(id)
            .fetch_optional(repo.pool())
            .await?;
            match row {
                Some(row) => Ok((200, hold_json(&row))),
                None => Ok((404, serde_json::json!({ "error": "hold not found" }))),
            }
        }
        ("GET", path) if path.starts_with("/accounts/") => {
            let code = &path["/accounts/".len()..];
            let mut tx = repo.pool().begin().await?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *tx)
                .await?;
            let row = sqlx::query(
                r#"
                SELECT id, code, currency, balance, held_balance, status, allow_negative, version, created_at
                FROM accounts
                WHERE code = $1
                "#,
            )
            .bind(code)
            .fetch_optional(&mut *tx)
            .await?;
            match row {
                Some(row) => {
                    let id: Uuid = row.get("id");
                    let code: String = row.get("code");
                    let currency: String = row.get("currency");
                    let balance: i64 = row.get("balance");
                    let held_balance: i64 = row.get("held_balance");
                    let available_balance = balance - held_balance;
                    let status: String = row.get("status");
                    let allow_negative: bool = row.get("allow_negative");
                    let version: i64 = row.get("version");
                    let created_at: DateTime<Utc> = row.get("created_at");
                    let hold_rows = sqlx::query(
                        r#"
                        SELECT f.id, a.code AS account_code, f.idempotency_key, f.amount,
                               f.status, f.created_at, f.released_at
                        FROM fund_holds f
                        JOIN accounts a ON a.id = f.account_id
                        WHERE f.account_id = $1
                        ORDER BY f.created_at, f.id
                        "#,
                    )
                    .bind(id)
                    .fetch_all(&mut *tx)
                    .await?;
                    let holds: Vec<serde_json::Value> = hold_rows.iter().map(hold_json).collect();
                    tx.commit().await?;
                    Ok((
                        200,
                        serde_json::json!({
                            "id": id,
                            "code": code,
                            "currency": currency,
                            "balance": balance,
                            "held_balance": held_balance,
                            "available_balance": available_balance,
                            "status": status,
                            "allow_negative": allow_negative,
                            "version": version,
                            "created_at": created_at,
                            "holds": holds,
                        }),
                    ))
                }
                None => {
                    tx.commit().await?;
                    Ok((404, serde_json::json!({ "error": "account not found" })))
                }
            }
        }
        ("GET", path) if path.starts_with("/transactions/") => {
            let id = match Uuid::parse_str(&path["/transactions/".len()..]) {
                Ok(id) => id,
                Err(_) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "invalid transaction id" }),
                    ));
                }
            };
            let mut tx = repo.pool().begin().await?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *tx)
                .await?;
            let row = sqlx::query(
                r#"
                SELECT id, idempotency_key, description, metadata, created_at
                FROM transactions
                WHERE id = $1
                "#,
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
            match row {
                Some(row) => {
                    let id: Uuid = row.get("id");
                    let idempotency_key: String = row.get("idempotency_key");
                    let description: String = row.get("description");
                    let metadata: serde_json::Value = row.get("metadata");
                    let created_at: DateTime<Utc> = row.get("created_at");
                    let entry_rows = sqlx::query(
                        r#"
                        SELECT e.id, e.transaction_id, a.code AS account_code, e.currency,
                               e.amount, e.balance_after, e.created_at
                        FROM entries e
                        JOIN accounts a ON a.id = e.account_id
                        WHERE e.transaction_id = $1
                        ORDER BY e.id
                        "#,
                    )
                    .bind(id)
                    .fetch_all(&mut *tx)
                    .await?;
                    let entries: Vec<serde_json::Value> =
                        entry_rows.iter().map(entry_json).collect();
                    tx.commit().await?;
                    Ok((
                        200,
                        serde_json::json!({
                            "id": id,
                            "idempotency_key": idempotency_key,
                            "description": description,
                            "metadata": metadata,
                            "created_at": created_at,
                            "entries": entries,
                        }),
                    ))
                }
                None => {
                    tx.commit().await?;
                    Ok((404, serde_json::json!({ "error": "transaction not found" })))
                }
            }
        }
        _ => Ok((404, serde_json::json!({ "error": "not found" }))),
    }
}

fn account_path_code<'a>(path: &'a str, suffix: &str) -> Option<&'a str> {
    path.strip_prefix("/accounts/")?.strip_suffix(suffix)
}

fn parse_pagination(query: &str) -> Result<(usize, Option<i64>), &'static str> {
    let limit = match query_param(query, "limit") {
        Some(value) => match value.parse::<usize>() {
            Ok(limit) if (1..=100).contains(&limit) => limit,
            _ => return Err("limit must be between 1 and 100"),
        },
        None => 50,
    };
    let before = match query_param(query, "before") {
        Some(value) => match value.parse::<i64>() {
            Ok(before) if before > 0 => Some(before),
            _ => return Err("before must be a positive entry ID"),
        },
        None => None,
    };
    Ok((limit, before))
}

fn parse_as_of(query: &str) -> Result<Option<DateTime<Utc>>, &'static str> {
    let Some(value) = query_param(query, "as_of") else {
        return Ok(None);
    };
    let decoded =
        decode_query_component(value).map_err(|_| "as_of must be an RFC3339 timestamp")?;
    DateTime::parse_from_rfc3339(&decoded)
        .map(|value| Some(value.with_timezone(&Utc)))
        .map_err(|_| "as_of must be an RFC3339 timestamp")
}

fn decode_query_component(value: &str) -> Result<String, ()> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err(());
            }
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).map_err(|_| ())?;
            let byte = u8::from_str_radix(hex, 16).map_err(|_| ())?;
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| ())
}

fn entry_json(row: &sqlx::postgres::PgRow) -> serde_json::Value {
    let entry_id: i64 = row.get("id");
    let transaction_id: Uuid = row.get("transaction_id");
    let account_code: String = row.get("account_code");
    let currency: String = row.get("currency");
    let amount: i64 = row.get("amount");
    let balance_after: i64 = row.get("balance_after");
    let created_at: DateTime<Utc> = row.get("created_at");
    serde_json::json!({
        "id": entry_id,
        "transaction_id": transaction_id,
        "account_code": account_code,
        "currency": currency,
        "amount": amount,
        "balance_after": balance_after,
        "created_at": created_at,
    })
}

fn hold_json(row: &sqlx::postgres::PgRow) -> serde_json::Value {
    let hold_id: Uuid = row.get("id");
    let account_code: String = row.get("account_code");
    let idempotency_key: String = row.get("idempotency_key");
    let amount: i64 = row.get("amount");
    let status: String = row.get("status");
    let created_at: DateTime<Utc> = row.get("created_at");
    let released_at: Option<DateTime<Utc>> = row.get("released_at");
    serde_json::json!({
        "id": hold_id,
        "account_code": account_code,
        "idempotency_key": idempotency_key,
        "amount": amount,
        "status": status,
        "created_at": created_at,
        "released_at": released_at,
    })
}

fn query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        if name == key {
            Some(value)
        } else {
            None
        }
    })
}

fn token_matches(header: &str, token: &str) -> bool {
    let expected = format!("Bearer {token}");
    let left = header.as_bytes();
    let right = expected.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right.iter()) {
        difference |= a ^ b;
    }
    difference == 0
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn write_response(
    stream: &mut TcpStream,
    status: u16,
    body: serde_json::Value,
    keep_alive: bool,
) -> anyhow::Result<()> {
    let body = serde_json::to_vec(&body)?;
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        408 => "Request Timeout",
        409 => "Conflict",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    };
    let connection_header = if keep_alive { "keep-alive" } else { "close" };
    let headers = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {connection_header}\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(&body).await?;
    if !keep_alive {
        stream.shutdown().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use sqlx::postgres::PgPoolOptions;

    use super::*;
    use crate::metrics::OperationalMetrics;

    #[test]
    fn as_of_parser_accepts_raw_and_encoded_rfc3339() {
        let raw = parse_as_of("as_of=2027-01-01T00:00:00+00:00")
            .unwrap()
            .unwrap();
        let encoded = parse_as_of("as_of=2027-01-01T00%3A00%3A00%2B00%3A00")
            .unwrap()
            .unwrap();
        assert_eq!(raw, encoded);
        assert!(parse_as_of("as_of=not-a-time").is_err());
        assert!(parse_as_of("as_of=2027-01-01T00%3A00%3A00%ZZ").is_err());
    }

    #[test]
    fn pagination_parser_validates_limits_and_cursors() {
        assert_eq!(parse_pagination("").unwrap(), (50, None));
        assert_eq!(
            parse_pagination("limit=1&before=42").unwrap(),
            (1, Some(42))
        );
        assert!(parse_pagination("limit=0").is_err());
        assert!(parse_pagination("limit=101").is_err());
        assert!(parse_pagination("before=0").is_err());
    }

    #[tokio::test]
    async fn invalid_api_inputs_return_bad_requests() -> anyhow::Result<()> {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://ledger@127.0.0.1:1/postgres")?;
        let repo = LedgerRepository::new_unfenced(pool);
        let (intake_tx, _intake_rx) = tokio::sync::mpsc::channel(1);
        let context = AdminContext {
            replay_lock: Arc::new(tokio::sync::Mutex::new(())),
            metrics: Arc::new(OperationalMetrics::default()),
            intake_breaker: CircuitBreaker::new(1, Duration::from_secs(1)),
            relay_breaker: CircuitBreaker::new(1, Duration::from_secs(1)),
            domain_event_relay_breaker: CircuitBreaker::new(1, Duration::from_secs(1)),
            consumer_breaker: CircuitBreaker::new(1, Duration::from_secs(1)),
            intake_tx,
            amqp_url: String::new(),
            exchange: String::new(),
            queue: String::new(),
            dlq: String::new(),
        };

        let (status, _) = route("GET", "/fx-rates", "", &[], None, &repo, &context).await?;
        assert_eq!(status, 400);
        let (status, _) = route(
            "GET",
            "/transactions/not-a-uuid",
            "",
            &[],
            None,
            &repo,
            &context,
        )
        .await?;
        assert_eq!(status, 400);
        let (status, _) = route(
            "GET",
            "/accounts/example/balance",
            "as_of=not-a-time",
            &[],
            None,
            &repo,
            &context,
        )
        .await?;
        assert_eq!(status, 400);
        let (status, _) = route(
            "GET",
            "/accounts/example/statement",
            "limit=0",
            &[],
            None,
            &repo,
            &context,
        )
        .await?;
        assert_eq!(status, 400);
        let (status, _) =
            route("GET", "/accounts//entries", "", &[], None, &repo, &context).await?;
        assert_eq!(status, 400);
        Ok(())
    }
}
