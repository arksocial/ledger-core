use lapin::{
    options::{
        BasicAckOptions, BasicGetOptions, BasicNackOptions, BasicPublishOptions,
        QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
    BasicProperties, Channel,
};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct QueueMetrics {
    pub queue: QueueDepth,
    pub dlq: QueueDepth,
}

#[derive(Debug, Serialize)]
pub struct QueueDepth {
    pub name: String,
    pub messages: u32,
    pub consumers: u32,
}

pub async fn metrics(
    channel: &Channel,
    queue: &str,
    dlq: &str,
) -> Result<QueueMetrics, lapin::Error> {
    let queue = channel
        .queue_declare(
            queue,
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    let dlq = channel
        .queue_declare(
            dlq,
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    Ok(QueueMetrics {
        queue: QueueDepth {
            name: queue.name().to_string(),
            messages: queue.message_count(),
            consumers: queue.consumer_count(),
        },
        dlq: QueueDepth {
            name: dlq.name().to_string(),
            messages: dlq.message_count(),
            consumers: dlq.consumer_count(),
        },
    })
}

pub async fn check_broker_health(
    amqp_url: &str,
    queue: &str,
    dlq: &str,
) -> anyhow::Result<QueueMetrics> {
    let connection = lapin::Connection::connect(amqp_url, lapin::ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    let health = metrics(&channel, queue, dlq).await?;
    Ok(health)
}

pub async fn replay_dlq(
    channel: &Channel,
    exchange: &str,
    queue: &str,
    dlq: &str,
    limit: usize,
) -> anyhow::Result<usize> {
    replay_dlq_with_callback(channel, exchange, queue, dlq, limit, |_| {}).await
}

pub async fn replay_dlq_with_callback<F>(
    channel: &Channel,
    exchange: &str,
    queue: &str,
    dlq: &str,
    limit: usize,
    mut on_replayed: F,
) -> anyhow::Result<usize>
where
    F: FnMut(usize),
{
    let mut replayed = 0;

    for _ in 0..limit.min(100) {
        let Some(message) = channel.basic_get(dlq, BasicGetOptions::default()).await? else {
            break;
        };

        let mut headers = message.properties.headers().clone().unwrap_or_default();
        headers.insert("x-ledger-replay".into(), AMQPValue::Boolean(true));
        let properties = message.properties.clone().with_headers(headers);
        let confirmation = match channel
            .basic_publish(
                exchange,
                queue,
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                &message.data,
                properties,
            )
            .await
        {
            Ok(confirmation) => match confirmation.await {
                Ok(confirmation) => confirmation,
                Err(err) => {
                    message
                        .nack(BasicNackOptions {
                            requeue: true,
                            ..Default::default()
                        })
                        .await?;
                    return Err(err.into());
                }
            },
            Err(err) => {
                message
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await?;
                return Err(err.into());
            }
        };

        let acknowledged = confirmation.is_ack();
        let returned = confirmation.take_message();
        if !acknowledged || returned.is_some() {
            message
                .nack(BasicNackOptions {
                    requeue: true,
                    ..Default::default()
                })
                .await?;
            if returned.is_some() {
                return Err(anyhow::anyhow!("replay message was returned as unroutable"));
            }
            return Err(anyhow::anyhow!("replay publish was not acknowledged"));
        }

        message.ack(BasicAckOptions::default()).await?;
        replayed += 1;
        on_replayed(1);
    }

    Ok(replayed)
}

pub async fn replay_sequence(
    channel: &Channel,
    exchange: &str,
    queue: &str,
    payload: &serde_json::Value,
    sequence: i64,
) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(payload)?;
    let mut headers = FieldTable::default();
    headers.insert(
        "x-ledger-sequence".into(),
        AMQPValue::LongString(sequence.to_string().into()),
    );
    headers.insert("x-ledger-replay".into(), AMQPValue::Boolean(true));
    let confirmation = channel
        .basic_publish(
            exchange,
            queue,
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            &payload,
            BasicProperties::default()
                .with_delivery_mode(2)
                .with_headers(headers),
        )
        .await?
        .await?;
    let acknowledged = confirmation.is_ack();
    let returned = confirmation.take_message();
    if !acknowledged || returned.is_some() {
        return Err(anyhow::anyhow!(
            "sequence replay was not confirmed as routed"
        ));
    }
    Ok(())
}
