use lapin::{
    options::{
        BasicAckOptions, BasicGetOptions, BasicNackOptions, BasicPublishOptions,
        QueueDeclareOptions,
    },
    types::FieldTable,
    Channel,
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

pub async fn replay_dlq(
    channel: &Channel,
    exchange: &str,
    queue: &str,
    dlq: &str,
    limit: usize,
) -> Result<usize, lapin::Error> {
    let mut replayed = 0;

    for _ in 0..limit.min(100) {
        let Some(message) = channel.basic_get(dlq, BasicGetOptions::default()).await? else {
            break;
        };

        let confirmation = match channel
            .basic_publish(
                exchange,
                queue,
                BasicPublishOptions::default(),
                &message.data,
                message.properties.clone(),
            )
            .await
        {
            Ok(confirmation) => confirmation.await,
            Err(err) => {
                message
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await?;
                return Err(err);
            }
        };

        match confirmation {
            Ok(confirmation) if confirmation.is_ack() => {
                message.ack(BasicAckOptions::default()).await?;
                replayed += 1;
            }
            Ok(_) => {
                message
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await?;
                break;
            }
            Err(err) => {
                message
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await?;
                return Err(err);
            }
        }
    }

    Ok(replayed)
}
