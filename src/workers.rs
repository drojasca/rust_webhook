use futures_lite::StreamExt;
use lapin::{
    options::{BasicAckOptions, BasicConsumeOptions, BasicNackOptions},
    types::{AMQPValue, FieldTable},
};
use std::error::Error;

use crate::{
    orchestrator::EventMessage,
    rabbitmq_helpers::{
        initialize_rabbitmq, publish_to_exchange, EVENTS_EXCHANGE,
        EVENTS_QUEUE, EVENTS_RETRY_ROUTING_KEY, MAX_ATTEMPTS,
    },
};

pub(crate) async fn run() -> Result<(), Box<dyn Error>> {
    let channel = initialize_rabbitmq().await?;
    let mut workers = tokio::task::JoinSet::new();
    for i in 0..10 {
        let tag = format!("worker{i}");
        let error_rate: f64 = rand::random_range(0.0..1.0);
        let mut consumer = channel
            .basic_consume(
                EVENTS_QUEUE.into(),
                tag.clone().into(), // Unique consumer tag
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;
        let worker_channel = channel.clone();
        workers.spawn(async move {
            tracing::info!("Consumer worker {tag} started");
            while let Some(result) = consumer.next().await {
                let delivery = match result {
                    Ok(delivery) => delivery,
                    Err(_err) => {
                        continue;
                    }
                };

                let message = match serde_json::from_slice::<EventMessage>(
                    &delivery.data,
                ) {
                    Ok(message) => message,
                    Err(_err) => {
                        continue;
                    }
                };

                let value: f64 = rand::random_range(0.0..1.0);

                if value < error_rate {
                    if let Some(headers) = delivery.properties.headers() {
                        let attempt = match headers.inner().get("x-attempt") {
                            Some(AMQPValue::LongInt(attempt)) => {
                                tracing::info!("Attempt: {attempt}");
                                attempt
                            }
                            Some(other) => {
                                tracing::warn!("Unexpected x-attempt header value: {other:?}");
                                continue;
                            }
                            None => {
                                tracing::warn!(
                                    "Message has no x-attempt header"
                                );
                                continue;
                            }
                        };

                        if attempt < MAX_ATTEMPTS {
                            let publish_result = publish_to_exchange(
                                &worker_channel,
                                EVENTS_EXCHANGE,
                                EVENTS_RETRY_ROUTING_KEY,
                                attempt + 1,
                                &delivery.data,
                            )
                            .await
                            .map_err(|err| err.to_string());

                            match publish_result {
                                Ok(()) => {
                                    if let Err(err) = delivery
                                        .ack(BasicAckOptions::default())
                                        .await
                                    {
                                        tracing::error!(
                                            "Failed to acknowledge retried message: {err}"
                                        );
                                    }
                                }
                                Err(err) => {
                                    tracing::error!(
                                        "Failed to write message back: {err}"
                                    );
                                    if let Err(nack_err) = delivery
                                        .nack(BasicNackOptions::default())
                                        .await
                                    {
                                        tracing::error!(
                                            "Failed to reject message after retry publish failed: {nack_err}"
                                        );
                                    }
                                }
                            }
                        } else {
                            if let Err(nack_err) =
                                delivery.nack(BasicNackOptions::default()).await
                            {
                                tracing::error!(
                                    "Failed to reject message after retry publish failed: {nack_err}"
                                );
                            }
                        }
                    }
                } else {
                    tracing::info!(
                        "Message retrieved: {0}",
                        message.delivery_id
                    );
                    if let Err(err) = delivery
                        .ack(BasicAckOptions::default())
                        .await
                    {
                        tracing::error!(
                            "Failed to acknowledge retried message: {err}"
                        );
                    }
                }
            }
        });
    }

    while let Some(result) = workers.join_next().await {
        match result {
            Ok(()) => {}
            Err(_err) => {}
        }
    }
    Ok(())
}
