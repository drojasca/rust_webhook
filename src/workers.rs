use futures_lite::StreamExt;
use lapin::message::Delivery;
use sqlx::{Pool, Postgres};
use std::error::Error;

use crate::{
    db_queries::{fail_delivery, get_delivery_info},
    orchestrator::EventMessage,
    rabbitmq_helpers::{
        ack_delivery, create_event_consumer, get_attempt, initialize_rabbitmq,
        nack_delivery, publish_retry_message, MAX_ATTEMPTS,
    },
};

async fn handle_retry_limit(
    pool: &Pool<Postgres>,
    delivery: &Delivery,
    message: &EventMessage,
) {
    match fail_delivery(pool, &message.delivery_id, &message.lock_id).await {
        Ok(rows_updated) if rows_updated > 0 => {
            tracing::error!(
                "Delivery failed after reaching maximum attempts: delivery_id={}, lock_id={}",
                message.delivery_id,
                message.lock_id
            );
        }
        Ok(_) => {
            tracing::error!(
                "Failed to mark delivery as failed due to lock mismatch: delivery_id={}, lock_id={}",
                message.delivery_id,
                message.lock_id
            );
        }
        Err(err) => {
            tracing::error!(
                "Failed to mark delivery as failed: delivery_id={}, lock_id={}, error={err}",
                message.delivery_id,
                message.lock_id
            );
        }
    }

    nack_delivery(delivery, "maximum retry attempts reached").await;
}

pub(crate) async fn run(
    pool: Pool<Postgres>,
    num_workers: i32,
) -> Result<(), Box<dyn Error>> {
    let channel = initialize_rabbitmq().await?;
    let mut workers = tokio::task::JoinSet::new();
    for i in 0..num_workers {
        // Initialize worker
        let tag = format!("worker{i}");
        let error_rate: f64 = rand::random_range(0.0..1.0);
        let mut consumer = create_event_consumer(&channel, tag.clone()).await?;
        let worker_channel = channel.clone();
        let worker_pool = pool.clone();

        workers.spawn(async move {
            tracing::info!("Consumer worker {tag} started");
            while let Some(result) = consumer.next().await {
                let delivery = match result {
                    Ok(delivery) => delivery,
                    Err(err) => {
                        tracing::error!(
                            "Failed to read message from queue: {err}"
                        );
                        continue;
                    }
                };

                let message = match serde_json::from_slice::<EventMessage>(
                    &delivery.data,
                ) {
                    Ok(message) => message,
                    Err(err) => {
                        tracing::error!(
                            "Failed to deserialize message: {err}"
                        );
                        continue;
                    }
                };

                tracing::info!(
                    "Message retrieved: delivery_id={}, lock_id={}",
                    message.delivery_id,
                    message.lock_id
                );

                let attempt = match get_attempt(delivery.properties.headers().as_ref()) {
                    Some(attempt) => attempt,
                    None => continue,
                };

                let post_url = match get_delivery_info(
                    &worker_pool,
                    &message.delivery_id,
                    &message.lock_id,
                )
                .await
                {
                    Ok(Some(delivery_post)) => delivery_post.post_url,
                    Ok(None) => {
                        tracing::warn!(
                            "No delivery info found for delivery_id={}, lock_id={}",
                            message.delivery_id,
                            message.lock_id
                        );
                        nack_delivery(
                            &delivery,
                            "no matching delivery information",
                        )
                        .await;
                        continue;
                    }
                    Err(err) => {
                        tracing::error!(
                            "Failed to retrieve delivery info: {err}"
                        );
                        publish_retry_message(
                            &worker_channel,
                            &delivery,
                            attempt,
                        ).await;
                        continue;
                    }
                };
                tracing::info!("Delivery info retrieved for post URL: {post_url}");

                let value: f64 = rand::random_range(0.0..1.0);

                if value < error_rate {
                    tracing::error!(
                        "Failed to send message to: {post_url}"
                    );

                    if attempt >= MAX_ATTEMPTS {
                        handle_retry_limit(&worker_pool, &delivery, &message).await;
                        continue;
                    }

                    publish_retry_message(
                        &worker_channel,
                        &delivery,
                        attempt,
                    )
                    .await;
                } else {
                    tracing::info!(
                        "Successfully sent message to: {post_url}"
                    );
                    ack_delivery(&delivery, "successful delivery").await;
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
