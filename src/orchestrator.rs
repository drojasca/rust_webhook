use lapin::{
    options::BasicPublishOptions,
    types::{AMQPValue, FieldTable},
    BasicProperties,
};
use sqlx::{Pool, Postgres};
use std::error::Error;
use std::time::Duration;
use tokio::time::{self, MissedTickBehavior};

use crate::{
    db_queries::{get_new_deliveries, set_delivery_status},
    rabbitmq_helpers,
};

#[derive(serde::Serialize)]
pub(crate) struct EventMessage {
    #[serde(rename = "deliveryId")]
    delivery_id: String,
}

pub(crate) async fn run(pool: Pool<Postgres>) -> Result<(), Box<dyn Error>> {
    let channel = rabbitmq_helpers::initialize_rabbitmq().await?;
    println!("Producer Ready!");
    let mut ticker = time::interval(Duration::from_secs(2));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        ticker.tick().await;
        let deliveries = get_new_deliveries(&pool).await?;
        for delivery in deliveries {
            println!(
                "deliveryId: {}, lock_id: {}",
                delivery.delivery_id, delivery.lock_id
            );

            let mut headers = FieldTable::default();
            headers.insert("x-attempt".into(), AMQPValue::LongInt(1));

            let properties = BasicProperties::default().with_headers(headers);
            let message = EventMessage {
                delivery_id: delivery.delivery_id.to_string(),
            };

            let payload = serde_json::to_vec(&message)?;
            let publish_result = channel
                .basic_publish(
                    rabbitmq_helpers::EVENTS_EXCHANGE.into(),
                    rabbitmq_helpers::EVENT_ROUTING_KEY.into(),
                    BasicPublishOptions::default(),
                    &payload,
                    properties,
                )
                .await;
            let event_status = match publish_result {
                Err(err) => {
                    tracing::error!(
                        "Delivery {:?} failed to publish: {:?}",
                        delivery.delivery_id,
                        err
                    );
                    "Failed"
                }
                Ok(confirmation) => match confirmation.await {
                    Ok(lapin::Confirmation::Ack(_)) => "Published",
                    Ok(lapin::Confirmation::Nack(_)) => {
                        tracing::error!(
                            "RabbitMQ negatively acknowledged delivery {:?}",
                            delivery.delivery_id
                        );
                        "Failed"
                    }
                    Ok(lapin::Confirmation::NotRequested) => {
                        tracing::error!(
                            "RabbitMQ confirmation was not requested for delivery {:?}",
                            delivery.delivery_id
                        );
                        "Failed"
                    }
                    Err(err) => {
                        tracing::error!(
                            "Waiting for RabbitMQ confirmation failed for delivery {:?}: {:?}",
                            delivery.delivery_id,
                            err
                        );
                        "Failed"
                    }
                },
            };
            let db_result = set_delivery_status(
                &pool,
                delivery.delivery_id,
                delivery.lock_id,
                event_status,
            )
            .await
            .map_err(|err| err);

            match db_result {
                Ok(rows_updated) => {
                    if rows_updated == 0 {
                        tracing::error!(
                            "Delivery {:?} failed to update status due to lock changing",
                            delivery.delivery_id,
                        );
                    }
                }
                Err(err) => {
                    tracing::error!(
                        "Delivery {:?} failed to update status: {:?}",
                        delivery.delivery_id,
                        err
                    );
                }
            }
        }
    }
}
