use crate::{api_key, db_queries, ApiKey, AppState};
use axum::{http::StatusCode, Json};
use jsonschema::Validator;
use lapin::{Channel, Connection, ConnectionProperties};
use serde::{Deserialize, Deserializer};
use sqlx::{postgres::PgPoolOptions, Pool, Postgres};
use std::collections::{HashMap, HashSet};
use std::error::Error;

pub(crate) fn deserialize_unique_urls<'de, D>(
    deserializer: D,
) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let urls = Vec::<String>::deserialize(deserializer)?;
    let mut seen = HashSet::new();

    Ok(urls
        .into_iter()
        .filter(|url| seen.insert(url.clone()))
        .collect())
}

pub(crate) async fn initialize_event_schemas(
    pool: &Pool<Postgres>,
) -> Result<HashMap<String, Validator>, Box<dyn Error>> {
    let mut validator_map: HashMap<String, Validator> = HashMap::new();
    let event_types =
        sqlx::query!("SELECT event_type, event_schema FROM event_types")
            .fetch_all(pool)
            .await?;

    for row in event_types {
        let validator = jsonschema::validator_for(&row.event_schema)?;
        validator_map.insert(row.event_type, validator);
    }

    Ok(validator_map)
}

pub(crate) async fn initialize_db() -> Result<Pool<Postgres>, sqlx::Error> {
    let url = "postgresql://user:password@db:5432/my_database";
    let pool = PgPoolOptions::new().connect(&url).await?;
    println!("Connected to the database!");
    Ok(pool)
}

pub(crate) async fn initialize_rabbitmq() -> Result<Channel, Box<dyn Error>> {
    let connection = Connection::connect(
        "amqp://guest:guest@rabbitmq:5672", // rabbitMQ connection string,
        ConnectionProperties::default(),
    )
    .await?;

    let channel = connection.create_channel().await?;
    println!("Initialized rabbitmq!");
    Ok(channel)
}

pub(crate) async fn create_api_key(
    state: &AppState,
    permission: api_key::Permission,
) -> Result<Json<ApiKey>, (StatusCode, &'static str)> {
    let permission_name = permission.as_str();
    let api_key = api_key::generate_api_key(permission);
    let key_hash = api_key::hash_key(&api_key);

    db_queries::insert_api_key(&state.pool, &key_hash, permission_name)
        .await
        .map_err(|err| {
            tracing::error!("Failed to execute query: {:?}", err);
            (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        })?;

    Ok(Json(ApiKey { api_key }))
}
