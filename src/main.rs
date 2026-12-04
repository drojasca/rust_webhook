mod api_key;
mod auth;
mod db_queries;

use axum::middleware::from_fn_with_state;
use axum::{
    extract::{Extension, State},
    http::StatusCode,
    routing::{post, put},
    Json, Router,
};
use jsonschema::Validator;
use lapin::{Channel, Connection, ConnectionProperties};
use serde::{Deserialize, Deserializer, Serialize};
use sqlx::{postgres::PgPoolOptions, Pool, Postgres};
use std::collections::{HashMap, HashSet};
use std::error::Error;

use crate::auth::AuthorizedUser;

const UNIQUE_VIOLATION_SQLSTATE: &str = "23505";

#[derive(Serialize)]
struct ApiKey {
    api_key: String,
}

#[derive(Serialize)]
struct EventIdResponse {
    event_id: String,
}

#[derive(Serialize)]
struct SubId {
    sub_id: String,
}

#[derive(Clone)]
struct AppState {
    validators: HashMap<String, Validator>,
    pool: Pool<Postgres>,
    queue: Channel,
}

#[derive(Deserialize)]
struct EventPayload {
    event_type: String,
    payload: serde_json::Value,
}

fn deserialize_unique_urls<'de, D>(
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

#[derive(Deserialize)]
struct SubscribePayload {
    #[serde(deserialize_with = "deserialize_unique_urls")]
    post_urls: Vec<String>,
    event: String,
}

#[derive(Deserialize)]
struct UpdatePayload {
    #[serde(deserialize_with = "deserialize_unique_urls")]
    post_urls: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let pool = initialize_db().await?;
    let validators = initialize_event_schemas(&pool).await?;
    let channel = initialize_rabbitmq().await?;

    let app_state = AppState {
        validators,
        pool,
        queue: channel,
    };

    let app: Router = Router::new()
        .route(
            "/event",
            post(event_handler).layer(from_fn_with_state(
                app_state.clone(),
                auth::require_pub,
            )),
        )
        .route("/create/subscriber", post(create_sub_handler))
        .route(
            "/create/publisher",
            post(create_pub_handler).layer(from_fn_with_state(
                app_state.clone(),
                auth::require_admin,
            )),
        )
        .route(
            "/subscribe",
            post(sub_handler).layer(from_fn_with_state(
                app_state.clone(),
                auth::require_sub,
            )),
        )
        .route(
            "/subscription/{sub_id}",
            put(sub_update_handler).delete(sub_delete_handler),
        )
        .with_state(app_state);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn initialize_event_schemas(
    pool: &Pool<Postgres>,
) -> Result<HashMap<String, Validator>, Box<dyn Error>> {
    let mut validator_map: HashMap<String, Validator> = HashMap::new();
    let event_types =
        sqlx::query!("SELECT event_type, event_schema FROM event_types",)
            .fetch_all(pool)
            .await?;

    for row in event_types {
        let validator = jsonschema::validator_for(&row.event_schema)?;
        validator_map.insert(row.event_type, validator);
    }

    Ok(validator_map)
}

async fn initialize_db() -> Result<Pool<Postgres>, sqlx::Error> {
    let url = "postgresql://user:password@db:5432/my_database";
    let pool = PgPoolOptions::new().connect(&url).await?;
    println!("Connected to the database!");
    Ok(pool)
}

async fn initialize_rabbitmq() -> Result<Channel, Box<dyn Error>> {
    // connect to RabbitMQ server
    let connection = Connection::connect(
        "amqp://guest:guest@rabbitmq:5672", // rabbitMQ connection string
        ConnectionProperties::default(),
    )
    .await?;

    // create a communication channel
    let channel = connection.create_channel().await?;

    println!("Initialized rabbitmq!");
    Ok(channel)
}

async fn event_handler(
    Extension(auth_user): Extension<AuthorizedUser>,
    State(state): State<AppState>,
    Json(body): Json<EventPayload>,
) -> Result<Json<EventIdResponse>, (StatusCode, &'static str)> {
    let is_valid = match state.validators.get(&body.event_type) {
        Some(validator) => validator.is_valid(&body.payload),
        None => return Err((StatusCode::NOT_FOUND, "Unknown event")),
    };
    // TODO: check if event has subs before adding to table
    if !is_valid {
        return Err((StatusCode::BAD_REQUEST, "Invalid payload"));
    }

    let event_record = db_queries::create_event(
        &state.pool,
        auth_user.key_id,
        body.event_type,
        body.payload,
    )
    .await
    .map_err(|err| {
        tracing::error!("Failed to insert event: {:?}", err);
        (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
    })?;
    let event_id = event_record.event_id.to_string();

    Ok(Json(EventIdResponse { event_id }))
}

async fn create_sub_handler(
    State(state): State<AppState>,
) -> Result<Json<ApiKey>, (StatusCode, &'static str)> {
    create_api_key(&state, api_key::Permission::Subscriber).await
}

async fn create_pub_handler(
    State(state): State<AppState>,
) -> Result<Json<ApiKey>, (StatusCode, &'static str)> {
    create_api_key(&state, api_key::Permission::Publisher).await
}

async fn create_api_key(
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

async fn sub_handler(
    Extension(auth_user): Extension<AuthorizedUser>,
    State(state): State<AppState>,
    Json(body): Json<SubscribePayload>,
) -> Result<Json<SubId>, (StatusCode, &'static str)> {
    if !state.validators.contains_key(&body.event) {
        return Err((StatusCode::BAD_REQUEST, "Unknown event"));
    }
    let mut tx = state.pool.begin().await.map_err(|err| {
        tracing::error!("Failed to begin transaction: {:?}", err);
        (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
    })?;

    let res = db_queries::insert_subscription(
        &mut *tx,
        auth_user.key_id,
        &body.event,
    )
    .await
    .map_err(|err| {
        let is_dup = err.as_database_error().is_some_and(|db_err| {
            db_err.code().as_deref() == Some(UNIQUE_VIOLATION_SQLSTATE)
                && db_err.constraint() == Some("subscriptions_pkey")
        });
        if is_dup {
            return (StatusCode::CONFLICT, "Subscription already exists");
        }
        tracing::error!("Failed to create subscription: {:?}", err);
        (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
    })?;
    let sub_id = res.sub_id;

    for url in body.post_urls {
        db_queries::insert_subscription_url(&mut *tx, sub_id, &url)
            .await
            .map_err(|err| {
                tracing::error!(
                    "Failed to associate subscription with url: {:?}",
                    err
                );
                (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
            })?;
    }

    tx.commit().await.map_err(|err| {
        tracing::error!("Transaction Failed: {:?}", err);
        (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
    })?;

    Ok(Json(SubId {
        sub_id: sub_id.to_string(),
    }))
}

async fn sub_update_handler(
    authenticated_user: auth::AuthenticatedUser,
    State(state): State<AppState>,
    Json(body): Json<UpdatePayload>,
) -> Result<Json<SubId>, (StatusCode, &'static str)> {
    let sub_id = authenticated_user.sub_id;

    let mut tx = state.pool.begin().await.map_err(|err| {
        tracing::error!("Failed to begin transaction: {:?}", err);
        (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
    })?;

    db_queries::delete_subscription_urls(&mut *tx, sub_id)
        .await
        .map_err(|err| {
            tracing::error!("Failed to delete subscription urls: {:?}", err);
            (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        })?;

    for url in body.post_urls {
        db_queries::insert_subscription_url(&mut *tx, sub_id, &url)
            .await
            .map_err(|err| {
                tracing::error!(
                    "Failed to associate subscription with url: {:?}",
                    err
                );
                (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
            })?;
    }

    tx.commit().await.map_err(|err| {
        tracing::error!("Transaction Failed: {:?}", err);
        (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
    })?;

    Ok(Json(SubId {
        sub_id: sub_id.to_string(),
    }))
}

async fn sub_delete_handler(
    authenticated_user: auth::AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<StatusCode, (StatusCode, &'static str)> {
    let sub_id = authenticated_user.sub_id;

    db_queries::delete_subscription(&state.pool, sub_id)
        .await
        .map_err(|err| {
            tracing::error!("Failed to delete subscription: {:?}", err);
            (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        })?;
    Ok(StatusCode::OK)
}
