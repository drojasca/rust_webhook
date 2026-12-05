mod api_key;
mod auth;
mod db_queries;
mod orchestrator;
mod request_processor_util;

use axum::middleware::from_fn_with_state;
use axum::{
    extract::{Extension, State},
    http::StatusCode,
    routing::{post, put},
    Json, Router,
};
use jsonschema::Validator;
use serde::{Deserialize, Serialize};
use sqlx::{Pool, Postgres};
use std::collections::HashMap;
use std::error::Error;

use crate::auth::AuthorizedUser;

const UNIQUE_VIOLATION_SQLSTATE: &str = "23505";

#[derive(Serialize)]
pub(crate) struct ApiKey {
    pub(crate) api_key: String,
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
pub(crate) struct AppState {
    pub(crate) validators: HashMap<String, Validator>,
    pub(crate) pool: Pool<Postgres>,
}

#[derive(Deserialize)]
struct EventPayload {
    event_type: String,
    payload: serde_json::Value,
}

#[derive(Deserialize)]
struct SubscribePayload {
    #[serde(
        deserialize_with = "request_processor_util::deserialize_unique_urls"
    )]
    post_urls: Vec<String>,
    event: String,
}

#[derive(Deserialize)]
struct UpdatePayload {
    #[serde(
        deserialize_with = "request_processor_util::deserialize_unique_urls"
    )]
    post_urls: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let db_url = "postgresql://user:password@db:5432/my_database";
    let pool = request_processor_util::initialize_db(db_url).await?;
    match std::env::args().nth(1).as_deref() {
        None | Some("server") => start_server(pool).await,
        Some("notification-processor") => {
            orchestrator::run(pool, db_url).await
        }
        Some(argument) => Err(format!(
            "unknown mode {argument:?}; use `server` or `notification-processor`"
        )
        .into()),
    }
}

async fn start_server(pool: Pool<Postgres>) -> Result<(), Box<dyn Error>> {
    let validators =
        request_processor_util::initialize_event_schemas(&pool).await?;
    let app_state = AppState { validators, pool };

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
async fn event_handler(
    Extension(auth_user): Extension<AuthorizedUser>,
    State(state): State<AppState>,
    Json(body): Json<EventPayload>,
) -> Result<Json<EventIdResponse>, (StatusCode, &'static str)> {
    let is_valid = match state.validators.get(&body.event_type) {
        Some(validator) => validator.is_valid(&body.payload),
        None => return Err((StatusCode::NOT_FOUND, "Unknown event")),
    };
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
    request_processor_util::create_api_key(
        &state,
        api_key::Permission::Subscriber,
    )
    .await
}

async fn create_pub_handler(
    State(state): State<AppState>,
) -> Result<Json<ApiKey>, (StatusCode, &'static str)> {
    request_processor_util::create_api_key(
        &state,
        api_key::Permission::Publisher,
    )
    .await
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
