use crate::api_key;

use axum::{
    extract::FromRequestParts,
    extract::Path,
    extract::Request,
    http::{request::Parts, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use sqlx::types::Uuid;
#[derive(Clone)]

pub(crate) struct AuthorizedUser {
    pub(crate) key_id: Uuid,
    pub(crate) permission: String,
}

impl FromRequestParts<crate::AppState> for AuthorizedUser {
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &crate::AppState,
    ) -> Result<Self, Self::Rejection> {
        let Some(header_value) = parts.headers.get("bearer") else {
            return Err((StatusCode::UNAUTHORIZED, "Missing auth token"));
        };

        let api_key = header_value.to_str().map_err(|err| {
            tracing::warn!("Invalid authorization header: {:?}", err);
            (StatusCode::UNAUTHORIZED, "Invalid auth token")
        })?;

        let key_hash = api_key::hash_key(api_key);
        let result = sqlx::query!(
            "SELECT key_id, permission FROM 
            api_keys WHERE
            key_hash = $1",
            key_hash
        )
        .fetch_optional(&state.pool)
        .await
        .map_err(|err| {
            tracing::error!("Failed to execute query: {:?}", err);
            (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        })?;

        let Some(auth) = result else {
            return Err((StatusCode::UNAUTHORIZED, "Invalid auth token"));
        };

        Ok(AuthorizedUser {
            key_id: auth.key_id,
            permission: auth.permission,
        })
    }
}

#[derive(serde::Deserialize)]
struct SubPath {
    sub_id: String,
}
pub(crate) struct AuthenticatedUser {
    pub(crate) sub_id: Uuid,
}

impl FromRequestParts<crate::AppState> for AuthenticatedUser {
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &crate::AppState,
    ) -> Result<Self, Self::Rejection> {
        let auth_user =
            AuthorizedUser::from_request_parts(&mut *parts, &state).await?;
        // SHOULD INDICATE IF USER DOES NOT HAVE PERMISSION
        let Path(SubPath { sub_id }) =
            Path::<SubPath>::from_request_parts(parts, state)
                .await
                .map_err(|_| {
                    (StatusCode::BAD_REQUEST, "invalid subscription id")
                })?;

        let sub_id = Uuid::parse_str(&sub_id).map_err(|err| {
            tracing::warn!("Invalid subscription id: {:?}", err);
            (StatusCode::BAD_REQUEST, "invalid subscription id")
        })?;

        let key_id = auth_user.key_id;
        let result = sqlx::query!(
            r#"SELECT EXISTS(
                SELECT 1
                FROM subscriptions
                WHERE sub_id = $1 AND key_id = $2
            )"#,
            &sub_id,
            &key_id
        )
        .fetch_one(&state.pool)
        .await
        .map_err(|err| {
            tracing::error!("Failed to execute query: {:?}", err);
            (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        })?;
        match result.exists {
            Some(true) => {}
            Some(false) => {
                return Err((StatusCode::NOT_FOUND, "subscription not found"));
            }
            None => {
                tracing::error!("Subscription check returned NULL");
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal server error",
                ));
            }
        }
        Ok(AuthenticatedUser { sub_id })
    }
}

pub(crate) async fn require_admin(
    auth_user: AuthorizedUser,
    req: Request,
    next: Next,
) -> Response {
    if auth_user.permission != "admin" {
        return (StatusCode::FORBIDDEN, "insufficient priviledges")
            .into_response();
    }
    next.run(req).await
}

pub(crate) async fn require_sub(
    auth_user: AuthorizedUser,
    mut req: Request,
    next: Next,
) -> Response {
    if auth_user.permission != "subscribe" && auth_user.permission != "admin" {
        return (StatusCode::FORBIDDEN, "insufficient priviledges")
            .into_response();
    }
    req.extensions_mut().insert(auth_user);
    next.run(req).await
}
