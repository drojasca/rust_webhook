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

enum PermissionRequirement {
    Admin,
    Subscriber,
    Publisher,
}

fn has_permission(
    user: &AuthorizedUser,
    requirement: PermissionRequirement,
) -> bool {
    match requirement {
        PermissionRequirement::Admin => user.permission == "admin",
        PermissionRequirement::Subscriber => {
            user.permission == "subscribe"
                || user.permission == "admin"
                || user.permission == "publish"
        }
        PermissionRequirement::Publisher => {
            user.permission == "publish" || user.permission == "admin"
        }
    }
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
        let result = crate::db_queries::get_api_key(&state.pool, &key_hash)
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
        let subscription_key_id =
            crate::db_queries::get_subscription_key_id(&state.pool, sub_id)
                .await
                .map_err(|err| {
                    tracing::error!("Failed to execute query: {:?}", err);
                    (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
                })?;
        let Some(subscription_key_id) = subscription_key_id else {
            return Err((StatusCode::NOT_FOUND, "Subscription not found"));
        };

        if subscription_key_id != key_id {
            return Err((StatusCode::FORBIDDEN, "Not authorized"));
        }
        Ok(AuthenticatedUser { sub_id })
    }
}

pub(crate) async fn require_admin(
    auth_user: AuthorizedUser,
    req: Request,
    next: Next,
) -> Response {
    if !has_permission(&auth_user, PermissionRequirement::Admin) {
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
    if !has_permission(&auth_user, PermissionRequirement::Subscriber) {
        return (StatusCode::FORBIDDEN, "insufficient priviledges")
            .into_response();
    }
    req.extensions_mut().insert(auth_user);
    next.run(req).await
}

pub(crate) async fn require_pub(
    auth_user: AuthorizedUser,
    mut req: Request,
    next: Next,
) -> Response {
    if !has_permission(&auth_user, PermissionRequirement::Publisher) {
        return (StatusCode::FORBIDDEN, "insufficient priviledges")
            .into_response();
    }
    req.extensions_mut().insert(auth_user);
    next.run(req).await
}
