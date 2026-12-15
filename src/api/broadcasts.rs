//! CRUD handlers for broadcasts (mountpoint streams).

use axum::extract::{Extension, Json, Path, Request, State};
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

use crate::api::routes::AppState;
use crate::config::{AppConfig, BroadcastConfig, SourceConfig};
use crate::error::EngineError;
use crate::types::Quality;
use crate::types::Codec;

/// Request body for creating a new broadcast.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CreateBroadcastBody {
    /// Mountpoint name (must be unique).
    pub mountpoint: String,
    /// Whether the broadcast is active.
    #[serde(default)]
    pub enabled: bool,
    /// Source configuration.
    pub source: SourceConfig,
    /// Human-readable station name.
    #[serde(default)]
    pub station_name: Option<String>,
    /// Allowed quality levels; empty means all (low, medium, high, original).
    #[serde(default)]
    pub allowed_qualities: Vec<Quality>,
    /// Allowed codecs; empty means all (opus, mp3, aac, aacplus).
    #[serde(default)]
    pub allowed_codecs: Vec<Codec>,
    /// Override global auth requirement for this broadcast.
    #[serde(default)]
    pub authentication_required: Option<bool>,
    /// Extra tokens that may access only this broadcast.
    #[serde(default)]
    pub tokens: Vec<String>,
    /// Allow passthrough of original stream.
    #[serde(default = "default_true")]
    pub allow_passthrough: bool,
}

fn default_true() -> bool {
    true
}

/// Request body for patch (partial update) a broadcast.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct PatchBroadcastBody {
    /// Whether the broadcast is active.
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Human-readable station name.
    #[serde(default)]
    pub station_name: Option<Option<String>>,
    /// Allowed quality levels.
    #[serde(default)]
    pub allowed_qualities: Option<Vec<Quality>>,
    /// Allowed codecs.
    #[serde(default)]
    pub allowed_codecs: Option<Vec<Codec>>,
    /// Override global auth requirement.
    #[serde(default)]
    pub authentication_required: Option<Option<bool>>,
    /// Extra tokens.
    #[serde(default)]
    pub tokens: Option<Vec<String>>,
    /// Allow passthrough.
    #[serde(default)]
    pub allow_passthrough: Option<bool>,
}

/// Validate that the request contains a correct `x-api-key` header.
fn validate_api_key(req: &Request, cfg: &AppConfig) -> Result<()> {
    let key = req
        .headers()
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !cfg.security.api_tokens.contains(&key.into()) {
        return Err(EngineError::Forbidden("invalid or missing x-api-key".into()).into());
    }
    Ok(())
}

/// Respond with JSON and a status code.
fn json_response(body: Value, status: StatusCode) -> Response {
    let mut res = axum::body::Body::from(serde_json::to_string(&body).unwrap_or_default()).into_response();
    *res.status_mut() = status;
    res
}

/// GET /api/v1/broadcasts/:mountpoint
/// Returns the broadcast data if the API key is valid.
pub async fn get_broadcast(
    State(state): State<AppState>,
    Path(mountpoint): Path<String>,
    Request: Request,
) -> Result<impl IntoResponse> {
    validate_api_key(&Request, state.cfg.clone())?;
    let broadcasts = &state.cfg.broadcasts;
    let broadcast = broadcasts.get(&mountpoint).ok_or_else(|| {
        EngineError::NotFound(format!("Broadcast {} not found", mountpoint).into())
    })?;
    Ok((
        StatusCode::OK,
        json_response(
            serde_json::json!({
                "mountpoint": mountpoint,
                "enabled": broadcast.enabled,
                "source": broadcast.source,
                "station_name": broadcast.station_name,
                "allowed_qualities": broadcast.allowed_quality_names().into_iter().collect::<Vec<_>>(),
                "allowed_codecs": if broadcast.allowed_codecs.is_empty() {
                    vec!["opus", "mp3", "aac", "aacplus"]
                } else {
                    broadcast.allowed_codecs.iter().map(|c| c.as_str()).collect::<Vec<_>>()
                },
                "authentication_required": broadcast.auth_required(state.cfg.security.require_authentication),
                "tokens": &broadcast.tokens,
                "allow_passthrough": broadcast.allow_passthrough,
            }),
            StatusCode::OK,
        ),
    ))
}

/// POST /api/v1/broadcasts
/// Creates a new broadcast. Requires valid x-api-key.
pub async fn create_broadcast(
    State(state): State<AppState>,
    mut Request: Request,
    Json(body): Json<CreateBroadcastBody>,
) -> Result<impl IntoResponse> {
    validate_api_key(&Request, state.cfg.clone())?;
    let mountpoint = &body.mountpoint;
    if state.cfg.broadcasts.contains_key(mountpoint) {
        return Err(EngineError::BadRequest("Mountpoint already exists".into()).into());
    }
    let config = BroadcastConfig {
        enabled: body.enabled,
        source: body.source,
        station_name: body.station_name.clone(),
        allowed_qualities: body.allowed_qualities,
        allowed_codecs: body.allowed_codecs,
        authentication_required: body.authentication_required,
        tokens: body.tokens,
        allow_passthrough: body.allow_passthrough,
    };
    // Insert into shared config using Arc make_mut
    let mut cfg = axum::extract::Arc::make_mut(&state.cfg);
    cfg.broadcasts.insert(mountpoint.to_string(), config);
    Ok((
        StatusCode::CREATED,
        json_response(
            serde_json::json!({
                "mountpoint": body.mountpoint,
                "status": "created"
            }),
            StatusCode::CREATED,
        ),
    ))
}

/// PATCH /api/v1/broadcasts/:mountpoint
/// Partial update of a broadcast. Only supplied fields are changed.
pub async fn patch_broadcast(
    State(state): State<AppState>,
    Path(mountpoint): Path<String>,
    mut Request: Request,
    Json(mut patch): Json<PatchBroadcastBody>,
) -> Result<impl IntoResponse> {
    validate_api_key(&Request, state.cfg.clone())?;
    let cfg = axum::extract::Arc::make_mut(&state.cfg);
    let broadcast = cfg.broadcasts.get_mut(mountpoint).ok_or_else(|| {
        EngineError::NotFound(format!("Broadcast {} not found", mountpoint).into())
    })?;
    // Apply partial updates
    if let Some(enabled) = patch.enabled {
        broadcast.enabled = enabled;
    }
    if let Some(station_name) = patch.station_name {
        *broadcast.station_name = station_name;
    }
    if let Some(ref quals) = patch.allowed_qualities {
        broadcast.allowed_qualities = quals.clone();
    }
    if let Some(ref codecs) = patch.allowed_codecs {
        broadcast.allowed_codecs = codecs.clone();
    }
    if let Some(ref auth) = patch.authentication_required {
        broadcast.authentication_required = Some(*auth);
    }
    if let Some(ref tokens) = patch.tokens {
        broadcast.tokens = tokens.clone();
    }
    if let Some(allow) = patch.allow_passthrough {
        broadcast.allow_passthrough = allow;
    }
    Ok((
        StatusCode::OK,
        json_response(
            serde_json::json!({
                "mountpoint": mountpoint,
                "status": "updated"
            }),
            StatusCode::OK,
        ),
    ))
}

/// DELETE /api/v1/broadcasts/:mountpoint
/// Drops the broadcast and active listeners.
pub async fn delete_broadcast(
    State(state): State<AppState>,
    Path(mountpoint): Path<String>,
    mut Request: Request,
) -> Result<impl IntoResponse> {
    validate_api_key(&Request, state.cfg.clone())?;
    let mut cfg = axum::extract::Arc::make_mut(&state.cfg);
    if cfg.broadcasts.remove(mountpoint).is_some() {
        Ok((
            StatusCode::NO_CONTENT,
            json_response(
                serde_json::json!({ "result": "deleted" }),
                StatusCode::NO_CONTENT,
            ),
        ))
    } else {
        Err(EngineError::NotFound(format!("Broadcast {} not found", mountpoint).into()).into())
    }
}
