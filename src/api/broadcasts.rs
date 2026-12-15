//! CRUD handlers for broadcasts (mountpoint streams).

use axum::extract::{Json, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

use crate::api::routes::AppState;
use crate::config::{AppConfig, BroadcastConfig, SourceConfig};
use crate::error::{EngineError, Result};
use crate::types::{Codec, Quality};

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
fn validate_api_key(headers: &HeaderMap, cfg: &AppConfig) -> Result<()> {
    let key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !cfg.security.api_tokens.iter().any(|t| t == key) {
        return Err(EngineError::Unauthorized);
    }
    Ok(())
}

/// GET /api/v1/broadcasts/:mountpoint
/// Returns the broadcast data if the API key is valid.
pub async fn get_broadcast(
    State(state): State<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    validate_api_key(&headers, &state.cfg)?;
    let broadcast = state
        .cfg
        .broadcasts
        .get(&mountpoint)
        .ok_or(EngineError::BroadcastNotFound)?;

    Ok((
        StatusCode::OK,
        Json(json!({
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
        })),
    ))
}

/// POST /api/v1/broadcasts
/// Creates a new broadcast. Requires valid x-api-key.
pub async fn create_broadcast(
    State(mut state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateBroadcastBody>,
) -> Result<impl IntoResponse> {
    validate_api_key(&headers, &state.cfg)?;

    if state.cfg.broadcasts.contains_key(&body.mountpoint) {
        return Err(EngineError::Conflict);
    }

    let config = BroadcastConfig {
        enabled: body.enabled,
        source: body.source,
        station_name: body.station_name,
        allowed_qualities: body.allowed_qualities,
        allowed_codecs: body.allowed_codecs,
        authentication_required: body.authentication_required,
        tokens: body.tokens,
        allow_passthrough: body.allow_passthrough,
    };

    let cfg = Arc::make_mut(&mut state.cfg);
    cfg.broadcasts.insert(body.mountpoint.clone(), config);

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "mountpoint": body.mountpoint,
            "status": "created"
        })),
    ))
}

/// PATCH /api/v1/broadcasts/:mountpoint
/// Partial update of a broadcast. Only supplied fields are changed.
pub async fn patch_broadcast(
    State(mut state): State<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
    Json(patch): Json<PatchBroadcastBody>,
) -> Result<impl IntoResponse> {
    validate_api_key(&headers, &state.cfg)?;

    let cfg = Arc::make_mut(&mut state.cfg);
    let broadcast = cfg
        .broadcasts
        .get_mut(&mountpoint)
        .ok_or(EngineError::BroadcastNotFound)?;

    if let Some(enabled) = patch.enabled {
        broadcast.enabled = enabled;
    }
    if let Some(station_name) = patch.station_name {
        broadcast.station_name = station_name;
    }
    if let Some(qualities) = patch.allowed_qualities {
        broadcast.allowed_qualities = qualities;
    }
    if let Some(codecs) = patch.allowed_codecs {
        broadcast.allowed_codecs = codecs;
    }
    if let Some(auth) = patch.authentication_required {
        broadcast.authentication_required = auth;
    }
    if let Some(tokens) = patch.tokens {
        broadcast.tokens = tokens;
    }
    if let Some(allow) = patch.allow_passthrough {
        broadcast.allow_passthrough = allow;
    }

    Ok((
        StatusCode::OK,
        Json(json!({
            "mountpoint": mountpoint,
            "status": "updated"
        })),
    ))
}

/// DELETE /api/v1/broadcasts/:mountpoint
/// Drops the broadcast and active listeners.
pub async fn delete_broadcast(
    State(mut state): State<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    validate_api_key(&headers, &state.cfg)?;

    let cfg = Arc::make_mut(&mut state.cfg);
    cfg.broadcasts
        .remove(&mountpoint)
        .ok_or(EngineError::BroadcastNotFound)?;

    Ok((
        StatusCode::NO_CONTENT,
        Json(json!({ "result": "deleted" })),
    ))
}
