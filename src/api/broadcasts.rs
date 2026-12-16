//! CRUD handlers for broadcasts (mountpoint streams).

use axum::extract::{Json, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::State as AxumState;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::io::Write;
use std::path::Path;

use crate::api::routes::AppState;
use crate::config::{AppConfig, BroadcastConfig, SourceConfig};
use crate::error::{EngineError, Result};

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
/// Every field is optional — send only the fields you want to change.
/// `source` is included so callers can swap the upstream URL etc.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct PatchBroadcastBody {
    /// Whether the broadcast is active.
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Human-readable station name.
    #[serde(default)]
    pub station_name: Option<String>,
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
    /// Source config replacement (type, url, headers). Allows swapping the
    /// upstream URL, which is the most common operational change.
    #[serde(default)]
    pub source: Option<SourceConfig>,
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

/// Persist the current `AppConfig` back to the file that was loaded at startup.
/// Writes to a temp file then renames for atomicity. Skips writing if
/// `cfg.config_path` is `None` (e.g. test or in-memory only).
async fn persist_config(cfg: &AppConfig) -> Result<()> {
    let path = match &cfg.config_path {
        Some(p) => p,
        None => return Ok(()), // no file to write to
    };
    // Serialize the full config to YAML bytes.
    let yaml_bytes = serde_yaml::to_string(cfg)
        .map_err(|e| EngineError::Internal(format!("failed to serialize config: {e}")))?;
    // Write to a temp file in the same directory, then rename atomically.
    let dir = path.parent().unwrap_or(Path::new(""));
    let tmp_path = dir.join(format!(".config.yaml.tmp.{}", std::process::id()));
    {
        let mut f = std::fs::File::create(&tmp_path).map_err(|e| {
            EngineError::Internal(format!("failed to create temp config file: {e}")
        })?;
        write!(f, "{}", yaml_bytes).map_err(|e| {
            EngineError::Internal(format!("failed to write temp config file: {e}")
        })?;
    }
    std::fs::rename(&tmp_path, path).map_err(|e| {
        EngineError::Internal(format!("failed to rename config file: {e}")
    })?;
    Ok(())
}

/// GET /api/v1/broadcasts/:mountpoint
/// Returns the broadcast data if the API key is valid.
pub async fn get_broadcast(
    AxumState(state): AxumState<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    let cfg = state.cfg.read().await;
    validate_api_key(&headers, &cfg)?;

    let broadcast = cfg.broadcasts.get(&mountpoint).ok_or(EngineError::BroadcastNotFound)?;

    Ok((
        StatusCode::OK,
        json!({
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
            "authentication_required": broadcast.auth_required(cfg.security.require_authentication),
            "tokens": &broadcast.tokens,
            "allow_passthrough": broadcast.allow_passthrough,
        }),
    ))
}

/// POST /api/v1/broadcasts
/// Creates a new broadcast. Requires valid x-api-key.
pub async fn create_broadcast(
    AxumState(state): AxumState<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateBroadcastBody>,
) -> Result<impl IntoResponse> {
    let mut cfg = state.cfg.write().await;
    validate_api_key(&headers, &cfg.as_ref())?;

    if cfg.broadcasts.contains_key(&body.mountpoint) {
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

    cfg.broadcasts.insert(body.mountpoint.clone(), config);

    drop(cfg); // release write lock before persisting

    // Persist to disk (outside the lock so other requests can run concurrently)
    persist_config(&cfg).await?;

    Ok((
        StatusCode::CREATED,
        json!({
            "mountpoint": body.mountpoint,
            "status": "created"
        }),
    ))
}

/// PATCH /api/v1/broadcasts/:mountpoint
/// Partial update of a broadcast. Only supplied fields are changed.
/// Every field is optional; `source` is now accepted for full replacement.
pub async fn patch_broadcast(
    AxumState(state): AxumState<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
    Json(patch): Json<PatchBroadcastBody>,
) -> Result<impl IntoResponse> {
    let mut cfg = state.cfg.write().await;
    validate_api_key(&headers, &cfg.as_ref())?;

    let broadcast = cfg
        .broadcasts
        .get_mut(&mountpoint)
        .ok_or(EngineError::BroadcastNotFound)?;

    if let Some(enabled) = patch.enabled {
        broadcast.enabled = enabled;
    }
    if let Some(station_name) = patch.station_name {
        broadcast.station_name = Some(station_name);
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
    // New: allow full source replacement
    if let Some(source) = patch.source {
        broadcast.source = source;
    }

    drop(cfg); // release write lock before persisting

    persist_config(&cfg).await?;

    Ok((
        StatusCode::OK,
        json!({
            "mountpoint": mountpoint,
            "status": "updated"
        }),
    ))
}

/// DELETE /api/v1/broadcasts/:mountpoint
/// Drops the broadcast and active listeners.
/// Returns 204 No Content (empty body) — a 204 must not carry a body.
pub async fn delete_broadcast(
    AxumState(state): AxumState<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    let mut cfg = state.cfg.write().await;
    validate_api_key(&headers, &cfg.as_ref())?;

    let removed = cfg.broadcasts.remove(&mountpoint).ok_or(EngineError::BroadcastNotFound)?;

    drop(cfg); // release write lock before persisting

    persist_config(&cfg).await?;

    // 204 No Content — no body, per HTTP spec. Using (StatusCode::NO_CONTENT,)
    // without a second tuple element avoids the "body on 204" issue that
    // caused hangs for some clients/proxies.
    Ok((StatusCode::NO_CONTENT,))
}

/// GET /api/v1/broadcasts — list all configured mountpoints (sanitized view).
pub async fn list_broadcasts(
    AxumState(state): AxumState<AppState>,
) -> Result<Json<Value>> {
    let cfg = state.cfg.read().await;
    let mut out = Vec::new();
    for (name, b) in &cfg.broadcasts {
        out.push(json!({
            "mountpoint": name,
            "enabled": b.enabled,
            "station": b.station_name,
            "allowed_qualities": b.allowed_quality_names().into_iter().collect::<Vec<_>>(),
            "allowed_codecs": if b.allowed_codecs.is_empty() {
                vec!["opus", "mp3", "aac", "aacplus"]
            } else {
                b.allowed_codecs.iter().map(|c| c.as_str()).collect::<Vec<_>>()
            },
            "authentication_required": b.auth_required(cfg.security.require_authentication),
        }));
    }
    Ok(Json(json!({ "broadcasts": out })))
}