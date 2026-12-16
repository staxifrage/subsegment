//! CRUD handlers for broadcasts (mountpoint streams).
//!
//! All mutations go through `AppState.cfg` (`Arc<RwLock<AppConfig>>`) so every
//! request sees the same config, and every successful mutation is persisted
//! back to the YAML file the config was loaded from while the write lock is
//! still held (mutation + file write are serialized; concurrent requests
//! cannot interleave or lose updates).

use axum::extract::{Json, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::json;
use std::io::Write;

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

/// Request body for patch (partial update) of a broadcast.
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
    /// Override global auth requirement (`null` resets to inherit-global).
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

/// Persist the current config back to the YAML file it was loaded from.
///
/// The file is rebuilt from the on-disk snapshot captured at load time
/// (`AppConfig::disk_view`) with the live `broadcasts` map applied, so values
/// injected only through the environment (`SUBSEGMENT__*`, `SUBSEGMENT_TOKENS`)
/// are never written into the file, and every other section survives as it
/// was on disk. The snapshot is validated first so the file always stays
/// loadable on the next start, then written to a temp file in the same
/// directory and moved into place with an atomic `rename`.
///
/// Callers MUST hold the `AppState.cfg` write lock across the call.
/// No-op when the config has no backing file (in-memory/test setups).
fn persist_config(cfg: &AppConfig) -> Result<()> {
    let path = match &cfg.config_path {
        Some(p) => p,
        None => return Ok(()), // in-memory configuration: nothing to write
    };

    // Stage the on-disk view: file sections + live broadcasts.
    let mut disk = match &cfg.disk_view {
        Some(view) => view.as_ref().clone(),
        None => AppConfig::default(),
    };
    disk.broadcasts = cfg.broadcasts.clone();

    // Never write a config the engine would refuse to load on next start.
    disk.validate()
        .map_err(|e| EngineError::BadParameter(e.safe_message()))?;

    let yaml = serde_yaml::to_string(&disk).map_err(|e| {
        EngineError::internal(anyhow::anyhow!("failed to serialize config: {e}"))
    })?;

    let dir = path
        .parent()
        .unwrap_or_else(|| std::path::Path::new(""));
    let tmp = dir.join(format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("config.yaml"),
        std::process::id()
    ));
    {
        let mut f = std::fs::File::create(&tmp).map_err(|e| {
            EngineError::internal(anyhow::anyhow!(
                "failed to create temp config file: {e}"
            ))
        })?;
        f.write_all(yaml.as_bytes())
            .and_then(|_| f.sync_all())
            .map_err(|e| {
                EngineError::internal(anyhow::anyhow!(
                    "failed to write temp config file: {e}"
                ))
            })?;
    }
    std::fs::rename(&tmp, path).map_err(|e| {
        EngineError::internal(anyhow::anyhow!("failed to replace config file: {e}"))
    })?;
    Ok(())
}

/// Commit `candidate` as the new shared config and persist it to disk.
///
/// Transactional: if staging/validation or the file write fails, the shared
/// config is rolled back to `cfg`'s previous value so memory and file never
/// diverge. The write lock must be held by the caller for the whole call.
fn commit_and_persist(cfg: &mut AppConfig, candidate: AppConfig) -> Result<()> {
    let previous = std::mem::replace(cfg, candidate);
    if let Err(err) = persist_config(cfg) {
        *cfg = previous; // roll back: keep memory and file consistent
        return Err(err);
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
    let cfg = state.cfg.read().await;
    validate_api_key(&headers, &cfg)?;

    let broadcast = cfg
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
            "authentication_required": broadcast.auth_required(cfg.security.require_authentication),
            "tokens": &broadcast.tokens,
            "allow_passthrough": broadcast.allow_passthrough,
        })),
    ))
}

/// POST /api/v1/broadcasts
/// Creates a new broadcast, persists it to config.yaml and returns 201.
/// 409 on duplicate mountpoint; 400 on semantically invalid input.
pub async fn create_broadcast(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateBroadcastBody>,
) -> Result<impl IntoResponse> {
    let mut cfg = state.cfg.write().await;
    validate_api_key(&headers, &cfg)?;

    if cfg.broadcasts.contains_key(&body.mountpoint) {
        return Err(EngineError::Conflict);
    }

    // Build + validate a candidate copy first so shared state is never
    // mutated with an invalid broadcast.
    let mut candidate = cfg.clone();
    candidate.broadcasts.insert(
        body.mountpoint.clone(),
        BroadcastConfig {
            enabled: body.enabled,
            source: body.source,
            station_name: body.station_name,
            allowed_qualities: body.allowed_qualities,
            allowed_codecs: body.allowed_codecs,
            authentication_required: body.authentication_required,
            tokens: body.tokens,
            allow_passthrough: body.allow_passthrough,
        },
    );
    candidate
        .validate()
        .map_err(|e| EngineError::BadParameter(e.safe_message()))?;

    commit_and_persist(&mut cfg, candidate)?;

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "mountpoint": body.mountpoint,
            "status": "created"
        })),
    ))
}

/// PATCH /api/v1/broadcasts/:mountpoint
/// Partial update of a broadcast. Only supplied fields are changed;
/// every field is optional and `source` accepts a full replacement.
pub async fn patch_broadcast(
    State(state): State<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
    Json(patch): Json<PatchBroadcastBody>,
) -> Result<impl IntoResponse> {
    let mut cfg = state.cfg.write().await;
    validate_api_key(&headers, &cfg)?;

    let mut candidate = cfg.clone();
    {
        let broadcast = candidate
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
        // Full source replacement (most common operational change: new URL).
        if let Some(source) = patch.source {
            broadcast.source = source;
        }
    }
    candidate
        .validate()
        .map_err(|e| EngineError::BadParameter(e.safe_message()))?;

    commit_and_persist(&mut cfg, candidate)?;

    Ok((
        StatusCode::OK,
        Json(json!({
            "mountpoint": mountpoint,
            "status": "updated"
        })),
    ))
}

/// DELETE /api/v1/broadcasts/:mountpoint
/// Removes the broadcast, persists the change, then drops active listeners:
/// the mountpoint's pipelines are torn down and every listener receives a
/// clean end-of-stream. Returns a body-less `204 No Content` (a 204 must
/// never carry a body — bodies on 204 are what made some clients/proxies
/// hang before).
pub async fn delete_broadcast(
    State(state): State<AppState>,
    Path(mountpoint): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    let mut cfg = state.cfg.write().await;
    validate_api_key(&headers, &cfg)?;

    let mut candidate = cfg.clone();
    candidate
        .broadcasts
        .remove(&mountpoint)
        .ok_or(EngineError::BroadcastNotFound)?;
    candidate
        .validate()
        .map_err(|e| EngineError::BadParameter(e.safe_message()))?;

    commit_and_persist(&mut cfg, candidate)?;
    drop(cfg); // release the config lock before listener teardown

    // Contract: DELETE drops active listeners from the mountpoint stream if
    // it exists — cancel pipelines, disconnect listeners via end-of-stream.
    // (No-op when nothing is streaming; new requests already 404 because the
    // live config no longer contains the mountpoint.)
    state.manager.drop_broadcast(&mountpoint).await;

    // 204 with an empty body — nothing else, per HTTP spec.
    Ok(StatusCode::NO_CONTENT)
}
