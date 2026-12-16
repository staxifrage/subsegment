//! Subsegment stream engine — server binary.
//!
//! Startup order (fail fast before binding):
//! 1. load + validate configuration;
//! 2. probe the transcoding backend;
//! 3. build shared state (limits, auth policy, pipeline manager);
//! 4. bind the HTTP listener only after everything is known-good;
//! 5. serve until SIGINT/SIGTERM, then drain gracefully.

use std::sync::Arc;

use anyhow::Context;
use tokio::signal;
use tokio::sync::RwLock;
use tracing::{info, warn};

use subsegment::api::{build_router, AppState};
use subsegment::auth::policy::AccessPolicy;
use subsegment::config::AppConfig;
use subsegment::ingest::build_http_client;
use subsegment::pipeline::manager::PipelineManager;
use subsegment::security::limits::{LimitGuard, RateLimiter};
use subsegment::telemetry;
use subsegment::transcoder::{FfmpegTranscoder, Transcoder};

fn parse_config_path() -> Option<std::path::PathBuf> {
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--config" | "-c" => {
                return args.next().map(std::path::PathBuf::from);
            }
            "--help" | "-h" => {
                println!(
                    "Usage: subsegment [--config path.yaml]\n\
                     \nOn first startup (when no config file exists) a starter\n\
                     \nconfig.yaml is generated next to the executable.\n\
                     \nEnvironment:\n\
                     \x20 SUBSEGMENT_CONFIG=path          config file location\n\
                     \x20 SUBSEGMENT_TOKENS=k1,k2         bearer tokens (secret injection)\n\
                     \x20 SUBSEGMENT__SECTION__KEY=...    override any config key\n\
                     \x20 SUBSEGMENT_LOG=info,...         tracing env-filter"
                );
                std::process::exit(0);
            }
            _ => {}
        }
    }
    None
}

fn build_transcoder(cfg: &Arc<AppConfig>) -> Arc<dyn Transcoder> {
    use subsegment::transcoder::router::{parse_gst_qualities, BackendRouter};
    let tc = Arc::new(cfg.transcoding.clone());
    let primary: Option<Arc<dyn Transcoder>> = {
        #[cfg(feature = "gstreamer")]
        {
            use subsegment::transcoder::gstreamer::{available, GstreamerTranscoder};
            if tc.backend == "gstreamer" && available() {
                info!("GStreamer primary transcoder available");
                Some(Arc::new(GstreamerTranscoder::new(tc.clone())))
            } else {
                None
            }
        }
        #[cfg(not(feature = "gstreamer"))]
        {
            None
        }
    };
    let fallback: Option<Arc<dyn Transcoder>> = if tc.backend != "passthrough_only"
        && !cfg!(feature = "gstreamer_only")
        && FfmpegTranscoder::available(&tc)
    {
        info!(path = %tc.ffmpeg_path, "FFmpeg fallback available");
        Some(Arc::new(FfmpegTranscoder::new(tc.clone())))
    } else {
        None
    };
    if tc.backend != "passthrough_only" && primary.is_none() && fallback.is_none() {
        warn!("no encoder available: transcode requests will fail; ORIGINAL remains available");
    }
    Arc::new(BackendRouter::new(
        primary,
        fallback,
        parse_gst_qualities(&tc.gst_qualities),
    ))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 1. Configuration first — invalid config must abort before we bind.
    let cfg = match AppConfig::load(parse_config_path()) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            // Logging may not be initialised yet; report plainly.
            eprintln!("configuration error: {}", e.safe_message());
            return Err(e).context("loading configuration");
        }
    };

    telemetry::init_logging(cfg.server.log_json, &cfg.server.log_level);
    info!(
        name = %cfg.server.name,
        version = env!("CARGO_PKG_VERSION"),
        bind = %cfg.server.bind,
        broadcasts = cfg.broadcasts.len(),
        "starting subsegment stream engine"
    );

    // 2. Shared components.
    let client = build_http_client(&cfg)?;
    let transcoder = build_transcoder(&cfg);
    let limits = Arc::new(LimitGuard::new(&cfg));
    let manager = Arc::new(PipelineManager::new(
        cfg.clone(),
        client,
        transcoder,
        limits.clone(),
    ));
    let state = AppState {
        // The router state owns the live, mutable config behind an async
        // RwLock (CRUD mutations + persistence). The manager, limits and
        // policy keep their own startup snapshots as before.
        cfg: Arc::new(RwLock::new(cfg.as_ref().clone())),
        manager: manager.clone(),
        policy: Arc::new(AccessPolicy::from_config(&cfg)),
        limits,
        rate_limiter: Arc::new(RateLimiter::from_config(&cfg)),
    };

    // 3. Bind after validation.
    let addr = cfg
        .server
        .bind
        .parse::<std::net::SocketAddr>()
        .with_context(|| "invalid server.bind".to_string())?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| "binding listen address".to_string())?;
    info!(%addr, "listening");

    let app = build_router(state);

    // 4. Serve until SIGTERM or Ctrl-C, then tear pipelines down gracefully.
    // `into_make_service_with_connect_info` makes the peer address available
    // to handlers via `ConnectInfo` (used for per-IP rate limiting).
    let shutdown_manager = manager.clone();
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("installing SIGTERM handler");
        tokio::select! {
            _ = sigterm.recv() => info!("SIGTERM received"),
            _ = signal::ctrl_c() => info!("SIGINT received"),
        }
        shutdown_manager.shutdown().await;
    })
    .await
    .context("serving HTTP")?;

    info!("shutdown complete");
    Ok(())
}
