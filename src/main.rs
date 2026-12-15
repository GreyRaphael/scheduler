mod api;
mod config;
mod db;
mod models;
mod scheduler;

use anyhow::Result;
use axum::body::Body;
use axum::http::{header, StatusCode, Uri};
use axum::response::IntoResponse;
use axum::Router;
use rust_embed::Embed;
use std::sync::Arc;
use tokio::signal;
use tokio::sync::Mutex;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

use api::auth::LoginRateLimiter;
use api::AppState;
use config::Config;

#[derive(Embed)]
#[folder = "src/web/static/"]
struct Assets;

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::load()?;

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(config.log_level_str())),
        )
        .init();

    if config.token.is_none() && !config.listen_addr().ip().is_loopback() {
        warn!(
            "SECURITY WARNING: Listening on non-loopback address {} without an auth token exposes unauthenticated command execution!",
            config.listen_addr()
        );
    }

    info!("Starting scheduler on {}", config.listen_addr());

    let db_path = config.db_path().to_string_lossy().to_string();
    let pool = db::init_db(&db_path).await?;
    info!("Database initialized: {db_path}");

    let engine = scheduler::SchedulerEngine::new(
        pool.clone(),
        config.max_history(),
        config.default_timeout(),
    );
    let scheduler_tx = engine.command_sender();

    let mut scheduler_handle = tokio::spawn(async move {
        engine.run().await;
    });

    let state = AppState {
        pool: pool.clone(),
        scheduler_tx: scheduler_tx.clone(),
        auth_token: config.token.clone(),
        login_limiter: Arc::new(Mutex::new(LoginRateLimiter::default())),
    };

    let api_routes = api::api_router(state.clone());

    let static_routes = Router::new().fallback(static_handler);

    let app = Router::new()
        .merge(api_routes)
        .merge(static_routes)
        .layer(TraceLayer::new_for_http());

    let listener = tokio::net::TcpListener::bind(config.listen_addr()).await?;
    info!("Listening on {}", config.listen_addr());

    let server = axum::serve(listener, app).with_graceful_shutdown(shutdown_signal());

    tokio::select! {
        result = server => {
            if let Err(e) = result {
                warn!("Server error: {e}");
            }
            let _ = scheduler_tx.send(scheduler::SchedulerCommand::Shutdown).await;
            let _ = scheduler_handle.await;
        }
        _ = &mut scheduler_handle => {
            warn!("Scheduler engine exited unexpectedly");
        }
    }

    info!("Shutdown complete");
    Ok(())
}

async fn static_handler(uri: Uri) -> impl IntoResponse {
    let path = uri.path().trim_start_matches('/');
    if path.starts_with("api/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let is_index = path.is_empty() || path == "index.html";

    let file = if is_index {
        Assets::get("index.html")
    } else {
        Assets::get(path)
    };

    match file {
        Some(content) => {
            let mime = if is_index {
                "text/html".to_string()
            } else {
                mime_guess::from_path(path)
                    .first_or_octet_stream()
                    .to_string()
            };
            let cache_control = if is_index {
                "no-cache"
            } else {
                "public, max-age=3600"
            };
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, mime),
                    (header::CACHE_CONTROL, cache_control.to_string()),
                ],
                Body::from(content.data),
            )
                .into_response()
        }
        None => {
            if let Some(content) = Assets::get("index.html") {
                (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, "text/html".to_string()),
                        (header::CACHE_CONTROL, "no-cache".to_string()),
                    ],
                    Body::from(content.data),
                )
                    .into_response()
            } else {
                StatusCode::NOT_FOUND.into_response()
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c().await.expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    info!("Shutdown signal received");
}
