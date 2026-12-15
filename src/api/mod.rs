pub mod auth;
pub mod error;
pub mod tasks;
pub mod history;
pub mod scheduler_control;

use axum::Router;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tower_http::compression::CompressionLayer;

use crate::db::DbPool;
use crate::scheduler::SchedulerCommand;

#[derive(Clone)]
pub struct AppState {
    pub pool: DbPool,
    pub scheduler_tx: mpsc::Sender<SchedulerCommand>,
    pub auth_token: Option<String>,
    pub login_limiter: Arc<Mutex<auth::LoginRateLimiter>>,
}

pub fn api_router(state: AppState) -> Router<()> {
    let auth_required = state.auth_token.is_some();

    let tasks_router = tasks::router(state.clone());
    let history_router = history::router(state.clone());
    let scheduler_router = scheduler_control::router(state.clone());
    let auth_router = auth::router(state.clone());

    let mut protected = Router::new()
        .nest("/tasks", tasks_router)
        .nest("/history", history_router)
        .nest("/scheduler", scheduler_router);

    if auth_required {
        protected = protected.layer(axum::middleware::from_fn_with_state(
            state.clone(),
            auth::auth_middleware,
        ));
    }

    let api = Router::new()
        .merge(protected)
        .nest("/auth", auth_router);

    Router::new()
        .nest("/api/v1", api)
        .with_state(state)
        .layer(CompressionLayer::new())
}
