use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use uuid::Uuid;

use super::error::AppError;
use super::AppState;
use crate::db::task_repo::{self, is_unique_violation, UpdateTaskError};
use crate::models::{
    validate_task_spec, CreateTaskRequest, TaskFilter, TaskSpec, UpdateTaskRequest,
};

async fn list_tasks(
    State(state): State<AppState>,
    Query(filter): Query<TaskFilter>,
) -> Result<impl IntoResponse, AppError> {
    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let paged = conn
        .interact(move |c| crate::db::task_repo::list_tasks(c, filter))
        .await
        .map_err(AppError::internal)?
        .map_err(AppError::internal)?;

    Ok(Json(paged))
}

async fn get_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let uuid = Uuid::parse_str(&id).map_err(AppError::bad_request)?;
    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let task_opt = conn
        .interact(move |c| crate::db::task_repo::get_task(c, uuid))
        .await
        .map_err(AppError::internal)?
        .map_err(AppError::internal)?;

    match task_opt {
        Some(task) => Ok(Json(task)),
        None => Err(AppError::not_found("Task not found")),
    }
}

async fn create_task(
    State(state): State<AppState>,
    Json(req): Json<CreateTaskRequest>,
) -> Result<impl IntoResponse, AppError> {
    let cron_tz_mode = req.cron_tz_mode.as_deref().unwrap_or("utc");
    let interval_mode = req.interval_mode.as_deref().unwrap_or("fixed_delay");
    let enabled = req.enabled.unwrap_or(true);
    validate_task_spec(&TaskSpec {
        name: &req.name,
        trigger_type: &req.trigger_type,
        trigger_expr: &req.trigger_expr,
        cron_tz_mode,
        interval_mode,
        command_config: req.command_config.as_ref(),
        webhook_config: req.webhook_config.as_ref(),
        timeout_secs: req.timeout_secs,
        require_future_once: enabled,
    })
    .map_err(AppError::bad_request)?;

    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let task = conn
        .interact(move |c| task_repo::insert_task(c, req))
        .await
        .map_err(AppError::internal)?
        .map_err(|e| {
            if e.downcast_ref::<rusqlite::Error>()
                .is_some_and(is_unique_violation)
            {
                AppError::conflict("Task name already exists")
            } else {
                AppError::internal(e)
            }
        })?;

    let _ = state
        .scheduler_tx
        .send(crate::scheduler::SchedulerCommand::Reload)
        .await;
    Ok((StatusCode::CREATED, Json(task)))
}

async fn update_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<UpdateTaskRequest>,
) -> Result<impl IntoResponse, AppError> {
    let uuid = Uuid::parse_str(&id).map_err(AppError::bad_request)?;
    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let task_opt = conn
        .interact(move |c| task_repo::update_task(c, uuid, req))
        .await
        .map_err(AppError::internal)?
        .map_err(|e| match e {
            UpdateTaskError::Validation(msg) => AppError::bad_request(msg),
            UpdateTaskError::Conflict(msg) => AppError::conflict(&msg),
            UpdateTaskError::Other(err) => AppError::internal(err),
        })?;

    match task_opt {
        Some(task) => {
            let _ = state
                .scheduler_tx
                .send(crate::scheduler::SchedulerCommand::Reload)
                .await;
            Ok(Json(task))
        }
        None => Err(AppError::not_found("Task not found")),
    }
}

async fn delete_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let uuid = Uuid::parse_str(&id).map_err(AppError::bad_request)?;
    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let deleted = conn
        .interact(move |c| crate::db::task_repo::delete_task(c, uuid))
        .await
        .map_err(AppError::internal)?
        .map_err(AppError::internal)?;

    if deleted {
        let _ = state
            .scheduler_tx
            .send(crate::scheduler::SchedulerCommand::Reload)
            .await;
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(AppError::not_found("Task not found"))
    }
}

async fn enable_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let uuid = Uuid::parse_str(&id).map_err(AppError::bad_request)?;
    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let task_opt = conn
        .interact(move |c| crate::db::task_repo::set_task_enabled(c, uuid, true))
        .await
        .map_err(AppError::internal)?
        .map_err(AppError::internal)?;

    match task_opt {
        Some(task) => {
            let _ = state
                .scheduler_tx
                .send(crate::scheduler::SchedulerCommand::Reload)
                .await;
            Ok(Json(task))
        }
        None => Err(AppError::not_found("Task not found")),
    }
}

async fn disable_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let uuid = Uuid::parse_str(&id).map_err(AppError::bad_request)?;
    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let task_opt = conn
        .interact(move |c| crate::db::task_repo::set_task_enabled(c, uuid, false))
        .await
        .map_err(AppError::internal)?
        .map_err(AppError::internal)?;

    match task_opt {
        Some(task) => {
            let _ = state
                .scheduler_tx
                .send(crate::scheduler::SchedulerCommand::Reload)
                .await;
            Ok(Json(task))
        }
        None => Err(AppError::not_found("Task not found")),
    }
}

async fn trigger_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let uuid = Uuid::parse_str(&id).map_err(AppError::bad_request)?;
    let conn = state.pool.get().await.map_err(AppError::internal)?;
    let exists = conn
        .interact(move |c| task_repo::get_task(c, uuid))
        .await
        .map_err(AppError::internal)?
        .map_err(AppError::internal)?
        .is_some();

    if !exists {
        return Err(AppError::not_found("Task not found"));
    }

    state
        .scheduler_tx
        .send(crate::scheduler::SchedulerCommand::TriggerNow(uuid))
        .await
        .map_err(|_| AppError::unavailable("Scheduler is not available"))?;

    Ok(StatusCode::ACCEPTED)
}

pub fn router(_state: AppState) -> Router<AppState> {
    Router::new()
        .route("/", get(list_tasks).post(create_task))
        .route("/{id}", get(get_task).put(update_task).delete(delete_task))
        .route("/{id}/enable", post(enable_task))
        .route("/{id}/disable", post(disable_task))
        .route("/{id}/trigger", post(trigger_task))
}
