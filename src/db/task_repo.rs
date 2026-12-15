use anyhow::Result;
use chrono::{DateTime, Utc};
use std::fmt;
use uuid::Uuid;

use crate::models::{
    validate_task_spec, CommandConfig, CreateTaskRequest, PagedResult, Task, TaskFilter,
    TaskSpec, TaskStatus, TriggerType, UpdateTaskRequest, WebhookConfig,
};

const TASK_COLUMNS: &str = "id, name, description, trigger_type, trigger_expr, \
    command_config, webhook_config, status, enabled, created_at, updated_at, \
    last_run_at, last_run_status, next_run_at, max_retries, timeout_secs, \
    cron_tz_mode, interval_mode";

#[derive(Debug)]
pub enum UpdateTaskError {
    Validation(String),
    Conflict(String),
    Other(anyhow::Error),
}

impl fmt::Display for UpdateTaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UpdateTaskError::Validation(msg) | UpdateTaskError::Conflict(msg) => f.write_str(msg),
            UpdateTaskError::Other(e) => fmt::Display::fmt(e, f),
        }
    }
}

impl std::error::Error for UpdateTaskError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            UpdateTaskError::Other(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<anyhow::Error> for UpdateTaskError {
    fn from(e: anyhow::Error) -> Self {
        UpdateTaskError::Other(e)
    }
}

impl From<rusqlite::Error> for UpdateTaskError {
    fn from(e: rusqlite::Error) -> Self {
        if is_unique_violation(&e) {
            UpdateTaskError::Conflict("Task name already exists".to_string())
        } else {
            UpdateTaskError::Other(e.into())
        }
    }
}

impl From<serde_json::Error> for UpdateTaskError {
    fn from(e: serde_json::Error) -> Self {
        UpdateTaskError::Other(e.into())
    }
}

pub fn is_unique_violation(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(e, msg)
            if e.code == rusqlite::ErrorCode::ConstraintViolation
                && (e.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
                    || msg.as_deref().is_some_and(|m| m.contains("UNIQUE")))
    )
}

pub(crate) fn escape_like(input: &str) -> String {
    input
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn parse_json_col<T: serde::de::DeserializeOwned>(raw: Option<String>, col: &str) -> Option<T> {
    raw.and_then(|s| match serde_json::from_str(&s) {
        Ok(v) => Some(v),
        Err(e) => {
            tracing::warn!("Failed to deserialize {col} JSON from DB: {e}");
            None
        }
    })
}

fn row_to_task(row: &rusqlite::Row) -> rusqlite::Result<Task> {
    Ok(Task {
        id: Uuid::parse_str(&row.get::<_, String>(0)?).unwrap_or_default(),
        name: row.get(1)?,
        description: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
        trigger_type: row.get::<_, String>(3)?.parse().unwrap_or(TriggerType::Cron),
        trigger_expr: row.get(4)?,
        command_config: parse_json_col(row.get::<_, Option<String>>(5)?, "command_config"),
        webhook_config: parse_json_col(row.get::<_, Option<String>>(6)?, "webhook_config"),
        status: row.get::<_, String>(7)?.parse().unwrap_or(TaskStatus::Active),
        enabled: row.get::<_, i32>(8)? != 0,
        created_at: DateTime::parse_from_rfc3339(&row.get::<_, String>(9)?)
            .unwrap_or_default()
            .with_timezone(&Utc),
        updated_at: DateTime::parse_from_rfc3339(&row.get::<_, String>(10)?)
            .unwrap_or_default()
            .with_timezone(&Utc),
        last_run_at: row
            .get::<_, Option<String>>(11)?
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|dt| dt.with_timezone(&Utc)),
        last_run_status: row.get(12)?,
        next_run_at: row
            .get::<_, Option<String>>(13)?
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|dt| dt.with_timezone(&Utc)),
        max_retries: u32::try_from(row.get::<_, i64>(14)?).unwrap_or(0),
        timeout_secs: row
            .get::<_, Option<i64>>(15)?
            .and_then(|v| u64::try_from(v).ok()),
        cron_tz_mode: row
            .get::<_, Option<String>>(16)?
            .unwrap_or_else(|| "utc".to_string()),
        interval_mode: row
            .get::<_, Option<String>>(17)?
            .unwrap_or_else(|| "fixed_delay".to_string()),
    })
}

pub fn insert_task(conn: &rusqlite::Connection, req: CreateTaskRequest) -> Result<Task> {
    let id = Uuid::new_v4();
    let now = Utc::now().to_rfc3339();
    let enabled = req.enabled.unwrap_or(true);
    let status = if enabled {
        TaskStatus::Active
    } else {
        TaskStatus::Paused
    };
    let max_retries = i64::from(req.max_retries.unwrap_or(0));
    let timeout = req.timeout_secs.map(i64::try_from).transpose()?;
    let cron_tz_mode = req.cron_tz_mode.unwrap_or_else(|| "utc".to_string());
    let interval_mode = req
        .interval_mode
        .unwrap_or_else(|| "fixed_delay".to_string());
    let cmd = req
        .command_config
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let wh = req
        .webhook_config
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    conn.execute(
        "INSERT INTO tasks (id, name, description, trigger_type, trigger_expr, command_config, webhook_config, status, enabled, created_at, updated_at, last_run_status, max_retries, timeout_secs, cron_tz_mode, interval_mode)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        rusqlite::params![
            id.to_string(),
            req.name,
            req.description.unwrap_or_default(),
            req.trigger_type.as_str(),
            req.trigger_expr,
            cmd,
            wh,
            status.as_str(),
            enabled as i32,
            now,
            now,
            None::<String>,
            max_retries,
            timeout,
            cron_tz_mode,
            interval_mode,
        ],
    )?;
    get_task(conn, id)?.ok_or_else(|| anyhow::anyhow!("Failed to retrieve created task"))
}

pub fn get_task(conn: &rusqlite::Connection, id: Uuid) -> Result<Option<Task>> {
    let sql = format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = ?1");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query_map([id.to_string()], row_to_task)?;
    match rows.next() {
        Some(row) => Ok(Some(row?)),
        None => Ok(None),
    }
}

pub fn list_tasks(conn: &rusqlite::Connection, filter: TaskFilter) -> Result<PagedResult<Task>> {
    let page = filter.page.unwrap_or(1).max(1);
    let per_page = filter.per_page.unwrap_or(20).clamp(1, 100);
    let offset = u64::from(page - 1).saturating_mul(u64::from(per_page));
    let offset_i64 = i64::try_from(offset).unwrap_or(i64::MAX);

    let mut where_clauses = Vec::new();
    let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();
    let mut idx = 1;

    if let Some(ref status) = filter.status {
        where_clauses.push(format!("status = ?{idx}"));
        params.push(Box::new(status.clone()));
        idx += 1;
    }
    if let Some(enabled) = filter.enabled {
        where_clauses.push(format!("enabled = ?{idx}"));
        params.push(Box::new(enabled as i32));
        idx += 1;
    }
    if let Some(ref tt) = filter.trigger_type {
        where_clauses.push(format!("trigger_type = ?{idx}"));
        params.push(Box::new(tt.clone()));
        idx += 1;
    }
    if let Some(ref search) = filter.search {
        where_clauses.push(format!(
            "(name LIKE ?{idx} ESCAPE '\\' OR description LIKE ?{idx} ESCAPE '\\')"
        ));
        params.push(Box::new(format!("%{}%", escape_like(search))));
        idx += 1;
    }

    let where_sql = if where_clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", where_clauses.join(" AND "))
    };

    let count_sql = format!("SELECT COUNT(*) FROM tasks {where_sql}");
    let total: i64 = {
        let mut stmt = conn.prepare(&count_sql)?;
        let params_ref: Vec<&dyn rusqlite::types::ToSql> = params.iter().map(|p| p.as_ref()).collect();
        stmt.query_row(params_ref.as_slice(), |row| row.get(0))?
    };

    let query_sql = format!(
        "SELECT {TASK_COLUMNS} FROM tasks {where_sql} ORDER BY created_at DESC LIMIT ?{idx} OFFSET ?{}",
        idx + 1
    );
    let mut stmt = conn.prepare(&query_sql)?;
    let mut all_params: Vec<Box<dyn rusqlite::types::ToSql>> = params;
    all_params.push(Box::new(i64::from(per_page)));
    all_params.push(Box::new(offset_i64));
    let params_ref: Vec<&dyn rusqlite::types::ToSql> = all_params.iter().map(|p| p.as_ref()).collect();
    let tasks = stmt
        .query_map(params_ref.as_slice(), row_to_task)?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(PagedResult {
        items: tasks,
        total: total.max(0) as u64,
        page,
        per_page,
    })
}

pub fn update_task(
    conn: &rusqlite::Connection,
    id: Uuid,
    req: UpdateTaskRequest,
) -> std::result::Result<Option<Task>, UpdateTaskError> {
    let existing = match get_task(conn, id)? {
        Some(t) => t,
        None => return Ok(None),
    };

    // Validate the merged specification atomically before persisting.
    let merged_name = req.name.as_deref().unwrap_or(&existing.name);
    let merged_trigger_type = req.trigger_type.as_ref().unwrap_or(&existing.trigger_type);
    let merged_trigger_expr = req
        .trigger_expr
        .as_deref()
        .unwrap_or(&existing.trigger_expr);
    let merged_cron_tz = req
        .cron_tz_mode
        .as_deref()
        .unwrap_or(&existing.cron_tz_mode);
    let merged_interval_mode = req
        .interval_mode
        .as_deref()
        .unwrap_or(&existing.interval_mode);
    let merged_cmd: Option<&CommandConfig> = match &req.command_config {
        Some(opt) => opt.as_ref(),
        None => existing.command_config.as_ref(),
    };
    let merged_wh: Option<&WebhookConfig> = match &req.webhook_config {
        Some(opt) => opt.as_ref(),
        None => existing.webhook_config.as_ref(),
    };
    let merged_enabled = req.enabled.unwrap_or(existing.enabled);
    let merged_timeout = req.timeout_secs.or(existing.timeout_secs);
    let trigger_changed = req.trigger_type.is_some() || req.trigger_expr.is_some();

    validate_task_spec(&TaskSpec {
        name: merged_name,
        trigger_type: merged_trigger_type,
        trigger_expr: merged_trigger_expr,
        cron_tz_mode: merged_cron_tz,
        interval_mode: merged_interval_mode,
        command_config: merged_cmd,
        webhook_config: merged_wh,
        timeout_secs: merged_timeout,
        require_future_once: merged_enabled && trigger_changed,
    })
    .map_err(UpdateTaskError::Validation)?;

    let now = Utc::now().to_rfc3339();
    let mut sets = vec!["updated_at = ?1".to_string()];
    let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = vec![Box::new(now)];
    let mut idx = 2;

    if let Some(name) = req.name {
        sets.push(format!("name = ?{idx}"));
        params.push(Box::new(name));
        idx += 1;
    }
    if let Some(desc) = req.description {
        sets.push(format!("description = ?{idx}"));
        params.push(Box::new(desc));
        idx += 1;
    }
    let mut invalidate_next_run = false;
    if let Some(tt) = req.trigger_type {
        sets.push(format!("trigger_type = ?{idx}"));
        params.push(Box::new(tt.as_str().to_string()));
        idx += 1;
        invalidate_next_run = true;
    }
    if let Some(expr) = req.trigger_expr {
        sets.push(format!("trigger_expr = ?{idx}"));
        params.push(Box::new(expr));
        idx += 1;
        invalidate_next_run = true;
    }
    if let Some(mode) = req.cron_tz_mode {
        sets.push(format!("cron_tz_mode = ?{idx}"));
        params.push(Box::new(mode));
        idx += 1;
        invalidate_next_run = true;
    }
    if let Some(mode) = req.interval_mode {
        sets.push(format!("interval_mode = ?{idx}"));
        params.push(Box::new(mode));
        idx += 1;
        invalidate_next_run = true;
    }
    if let Some(cmd_opt) = req.command_config {
        let serialized = cmd_opt.as_ref().map(serde_json::to_string).transpose()?;
        sets.push(format!("command_config = ?{idx}"));
        params.push(Box::new(serialized));
        idx += 1;
    }
    if let Some(wh_opt) = req.webhook_config {
        let serialized = wh_opt.as_ref().map(serde_json::to_string).transpose()?;
        sets.push(format!("webhook_config = ?{idx}"));
        params.push(Box::new(serialized));
        idx += 1;
    }
    if let Some(enabled) = req.enabled {
        let status = if enabled {
            TaskStatus::Active
        } else {
            TaskStatus::Paused
        };
        sets.push(format!("enabled = ?{idx}"));
        params.push(Box::new(enabled as i32));
        idx += 1;
        sets.push(format!("status = ?{idx}"));
        params.push(Box::new(status.as_str().to_string()));
        idx += 1;
        invalidate_next_run = true;
    }
    if invalidate_next_run {
        sets.push("next_run_at = NULL".to_string());
    }
    if let Some(max_retries) = req.max_retries {
        sets.push(format!("max_retries = ?{idx}"));
        params.push(Box::new(i64::from(max_retries)));
        idx += 1;
    }
    if let Some(timeout) = req.timeout_secs {
        let timeout_i64 = i64::try_from(timeout)
            .map_err(|_| UpdateTaskError::Validation("timeout_secs out of range".to_string()))?;
        sets.push(format!("timeout_secs = ?{idx}"));
        params.push(Box::new(timeout_i64));
        idx += 1;
    }

    let sql = format!("UPDATE tasks SET {} WHERE id = ?{idx}", sets.join(", "));
    params.push(Box::new(id.to_string()));
    let params_ref: Vec<&dyn rusqlite::types::ToSql> = params.iter().map(|p| p.as_ref()).collect();
    conn.execute(&sql, params_ref.as_slice())?;

    Ok(get_task(conn, id)?)
}

pub fn delete_task(conn: &rusqlite::Connection, id: Uuid) -> Result<bool> {
    let rows = conn.execute("DELETE FROM tasks WHERE id = ?1", [id.to_string()])?;
    Ok(rows > 0)
}

pub fn set_task_enabled(conn: &rusqlite::Connection, id: Uuid, enabled: bool) -> Result<Option<Task>> {
    let now = Utc::now().to_rfc3339();
    let status = if enabled { "active" } else { "paused" };
    conn.execute(
        "UPDATE tasks SET enabled = ?1, status = ?2, next_run_at = NULL, updated_at = ?3 WHERE id = ?4",
        rusqlite::params![enabled as i32, status, now, id.to_string()],
    )?;
    get_task(conn, id)
}

pub fn finish_once_task(
    conn: &rusqlite::Connection,
    id: Uuid,
    status: TaskStatus,
    last_run_at: DateTime<Utc>,
    last_run_status: &str,
) -> Result<()> {
    let now = Utc::now().to_rfc3339();
    let last = last_run_at.to_rfc3339();
    conn.execute(
        "UPDATE tasks SET enabled = 0, next_run_at = NULL, status = ?1, last_run_at = ?2, last_run_status = ?3, updated_at = ?4 WHERE id = ?5",
        rusqlite::params![status.as_str(), last, last_run_status, now, id.to_string()],
    )?;
    Ok(())
}

pub fn update_task_run_info(
    conn: &rusqlite::Connection,
    id: Uuid,
    last_run_at: Option<DateTime<Utc>>,
    next_run_at: Option<DateTime<Utc>>,
    status: Option<TaskStatus>,
    last_run_status: Option<&str>,
) -> Result<()> {
    let now = Utc::now().to_rfc3339();
    let last = last_run_at.map(|t| t.to_rfc3339());
    let next = next_run_at.map(|t| t.to_rfc3339());
    let status_str = status.map(|s| s.as_str().to_string());
    conn.execute(
        "UPDATE tasks SET last_run_at = COALESCE(?1, last_run_at), next_run_at = COALESCE(?2, next_run_at), status = COALESCE(?3, status), last_run_status = COALESCE(?4, last_run_status), updated_at = ?5 WHERE id = ?6",
        rusqlite::params![last, next, status_str, last_run_status, now, id.to_string()],
    )?;
    Ok(())
}

pub fn get_all_enabled_tasks(conn: &rusqlite::Connection) -> Result<Vec<Task>> {
    let sql = format!("SELECT {TASK_COLUMNS} FROM tasks WHERE enabled = 1 AND status = 'active'");
    let mut stmt = conn.prepare(&sql)?;
    let tasks = stmt.query_map([], row_to_task)?.collect::<Result<Vec<_>, _>>()?;
    Ok(tasks)
}
