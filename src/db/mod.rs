pub mod task_repo;
pub mod history_repo;

use anyhow::Result;
use deadpool_sqlite::{Config, Hook, HookError, Pool, Runtime};

pub type DbPool = Pool;

pub async fn init_db(db_path: &str) -> Result<DbPool> {
    let cfg = Config::new(db_path);
    let pool = cfg
        .builder(Runtime::Tokio1)?
        .post_create(Hook::async_fn(|conn, _| {
            Box::pin(async move {
                conn.interact(|c| {
                    c.execute_batch(
                        "PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000; PRAGMA synchronous = NORMAL;",
                    )
                })
                .await
                .map_err(|e| HookError::message(format!("SQLite post_create interact error: {e}")))?
                .map_err(HookError::Backend)?;
                Ok(())
            })
        }))
        .build()?;

    // Run schema init and recovery synchronously at startup
    let conn = pool.get().await?;
    conn.interact(|conn| {
        conn.execute_batch("PRAGMA journal_mode = WAL;")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tasks (
                id              TEXT PRIMARY KEY,
                name            TEXT NOT NULL UNIQUE,
                description     TEXT NOT NULL DEFAULT '',
                trigger_type    TEXT NOT NULL,
                trigger_expr    TEXT NOT NULL,
                command_config  TEXT,
                webhook_config  TEXT,
                status          TEXT NOT NULL DEFAULT 'active',
                enabled         INTEGER NOT NULL DEFAULT 1,
                created_at      TEXT NOT NULL,
                updated_at      TEXT NOT NULL,
                last_run_at     TEXT,
                last_run_status TEXT,
                next_run_at     TEXT,
                max_retries     INTEGER NOT NULL DEFAULT 0,
                timeout_secs    INTEGER,
                cron_tz_mode    TEXT NOT NULL DEFAULT 'utc',
                interval_mode   TEXT NOT NULL DEFAULT 'fixed_delay'
            )",
        )?;

        // Migration: check if old schema (has action_type column)
        let has_action_type: bool = conn
            .prepare("PRAGMA table_info(tasks)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .any(|name| name.as_deref() == Ok("action_type"));

        if has_action_type {
            // PRAGMA foreign_keys must be toggled outside a transaction in SQLite.
            conn.execute_batch("PRAGMA foreign_keys = OFF;")?;
            let migrate_res = (|| -> Result<()> {
                let tx = conn.unchecked_transaction()?;

                let has_cmd: bool = tx
                    .prepare("PRAGMA table_info(tasks)")?
                    .query_map([], |row| row.get::<_, String>(1))?
                    .any(|name| name.as_deref() == Ok("command_config"));
                if !has_cmd {
                    tx.execute_batch("ALTER TABLE tasks ADD COLUMN command_config TEXT")?;
                }
                let has_wh: bool = tx
                    .prepare("PRAGMA table_info(tasks)")?
                    .query_map([], |row| row.get::<_, String>(1))?
                    .any(|name| name.as_deref() == Ok("webhook_config"));
                if !has_wh {
                    tx.execute_batch("ALTER TABLE tasks ADD COLUMN webhook_config TEXT")?;
                }

                // Migrate existing data
                {
                    let mut stmt =
                        tx.prepare("SELECT id, action_type, action_config, gotify_token FROM tasks")?;
                    let rows: Vec<(String, String, String, Option<String>)> = stmt
                        .query_map([], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, Option<String>>(3)?,
                            ))
                        })?
                        .collect::<Result<Vec<_>, _>>()?;

                    for (id, action_type, action_config, gotify_token) in rows {
                        let (final_cmd, final_wh) = match action_type.as_str() {
                            "command" => (
                                Some(action_config.clone()),
                                gotify_token_webhook(&gotify_token),
                            ),
                            _ => (None, Some(action_config.clone())),
                        };
                        tx.execute(
                            "UPDATE tasks SET command_config = ?1, webhook_config = ?2 WHERE id = ?3",
                            rusqlite::params![final_cmd, final_wh, id],
                        )?;
                    }
                }

                // Recreate table without old columns
                tx.execute_batch(
                    "CREATE TABLE tasks_new (
                        id              TEXT PRIMARY KEY,
                        name            TEXT NOT NULL UNIQUE,
                        description     TEXT NOT NULL DEFAULT '',
                        trigger_type    TEXT NOT NULL,
                        trigger_expr    TEXT NOT NULL,
                        command_config  TEXT,
                        webhook_config  TEXT,
                        status          TEXT NOT NULL DEFAULT 'active',
                        enabled         INTEGER NOT NULL DEFAULT 1,
                        created_at      TEXT NOT NULL,
                        updated_at      TEXT NOT NULL,
                        last_run_at     TEXT,
                        last_run_status TEXT,
                        next_run_at     TEXT,
                        max_retries     INTEGER NOT NULL DEFAULT 0,
                        timeout_secs    INTEGER,
                        cron_tz_mode    TEXT NOT NULL DEFAULT 'utc',
                        interval_mode   TEXT NOT NULL DEFAULT 'fixed_delay'
                    )",
                )?;
                tx.execute_batch(
                    "INSERT INTO tasks_new (id, name, description, trigger_type, trigger_expr, command_config, webhook_config, status, enabled, created_at, updated_at, last_run_at, last_run_status, next_run_at, max_retries, timeout_secs, cron_tz_mode, interval_mode)
                    SELECT id, name, COALESCE(description, ''), trigger_type, trigger_expr, command_config, webhook_config, status, enabled, created_at, updated_at, last_run_at, last_run_status, next_run_at, max_retries, timeout_secs, COALESCE(cron_tz_mode, 'utc'), 'fixed_delay'
                    FROM tasks",
                )?;
                tx.execute_batch("DROP TABLE tasks")?;
                tx.execute_batch("ALTER TABLE tasks_new RENAME TO tasks")?;
                tx.commit()?;
                Ok(())
            })();
            let _ = conn.execute_batch("PRAGMA foreign_keys = ON;");
            migrate_res?;
        } else {
            // New schema already, ensure UNIQUE on name
            let has_unique: bool = conn
                .prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name='tasks'")?
                .query_row([], |row| row.get::<_, String>(0))?
                .contains("UNIQUE");
            if !has_unique {
                conn.execute_batch("CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_name ON tasks(name)")?;
            }

            let has_interval_mode: bool = conn
                .prepare("PRAGMA table_info(tasks)")?
                .query_map([], |row| row.get::<_, String>(1))?
                .any(|name| name.as_deref() == Ok("interval_mode"));
            if !has_interval_mode {
                conn.execute_batch(
                    "ALTER TABLE tasks ADD COLUMN interval_mode TEXT NOT NULL DEFAULT 'fixed_delay'",
                )?;
            }
        }

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS execution_history (
                id          TEXT PRIMARY KEY,
                task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
                started_at  TEXT NOT NULL,
                finished_at TEXT,
                status      TEXT NOT NULL,
                exit_code   INTEGER,
                stdout      TEXT,
                stderr      TEXT,
                error_msg   TEXT,
                retry_count INTEGER NOT NULL DEFAULT 0
            )",
        )?;
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_history_task_id ON execution_history(task_id);
             CREATE INDEX IF NOT EXISTS idx_history_started ON execution_history(started_at);
             CREATE INDEX IF NOT EXISTS idx_history_task_started ON execution_history(task_id, started_at DESC);",
        )?;

        // Recover any orphaned running history records from an unclean shutdown
        let now = chrono::Utc::now().to_rfc3339();
        conn.execute(
            "UPDATE execution_history SET status = 'cancelled', finished_at = ?1, error_msg = COALESCE(error_msg, 'Interrupted by server restart') WHERE status = 'running'",
            [now],
        )?;

        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|e| anyhow::anyhow!("DB interact error: {:?}", e))??;
    Ok(pool)
}

fn gotify_token_webhook(token: &Option<String>) -> Option<String> {
    token.as_ref().filter(|t| !t.is_empty()).map(|t| {
        serde_json::json!({
            "url": format!("http://localhost:8080/message?token={}", t),
            "method": "POST",
            "body": serde_json::json!({
                "title": "{{task_name}}",
                "message": "Task {{status}}",
                "priority": 5
            }).to_string()
        }).to_string()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        CommandConfig, CreateTaskRequest, HistoryFilter, RunStatus, TaskStatus, TriggerType,
        UpdateTaskRequest, WebhookConfig,
    };
    use std::path::PathBuf;
    use uuid::Uuid;

    struct TempDb {
        path: PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("scheduler_test_{}.db", Uuid::new_v4()));
            Self { path }
        }

        fn path_str(&self) -> String {
            self.path.to_string_lossy().to_string()
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
            let _ = std::fs::remove_file(format!("{}-wal", self.path.display()));
            let _ = std::fs::remove_file(format!("{}-shm", self.path.display()));
        }
    }

    fn sample_cmd() -> CommandConfig {
        CommandConfig {
            program: "echo".to_string(),
            args: vec!["hi".to_string()],
            env: Default::default(),
            working_dir: None,
        }
    }

    fn sample_wh() -> WebhookConfig {
        WebhookConfig {
            url: "http://example.com/hook".to_string(),
            method: "POST".to_string(),
            body: None,
            headers: Default::default(),
        }
    }

    #[tokio::test]
    async fn test_pool_pragmas_and_cascade_delete() {
        let tmp = TempDb::new();
        let pool = init_db(&tmp.path_str()).await.unwrap();

        // Hold two distinct connections concurrently to verify post_create runs on every connection.
        let c1 = pool.get().await.unwrap();
        let c2 = pool.get().await.unwrap();

        for conn in [&c1, &c2] {
            let (fk, busy): (i64, i64) = conn
                .interact(|c| {
                    let fk: i64 = c.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
                    let busy: i64 = c.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
                    Ok::<_, rusqlite::Error>((fk, busy))
                })
                .await
                .unwrap()
                .unwrap();
            assert_eq!(fk, 1);
            assert_eq!(busy, 5000);
        }
        drop(c1);

        let task_id = c2
            .interact(|c| {
                let task = task_repo::insert_task(
                    c,
                    CreateTaskRequest {
                        name: "cascade-test".to_string(),
                        description: None,
                        trigger_type: TriggerType::Interval,
                        trigger_expr: "60".to_string(),
                        cron_tz_mode: None,
                        command_config: Some(sample_cmd()),
                        webhook_config: None,
                        enabled: Some(true),
                        max_retries: None,
                        timeout_secs: None,
                        interval_mode: None,
                    },
                )?;
                history_repo::insert_history(c, task.id, RunStatus::Success, 0)?;
                assert!(task_repo::delete_task(c, task.id)?);
                let remaining: i64 = c.query_row(
                    "SELECT COUNT(*) FROM execution_history WHERE task_id = ?1",
                    [task.id.to_string()],
                    |r| r.get(0),
                )?;
                assert_eq!(remaining, 0);
                Ok::<_, anyhow::Error>(task.id)
            })
            .await
            .unwrap()
            .unwrap();
        assert_ne!(task_id, Uuid::nil());
    }

    #[tokio::test]
    async fn test_startup_recovers_running_history() {
        let tmp = TempDb::new();
        let pool = init_db(&tmp.path_str()).await.unwrap();
        let hist_id = {
            let conn = pool.get().await.unwrap();
            conn.interact(|c| {
                let task = task_repo::insert_task(
                    c,
                    CreateTaskRequest {
                        name: "recover-test".to_string(),
                        description: None,
                        trigger_type: TriggerType::Interval,
                        trigger_expr: "60".to_string(),
                        cron_tz_mode: None,
                        command_config: Some(sample_cmd()),
                        webhook_config: None,
                        enabled: Some(true),
                        max_retries: None,
                        timeout_secs: None,
                        interval_mode: None,
                    },
                )?;
                let h = history_repo::insert_history(c, task.id, RunStatus::Running, 2)?;
                assert_eq!(h.retry_count, 2);
                Ok::<_, anyhow::Error>(h.id)
            })
            .await
            .unwrap()
            .unwrap()
        };
        drop(pool);

        // Re-initialize DB as on server restart
        let pool2 = init_db(&tmp.path_str()).await.unwrap();
        let conn = pool2.get().await.unwrap();
        let recovered = conn
            .interact(move |c| history_repo::get_history(c, hist_id))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(recovered.status, RunStatus::Cancelled);
        assert!(recovered.finished_at.is_some());
        assert_eq!(
            recovered.error_msg.as_deref(),
            Some("Interrupted by server restart")
        );
    }

    #[tokio::test]
    async fn test_update_task_double_option_status_and_next_run_reset() {
        let tmp = TempDb::new();
        let pool = init_db(&tmp.path_str()).await.unwrap();
        let conn = pool.get().await.unwrap();

        conn.interact(|c| {
            let task = task_repo::insert_task(
                c,
                CreateTaskRequest {
                    name: "update-test".to_string(),
                    description: Some("desc".to_string()),
                    trigger_type: TriggerType::Interval,
                    trigger_expr: "60".to_string(),
                    cron_tz_mode: None,
                    command_config: Some(sample_cmd()),
                    webhook_config: Some(sample_wh()),
                    enabled: Some(false),
                    max_retries: None,
                    timeout_secs: None,
                    interval_mode: Some("fixed_delay".to_string()),
                },
            )?;
            assert_eq!(task.status, TaskStatus::Paused);

            // Set next_run_at so we can verify changing interval_mode clears it
            let future = chrono::Utc::now() + chrono::Duration::seconds(120);
            task_repo::update_task_run_info(c, task.id, None, Some(future), None, None)?;

            // Clear webhook_config with Some(None), leave command_config untouched (None),
            // enable task (syncs status -> active), and change interval_mode (clears next_run_at).
            let updated = task_repo::update_task(
                c,
                task.id,
                UpdateTaskRequest {
                    name: None,
                    description: None,
                    trigger_type: None,
                    trigger_expr: None,
                    cron_tz_mode: None,
                    command_config: None,
                    webhook_config: Some(None),
                    enabled: Some(true),
                    max_retries: None,
                    timeout_secs: None,
                    interval_mode: Some("fixed_rate".to_string()),
                },
            )?
            .unwrap();

            assert!(updated.command_config.is_some());
            assert!(updated.webhook_config.is_none());
            assert!(updated.enabled);
            assert_eq!(updated.status, TaskStatus::Active);
            assert!(updated.next_run_at.is_none());
            Ok::<_, anyhow::Error>(())
        })
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test]
    async fn test_history_list_omits_outputs_and_clamps_pagination() {
        let tmp = TempDb::new();
        let pool = init_db(&tmp.path_str()).await.unwrap();
        let conn = pool.get().await.unwrap();

        conn.interact(|c| {
            let task = task_repo::insert_task(
                c,
                CreateTaskRequest {
                    name: "hist-test".to_string(),
                    description: None,
                    trigger_type: TriggerType::Interval,
                    trigger_expr: "60".to_string(),
                    cron_tz_mode: None,
                    command_config: Some(sample_cmd()),
                    webhook_config: None,
                    enabled: Some(true),
                    max_retries: None,
                    timeout_secs: None,
                    interval_mode: None,
                },
            )?;
            let h = history_repo::insert_history(c, task.id, RunStatus::Running, 0)?;
            history_repo::update_history_result(
                c,
                h.id,
                RunStatus::Success,
                Some(0),
                Some("big stdout".to_string()),
                Some("big stderr".to_string()),
                None,
            )?;

            let detail = history_repo::get_history(c, h.id)?.unwrap();
            assert_eq!(detail.stdout.as_deref(), Some("big stdout"));
            assert_eq!(detail.stderr.as_deref(), Some("big stderr"));

            let all = history_repo::list_all_history(
                c,
                HistoryFilter {
                    task_id: None,
                    task_name: None,
                    status: None,
                    page: Some(1),
                    per_page: Some(0),
                },
            )?;
            assert_eq!(all.per_page, 1);
            assert_eq!(all.items.len(), 1);
            assert!(all.items[0].stdout.is_none());
            assert!(all.items[0].stderr.is_none());

            let by_task = history_repo::list_task_history(c, task.id, Some(u32::MAX), Some(0))?;
            assert_eq!(by_task.per_page, 1);
            assert!(by_task.items.is_empty());

            Ok::<_, anyhow::Error>(())
        })
        .await
        .unwrap()
        .unwrap();
    }
}
