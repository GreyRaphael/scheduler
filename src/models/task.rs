use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CommandConfig {
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub working_dir: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WebhookConfig {
    pub url: String,
    #[serde(default = "default_method")]
    pub method: String,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

fn default_method() -> String {
    "GET".to_string()
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TriggerType {
    Cron,
    Once,
    Interval,
}

impl TriggerType {
    pub fn as_str(&self) -> &'static str {
        match self {
            TriggerType::Cron => "cron",
            TriggerType::Once => "once",
            TriggerType::Interval => "interval",
        }
    }
}

impl fmt::Display for TriggerType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TriggerType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "cron" => Ok(TriggerType::Cron),
            "once" => Ok(TriggerType::Once),
            "interval" => Ok(TriggerType::Interval),
            _ => Err(format!("Unknown trigger type: {s}")),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Active,
    Paused,
    Completed,
    Failed,
}

impl TaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Active => "active",
            TaskStatus::Paused => "paused",
            TaskStatus::Completed => "completed",
            TaskStatus::Failed => "failed",
        }
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TaskStatus {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active" => Ok(TaskStatus::Active),
            "paused" => Ok(TaskStatus::Paused),
            "completed" => Ok(TaskStatus::Completed),
            "failed" => Ok(TaskStatus::Failed),
            _ => Err(format!("Unknown task status: {s}")),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub name: String,
    pub description: String,
    pub trigger_type: TriggerType,
    pub trigger_expr: String,
    pub cron_tz_mode: String,
    pub command_config: Option<CommandConfig>,
    pub webhook_config: Option<WebhookConfig>,
    pub status: TaskStatus,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_run_status: Option<String>,
    pub next_run_at: Option<DateTime<Utc>>,
    pub max_retries: u32,
    pub timeout_secs: Option<u64>,
    pub interval_mode: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateTaskRequest {
    pub name: String,
    pub description: Option<String>,
    pub trigger_type: TriggerType,
    pub trigger_expr: String,
    pub cron_tz_mode: Option<String>,
    pub command_config: Option<CommandConfig>,
    pub webhook_config: Option<WebhookConfig>,
    pub enabled: Option<bool>,
    pub max_retries: Option<u32>,
    pub timeout_secs: Option<u64>,
    pub interval_mode: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateTaskRequest {
    pub name: Option<String>,
    pub description: Option<String>,
    pub trigger_type: Option<TriggerType>,
    pub trigger_expr: Option<String>,
    pub cron_tz_mode: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub command_config: Option<Option<CommandConfig>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub webhook_config: Option<Option<WebhookConfig>>,
    pub enabled: Option<bool>,
    pub max_retries: Option<u32>,
    pub timeout_secs: Option<u64>,
    pub interval_mode: Option<String>,
}

pub struct TaskSpec<'a> {
    pub name: &'a str,
    pub trigger_type: &'a TriggerType,
    pub trigger_expr: &'a str,
    pub cron_tz_mode: &'a str,
    pub interval_mode: &'a str,
    pub command_config: Option<&'a CommandConfig>,
    pub webhook_config: Option<&'a WebhookConfig>,
    pub timeout_secs: Option<u64>,
    pub require_future_once: bool,
}

pub fn validate_task_spec(spec: &TaskSpec<'_>) -> Result<(), String> {
    if spec.name.trim().is_empty() {
        return Err("Task name cannot be empty".to_string());
    }

    if spec.command_config.is_none() && spec.webhook_config.is_none() {
        return Err("At least one of command_config or webhook_config is required".to_string());
    }

    if spec
        .timeout_secs
        .is_some_and(|t| t == 0 || i64::try_from(t).is_err())
    {
        return Err("timeout_secs must be between 1 and 9223372036854775807".to_string());
    }

    match spec.trigger_type {
        TriggerType::Cron => {
            cron::Schedule::from_str(spec.trigger_expr)
                .map_err(|e| format!("Invalid cron expression: {e}"))?;
            if spec.cron_tz_mode != "utc"
                && spec.cron_tz_mode != "local"
                && spec.cron_tz_mode.parse::<chrono_tz::Tz>().is_err()
            {
                return Err(format!("Invalid cron_tz_mode: {}", spec.cron_tz_mode));
            }
        }
        TriggerType::Once => {
            let dt = DateTime::parse_from_rfc3339(spec.trigger_expr)
                .map_err(|e| format!("Invalid RFC 3339 timestamp for once trigger: {e}"))?;
            if spec.require_future_once && dt.with_timezone(&Utc) <= Utc::now() {
                return Err("Once trigger timestamp must be in the future".to_string());
            }
        }
        TriggerType::Interval => {
            let secs: u64 = spec
                .trigger_expr
                .parse()
                .map_err(|_| "Interval trigger_expr must be a positive integer of seconds".to_string())?;
            if secs == 0
                || i64::try_from(secs)
                    .ok()
                    .and_then(chrono::Duration::try_seconds)
                    .is_none()
            {
                return Err("Interval seconds out of valid range (must be >= 1)".to_string());
            }
            if spec.interval_mode != "fixed_delay" && spec.interval_mode != "fixed_rate" {
                return Err(format!(
                    "Invalid interval_mode '{}': must be 'fixed_delay' or 'fixed_rate'",
                    spec.interval_mode
                ));
            }
        }
    }

    if let Some(cmd) = spec.command_config
        && cmd.program.trim().is_empty()
    {
        return Err("command_config.program cannot be empty".to_string());
    }

    if let Some(wh) = spec.webhook_config {
        let url = reqwest::Url::parse(&wh.url)
            .map_err(|e| format!("Invalid webhook_config.url: {e}"))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err("webhook_config.url must use http or https scheme".to_string());
        }
        wh.method
            .parse::<reqwest::Method>()
            .map_err(|e| format!("Invalid webhook_config.method: {e}"))?;
    }

    Ok(())
}

#[derive(Debug, Deserialize)]
pub struct TaskFilter {
    pub status: Option<String>,
    pub enabled: Option<bool>,
    pub trigger_type: Option<String>,
    pub search: Option<String>,
    pub page: Option<u32>,
    pub per_page: Option<u32>,
}

#[derive(Debug, Serialize)]
pub struct PagedResult<T: Serialize> {
    pub items: Vec<T>,
    pub total: u64,
    pub page: u32,
    pub per_page: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_cmd() -> CommandConfig {
        CommandConfig {
            program: "echo".to_string(),
            args: vec!["ok".to_string()],
            env: HashMap::new(),
            working_dir: None,
        }
    }

    #[test]
    fn test_update_task_double_option_deserialization() {
        let omitted: UpdateTaskRequest = serde_json::from_str(r#"{"name":"x"}"#).unwrap();
        assert!(omitted.command_config.is_none());
        assert!(omitted.webhook_config.is_none());

        let nulled: UpdateTaskRequest =
            serde_json::from_str(r#"{"command_config":null,"webhook_config":null}"#).unwrap();
        assert_eq!(nulled.command_config, Some(None));
        assert_eq!(nulled.webhook_config, Some(None));

        let present: UpdateTaskRequest =
            serde_json::from_str(r#"{"command_config":{"program":"ls"}}"#).unwrap();
        assert!(matches!(present.command_config, Some(Some(ref c)) if c.program == "ls"));
    }

    #[test]
    fn test_validate_task_spec_edge_cases() {
        let cmd = valid_cmd();
        let ok = validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Cron,
            trigger_expr: "0 0 * * * *",
            cron_tz_mode: "Asia/Shanghai",
            interval_mode: "fixed_delay",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: Some(60),
            require_future_once: true,
        });
        assert!(ok.is_ok());

        // Empty name
        assert!(validate_task_spec(&TaskSpec {
            name: "  ",
            trigger_type: &TriggerType::Interval,
            trigger_expr: "60",
            cron_tz_mode: "utc",
            interval_mode: "fixed_delay",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: None,
            require_future_once: false,
        })
        .is_err());

        // Missing both configs
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Interval,
            trigger_expr: "60",
            cron_tz_mode: "utc",
            interval_mode: "fixed_delay",
            command_config: None,
            webhook_config: None,
            timeout_secs: None,
            require_future_once: false,
        })
        .is_err());

        // Zero timeout
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Interval,
            trigger_expr: "60",
            cron_tz_mode: "utc",
            interval_mode: "fixed_delay",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: Some(0),
            require_future_once: false,
        })
        .is_err());

        // Zero interval & bad mode
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Interval,
            trigger_expr: "0",
            cron_tz_mode: "utc",
            interval_mode: "fixed_delay",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: None,
            require_future_once: false,
        })
        .is_err());
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Interval,
            trigger_expr: "60",
            cron_tz_mode: "utc",
            interval_mode: "bogus",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: None,
            require_future_once: false,
        })
        .is_err());

        // Invalid cron / tz
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Cron,
            trigger_expr: "not a cron",
            cron_tz_mode: "utc",
            interval_mode: "fixed_delay",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: None,
            require_future_once: false,
        })
        .is_err());
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Cron,
            trigger_expr: "0 0 * * * *",
            cron_tz_mode: "Mars/Phobos",
            interval_mode: "fixed_delay",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: None,
            require_future_once: false,
        })
        .is_err());

        // Past once when required future
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Once,
            trigger_expr: "2020-01-01T00:00:00Z",
            cron_tz_mode: "utc",
            interval_mode: "fixed_delay",
            command_config: Some(&cmd),
            webhook_config: None,
            timeout_secs: None,
            require_future_once: true,
        })
        .is_err());

        // Invalid webhook scheme / method
        let bad_wh = WebhookConfig {
            url: "file:///etc/passwd".to_string(),
            method: "POST".to_string(),
            body: None,
            headers: HashMap::new(),
        };
        assert!(validate_task_spec(&TaskSpec {
            name: "job",
            trigger_type: &TriggerType::Interval,
            trigger_expr: "60",
            cron_tz_mode: "utc",
            interval_mode: "fixed_delay",
            command_config: None,
            webhook_config: Some(&bad_wh),
            timeout_secs: None,
            require_future_once: false,
        })
        .is_err());
    }
}
