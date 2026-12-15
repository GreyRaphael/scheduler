use std::fmt;
use std::process::Stdio;
use std::sync::LazyLock;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tracing::debug;

use crate::models::{CommandConfig, Task, WebhookConfig};

const MAX_OUTPUT_BYTES: usize = 1024 * 1024;
const TRUNCATION_MARKER: &str = "\n... [output truncated]";

static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .pool_max_idle_per_host(10)
        .build()
        .expect("Failed to build HTTP client")
});

#[derive(Debug)]
pub enum ExecError {
    Timeout(String),
    Failed(String),
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecError::Timeout(msg) | ExecError::Failed(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for ExecError {}

pub struct TaskOutput {
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: Option<String>,
    pub stderr: Option<String>,
}

pub struct TaskContext {
    pub task_name: String,
    pub cmd_output: Option<TaskOutput>,
}

impl TaskOutput {
    pub fn status_str(&self) -> &str {
        if self.success {
            "success"
        } else {
            "failed"
        }
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0' => out.push_str("\\u0000"),
            c if c < '\x20' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn render_template(template: &str, ctx: &TaskContext, is_json: bool) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;

    let escape = |s: &str| -> String {
        if is_json {
            json_escape(s)
        } else {
            s.to_string()
        }
    };

    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + 2..];
        if let Some(end) = after_open.find("}}") {
            if let Some(next_open) = after_open[..end].find("{{") {
                out.push_str("{{");
                out.push_str(&after_open[..next_open]);
                rest = &after_open[next_open..];
                continue;
            }
            let key = &after_open[..end];
            let replacement: Option<String> = match key {
                "task_name" => Some(escape(&ctx.task_name)),
                "exit_code" => Some(
                    ctx.cmd_output
                        .as_ref()
                        .and_then(|c| c.exit_code)
                        .map_or_else(|| "-".to_string(), |c| c.to_string()),
                ),
                "stdout" => Some(
                    ctx.cmd_output
                        .as_ref()
                        .and_then(|c| c.stdout.as_deref())
                        .map_or_else(String::new, escape),
                ),
                "stderr" => Some(
                    ctx.cmd_output
                        .as_ref()
                        .and_then(|c| c.stderr.as_deref())
                        .map_or_else(String::new, escape),
                ),
                "status" => Some(
                    ctx.cmd_output
                        .as_ref()
                        .map_or("success", |c| c.status_str())
                        .to_string(),
                ),
                _ => None,
            };
            if let Some(val) = replacement {
                out.push_str(&val);
            } else {
                out.push_str("{{");
                out.push_str(key);
                out.push_str("}}");
            }
            rest = &after_open[end + 2..];
        } else {
            out.push_str("{{");
            rest = after_open;
        }
    }
    out.push_str(rest);
    out
}

pub async fn execute_task(
    task: &Task,
    default_timeout: u64,
) -> std::result::Result<TaskOutput, ExecError> {
    let timeout = task
        .timeout_secs
        .map(Duration::from_secs)
        .unwrap_or_else(|| Duration::from_secs(default_timeout));

    let mut ctx = TaskContext {
        task_name: task.name.clone(),
        cmd_output: None,
    };

    // Run command if configured
    if let Some(ref cmd_config) = task.command_config {
        ctx.cmd_output = Some(execute_command(cmd_config, timeout).await?);
    }

    // Run webhook if configured (with command result context)
    if let Some(ref wh_config) = task.webhook_config {
        match execute_webhook(wh_config, timeout, &ctx).await {
            Ok(wh_out) => {
                if ctx.cmd_output.is_none() {
                    return Ok(wh_out);
                }
            }
            Err(e) => {
                if ctx.cmd_output.is_some() {
                    tracing::warn!("Webhook failed but command succeeded: {}", e);
                } else {
                    return Err(e);
                }
            }
        }
    }

    // Return command result if available
    if let Some(output) = ctx.cmd_output {
        Ok(output)
    } else {
        Err(ExecError::Failed(
            "No command or webhook configured for task".to_string(),
        ))
    }
}

async fn read_capped<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    limit: usize,
) -> std::io::Result<String> {
    let mut buf = Vec::with_capacity(limit.min(8192));
    let mut chunk = [0u8; 8192];
    let mut truncated = false;
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        if buf.len() < limit {
            let remaining = limit - buf.len();
            let take = n.min(remaining);
            buf.extend_from_slice(&chunk[..take]);
            if take < n {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if truncated {
        text.push_str(TRUNCATION_MARKER);
    }
    Ok(text)
}

async fn execute_command(
    config: &CommandConfig,
    timeout: Duration,
) -> std::result::Result<TaskOutput, ExecError> {
    debug!("Running command: {} {:?}", config.program, config.args);

    let mut cmd = Command::new(&config.program);
    cmd.args(&config.args)
        .envs(&config.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    if let Some(ref dir) = config.working_dir {
        cmd.current_dir(dir);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| ExecError::Failed(format!("Failed to execute command: {e}")))?;

    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| ExecError::Failed("Failed to capture command stdout".to_string()))?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| ExecError::Failed("Failed to capture command stderr".to_string()))?;

    let wait_result = tokio::time::timeout(timeout, async {
        tokio::try_join!(
            read_capped(stdout_pipe, MAX_OUTPUT_BYTES),
            read_capped(stderr_pipe, MAX_OUTPUT_BYTES),
            child.wait(),
        )
    })
    .await;

    match wait_result {
        Ok(Ok((stdout, stderr, status))) => Ok(TaskOutput {
            success: status.success(),
            exit_code: status.code(),
            stdout: Some(stdout),
            stderr: Some(stderr),
        }),
        Ok(Err(e)) => Err(ExecError::Failed(format!(
            "Failed while executing command: {e}"
        ))),
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(ExecError::Timeout(format!(
                "Command timed out after {}s",
                timeout.as_secs()
            )))
        }
    }
}

async fn execute_webhook(
    config: &WebhookConfig,
    timeout: Duration,
    ctx: &TaskContext,
) -> std::result::Result<TaskOutput, ExecError> {
    debug!("Sending webhook: {} {}", config.method, config.url);

    let method: reqwest::Method = config
        .method
        .parse()
        .map_err(|e| ExecError::Failed(format!("Invalid HTTP method: {e}")))?;

    let mut req = HTTP_CLIENT.request(method, &config.url).timeout(timeout);

    let mut is_json = true;
    let mut has_ct = false;
    for (k, v) in &config.headers {
        req = req.header(k.as_str(), v.as_str());
        if k.eq_ignore_ascii_case("content-type") {
            has_ct = true;
            if !v.to_lowercase().contains("application/json") {
                is_json = false;
            }
        }
    }

    if let Some(ref body) = config.body {
        let rendered = render_template(body, ctx, is_json);
        if !has_ct {
            req = req.header("Content-Type", "application/json");
        }
        req = req.body(rendered);
    }

    let mut resp = req.send().await.map_err(|e| {
        if e.is_timeout() {
            ExecError::Timeout(format!("Webhook request timed out: {e}"))
        } else {
            ExecError::Failed(format!("Webhook request failed: {e}"))
        }
    })?;

    let status = resp.status().as_u16();
    let mut body_buf = Vec::new();
    let mut truncated = false;
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if body_buf.len() < MAX_OUTPUT_BYTES {
                    let remaining = MAX_OUTPUT_BYTES - body_buf.len();
                    let take = chunk.len().min(remaining);
                    body_buf.extend_from_slice(&chunk[..take]);
                    if take < chunk.len() {
                        truncated = true;
                        break;
                    }
                } else {
                    truncated = true;
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => {
                if e.is_timeout() {
                    return Err(ExecError::Timeout(format!(
                        "Webhook response body timed out: {e}"
                    )));
                }
                tracing::warn!("Failed reading webhook response body: {e}");
                break;
            }
        }
    }
    let mut body = String::from_utf8_lossy(&body_buf).into_owned();
    if truncated {
        body.push_str(TRUNCATION_MARKER);
    }

    if status >= 400 {
        return Err(ExecError::Failed(format!(
            "Webhook returned status {status}: {body}"
        )));
    }

    Ok(TaskOutput {
        success: true,
        exit_code: Some(0),
        stdout: Some(body),
        stderr: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_render_template_single_pass_and_json_escape() {
        let ctx = TaskContext {
            task_name: "backup\"job".to_string(),
            cmd_output: Some(TaskOutput {
                success: false,
                exit_code: Some(1),
                stdout: Some("literal {{task_name}} and {{stderr}}\nline2".to_string()),
                stderr: Some("err".to_string()),
            }),
        };

        let rendered = render_template(
            r#"{"title":"{{task_name}}","out":"{{stdout}}","st":"{{status}}","code":"{{exit_code}}","extra":"{{ {{task_name}}"}"#,
            &ctx,
            true,
        );
        let parsed: serde_json::Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(parsed["title"], "backup\"job");
        assert_eq!(parsed["out"], "literal {{task_name}} and {{stderr}}\nline2");
        assert_eq!(parsed["st"], "failed");
        assert_eq!(parsed["code"], "1");
        assert_eq!(parsed["extra"], "{{ backup\"job");
    }

    #[tokio::test]
    async fn test_read_capped_truncates_and_drains() {
        let data = vec![b'a'; 100];
        let out = read_capped(data.as_slice(), 32).await.unwrap();
        assert!(out.starts_with(&"a".repeat(32)));
        assert!(out.ends_with(TRUNCATION_MARKER));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_execute_command_timeout_and_signal() {
        let timeout_cfg = CommandConfig {
            program: "sleep".to_string(),
            args: vec!["5".to_string()],
            env: Default::default(),
            working_dir: None,
        };
        let err = execute_command(&timeout_cfg, Duration::from_millis(100))
            .await
            .err()
            .unwrap();
        assert!(matches!(err, ExecError::Timeout(_)));

        let sig_cfg = CommandConfig {
            program: "sh".to_string(),
            args: vec!["-c".to_string(), "kill -9 $$".to_string()],
            env: Default::default(),
            working_dir: None,
        };
        let out = execute_command(&sig_cfg, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(!out.success);
        assert!(out.exit_code.is_none());
    }
}
