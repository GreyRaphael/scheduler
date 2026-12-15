use axum::extract::{Request, State};
use axum::http::header;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::Response;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

use super::error::AppError;
use super::AppState;

#[derive(Default)]
pub struct LoginRateLimiter {
    failures: VecDeque<Instant>,
}

impl LoginRateLimiter {
    const WINDOW: Duration = Duration::from_secs(60);
    const MAX_FAILURES: usize = 10;

    fn prune(&mut self, now: Instant) {
        while let Some(&front) = self.failures.front() {
            if now.duration_since(front) >= Self::WINDOW {
                self.failures.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn is_limited(&mut self) -> bool {
        let now = Instant::now();
        self.prune(now);
        self.failures.len() >= Self::MAX_FAILURES
    }

    pub fn record_failure(&mut self) {
        let now = Instant::now();
        self.prune(now);
        self.failures.push_back(now);
    }

    pub fn clear(&mut self) {
        self.failures.clear();
    }
}

pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    let a_bytes = a.as_bytes();
    let b_bytes = b.as_bytes();
    let max_len = a_bytes.len().max(b_bytes.len());
    let mut diff: u8 = u8::from(a_bytes.len() != b_bytes.len());
    for i in 0..max_len {
        let ba = *a_bytes.get(i).unwrap_or(&0);
        let bb = *b_bytes.get(i).unwrap_or(&0);
        diff |= ba ^ bb;
    }
    std::hint::black_box(diff) == 0
}

pub async fn auth_middleware(
    State(state): State<AppState>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    if let Some(expected) = &state.auth_token {
        let auth_header = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());

        if let Some(token_header) = auth_header
            && let Some(token) = token_header.strip_prefix("Bearer ")
            && constant_time_eq(token, expected)
        {
            return Ok(next.run(req).await);
        }

        return Err(StatusCode::UNAUTHORIZED);
    }

    Ok(next.run(req).await)
}

#[derive(serde::Deserialize)]
pub struct LoginBody {
    pub token: String,
}

async fn login(
    State(state): State<AppState>,
    axum::Json(body): axum::Json<LoginBody>,
) -> Result<axum::Json<serde_json::Value>, AppError> {
    {
        let mut limiter = state.login_limiter.lock().await;
        if limiter.is_limited() {
            return Err(AppError::too_many_requests(
                "Too many failed login attempts, please try again later",
            ));
        }
    }

    match &state.auth_token {
        Some(expected) if constant_time_eq(&body.token, expected) => {
            state.login_limiter.lock().await.clear();
            Ok(axum::Json(serde_json::json!({
                "authenticated": true,
                "message": "Login successful"
            })))
        }
        Some(_) => {
            state.login_limiter.lock().await.record_failure();
            tokio::time::sleep(Duration::from_millis(250)).await;
            Err(AppError::unauthorized("Invalid token"))
        }
        None => Ok(axum::Json(serde_json::json!({
            "authenticated": true,
            "message": "Auth not configured"
        }))),
    }
}

async fn check(State(state): State<AppState>) -> axum::Json<serde_json::Value> {
    axum::Json(serde_json::json!({
        "auth_required": state.auth_token.is_some()
    }))
}

pub fn router(_state: AppState) -> axum::Router<AppState> {
    axum::Router::new()
        .route("/login", axum::routing::post(login))
        .route("/check", axum::routing::get(check))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_constant_time_eq() {
        assert!(constant_time_eq("secret-token", "secret-token"));
        assert!(!constant_time_eq("secret-token", "secret-tokeN"));
        assert!(!constant_time_eq("secret", "secret-token"));
        assert!(!constant_time_eq("", "a"));
        assert!(constant_time_eq("", ""));
    }

    #[test]
    fn test_login_rate_limiter() {
        let mut limiter = LoginRateLimiter::default();
        assert!(!limiter.is_limited());
        for _ in 0..9 {
            limiter.record_failure();
            assert!(!limiter.is_limited());
        }
        limiter.record_failure();
        assert!(limiter.is_limited());
        limiter.clear();
        assert!(!limiter.is_limited());
    }
}
