use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use thiserror::Error;

/// Unified domain error type mapped cleanly to HTTP responses.
#[derive(Debug, Error)]
pub enum AppError {
    #[error("unauthorized")]
    Unauthorized,

    #[error("bad request: {message}")]
    BadRequest { code: String, message: String },

    #[error("not found: {0}")]
    NotFound(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("unprocessable: {message}")]
    Unprocessable { code: String, message: String },

    #[error("insufficient balance: {0}")]
    InsufficientBalance(String),

    #[error("upstream error ({code}): {message}")]
    Upstream { code: String, message: String },

    #[error("internal error: {0}")]
    Internal(String),
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
    code: String,
    message: String,
}

impl AppError {
    #[must_use]
    pub fn bad_request(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::BadRequest {
            code: code.into(),
            message: message.into(),
        }
    }

    #[must_use]
    pub fn unprocessable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Unprocessable {
            code: code.into(),
            message: message.into(),
        }
    }

    #[must_use]
    pub fn upstream(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Upstream {
            code: code.into(),
            message: message.into(),
        }
    }

    /// Returns the `(StatusCode, error_code, message)` triple for HTTP serialization.
    #[must_use]
    pub fn status_and_code(&self) -> (StatusCode, &str, String) {
        match self {
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "invalid or missing API secret".to_owned(),
            ),
            Self::BadRequest { code, message } => {
                (StatusCode::BAD_REQUEST, code.as_str(), message.clone())
            }
            Self::NotFound(msg) => (StatusCode::NOT_FOUND, "NOT_FOUND", msg.clone()),
            Self::Conflict(msg) => (StatusCode::CONFLICT, "CONFLICT", msg.clone()),
            Self::Unprocessable { code, message } => (
                StatusCode::UNPROCESSABLE_ENTITY,
                code.as_str(),
                message.clone(),
            ),
            Self::InsufficientBalance(msg) => (
                StatusCode::PAYMENT_REQUIRED,
                "INSUFFICIENT_BALANCE",
                msg.clone(),
            ),
            Self::Upstream { code, message } => {
                (StatusCode::BAD_GATEWAY, code.as_str(), message.clone())
            }
            Self::Internal(msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                msg.clone(),
            ),
        }
    }

    /// Returns a stable short error code suitable for DB persistence.
    #[must_use]
    pub fn code(&self) -> &str {
        self.status_and_code().1
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.status_and_code();
        let body = ErrorBody {
            error: code.to_owned(),
            code: code.to_owned(),
            message,
        };
        (status, Json(body)).into_response()
    }
}

/// Maps Fragment HTML/JSON error strings into structured domain error codes.
#[must_use]
pub fn map_fragment_error(raw: &str) -> AppError {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("already") && lower.contains("premium")
        || lower.contains("active subscription")
    {
        return AppError::unprocessable("ACTIVE_SUBSCRIPTION", raw);
    }
    if lower.contains("session")
        || lower.contains("unauthorized")
        || lower.contains("log in")
        || lower.contains("stel_")
    {
        return AppError::upstream("SESSION_EXPIRED", raw);
    }
    if lower.contains("recipient")
        || lower.contains("not found")
        || lower.contains("ineligible")
        || lower.contains("privacy")
        || lower.contains("cannot")
    {
        return AppError::unprocessable("RECIPIENT_INELIGIBLE", raw);
    }
    if lower.contains("hash") || lower.contains("invalid request") {
        return AppError::upstream("FRAGMENT_HASH_EXPIRED", raw);
    }
    if lower.contains("ton") && (lower.contains("wallet") || lower.contains("proof")) {
        return AppError::upstream("WALLET_NOT_LINKED", raw);
    }
    AppError::upstream("FRAGMENT_ERROR", raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_fragment_errors_cleanly() {
        let active = map_fragment_error("This user already has Telegram Premium.");
        assert_eq!(active.code(), "ACTIVE_SUBSCRIPTION");

        let expired = map_fragment_error("Session expired, please log in again.");
        assert_eq!(expired.code(), "SESSION_EXPIRED");

        let inelig = map_fragment_error("No Telegram users found for recipient.");
        assert_eq!(inelig.code(), "RECIPIENT_INELIGIBLE");
    }
}
