//! Connect unary error model shared by every adapter.

pub type RpcResult<T> = std::result::Result<T, RpcError>;

/// A Connect error: wire code, fixed message and HTTP status.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcError {
    code: &'static str,
    message: &'static str,
    status: u16,
}
impl RpcError {
    pub fn new(code: &'static str, message: &'static str, status: u16) -> Self {
        Self {
            code,
            message,
            status,
        }
    }
    pub fn code(&self) -> &'static str {
        self.code
    }
    pub fn message(&self) -> &'static str {
        self.message
    }
    pub fn status(&self) -> u16 {
        self.status
    }
    /// The JSON error body. Adapters send it as `application/json` with
    /// `Cache-Control: no-store`.
    pub fn body(&self) -> serde_json::Value {
        serde_json::json!({"code": self.code, "message": self.message})
    }
    /// Whether the response must also carry `Allow: POST`.
    pub fn allow_post(&self) -> bool {
        self.status == 405
    }
}
pub fn invalid(message: &'static str) -> RpcError {
    RpcError::new("invalid_argument", message, 400)
}
pub fn unavailable() -> RpcError {
    RpcError::new(
        "unavailable",
        "outcome may be unknown; retry the same request_id and payload",
        503,
    )
}
pub fn expired() -> RpcError {
    RpcError::new(
        "deadline_exceeded",
        "deadline exceeded; reconcile with the same request_id and payload",
        504,
    )
}
pub fn check_deadline(now: u64, deadline: u64) -> RpcResult<()> {
    if now >= deadline {
        Err(expired())
    } else {
        Ok(())
    }
}
