//! Bounded Connect unary/binary transport and authentication validation.
use crate::{RpcError, RpcResult, invalid, unavailable};

pub const MAX_BODY: usize = 8192;
pub const MAX_TIMEOUT_MS: u64 = 10_000;

/// Request header access supplied by the adapter. Lookup is case-insensitive.
pub trait Headers {
    fn header(&self, name: &str) -> RpcResult<Option<String>>;
}
/// Deployment configuration supplied by the adapter.
pub trait Config {
    fn var(&self, name: &str) -> Option<String>;
    fn secret(&self, name: &str) -> Option<String>;
}

pub fn too_large() -> RpcError {
    RpcError::new("resource_exhausted", "request exceeds 8192 bytes", 429)
}
pub fn authenticate(
    headers: &impl Headers,
    config: &impl Config,
    now: u64,
) -> RpcResult<pintle_auth::Identity> {
    let mode = config
        .var("PINTLE_AUTH_MODE")
        .unwrap_or_else(|| "static".into());
    let static_mode = match mode.as_str() {
        "static" => true,
        "test" => false,
        _ => return Err(unavailable()),
    };
    // Never fall back to fixture credentials when static configuration is broken.
    let secret = if static_mode {
        "PINTLE_CREDENTIALS"
    } else {
        "PINTLE_TEST_CREDENTIALS"
    };
    let json = config.secret(secret).ok_or_else(unavailable)?;
    let authorization = headers.header("Authorization")?.unwrap_or_default();
    let token = authorization.strip_prefix("Bearer ").unwrap_or_default();
    if token.len() > 256 {
        return Err(RpcError::new(
            "unauthenticated",
            "valid bearer token required",
            401,
        ));
    }
    pintle_auth::authenticate(&json, token, now, static_mode).map_err(|e| match e {
        pintle_auth::Error::Configuration => unavailable(),
        pintle_auth::Error::Unauthorized => {
            RpcError::new("unauthenticated", "valid bearer token required", 401)
        }
    })
}
pub fn timeout(headers: &impl Headers) -> RpcResult<u64> {
    match headers.header("Connect-Timeout-Ms")? {
        None => Ok(MAX_TIMEOUT_MS),
        Some(v) if !v.is_empty() && v.len() <= 10 && v.bytes().all(|b| b.is_ascii_digit()) => {
            // Zero is treated as already expired (clients may round down).
            Ok(v.parse::<u64>()
                .map_err(|_| invalid("invalid timeout"))?
                .min(MAX_TIMEOUT_MS))
        }
        _ => Err(invalid(
            "Connect-Timeout-Ms must contain at most 10 ASCII digits",
        )),
    }
}
/// Reject a declared body over the limit before reading it.
pub fn check_content_length(headers: &impl Headers) -> RpcResult<()> {
    if let Some(length) = headers.header("Content-Length")? {
        let length = length
            .parse::<u64>()
            .map_err(|_| invalid("invalid content length"))?;
        if length > MAX_BODY as u64 {
            return Err(too_large());
        }
    }
    Ok(())
}
/// Accumulates a streamed body, enforcing the limit chunk by chunk so a body
/// without Content-Length is bounded too.
#[derive(Default)]
pub struct BodyBuffer {
    bytes: Vec<u8>,
}
impl BodyBuffer {
    pub fn push(&mut self, chunk: &[u8]) -> RpcResult<()> {
        if chunk.len() > MAX_BODY - self.bytes.len() {
            return Err(too_large());
        }
        self.bytes.extend_from_slice(chunk);
        Ok(())
    }
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}
pub fn transport_headers(post: bool, headers: &impl Headers) -> RpcResult<()> {
    if !post {
        return Err(RpcError::new("unimplemented", "RPC requires POST", 405));
    }
    if headers.header("Connect-Protocol-Version")?.as_deref() != Some("1") {
        return Err(invalid("Connect-Protocol-Version: 1 required"));
    }
    let content_type = headers.header("Content-Type")?.unwrap_or_default();
    if !content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .eq_ignore_ascii_case("application/proto")
    {
        return Err(RpcError::new(
            "unimplemented",
            "supported message codec: application/proto",
            415,
        ));
    }
    if headers
        .header("Content-Encoding")?
        .is_some_and(|v| v != "identity")
    {
        return Err(RpcError::new(
            "unimplemented",
            "supported content encoding: identity",
            501,
        ));
    }
    Ok(())
}
