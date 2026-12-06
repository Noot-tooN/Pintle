//! Public service routing and authority naming.
use crate::{RpcError, RpcResult, lease, singleflight, unavailable};
use pintle_protocol::v1::ResourceId;

pub const LOCK_PREFIX: &str = "/pintle.v1.LockService/";
pub const SEMAPHORE_PREFIX: &str = "/pintle.v1.SemaphoreService/";
pub const SINGLEFLIGHT_PREFIX: &str = "/pintle.v1.SingleflightService/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    Lock,
    Semaphore,
    Singleflight,
}
impl Service {
    /// Part of the authority identity. Never change for an existing primitive.
    pub fn primitive(self) -> &'static str {
        match self {
            Self::Lock => "mutex-v1",
            Self::Semaphore => "semaphore-v1",
            Self::Singleflight => "singleflight-v1",
        }
    }
}
pub fn singleflight_enabled(config: &impl crate::transport::Config) -> bool {
    config
        .var("PINTLE_SINGLEFLIGHT_ENABLED")
        .is_some_and(|v| v == "true")
}
fn unknown() -> RpcError {
    RpcError::new("unimplemented", "unknown RPC", 501)
}
/// Resolve a public path to its service and method name.
pub fn route(path: &str, singleflight_enabled: bool) -> RpcResult<(Service, &str)> {
    let (service, prefix) = if path.starts_with(SINGLEFLIGHT_PREFIX) {
        if !singleflight_enabled {
            return Err(RpcError::new("unimplemented", "singleflight disabled", 501));
        }
        (Service::Singleflight, SINGLEFLIGHT_PREFIX)
    } else if path.starts_with(SEMAPHORE_PREFIX) {
        (Service::Semaphore, SEMAPHORE_PREFIX)
    } else {
        (Service::Lock, LOCK_PREFIX)
    };
    let method = path.strip_prefix(prefix).ok_or_else(unknown)?;
    let known = match service {
        Service::Singleflight => singleflight::known(method),
        Service::Lock | Service::Semaphore => lease::known(method),
    };
    if !known {
        return Err(unknown());
    }
    Ok((service, method))
}
/// Decode just enough of a request to authorize and route it.
pub fn resource(service: Service, method: &str, bytes: &[u8]) -> RpcResult<ResourceId> {
    Ok(match service {
        Service::Singleflight => singleflight::decode(method, bytes)?.0,
        Service::Lock => lease::decode(method, bytes, false)?.resource,
        Service::Semaphore => lease::decode(method, bytes, true)?.resource,
    })
}
pub fn authorize(identity: &pintle_auth::Identity, resource: &ResourceId) -> RpcResult<()> {
    if !identity.namespaces.contains(&resource.namespace) {
        return Err(RpcError::new(
            "permission_denied",
            "namespace not authorized",
            403,
        ));
    }
    Ok(())
}
/// Canonical, collision-free authority name for one resource.
pub fn authority_name(
    tenant: &str,
    namespace: &str,
    service: Service,
    key: &str,
) -> RpcResult<String> {
    serde_json::to_string(&(tenant, namespace, service.primitive(), key)).map_err(|_| unavailable())
}
/// Bounded operation label for metrics. Never derived from request content.
pub fn operation_name(path: &str) -> &'static str {
    if let Some(method) = path.strip_prefix(SINGLEFLIGHT_PREFIX) {
        return match method {
            "GetFlightGeneration" => "GetFlightGeneration",
            "JoinFlight" => "JoinFlight",
            "ObserveFlight" => "ObserveFlight",
            "CompleteFlight" => "CompleteFlight",
            "CancelFlight" => "CancelFlight",
            _ => "unknown",
        };
    }
    match path
        .strip_prefix(LOCK_PREFIX)
        .or_else(|| path.strip_prefix(SEMAPHORE_PREFIX))
    {
        Some("Acquire") => "Acquire",
        Some("CancelPending") => "CancelPending",
        Some("TryAcquire") => "TryAcquire",
        Some("Renew") => "Renew",
        Some("Release") => "Release",
        Some("GetRequestStatus") => "GetRequestStatus",
        Some("OpenSession") => "OpenSession",
        Some("AcknowledgeSession") => "AcknowledgeSession",
        _ => "unknown",
    }
}
