//! Opt-in bounded structured events, the same shapes the Worker emits. Never log
//! identities, resources, request bodies or IDs, capabilities, credentials or raw
//! errors. Events go to standard error; the exporter is external.
use std::sync::OnceLock;
use std::time::Instant;

static ENABLED: OnceLock<bool> = OnceLock::new();

/// Set once at startup from `PINTLE_METRICS`.
pub fn configure(enabled: bool) {
    let _ = ENABLED.set(enabled);
}
pub fn enabled() -> bool {
    ENABLED.get().copied().unwrap_or(false)
}

/// One public RPC. `operation` comes from a fixed list, never from request content.
pub fn rpc(operation: &str, status: u16, start: Instant) {
    if enabled() {
        let duration_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        eprintln!(
            "{}",
            serde_json::json!({"event":"pintle.rpc","operation":operation,"status":status,"duration_ms":duration_ms})
        );
    }
}

/// One authority invocation: `fetch` for a request, `alarm` for a timer run.
/// `instance` is a random diagnostic marker per in-memory authority, unrelated
/// to resource identity or ownership capabilities.
pub fn authority(instance: &str, operation: &str, status: u16) {
    if enabled() {
        eprintln!(
            "{}",
            serde_json::json!({"event":"pintle.authority","instance":instance,"operation":operation,"status":status})
        );
    }
}
