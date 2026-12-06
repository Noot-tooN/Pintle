use pintle_gateway::routing::{self, Service};
use pintle_gateway::transport::{self, BodyBuffer, Headers, MAX_BODY};
use pintle_gateway::{RpcResult, lease};
use pintle_protocol::v1::*;
use prost::Message;
use std::collections::HashMap;

struct Map(HashMap<&'static str, &'static str>);
impl Headers for Map {
    fn header(&self, name: &str) -> RpcResult<Option<String>> {
        Ok(self
            .0
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.to_string()))
    }
}
fn headers(pairs: &[(&'static str, &'static str)]) -> Map {
    Map(pairs.iter().copied().collect())
}

#[test]
fn routes_services_and_rejects_unknown_methods() {
    assert_eq!(
        routing::route("/pintle.v1.LockService/TryAcquire", false).unwrap(),
        (Service::Lock, "TryAcquire")
    );
    assert_eq!(
        routing::route("/pintle.v1.SemaphoreService/Acquire", false).unwrap(),
        (Service::Semaphore, "Acquire")
    );
    let disabled = routing::route("/pintle.v1.SingleflightService/JoinFlight", false).unwrap_err();
    assert_eq!((disabled.code(), disabled.status()), ("unimplemented", 501));
    assert_eq!(disabled.message(), "singleflight disabled");
    assert!(routing::route("/pintle.v1.SingleflightService/JoinFlight", true).is_ok());
    for path in [
        "/pintle.v1.LockService/Unknown",
        "/elsewhere",
        "/pintle.v1.LockService/",
    ] {
        let e = routing::route(path, true).unwrap_err();
        assert_eq!((e.code(), e.message()), ("unimplemented", "unknown RPC"));
    }
}

#[test]
fn authority_names_keep_tuples_distinct() {
    let a = routing::authority_name("t", "a:b", Service::Lock, "c").unwrap();
    let b = routing::authority_name("t", "a", Service::Lock, "b:c").unwrap();
    assert_ne!(a, b);
    assert_eq!(a, r#"["t","a:b","mutex-v1","c"]"#);
    assert_ne!(
        routing::authority_name("t", "n", Service::Semaphore, "k").unwrap(),
        routing::authority_name("t", "n", Service::Lock, "k").unwrap()
    );
}

#[test]
fn transport_checks_match_the_connect_subset() {
    let ok = headers(&[
        ("Connect-Protocol-Version", "1"),
        ("Content-Type", "application/proto"),
    ]);
    assert!(transport::transport_headers(true, &ok).is_ok());
    assert_eq!(
        transport::transport_headers(false, &ok)
            .unwrap_err()
            .status(),
        405
    );
    let json = headers(&[
        ("Connect-Protocol-Version", "1"),
        ("Content-Type", "application/json"),
    ]);
    assert_eq!(
        transport::transport_headers(true, &json)
            .unwrap_err()
            .status(),
        415
    );
    assert_eq!(transport::timeout(&headers(&[])).unwrap(), 10_000);
    assert_eq!(
        transport::timeout(&headers(&[("Connect-Timeout-Ms", "0")])).unwrap(),
        0
    );
    assert_eq!(
        transport::timeout(&headers(&[("Connect-Timeout-Ms", "9999999999")])).unwrap(),
        10_000
    );
    for bad in ["", "-1", "1e3", "12345678901"] {
        assert!(transport::timeout(&headers(&[("Connect-Timeout-Ms", bad)])).is_err());
    }
}

#[test]
fn body_limit_is_exact() {
    let mut body = BodyBuffer::default();
    body.push(&vec![0; MAX_BODY - 1]).unwrap();
    body.push(&[0]).unwrap();
    assert_eq!(body.push(&[0]).unwrap_err().status(), 429);
    assert_eq!(body.into_bytes().len(), MAX_BODY);
}

#[test]
fn lease_requests_require_a_session_attempt() {
    let request = TryAcquireRequest {
        resource: Some(ResourceId {
            namespace: "test".into(),
            key: "k".into(),
        }),
        request_id: "id".into(),
        holder_ref: "w".into(),
        lease_ttl_ms: 1000,
        ..Default::default()
    };
    let e = match lease::decode("TryAcquire", &request.encode_to_vec(), false) {
        Err(e) => e,
        Ok(_) => panic!("missing attempt accepted"),
    };
    assert_eq!(
        (e.code(), e.message()),
        ("invalid_argument", "session attempt required")
    );
}
