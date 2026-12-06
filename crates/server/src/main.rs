//! Native Pintle server: the public Connect protocol for locks and semaphores
//! over the shared gateway, with one serialized authority per resource.
//! Development and test backend; see ADR-025 for scope and limits.
mod store;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use pintle_core::session::waiting;
use pintle_gateway::lease as wire;
use pintle_gateway::routing::{self, Service};
use pintle_gateway::transport::{self, BodyBuffer, Config, Headers};
use pintle_gateway::{RpcError, RpcResult, check_deadline, expired, invalid, unavailable};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use store::{Authorities, Authority};

/// Retry delay after a failed timer-driven transition.
const TIMER_RETRY_MS: u64 = 1_000;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
fn new_token() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| e.to_string())?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

struct EnvConfig(HashMap<String, String>);
impl Config for EnvConfig {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
    fn secret(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}
struct HttpHeaders<'a>(&'a HeaderMap);
impl Headers for HttpHeaders<'_> {
    fn header(&self, name: &str) -> RpcResult<Option<String>> {
        self.0
            .get(name)
            .map(|v| {
                v.to_str()
                    .map(str::to_owned)
                    .map_err(|_| invalid("invalid headers"))
            })
            .transpose()
    }
}

struct Server {
    config: EnvConfig,
    authorities: Authorities,
}

/// Schedule the authority's next time-driven transition, replacing any
/// earlier timer. This is the native replacement for Durable Object alarms.
fn schedule(authority: &Arc<Authority>) -> Result<(), String> {
    let delay = authority.read(|tx| wire::next_wakeup_delay(tx, now_ms()))?;
    arm(authority, delay);
    Ok(())
}
fn arm(authority: &Arc<Authority>, delay: Option<u64>) {
    let task = delay.map(|ms| {
        let authority = authority.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            fire(&authority);
        })
    });
    authority.set_timer(task);
}
fn fire(authority: &Arc<Authority>) {
    let result = authority.transact(true, |tx| {
        waiting::drive_with_tokens(tx, now_ms(), &mut new_token)
    });
    let rescheduled = match result {
        Ok(None) => schedule(authority),
        Ok(Some(_)) | Err(_) => Err("timer transition failed".into()),
    };
    if rescheduled.is_err() {
        arm(authority, Some(TIMER_RETRY_MS));
    }
}

async fn read_body(body: Incoming, headers: &HeaderMap) -> RpcResult<Vec<u8>> {
    transport::check_content_length(&HttpHeaders(headers))?;
    let mut body = body;
    let mut buffer = BodyBuffer::default();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| invalid("incomplete request body"))?;
        if let Some(data) = frame.data_ref() {
            buffer.push(data)?;
        }
    }
    Ok(buffer.into_bytes())
}

async fn rpc(server: &Server, req: Request<Incoming>) -> RpcResult<Vec<u8>> {
    let path = req.uri().path().to_owned();
    // Singleflight is not served natively yet.
    let (service, method) = routing::route(&path, false)?;
    let (parts, body) = req.into_parts();
    let headers = HttpHeaders(&parts.headers);
    transport::transport_headers(parts.method == Method::POST, &headers)?;
    let duration = transport::timeout(&headers)?;
    let deadline = now_ms().saturating_add(duration);
    let work = async {
        check_deadline(now_ms(), deadline)?;
        let identity = transport::authenticate(&headers, &server.config, now_ms())?;
        let bytes = read_body(body, &parts.headers).await?;
        let resource = routing::resource(service, method, &bytes)?;
        routing::authorize(&identity, &resource)?;
        check_deadline(now_ms(), deadline)?;
        let name = routing::authority_name(
            &identity.tenant,
            &resource.namespace,
            service,
            &resource.key,
        )?;
        let authority = server.authorities.get(&name).map_err(|_| unavailable())?;
        execute(
            &authority,
            service,
            method,
            &bytes,
            identity.subject,
            deadline,
        )
        .await
    };
    match tokio::time::timeout(Duration::from_millis(duration), work).await {
        Ok(result) => result,
        Err(_) => Err(expired()),
    }
}

async fn execute(
    authority: &Arc<Authority>,
    service: Service,
    method: &str,
    bytes: &[u8],
    subject: String,
    deadline: u64,
) -> RpcResult<Vec<u8>> {
    let semaphore = service == Service::Semaphore;
    let input = wire::decode(method, bytes, semaphore)?;
    let mut subscription = if input.operation.holds_wait() {
        Some(
            authority
                .subscribe()
                .ok_or_else(wire::subscriptions_exhausted)?,
        )
    } else {
        None
    };
    check_deadline(now_ms(), deadline)?;
    let mut reply = authority
        .transact(true, |tx| {
            wire::transact(
                tx,
                semaphore,
                &subject,
                &input.operation,
                now_ms(),
                &mut new_token,
            )
        })
        .map_err(|_| unavailable())?;
    schedule(authority).map_err(|_| unavailable())?;
    if let Some(subscription) = subscription.as_mut() {
        let hold = wire::hold_ms(deadline, now_ms());
        let timer = tokio::time::sleep(Duration::from_millis(hold));
        tokio::pin!(timer);
        while wire::is_pending(&reply) && hold > 0 {
            tokio::select! {
                _ = subscription.changed() => {}
                _ = &mut timer => break,
            }
            check_deadline(now_ms(), deadline)?;
            reply = authority
                .transact(false, |tx| {
                    wire::recheck(tx, &subject, &input.operation, now_ms())
                })
                .map_err(|_| unavailable())?;
        }
    }
    let encoded = wire::encode(reply, &input)?;
    check_deadline(now_ms(), deadline)?;
    Ok(encoded)
}

fn response(status: u16, content_type: &'static str, body: Vec<u8>) -> Response<Full<Bytes>> {
    let mut r = Response::new(Full::new(Bytes::from(body)));
    *r.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    r.headers_mut()
        .insert("Content-Type", HeaderValue::from_static(content_type));
    r.headers_mut()
        .insert("Cache-Control", HeaderValue::from_static("no-store"));
    r
}
fn error_response(e: RpcError) -> Response<Full<Bytes>> {
    let mut r = response(
        e.status(),
        "application/json",
        e.body().to_string().into_bytes(),
    );
    if e.allow_post() {
        r.headers_mut()
            .insert("Allow", HeaderValue::from_static("POST"));
    }
    r
}
async fn handle(
    server: Arc<Server>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = req.uri().path();
    if path == "/health" && req.method() == Method::GET {
        return Ok(response(200, "text/plain", b"pintle-mutex".to_vec()));
    }
    if !path.starts_with("/pintle.v1.") {
        return Ok(response(404, "text/plain", b"not found".to_vec()));
    }
    Ok(match rpc(&server, req).await {
        Ok(bytes) => response(200, "application/proto", bytes),
        Err(e) => error_response(e),
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let vars: HashMap<String, String> = std::env::vars().collect();
    let listen = vars
        .get("PINTLE_LISTEN")
        .cloned()
        .unwrap_or_else(|| "127.0.0.1:8787".into());
    let dir = vars.get("PINTLE_STATE_DIR").map(std::path::PathBuf::from);
    let server = Arc::new(Server {
        config: EnvConfig(vars),
        authorities: Authorities::new(dir),
    });
    // Resume timers for persisted authorities, so pending waits and expiry
    // still progress after a restart without client traffic.
    for name in server.authorities.persisted()? {
        let authority = server.authorities.get(&name)?;
        schedule(&authority)?;
    }
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    eprintln!("pintle-server listening on {}", listener.local_addr()?);
    loop {
        let (stream, _) = listener.accept().await?;
        let server = server.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| handle(server.clone(), req));
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_distinct_capabilities() {
        let a = new_token().unwrap();
        assert_eq!(a.len(), 64);
        assert!(a.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(a, new_token().unwrap());
    }
}
