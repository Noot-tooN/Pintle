//! Native Pintle server: the public Connect protocol for locks, semaphores and
//! opt-in singleflight over the shared gateway, with one serialized authority
//! per resource.
//! Development and test backend; see ADR-025 for scope and limits.
mod metrics;
mod schedule;
mod store;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use pintle_core::session::waiting;
use pintle_gateway::lease as wire;
use pintle_gateway::routing::{self, Service};
use pintle_gateway::singleflight as flights;
use pintle_gateway::transport::{self, BodyBuffer, Config, Headers};
use pintle_gateway::{RpcError, RpcResult, check_deadline, expired, invalid, unavailable};
use schedule::{Schedule, now_ms};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use store::{Authorities, Authority};

/// Retry delay after a failed timer-driven transition.
const TIMER_RETRY_MS: u64 = 1_000;
/// How often idle authorities are dropped from memory (persistent mode only).
const EVICT_INTERVAL: Duration = Duration::from_secs(60);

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
fn schedule(authority: &Arc<Authority>, now: u64) -> Result<(), String> {
    schedule_with(authority, |tx| wire::next_wakeup_delay(tx, now), || {})
}
/// Read-then-arm, atomic among schedulers.
///
/// Every committed transition is followed by its own call here. The timer slot
/// stays locked across the read of committed records and the replacement, so
/// two schedulers cannot interleave: whichever takes the slot later reads
/// records that include every commit made before it took the slot, and arms
/// last. A commit made after that read has its own scheduler, which takes the
/// slot later still. So the timer left armed always comes from a read after the
/// latest commit, and a stale read (for example `None` before a waiter queued)
/// can never replace a newer timer.
///
/// Lock order is timer slot, then records. Transactions take only the records
/// lock, and `fire` holds no lock while it transacts, so this cannot deadlock.
/// `between` is a test seam that runs after the read, while the slot is held.
fn schedule_with(
    authority: &Arc<Authority>,
    read: impl FnOnce(&store::Tx<'_>) -> Result<Option<u64>, String>,
    between: impl FnOnce(),
) -> Result<(), String> {
    let mut slot = authority.timer_slot();
    let delay = authority.read(read)?;
    between();
    store::replace_timer(
        &mut slot,
        delay.map(|ms| timer(authority, schedule::timer_delay(ms))),
    );
    Ok(())
}
fn timer(authority: &Arc<Authority>, ms: u64) -> store::Timer {
    let target = authority.clone();
    store::Timer::spawn(ms, move || async move { fire(&target).await })
}
/// One timer run: the native counterpart of the Worker's alarm handler.
async fn fire(authority: &Arc<Authority>) {
    let _turn = authority.alarm_turn().await;
    let ok = alarm(authority, &mut Schedule::alarm()).await.is_ok();
    authority_metric(authority, "alarm", if ok { 200 } else { 500 });
    if !ok {
        // A retry timer is never `None`, so it cannot hide pending work; when
        // it fires it reschedules from the committed state.
        let mut slot = authority.timer_slot();
        store::replace_timer(
            &mut slot,
            Some(timer(authority, schedule::timer_delay(TIMER_RETRY_MS))),
        );
    }
}
async fn alarm(authority: &Arc<Authority>, clock: &mut Schedule) -> Result<(), String> {
    let fault = clock.at("alarm_start").await?;
    let result = authority.transact_with(true, fault, |tx| {
        waiting::drive_with_tokens(tx, clock.now(), &mut new_token)
    })?;
    if result.is_some() {
        return Err("timer clock unavailable".into());
    }
    schedule(authority, clock.now())?;
    clock.at("alarm_done").await?;
    Ok(())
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
    let (service, method) = routing::route(&path, routing::singleflight_enabled(&server.config))?;
    let (parts, body) = req.into_parts();
    let headers = HttpHeaders(&parts.headers);
    transport::transport_headers(parts.method == Method::POST, &headers)?;
    let mut clock =
        Schedule::request(headers.header("x-pintle-test-call")?).map_err(|_| unavailable())?;
    clock.at("gateway_start").await.map_err(|_| unavailable())?;
    let duration = transport::timeout(&headers)?;
    let deadline = clock.now().saturating_add(duration);
    let timer = clock.clone().timeout(duration);
    let work = async {
        check_deadline(clock.now(), deadline)?;
        let identity = transport::authenticate(&headers, &server.config, clock.now())?;
        let bytes = read_body(body, &parts.headers).await?;
        let resource = routing::resource(service, method, &bytes)?;
        routing::authorize(&identity, &resource)?;
        clock
            .at("before_dispatch")
            .await
            .map_err(|_| unavailable())?;
        check_deadline(clock.now(), deadline)?;
        let name = routing::authority_name(
            &identity.tenant,
            &resource.namespace,
            service,
            &resource.key,
        )?;
        let authority = server.authorities.get(&name).map_err(|_| unavailable())?;
        let mut local = clock.authority();
        let result = authority_call(
            &authority,
            &mut local,
            service,
            method,
            &bytes,
            identity.subject,
            deadline,
        )
        .await;
        authority_metric(&authority, "fetch", status_of(&result));
        let encoded = result?;
        clock
            .at("gateway_response")
            .await
            .map_err(|_| unavailable())?;
        check_deadline(clock.now(), deadline)?;
        Ok(encoded)
    };
    tokio::select! {
        result = work => result,
        fired = timer => {
            fired.map_err(|_| unavailable())?;
            Err(expired())
        }
    }
}

/// The authority side of one request, with the Worker's checkpoints.
async fn authority_call(
    authority: &Arc<Authority>,
    clock: &mut Schedule,
    service: Service,
    method: &str,
    bytes: &[u8],
    subject: String,
    deadline: u64,
) -> RpcResult<Vec<u8>> {
    clock
        .at("authority_start")
        .await
        .map_err(|_| unavailable())?;
    check_deadline(clock.now(), deadline)?;
    if service == Service::Singleflight {
        return execute_flight(authority, clock, method, bytes, &subject, deadline).await;
    }
    execute(authority, clock, service, method, bytes, subject, deadline).await
}

async fn execute(
    authority: &Arc<Authority>,
    clock: &mut Schedule,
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
    let fault = clock.at("before_commit").await.map_err(|_| unavailable())?;
    check_deadline(clock.now(), deadline)?;
    // Time is sampled inside the authority lock, so commits are time-ordered.
    let mut reply = authority
        .transact_with(true, fault, |tx| {
            wire::transact(
                tx,
                semaphore,
                &subject,
                &input.operation,
                clock.now(),
                &mut new_token,
            )
        })
        .map_err(|_| unavailable())?;
    clock.at("after_commit").await.map_err(|_| unavailable())?;
    // Persistence already synced inside the transaction.
    clock.at("after_sync").await.map_err(|_| unavailable())?;
    schedule(authority, clock.now()).map_err(|_| unavailable())?;
    if let Some(subscription) = subscription.as_mut() {
        clock
            .at("wait_registered")
            .await
            .map_err(|_| unavailable())?;
        let hold = wire::hold_ms(deadline, clock.now());
        let timer = clock.clone().timeout(hold);
        tokio::pin!(timer);
        while wire::is_pending(&reply) && hold > 0 {
            tokio::select! {
                _ = subscription.changed() => {}
                fired = &mut timer => {
                    fired.map_err(|_| unavailable())?;
                    break;
                }
            }
            clock.at("wait_wake").await.map_err(|_| unavailable())?;
            check_deadline(clock.now(), deadline)?;
            reply = authority
                .transact(false, |tx| {
                    wire::recheck(tx, &subject, &input.operation, clock.now())
                })
                .map_err(|_| unavailable())?;
        }
    }
    let encoded = wire::encode(reply, &input)?;
    clock
        .at("before_response")
        .await
        .map_err(|_| unavailable())?;
    check_deadline(clock.now(), deadline)?;
    Ok(encoded)
}

/// One singleflight transaction. Recovery windows are enforced on access, so
/// singleflight needs no timer. As on the Worker, an authority that already has
/// state but no flight record fails rather than reissuing generation one.
async fn execute_flight(
    authority: &Arc<Authority>,
    clock: &mut Schedule,
    method: &str,
    bytes: &[u8],
    subject: &str,
    deadline: u64,
) -> RpcResult<Vec<u8>> {
    let (_, action) = flights::decode(method, bytes)?;
    let nonce = if flights::needs_nonce(&action) {
        new_token().map_err(|_| unavailable())?
    } else {
        String::new()
    };
    let fault = clock.at("before_commit").await.map_err(|_| unavailable())?;
    check_deadline(clock.now(), deadline)?;
    let reply = authority
        .transact_with(false, fault, |tx| {
            let initialized = tx.has_records();
            flights::transact(tx, initialized, clock.now(), subject, action, &nonce)
        })
        .map_err(|_| unavailable())?;
    clock.at("after_commit").await.map_err(|_| unavailable())?;
    clock.at("after_sync").await.map_err(|_| unavailable())?;
    clock
        .at("before_response")
        .await
        .map_err(|_| unavailable())?;
    check_deadline(clock.now(), deadline)?;
    flights::encode(method, reply.map_err(flights::rejection)?)
}

/// Record one authority invocation for metrics.
fn authority_metric(authority: &Authority, operation: &str, status: u16) {
    if metrics::enabled() {
        let instance = authority.instance(|| new_token().unwrap_or_default());
        metrics::authority(instance, operation, status);
    }
}
fn status_of<T>(result: &RpcResult<T>) -> u16 {
    result.as_ref().map_or_else(RpcError::status, |_| 200)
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
    let operation = routing::operation_name(path);
    let start = std::time::Instant::now();
    let result = rpc(&server, req).await;
    metrics::rpc(operation, status_of(&result), start);
    Ok(match result {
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
    metrics::configure(vars.get("PINTLE_METRICS").is_some_and(|v| v == "true"));
    let config = EnvConfig(vars);
    schedule::configure(&config)?;
    // Held for the process lifetime: one server per state directory.
    let _state_lock = dir.as_deref().map(store::lock_dir).transpose()?;
    let server = Arc::new(Server {
        config,
        authorities: Authorities::new(dir),
    });
    // Resume timers for persisted authorities, so pending waits and expiry
    // still progress after a restart without client traffic.
    for name in server.authorities.persisted()? {
        let authority = server.authorities.get(&name)?;
        schedule(&authority, now_ms())?;
    }
    let sweeper = server.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(EVICT_INTERVAL);
        loop {
            interval.tick().await;
            sweeper.authorities.evict_idle();
        }
    });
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

    fn recorded_delay(tx: &store::Tx<'_>) -> Result<Option<u64>, String> {
        use pintle_core::Transaction;
        Ok(tx.get("delay")?.map(|v| v.parse().unwrap()))
    }

    /// Drives the interleaving that caused lost wake-ups: scheduler A reads
    /// "nothing due" (None), then before A arms, a commit makes a wake-up due
    /// and scheduler B runs. B must not be able to arm before A, so A's stale
    /// None can never replace B's timer.
    #[test]
    fn stale_schedule_cannot_cancel_a_newer_timer() {
        use std::sync::mpsc;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let authority = Arc::new(Authority::load(None).unwrap());
        let (paused, read_done) = mpsc::channel();
        let (resume, wait) = mpsc::channel::<()>();
        let a = authority.clone();
        let handle = runtime.handle().clone();
        let first = std::thread::spawn(move || {
            let _rt = handle.enter();
            schedule_with(&a, recorded_delay, move || {
                paused.send(()).unwrap();
                wait.recv().unwrap();
            })
        });
        // A has read the empty state (no wake-up) and holds the timer slot.
        read_done.recv().unwrap();
        authority
            .transact(false, |tx| {
                use pintle_core::Transaction;
                tx.put("delay", "60000")
            })
            .unwrap();
        let (b_done, b_finished) = mpsc::channel();
        let b = authority.clone();
        let handle = runtime.handle().clone();
        let second = std::thread::spawn(move || {
            let _rt = handle.enter();
            let r = schedule_with(&b, recorded_delay, || {});
            b_done.send(()).unwrap();
            r
        });
        // B is blocked behind A for as long as A holds the slot.
        assert!(
            b_finished.recv_timeout(Duration::from_millis(300)).is_err(),
            "a second scheduler armed while the first was between read and arm"
        );
        resume.send(()).unwrap();
        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();
        let armed = authority.timer_slot().as_ref().map(store::Timer::delay);
        assert_eq!(armed, Some(60_000), "the newest state's timer must win");
        drop(runtime);
    }
}
