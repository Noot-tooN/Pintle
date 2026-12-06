//! Workers and Durable Object wiring for the lock, semaphore and singleflight
//! services. Request handling lives in pintle-gateway; coordination decisions
//! live in pintle-core.
use crate::{SqlTransaction, atomic, connect::*, schedule::Schedule, singleflight_rpc as flights};
use futures_util::future::{Either, select};
use pintle_core::lease::Rejection;
use pintle_core::session::{self, waiting};
use pintle_gateway::{
    lease as wire,
    routing::{self, Service},
    transport,
};
use wasm_bindgen::prelude::*;
use worker::*;

// Gateway-to-authority paths inside this deployment. Not public.
const INTERNAL: &str = "/internal/mutex/";
const SEMAPHORE_INTERNAL: &str = "/internal/semaphore/";
#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = crypto, js_name = getRandomValues, catch)]
    fn random_values(array: &js_sys::Uint8Array) -> std::result::Result<JsValue, JsValue>;
}
pub(crate) fn new_token() -> Result<String> {
    let bytes = js_sys::Uint8Array::new_with_length(32);
    random_values(&bytes)?;
    Ok(bytes.to_vec().iter().map(|b| format!("{b:02x}")).collect())
}
pub fn is_internal(req: &Request) -> bool {
    req.path().starts_with(INTERNAL)
        || req.path().starts_with(SEMAPHORE_INTERNAL)
        || req.path().starts_with(flights::INTERNAL)
}
fn internal_prefix(service: Service) -> &'static str {
    match service {
        Service::Lock => INTERNAL,
        Service::Semaphore => SEMAPHORE_INTERNAL,
        Service::Singleflight => flights::INTERNAL,
    }
}
pub async fn gateway(req: Request, env: &Env) -> Result<Response> {
    let start = Date::now().as_millis();
    let operation = routing::operation_name(&req.path());
    let result = gateway_inner(req, env).await;
    crate::metrics::emit(env, operation, start, &result);
    result
}
async fn gateway_inner(mut req: Request, env: &Env) -> Result<Response> {
    let result = async {
        let config = WorkerConfig(env);
        let path = req.path();
        let (service, method) = routing::route(&path, routing::singleflight_enabled(&config))?;
        transport::transport_headers(req.method() == Method::Post, &WorkerHeaders(&req))?;
        let mut schedule = Schedule::new(env, &req).map_err(|_| unavailable())?;
        schedule
            .at("gateway_start")
            .await
            .map_err(|_| unavailable())?;
        let duration = transport::timeout(&WorkerHeaders(&req))?;
        let deadline = schedule.now().saturating_add(duration);
        let timer = schedule.clone().timeout(duration);
        let work = async {
            check_deadline(schedule.now(), deadline)?;
            let credential =
                transport::authenticate(&WorkerHeaders(&req), &config, schedule.now())?;
            let bytes = body(&mut req).await?;
            let resource = routing::resource(service, method, &bytes)?;
            routing::authorize(&credential, &resource)?;
            schedule
                .at("before_dispatch")
                .await
                .map_err(|_| unavailable())?;
            check_deadline(schedule.now(), deadline)?;
            let name = routing::authority_name(
                &credential.tenant,
                &resource.namespace,
                service,
                &resource.key,
            )?;
            let ns = env
                .durable_object("AUTHORITIES")
                .map_err(|_| unavailable())?;
            let stub = ns
                .id_from_name(&name)
                .and_then(|id| id.get_stub())
                .map_err(|_| unavailable())?;
            let headers = Headers::new();
            headers
                .set("x-pintle-subject", &credential.subject)
                .map_err(|_| unavailable())?;
            headers
                .set("x-pintle-deadline-ms", &deadline.to_string())
                .map_err(|_| unavailable())?;
            schedule.forward(&headers).map_err(|_| unavailable())?;
            let mut init = RequestInit::new();
            init.with_method(Method::Post)
                .with_headers(headers)
                .with_body(Some(JsValue::from(js_sys::Uint8Array::from(
                    bytes.as_slice(),
                ))));
            let internal = Request::new_with_init(
                &format!(
                    "https://authority.internal{}{method}",
                    internal_prefix(service)
                ),
                &init,
            )
            .map_err(|_| unavailable())?;
            let response = stub
                .fetch_with_request(internal)
                .await
                .map_err(|_| unavailable())?;
            schedule
                .at("gateway_response")
                .await
                .map_err(|_| unavailable())?;
            check_deadline(schedule.now(), deadline)?;
            Ok(response)
        };
        match select(Box::pin(work), Box::pin(timer)).await {
            Either::Left((result, _)) => result,
            Either::Right((result, _)) => {
                result.map_err(|_| unavailable())?;
                Err(expired())
            }
        }
    }
    .await;
    match result {
        Ok(r) => Ok(r),
        Err(e) => error_response(e),
    }
}
pub async fn authority(
    mut req: Request,
    env: &Env,
    state: &State,
    notifications: &crate::notify::Notifications,
) -> Result<Response> {
    let result = async {
        let mut schedule = Schedule::new(env, &req).map_err(|_| unavailable())?;
        schedule
            .at("authority_start")
            .await
            .map_err(|_| unavailable())?;
        let subject = header(&req, "x-pintle-subject")?
            .filter(|s| pintle_auth::identifier(s, 32))
            .ok_or_else(unavailable)?;
        let deadline = header(&req, "x-pintle-deadline-ms")?
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(unavailable)?;
        check_deadline(schedule.now(), deadline)?;
        let path = req.path();
        if let Some(method) = path.strip_prefix(flights::INTERNAL) {
            if !routing::singleflight_enabled(&WorkerConfig(env)) {
                return Err(unavailable());
            }
            let (_, action) = pintle_gateway::singleflight::decode(method, &body(&mut req).await?)?;
            return flights::execute(state, schedule, subject, deadline, method, action).await;
        }
        let semaphore = path.starts_with(SEMAPHORE_INTERNAL);
        let method = path
            .strip_prefix(if semaphore {
                SEMAPHORE_INTERNAL
            } else {
                INTERNAL
            })
            .ok_or_else(unavailable)?;
        let input = wire::decode(method, &body(&mut req).await?, semaphore)?;
        let subscription = if input.operation.holds_wait() {
            Some(
                notifications
                    .subscribe()
                    .ok_or_else(wire::subscriptions_exhausted)?,
            )
        } else {
            None
        };
        let fault = schedule
            .at("before_commit")
            .await
            .map_err(|_| unavailable())?;
        check_deadline(schedule.now(), deadline)?;
        let storage = state.storage();
        let sql = storage.sql();
        sql.exec(
            "CREATE TABLE IF NOT EXISTS records (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT",
            None,
        )
        .map_err(|_| unavailable())?;
        // Arm a durable fallback BEFORE admitting any session mutation. A crash
        // after commit cannot strand cleanup by losing the subsequent scheduling.
        arm_fallback(&storage, env)
            .await
            .map_err(|_| unavailable())?;
        // Alarm persistence may yield; enforce the deadline again immediately
        // before admitting the synchronous transaction.
        check_deadline(schedule.now(), deadline)?;
        let query_subject = subject.clone();
        let operation = input.operation.clone();
        // Sample time at entry to the synchronous transaction. No awaits inside.
        let clock = schedule.clone();
        let json = atomic(&storage, move || {
            let mut tx = SqlTransaction {
                sql,
                fault,
                writes: 0,
            };
            let result = wire::transact(
                &mut tx,
                semaphore,
                &subject,
                &operation,
                clock.now(),
                &mut || new_token().map_err(|e| e.to_string()),
            )?;
            serde_json::to_string(&result).map_err(|e| e.to_string())
        })
        .map_err(|_| unavailable())?;
        notifications.notify();
        schedule
            .at("after_commit")
            .await
            .map_err(|_| unavailable())?;
        schedule.sync(&storage).await.map_err(|_| unavailable())?;
        schedule_cleanup(&storage, env, schedule.now())
            .await
            .map_err(|_| unavailable())?;
        let mut reply: session::Output = serde_json::from_str(&json).map_err(|_| unavailable())?;
        if let Some(subscription) = subscription {
            schedule
                .at("wait_registered")
                .await
                .map_err(|_| unavailable())?;
            let hold = wire::hold_ms(deadline, schedule.now());
            let timer = schedule.clone().timeout(hold);
            let mut timer = Box::pin(timer);
            while wire::is_pending(&reply) && hold > 0 {
                match select(Box::pin(subscription.changed()), timer).await {
                    Either::Right((r, _)) => {
                        r.map_err(|_| unavailable())?;
                        break;
                    }
                    Either::Left((_, remaining)) => {
                        timer = remaining;
                    }
                }
                schedule.at("wait_wake").await.map_err(|_| unavailable())?;
                check_deadline(schedule.now(), deadline)?;
                let sql = storage.sql();
                let subject = query_subject.clone();
                let operation = input.operation.clone();
                let clock = schedule.clone();
                let json = atomic(&storage, move || {
                    let mut tx = SqlTransaction {
                        sql,
                        fault: None,
                        writes: 0,
                    };
                    let result = wire::recheck(&mut tx, &subject, &operation, clock.now())?;
                    serde_json::to_string(&result).map_err(|e| e.to_string())
                })
                .map_err(|_| unavailable())?;
                storage.sync().await.map_err(|_| unavailable())?;
                reply = serde_json::from_str(&json).map_err(|_| unavailable())?;
            }
        }
        let bytes = wire::encode(reply, &input)?;
        schedule
            .at("before_response")
            .await
            .map_err(|_| unavailable())?;
        check_deadline(schedule.now(), deadline)?;
        proto_response(bytes)
    }
    .await;
    match result {
        Ok(r) => Ok(r),
        Err(e) => error_response(e),
    }
}

async fn arm_fallback(storage: &Storage, _env: &Env) -> Result<()> {
    let delay = 60_000;
    #[cfg(feature = "test-hooks")]
    let delay = if _env
        .var("PINTLE_TEST_REAL_ALARM")
        .is_ok_and(|v| v.to_string() == "true")
    {
        20
    } else {
        delay
    };
    storage
        .set_alarm(std::time::Duration::from_millis(delay))
        .await
}
async fn schedule_cleanup(storage: &Storage, _env: &Env, now: u64) -> Result<()> {
    // No await between reading the committed schedule and issuing the storage
    // alarm operation; never use an earlier request's cached expiry snapshot.
    let tx = SqlTransaction {
        sql: storage.sql(),
        fault: None,
        writes: 0,
    };
    if let Some(delay) = wire::next_wakeup_delay(&tx, now).map_err(Error::RustError)? {
        #[cfg(feature = "test-hooks")]
        let delay = if _env
            .var("PINTLE_TEST_REAL_ALARM")
            .is_ok_and(|v| v.to_string() == "true")
        {
            20
        } else {
            delay
        };
        storage
            .set_alarm(std::time::Duration::from_millis(delay))
            .await
    } else {
        storage.delete_alarm().await
    }
}
pub async fn alarm(
    env: &Env,
    state: &State,
    notifications: &crate::notify::Notifications,
) -> Result<Response> {
    let start = Date::now().as_millis();
    let result = alarm_inner(env, state, notifications).await;
    crate::metrics::emit(env, "alarm", start, &result);
    result
}
async fn alarm_inner(
    env: &Env,
    state: &State,
    notifications: &crate::notify::Notifications,
) -> Result<Response> {
    let storage = state.storage();
    // Re-arm before cleanup so errors also leave an independent durable retry.
    arm_fallback(&storage, env).await?;
    let req = Request::new("https://authority.internal/alarm", Method::Post)?;
    #[cfg(feature = "test-hooks")]
    req.headers().set("x-pintle-test-call", "alarm")?;
    let mut schedule = Schedule::new(env, &req)?;
    let fault = schedule.at("alarm_start").await?;
    let sql = storage.sql();
    sql.exec(
        "CREATE TABLE IF NOT EXISTS records (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT",
        None,
    )?;
    let clock = schedule.clone();
    let result = atomic(&storage, move || {
        let mut tx = SqlTransaction {
            sql,
            fault,
            writes: 0,
        };
        let result = waiting::drive_with_tokens(&mut tx, clock.now(), &mut || {
            new_token().map_err(|e| e.to_string())
        })?;
        serde_json::to_string(&result).map_err(|e| e.to_string())
    })?;
    notifications.notify();
    storage.sync().await?;
    let rejection: Option<Rejection> = serde_json::from_str(&result)?;
    if rejection.is_some() {
        return Err(Error::RustError("cleanup clock unavailable".into()));
    }
    schedule_cleanup(&storage, env, schedule.now()).await?;
    schedule.at("alarm_done").await?;
    Response::ok("session cleanup complete")
}
