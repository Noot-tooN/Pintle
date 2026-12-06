//! Durable Object and SQLite wiring for the opt-in singleflight service.
//! Request handling lives in pintle-gateway; flight decisions in pintle-core.
use crate::{Fault, SqlTransaction, atomic, connect::*, lease_rpc, schedule::Schedule};
use pintle_core::singleflight::durable::{Action, Rejection, Reply};
use pintle_gateway::singleflight as wire;
use worker::*;

pub(super) const INTERNAL: &str = "/internal/singleflight/";

fn transact(
    sql: SqlStorage,
    fault: Option<Fault>,
    now: u64,
    subject: &str,
    action: Action,
    nonce: &str,
) -> std::result::Result<String, String> {
    // The table itself marks initialization. An existing table with a missing
    // snapshot must never silently reissue generation one.
    #[derive(serde::Deserialize)]
    struct Table {
        name: String,
    }
    let exists = sql
        .exec(
            "SELECT name FROM sqlite_schema WHERE name = 'records'",
            None,
        )
        .and_then(|c| c.to_array::<Table>())
        .map_err(|e| e.to_string())?
        .iter()
        .any(|t| t.name == "records");
    if !exists {
        sql.exec(
            "CREATE TABLE records (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT",
            None,
        )
        .map_err(|e| e.to_string())?;
    }
    let mut tx = SqlTransaction {
        sql,
        fault,
        writes: 0,
    };
    let reply = wire::transact(&mut tx, exists, now, subject, action, nonce)?;
    serde_json::to_string(&reply).map_err(|e| e.to_string())
}

pub(super) async fn execute(
    state: &State,
    mut schedule: Schedule,
    subject: String,
    deadline: u64,
    method: &str,
    action: Action,
) -> RpcResult<Response> {
    let nonce = if wire::needs_nonce(&action) {
        lease_rpc::new_token().map_err(|_| unavailable())?
    } else {
        String::new()
    };
    let fault = schedule
        .at("before_commit")
        .await
        .map_err(|_| unavailable())?;
    check_deadline(schedule.now(), deadline)?;
    let storage = state.storage();
    let sql = storage.sql();
    let clock = schedule.clone();
    let raw = atomic(&storage, move || {
        transact(sql, fault, clock.now(), &subject, action, &nonce)
    })
    .map_err(|_| unavailable())?;
    schedule
        .at("after_commit")
        .await
        .map_err(|_| unavailable())?;
    schedule.sync(&storage).await.map_err(|_| unavailable())?;
    schedule
        .at("before_response")
        .await
        .map_err(|_| unavailable())?;
    check_deadline(schedule.now(), deadline)?;
    let reply: std::result::Result<Reply, Rejection> =
        serde_json::from_str(&raw).map_err(|_| unavailable())?;
    proto_response(wire::encode(method, reply.map_err(wire::rejection)?)?)
}
