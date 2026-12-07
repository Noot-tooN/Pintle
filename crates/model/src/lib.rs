//! Multi-actor model of Pintle's request path for Stateright.
//!
//! The authority is the real `pintle-core`: every delivered request runs
//! `waiting::apply_with_tokens` on a copy of the resource's records, committed
//! on `Ok` and discarded on `Err`, as the Cloudflare adapter's `transactionSync`
//! does. Alarms run `waiting::drive_with_tokens` whenever the adapter's
//! scheduler (`waiting::next_wakeup`) says one is due. Everything around the
//! core is modelled: clients that retry the same prepared attempt, an
//! unordered network that may drop and duplicate messages, and a platform
//! clock that advances and can regress.
//!
//! Properties use evidence from outside the core: owner, fence and session
//! records parsed before and after each transaction, plus what clients
//! receive. Property names are the IDs in `docs/CORRECTNESS.md`.
//!
//! [`Mutation`] variants break the system *around* the core (an adapter, SDK
//! or operator bug). They exist to show each property can fail; the core is
//! never modified.
//!
//! Session expiry uses an abstract clock event, [`Act::Jump`], because the
//! five-minute idle timeout is far beyond the 100 ms steps used elsewhere. See
//! [`Scenario::Sessions`]. Singleflight is modelled separately in [`flight`].
pub mod flight;
use pintle_core::{
    Transaction,
    lease::{Command, Mutation as Change, Reply},
    semaphore,
    session::{
        self, Frame, Output, WINDOW,
        waiting::{self, Action},
    },
};
use serde_json::Value;
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};

pub const START: u64 = 1_000;
pub const STEP: u64 = 100;
pub const WAIT_MS: u64 = 300;
pub const CAPACITY: u32 = 2;
const SUBJECTS: [&str; 4] = ["alice", "bob", "carol", "dave"];
/// Subject of the idle sessions that pre-fill authority capacity.
const FILLER: &str = "filler";

/// Which system the model explores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scenario {
    /// One client, one `TryAcquire`. The P6 feasibility check for R1.
    Single,
    /// Two clients: TryAcquire, Renew, Release, then acknowledge.
    Lock,
    /// Holder and server-owned waiter, with cancellation and alarms.
    Wait,
    /// Three clients sharing a capacity-2 semaphore.
    Semaphore,
    /// W2 for a lock: a holder that releases and then tries again, and two
    /// server-owned waiters queued behind it.
    Queue,
    /// W2 for a capacity-2 semaphore: two holders and two queued waiters.
    QueueSemaphore,
    /// SE3 and session expiry: sessions opened inside the run over the lossy
    /// network, capacity pre-filled with idle sessions, the owner reopening a
    /// session, and a clock jump ([`Act::Jump`]) to the next session expiry.
    Sessions,
    /// SE3 for the request window: the owner's session already retains 30
    /// outcomes, so its grant and Release use the last two positions.
    Window,
}

/// Deliberate faults outside the core. `None` is the real system.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    None,
    /// Session records are not persisted, so request deduplication is lost.
    ForgetReceipts,
    /// Owner, fence and revision are restored from an empty snapshot after a release.
    SnapshotRestore,
    /// Bob's requests reach a node whose clock runs 300 ms fast.
    FastClock,
    /// The adapter clears whatever owner exists after any Release.
    ReleaseClearsOwner,
    /// The SDK sends a retry as a new attempt (new sequence and request ID).
    NewAttemptOnRetry,
    /// An acknowledgement reports success but its session write is lost.
    LostAck,
    /// The adapter releases ownership when a session is acknowledged.
    AckReleases,
    /// The adapter raises regressed time to the stored high-water mark.
    ClampClock,
    /// The adapter drops the cancel flag of CancelPending.
    CancelIgnored,
    /// Alarms are scheduled from session expiry only, ignoring waiters.
    BlindAlarm,
    /// Carol is routed to a second authority for the same semaphore.
    SplitBrain,
    /// The adapter runs TryAcquire without driving the waiter queue first.
    SkipQueueOnTry,
    /// An operator tool rewrites queue metadata, swapping the first two
    /// waiters' tickets after the second registers.
    SwapTickets,
    /// The adapter also records each executed outcome at the next sequence,
    /// consuming a window position the client never used.
    ExtraReceipt,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub scenario: Scenario,
    pub mutation: Mutation,
    pub drops: u8,
    pub duplicates: u8,
    pub retries: u8,
    pub regressions: u8,
    pub conflicts: u8,
    pub cancels: u8,
    /// Acknowledgements sent before the current attempt has resolved.
    pub early_acks: u8,
    pub max_time: u64,
    /// Lease TTL in milliseconds (the core accepts 100 to 60,000).
    pub ttl: u32,
    /// Lock clients renew once before releasing.
    pub renew: bool,
    /// Lock clients acknowledge their session after the last operation.
    pub ack: bool,
    /// Semaphore capacity.
    pub capacity: u32,
    /// Idle sessions of another subject opened before the run.
    pub fillers: usize,
    /// Contended outcomes already retained in alice's session before the run.
    pub window_fill: u64,
    /// Clock jumps to the next session expiry.
    pub jumps: u8,
    /// Times alice abandons her session while holding the lock.
    pub reopens: u8,
}

impl Config {
    /// Small bounds that finish in seconds. Lock acknowledgements are covered
    /// separately by [`Config::acknowledging`] to keep each run small.
    pub fn bounded(scenario: Scenario) -> Self {
        // Queue runs need two lease generations: the holder's, then the
        // first waiter's, before the second waiter is granted.
        let max_time = match scenario {
            Scenario::Wait => START + 3 * STEP,
            _ => START + 2 * STEP,
        };
        let queue = matches!(scenario, Scenario::Queue | Scenario::QueueSemaphore);
        Self {
            scenario,
            mutation: Mutation::None,
            // Sessions loses no messages in the bounded run: with lost or
            // duplicated Opens it grows past the CI budget, so the lossy
            // variant runs nightly.
            drops: u8::from(scenario != Scenario::Sessions),
            duplicates: u8::from(!matches!(
                scenario,
                Scenario::Semaphore | Scenario::QueueSemaphore | Scenario::Sessions
            )),
            retries: 0,
            regressions: u8::from(!queue && scenario != Scenario::Sessions),
            conflicts: u8::from(scenario == Scenario::Lock),
            cancels: u8::from(scenario == Scenario::Wait),
            early_acks: 0,
            max_time,
            ttl: 100,
            renew: false,
            ack: false,
            capacity: CAPACITY,
            fillers: if scenario == Scenario::Sessions {
                13
            } else {
                0
            },
            window_fill: if scenario == Scenario::Window { 30 } else { 0 },
            jumps: u8::from(scenario == Scenario::Sessions),
            reopens: u8::from(scenario == Scenario::Sessions),
        }
    }
    /// A short renewing lock history for the bounded suite: Renew before
    /// Release, without the conflicting resend or clock regression.
    pub fn bounded_renewing() -> Self {
        let mut c = Self::bounded(Scenario::Lock);
        c.renew = true;
        c.conflicts = 0;
        c.regressions = 0;
        c
    }
    /// Clients acknowledge their sessions. Lock clients acknowledge after their
    /// last operation; a waiter acknowledges its still-pending wait early.
    /// Clock regression and cancellation are left to the plain runs so that
    /// this run stays small.
    pub fn acknowledging(mut self) -> Self {
        self.ack = true;
        self.regressions = 0;
        self.cancels = 0;
        self.early_acks = u8::from(self.scenario == Scenario::Wait);
        self
    }
    /// Combined fault budgets for nightly runs: the faults the bounded runs
    /// split apart, enabled together. The lock run leaves clock regression to
    /// the bounded lock run; with regression added it did not finish within
    /// 300 million states.
    pub fn deep(scenario: Scenario) -> Self {
        let mut c = Self::bounded(scenario);
        c.duplicates = 1;
        match scenario {
            Scenario::Lock => {
                c.ack = true;
                c.early_acks = 1;
                c.regressions = 0;
            }
            Scenario::Wait => c.early_acks = 1,
            // With a clock regression added this did not finish in 10 minutes.
            Scenario::Queue => c.cancels = 1,
            // With duplicates added this did not finish in 5 minutes.
            Scenario::QueueSemaphore => {
                c.cancels = 1;
                c.duplicates = 0;
            }
            Scenario::Sessions => {
                c.drops = 1;
                c.duplicates = 0;
            }
            Scenario::Single | Scenario::Semaphore | Scenario::Window => {}
        }
        c
    }
    /// A longer lock history for nightly runs: renew before release, and time
    /// for two lease generations.
    pub fn deep_renewing() -> Self {
        let mut c = Self::bounded(Scenario::Lock);
        c.renew = true;
        c.ttl = 200;
        c.max_time = START + 3 * STEP;
        c
    }
    pub fn with(mut self, mutation: Mutation) -> Self {
        self.mutation = mutation;
        self
    }
    fn clients(&self) -> usize {
        match self.scenario {
            Scenario::Single | Scenario::Window => 1,
            Scenario::Lock | Scenario::Wait | Scenario::Sessions => 2,
            Scenario::Semaphore | Scenario::Queue => 3,
            Scenario::QueueSemaphore => 4,
        }
    }
    fn semaphore(&self) -> bool {
        matches!(
            self.scenario,
            Scenario::Semaphore | Scenario::QueueSemaphore
        )
    }
    fn stores(&self) -> usize {
        if self.mutation == Mutation::SplitBrain {
            2
        } else {
            1
        }
    }
    fn store_of(&self, client: usize) -> usize {
        if self.mutation == Mutation::SplitBrain && client == 2 {
            1
        } else {
            0
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub enum Op {
    Try,
    Permit,
    Wait { cancel: bool },
    Renew { token: String },
    Release { token: String },
    Ack { through: u64 },
    Open,
}

/// A prepared request. Retries resend it unchanged.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct Prepared {
    pub step: u8,
    /// The session the attempt was prepared in; empty for Open.
    pub session: String,
    pub seq: u64,
    pub id: String,
    pub holder: String,
    pub op: Op,
    pub variant: u8,
}

/// What an authority returned, reduced to what clients and checks need.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub enum Out {
    Grant {
        token: String,
        fence: u64,
        expires: u64,
    },
    Renewed {
        token: String,
        fence: u64,
        expires: u64,
    },
    Released {
        revision: u64,
    },
    Contended,
    /// A business rejection recorded by the lease transition.
    Refused(String),
    /// A session-layer rejection; nothing was recorded.
    Rejected(String),
    Waiting(String),
    Session,
    /// A session opened, with its ID.
    Opened(String),
    Unavailable,
}

impl Out {
    fn transient(&self) -> bool {
        matches!(self, Out::Unavailable)
            || matches!(self, Out::Rejected(r) | Out::Refused(r) if r == "ClockRegression")
    }
    /// The attempt's settled outcome, which every later reply must repeat.
    fn decided(&self) -> Option<Out> {
        match self {
            Out::Grant { .. } | Out::Renewed { .. } | Out::Released { .. } | Out::Contended => {
                Some(self.clone())
            }
            Out::Refused(r) if r != "ClockRegression" => Some(self.clone()),
            Out::Waiting(s) if s == "Cancelled" || s == "Expired" => Some(self.clone()),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub enum Msg {
    Request { client: u8, req: Prepared },
    Reply { client: u8, req: Prepared, out: Out },
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Client {
    session: String,
    next_seq: u64,
    current: Option<Prepared>,
    sent: bool,
    cancelled: bool,
    lease: Option<String>,
    receipts: BTreeMap<u64, Out>,
    decided: BTreeMap<u8, u8>,
    /// The operation to continue with once a (re)opened session is ready.
    resume: Option<Op>,
    /// Wait for the clock to move before resending (an exhausted Open).
    after_tick: bool,
}

#[derive(Clone, Debug, Default, Hash, PartialEq, Eq)]
pub struct Ghost {
    /// Acquisition ID to the capability of the grant it produced.
    grants: BTreeMap<String, String>,
    fences: BTreeSet<u64>,
    cancelled: BTreeSet<String>,
    acked: BTreeMap<(u8, String), u64>,
    /// Waiter acquisition IDs in the order they first became pending (W2).
    registered: Vec<String>,
    pub violations: BTreeSet<&'static str>,
    /// Situations reached, so a passing run can show it was not vacuous.
    pub events: BTreeSet<&'static str>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct State {
    pub now: u64,
    pub stores: Vec<BTreeMap<String, String>>,
    pub net: Vec<Msg>,
    pub clients: Vec<Client>,
    pub ghost: Ghost,
    retries: Vec<u8>,
    drops: u8,
    duplicates: u8,
    regressions: u8,
    conflicts: u8,
    cancels: u8,
    early_acks: u8,
    jumps: u8,
    reopens: u8,
    /// Requests and ticks are allowed while `now < limit`.
    limit: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Act {
    Deliver(usize),
    Drop(usize),
    Duplicate(usize),
    Send(usize),
    Retry(usize),
    Conflict(usize),
    Cancel(usize),
    EarlyAck(usize),
    Tick,
    /// Advance straight to the earliest session expiry still ahead.
    Jump,
    /// Alice loses her session (a crash) while holding the lock, and opens
    /// another to release.
    Reopen(usize),
    Regress,
    Alarm(usize),
}

pub struct PintleModel {
    pub config: Config,
}

// ---------------------------------------------------------------- storage

struct Mem<'a>(&'a mut BTreeMap<String, String>);
impl Transaction for Mem<'_> {
    fn get(&self, key: &str) -> Result<Option<String>, String> {
        Ok(self.0.get(key).cloned())
    }
    fn put(&mut self, key: &str, value: &str) -> Result<(), String> {
        self.0.insert(key.into(), value.into());
        Ok(())
    }
}
struct Read<'a>(&'a BTreeMap<String, String>);
impl Transaction for Read<'_> {
    fn get(&self, key: &str) -> Result<Option<String>, String> {
        Ok(self.0.get(key).cloned())
    }
    fn put(&mut self, _: &str, _: &str) -> Result<(), String> {
        Err("read-only".into())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Owner {
    token: String,
    fence: u64,
    expires: u64,
    id: String,
    subject: String,
}

fn num(v: &Value) -> u64 {
    v.as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| v.as_u64())
        .unwrap_or(0)
}
fn owner(v: &Value) -> Option<Owner> {
    v.is_object().then(|| Owner {
        token: v["token"].as_str().unwrap_or_default().into(),
        fence: num(&v["fence"]),
        expires: num(&v["expires_at_ms"]),
        id: v["acquisition_id"].as_str().unwrap_or_default().into(),
        subject: v["subject"].as_str().unwrap_or_default().into(),
    })
}
fn json(store: &BTreeMap<String, String>, key: &str) -> Value {
    store
        .get(key)
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or(Value::Null)
}
/// Owners per slot. A mutex has one slot; an unconfigured semaphore has none.
fn owners(store: &BTreeMap<String, String>) -> Vec<Option<Owner>> {
    if store.contains_key("semaphore") {
        let state = json(store, "semaphore");
        state["slots"]
            .as_array()
            .map(|slots| slots.iter().map(|s| owner(&s["owner"])).collect())
            .unwrap_or_default()
    } else {
        vec![owner(&json(store, "owner"))]
    }
}
fn slot_fences(store: &BTreeMap<String, String>) -> Vec<u64> {
    if store.contains_key("semaphore") {
        json(store, "semaphore")["slots"]
            .as_array()
            .map(|slots| slots.iter().map(|s| num(&s["fence"])).collect())
            .unwrap_or_default()
    } else {
        vec![num(&json(store, "fence"))]
    }
}
fn free_at(store: &BTreeMap<String, String>, now: u64) -> bool {
    let all = owners(store);
    all.is_empty()
        || all
            .iter()
            .any(|o| o.as_ref().is_none_or(|o| o.expires <= now))
}
/// Deadlines of every pending server-owned wait, read from session records.
fn pending(store: &BTreeMap<String, String>) -> Vec<u64> {
    let mut out = Vec::new();
    for (key, raw) in store.range("session/".to_string()..) {
        if !key.starts_with("session/") {
            break;
        }
        let Ok(v) = serde_json::from_str::<Value>(raw) else {
            continue;
        };
        if let Some(entries) = v["entries"].as_object() {
            for c in entries.values() {
                if c["waiting"]["state"] == "Pending" {
                    out.push(num(&c["waiting"]["deadline"]));
                }
            }
        }
    }
    out
}
/// Lease capabilities that depend only on the stored records, so equal states
/// merge. The adapter uses random 256-bit values; here each grant is still
/// distinct because every grant raises the resource fence, and grants within
/// one transaction differ by call index.
fn capabilities(
    store: &BTreeMap<String, String>,
) -> impl FnMut() -> Result<String, String> + use<> {
    let fence = num(&json(store, "fence"));
    let mut call = 0u64;
    move || {
        call += 1;
        Ok(format!("{fence:032x}{call:032x}"))
    }
}
fn stored_clock(store: &BTreeMap<String, String>) -> u64 {
    store.get("clock").and_then(|c| c.parse().ok()).unwrap_or(0)
}
/// A session's acknowledged watermark and its retained entries, each marked
/// `true` while it is a still-pending server-owned wait.
fn entries(store: &BTreeMap<String, String>, session: &str) -> (u64, BTreeMap<u64, bool>) {
    for (key, raw) in store.range("session/".to_string()..) {
        if !key.starts_with("session/") {
            break;
        }
        let Ok(v) = serde_json::from_str::<Value>(raw) else {
            continue;
        };
        if v["info"]["id"].as_str() != Some(session) {
            continue;
        }
        let entries = v["entries"]
            .as_object()
            .map(|e| {
                e.iter()
                    .filter_map(|(n, c)| {
                        Some((n.parse().ok()?, c["waiting"]["state"] == "Pending"))
                    })
                    .collect()
            })
            .unwrap_or_default();
        return (v["info"]["acknowledged"].as_u64().unwrap_or(0), entries);
    }
    (0, BTreeMap::new())
}

/// Pending server-owned waits as (ticket, deadline, acquisition ID), in queue
/// order, read from session records.
fn queue(store: &BTreeMap<String, String>) -> Vec<(u64, u64, String)> {
    let mut out = Vec::new();
    for v in session_records(store) {
        if let Some(entries) = v["entries"].as_object() {
            for c in entries.values() {
                if c["waiting"]["state"] == "Pending" {
                    out.push((
                        num(&c["waiting"]["ticket"]),
                        num(&c["waiting"]["deadline"]),
                        c["command"]["id"].as_str().unwrap_or_default().to_string(),
                    ));
                }
            }
        }
    }
    out.sort();
    out
}
/// Every non-empty session record.
fn session_records(store: &BTreeMap<String, String>) -> Vec<Value> {
    store
        .range("session/".to_string()..)
        .take_while(|(k, _)| k.starts_with("session/"))
        .filter_map(|(_, raw)| serde_json::from_str::<Value>(raw).ok())
        .filter(Value::is_object)
        .collect()
}
/// The recorded expiry of a session, if its record still exists.
fn session_expiry(store: &BTreeMap<String, String>, id: &str) -> Option<u64> {
    session_records(store)
        .into_iter()
        .find(|v| v["info"]["id"].as_str() == Some(id))
        .and_then(|v| v["info"]["expires_at_ms"].as_u64())
}
/// Sessions that have not expired at `now`.
fn live_sessions(store: &BTreeMap<String, String>, now: u64) -> usize {
    session_records(store)
        .iter()
        .filter(|v| v["info"]["expires_at_ms"].as_u64().is_some_and(|e| e > now))
        .count()
}
/// Rewrite one session record in place, as an operator tool or a buggy
/// adapter would; used only by [`Mutation`]s.
fn edit_session(store: &mut BTreeMap<String, String>, id: &str, f: impl FnOnce(&mut Value)) {
    let key = store
        .range("session/".to_string()..)
        .take_while(|(k, _)| k.starts_with("session/"))
        .find(|(_, raw)| {
            serde_json::from_str::<Value>(raw).is_ok_and(|v| v["info"]["id"].as_str() == Some(id))
        })
        .map(|(k, _)| k.clone());
    if let Some(key) = key {
        let mut v: Value = serde_json::from_str(&store[&key]).expect("session record");
        f(&mut v);
        store.insert(key, v.to_string());
    }
}
/// Rewrite the queue ticket of the pending wait with this acquisition ID.
fn set_ticket(store: &mut BTreeMap<String, String>, id: &str, ticket: u64) {
    let sessions: Vec<String> = session_records(store)
        .iter()
        .filter_map(|v| v["info"]["id"].as_str().map(str::to_string))
        .collect();
    for session in sessions {
        edit_session(store, &session, |v| {
            if let Some(entries) = v["entries"].as_object_mut() {
                for c in entries.values_mut() {
                    if c["command"]["id"].as_str() == Some(id) && c["waiting"].is_object() {
                        c["waiting"]["ticket"] = Value::String(ticket.to_string());
                    }
                }
            }
        });
    }
}

fn to_out(output: Output, open: bool) -> Out {
    match output {
        Output::Operation(Reply::Applied { receipt, .. }) => match receipt.mutation {
            Change::Acquired(l) => Out::Grant {
                fence: l.fence.parse().unwrap_or(0),
                expires: l.expires_at_ms.parse().unwrap_or(0),
                token: l.token,
            },
            Change::Renewed(l) => Out::Renewed {
                fence: l.fence.parse().unwrap_or(0),
                expires: l.expires_at_ms.parse().unwrap_or(0),
                token: l.token,
            },
            Change::Released { revision, .. } => Out::Released {
                revision: revision.parse().unwrap_or(0),
            },
        },
        Output::Operation(Reply::Contended) => Out::Contended,
        Output::Operation(Reply::Rejected(r)) => Out::Refused(format!("{r:?}")),
        Output::Rejected(r) => Out::Rejected(format!("{r:?}")),
        Output::Waiting(s) => Out::Waiting(format!("{s:?}")),
        Output::Session(info) if open => Out::Opened(info.id),
        Output::Session(_) => Out::Session,
    }
}

// ---------------------------------------------------------------- model

impl PintleModel {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    fn command(&self, req: &Prepared) -> Command {
        match &req.op {
            Op::Wait { .. } | Op::Permit if self.config.semaphore() => Command::AcquirePermit {
                id: req.id.clone(),
                holder: req.holder.clone(),
                ttl_ms: self.config.ttl.into(),
                capacity: self.config.capacity,
            },
            Op::Try | Op::Wait { .. } | Op::Permit => Command::Acquire {
                id: req.id.clone(),
                holder: req.holder.clone(),
                ttl_ms: self.config.ttl.into(),
            },
            Op::Renew { token } => Command::Renew {
                id: req.id.clone(),
                token: token.clone(),
                ttl_ms: self.config.ttl.into(),
            },
            Op::Release { token } => Command::Release {
                id: req.id.clone(),
                token: token.clone(),
            },
            Op::Ack { .. } | Op::Open => unreachable!("not a lease command"),
        }
    }

    /// One authority transaction, as the adapter runs it.
    fn transact(
        &self,
        store: &mut BTreeMap<String, String>,
        subject: &str,
        session: &str,
        req: &Prepared,
        now: u64,
    ) -> Result<Output, String> {
        let mut next = capabilities(store);
        let mut tx = Mem(store);
        if self.config.semaphore() {
            semaphore::initialize(&mut tx)?;
        } else if semaphore::is_semaphore(&tx)? {
            return Err("primitive mismatch".into());
        }
        let frame = Frame {
            session_id: session.into(),
            sequence: req.seq,
            acknowledged: 0,
        };
        match &req.op {
            Op::Open => waiting::apply_with_tokens(&mut tx, subject, Action::Open, now, &mut next),
            Op::Try | Op::Permit if self.config.mutation == Mutation::SkipQueueOnTry => {
                let command = self.command(req);
                session::execute(&mut tx, subject, &frame, &command, now, &next()?)
            }
            Op::Ack { through } => waiting::apply_with_tokens(
                &mut tx,
                subject,
                Action::Acknowledge {
                    id: session,
                    through: *through,
                },
                now,
                &mut next,
            ),
            Op::Wait { cancel } => {
                let command = self.command(req);
                let cancel = *cancel && self.config.mutation != Mutation::CancelIgnored;
                waiting::apply_with_tokens(
                    &mut tx,
                    subject,
                    Action::Acquire {
                        frame: &frame,
                        command: &command,
                        duration: WAIT_MS,
                        cancel,
                    },
                    now,
                    &mut next,
                )
            }
            _ => {
                let command = self.command(req);
                waiting::apply_with_tokens(
                    &mut tx,
                    subject,
                    Action::Execute {
                        frame: &frame,
                        command: &command,
                    },
                    now,
                    &mut next,
                )
            }
        }
    }

    /// Retain `window_fill` contended outcomes in alice's session: another
    /// holder owns the lock, briefly, while alice's attempts are recorded.
    fn fill_window(&self, store: &mut BTreeMap<String, String>, session: &str, at: u64) {
        let execute =
            |store: &mut BTreeMap<String, String>, subject: &str, session: &str, seq: u64| {
                let mut next = capabilities(store);
                let mut tx = Mem(store);
                let frame = Frame {
                    session_id: session.into(),
                    sequence: seq,
                    acknowledged: 0,
                };
                let command = Command::Acquire {
                    id: format!("{subject}-{seq}"),
                    holder: "worker".into(),
                    ttl_ms: self.config.ttl.into(),
                };
                waiting::apply_with_tokens(
                    &mut tx,
                    subject,
                    Action::Execute {
                        frame: &frame,
                        command: &command,
                    },
                    at,
                    &mut next,
                )
                .expect("fill window")
            };
        let holder = {
            let mut tx = Mem(store);
            match waiting::apply_with_tokens(&mut tx, FILLER, Action::Open, at, &mut || {
                Ok(format!("{:064x}", 0))
            })
            .expect("open filler session")
            {
                Output::Session(info) => info.id,
                other => panic!("open: {other:?}"),
            }
        };
        let held = execute(store, FILLER, &holder, 1);
        assert!(
            matches!(held, Output::Operation(Reply::Applied { .. })),
            "{held:?}"
        );
        for seq in 1..=self.config.window_fill {
            let out = execute(store, SUBJECTS[0], session, seq);
            assert!(
                matches!(out, Output::Operation(Reply::Contended)),
                "{out:?}"
            );
        }
    }
    /// The earliest session expiry still ahead, across every authority.
    fn next_session_expiry(&self, s: &State) -> Option<u64> {
        s.stores
            .iter()
            .flat_map(session_records)
            .filter_map(|v| v["info"]["expires_at_ms"].as_u64())
            .filter(|e| *e > s.now)
            .min()
    }
    /// Clients waiting for the clock to move may send again.
    fn clock_moved(s: &mut State) {
        for c in &mut s.clients {
            if c.after_tick {
                c.after_tick = false;
                c.sent = false;
            }
        }
    }

    fn scheduler(&self, store: &BTreeMap<String, String>) -> Option<u64> {
        let tx = Read(store);
        if self.config.mutation == Mutation::BlindAlarm {
            session::next_expiry(&tx).ok().flatten()
        } else {
            waiting::next_wakeup(&tx).ok().flatten()
        }
    }
    fn alarm_due(&self, store: &BTreeMap<String, String>, now: u64) -> bool {
        self.scheduler(store).is_some_and(|t| t <= now)
    }

    fn prepare(&self, client: &mut Client, index: usize, step: u8, op: Op) {
        let seq = if matches!(op, Op::Ack { .. } | Op::Open) {
            0
        } else {
            client.next_seq += 1;
            client.next_seq
        };
        client.current = Some(Prepared {
            step,
            session: client.session.clone(),
            seq,
            id: format!("{}-{seq}", SUBJECTS[index]),
            holder: "worker".into(),
            op,
            variant: 0,
        });
        client.sent = false;
    }

    /// The client's program: what to do after a settled reply.
    fn advance(&self, client: &mut Client, index: usize, out: &Out) {
        let current = client.current.take().expect("advancing without a request");
        let ack = |c: &Client| Op::Ack {
            through: c.next_seq,
        };
        let (renew, acknowledge) = (self.config.renew, self.config.ack);
        let next = match (self.config.scenario, &current.op, out) {
            (Scenario::Lock, Op::Try, Out::Grant { token, .. }) => {
                client.lease = Some(token.clone());
                let token = token.clone();
                Some(if renew {
                    Op::Renew { token }
                } else {
                    Op::Release { token }
                })
            }
            (Scenario::Lock, Op::Renew { token }, Out::Renewed { .. }) => Some(Op::Release {
                token: token.clone(),
            }),
            (Scenario::Lock, Op::Ack { .. }, _) => None,
            (Scenario::Lock, _, _) => acknowledge.then(|| ack(client)),
            (
                Scenario::Wait
                | Scenario::Semaphore
                | Scenario::QueueSemaphore
                | Scenario::Sessions,
                Op::Try | Op::Permit,
                Out::Grant { token, .. },
            ) => {
                client.lease = Some(token.clone());
                Some(Op::Release {
                    token: token.clone(),
                })
            }
            // The queue holder releases, then tries once more behind the waiters.
            (Scenario::Queue, Op::Try, Out::Grant { token, .. }) if current.step == 0 => {
                client.lease = Some(token.clone());
                Some(Op::Release {
                    token: token.clone(),
                })
            }
            (Scenario::Queue, Op::Release { .. }, _) => Some(Op::Try),
            // The window owner's Renew would take the last position, which is
            // reserved for Release; the refused attempt was never recorded, so
            // the client reuses its sequence for the Release.
            (Scenario::Window, Op::Try, Out::Grant { token, .. }) => {
                client.lease = Some(token.clone());
                Some(Op::Renew {
                    token: token.clone(),
                })
            }
            (Scenario::Window, Op::Renew { token }, Out::Rejected(r)) if r == "Exhausted" => {
                client.next_seq -= 1;
                Some(Op::Release {
                    token: token.clone(),
                })
            }
            _ => None,
        };
        if let Some(op) = next {
            self.prepare(client, index, current.step + 1, op);
        }
    }

    fn receive(&self, s: &mut State, index: usize, req: Prepared, out: Out) {
        let client = &mut s.clients[index];
        if !matches!(req.op, Op::Ack { .. })
            && let Some(settled) = out.decided()
        {
            // R1: every settled reply for one attempt is identical.
            match client.receipts.get(&req.seq) {
                Some(first) if *first != settled => {
                    s.ghost.violations.insert("R1");
                }
                Some(_) => {
                    s.ghost.events.insert("replay");
                }
                None => {
                    client.receipts.insert(req.seq, settled);
                }
            }
            // R2: only one parameter set per logical operation ever takes effect.
            let mask = client.decided.entry(req.step).or_default();
            *mask |= 1 << req.variant;
            if *mask == 0b11 {
                s.ghost.violations.insert("R2");
            }
        }
        let is_current = client
            .current
            .as_ref()
            .is_some_and(|c| c.step == req.step && c.seq == req.seq && req.variant == 0);
        if !is_current || out.transient() || out == Out::Waiting("Pending".into()) {
            return;
        }
        if req.op == Op::Open {
            match &out {
                Out::Opened(id) => {
                    client.session = id.clone();
                    if let Some(op) = client.resume.take() {
                        self.prepare(client, index, req.step + 1, op);
                    } else {
                        client.current = None;
                    }
                }
                // Capacity is full: wait for the clock to move, then retry.
                _ => client.after_tick = true,
            }
            return;
        }
        if out == Out::Rejected("SessionExpired".into()) {
            // The session is gone; open another and continue with the same
            // operation as a fresh attempt there.
            client.session.clear();
            client.resume = Some(req.op.clone());
            self.prepare(client, index, req.step + 1, Op::Open);
            return;
        }
        let mut client = s.clients[index].clone();
        self.advance(&mut client, index, &out);
        s.clients[index] = client;
    }

    fn deliver(&self, s: &mut State, index: usize, req: Prepared) {
        let k = self.config.store_of(index);
        let subject = SUBJECTS[index];
        let session = req.session.clone();
        let before = s.stores[k].clone();
        let real = s.now;
        let mut now = real;
        match self.config.mutation {
            Mutation::FastClock if index == 1 => now += 3 * STEP,
            Mutation::ClampClock => now = now.max(stored_clock(&before)),
            _ => {}
        }
        let mut work = before.clone();
        let result = self.transact(&mut work, subject, &session, &req, now);
        let out = match result {
            Ok(output) => {
                let out = to_out(output, req.op == Op::Open);
                self.mutate_after(&before, &mut work, &req, &out);
                s.stores[k] = work;
                out
            }
            Err(_) => Out::Unavailable,
        };
        self.check(s, k, &before, real, now, Some((index, &req)), Some(&out));
        if real < stored_clock(&before) && out.transient() {
            s.ghost.events.insert("regression-rejected");
        }
        match &out {
            Out::Rejected(r) if r == "Conflict" => {
                s.ghost.events.insert("conflict");
            }
            Out::Waiting(w) if w == "Expired" => {
                s.ghost.events.insert("wait-expired");
            }
            _ => {}
        }
        self.observe(s, &before, now, index, &req, &out);
        // Request bookkeeping for SE1, SE2 and W3.
        let key = (k as u8, session.clone());
        let acked = s.ghost.acked.get(&key).copied().unwrap_or(0);
        if req.seq <= acked && matches!(&out, Out::Rejected(r) if r == "Acknowledged") {
            s.ghost.events.insert("acknowledged-replay-rejected");
        }
        if req.step == u8::MAX {
            s.ghost.events.insert(if out == Out::Session {
                "early-ack-accepted"
            } else {
                "early-ack-rejected"
            });
        }
        if !matches!(req.op, Op::Ack { .. } | Op::Open)
            && req.seq <= acked
            && !out.transient()
            && !matches!(&out, Out::Rejected(r) if r == "Acknowledged" || r == "SessionExpired")
        {
            s.ghost.violations.insert("SE1");
        }
        if let Op::Ack { through } = req.op
            && out == Out::Session
        {
            // SE2. The core drives the queue before acknowledging, so replay that
            // drive on a copy and judge every covered entry as the ack saw it.
            let mut seen = before.clone();
            {
                let mut next = capabilities(&seen);
                let mut tx = Mem(&mut seen);
                let _ = waiting::drive_with_tokens(&mut tx, now, &mut next);
            }
            let (base, at_ack) = entries(&seen, &session);
            let (_, at_send) = entries(&before, &session);
            for n in (base + 1)..=through {
                match at_ack.get(&n) {
                    None | Some(true) => {
                        s.ghost.violations.insert("SE2");
                    }
                    Some(false) if at_send.get(&n) == Some(&true) => {
                        // P6-1: the same transaction granted this waiter and
                        // then discarded the grant the client never received.
                        s.ghost.violations.insert("SE2");
                    }
                    Some(false) => {}
                }
            }
            s.ghost.acked.insert(key, acked.max(through));
        }
        if let Op::Wait { cancel: true } = req.op {
            match &out {
                Out::Waiting(w) if w == "Pending" => {
                    s.ghost.violations.insert("W3");
                }
                Out::Waiting(w) if w == "Cancelled" => {
                    if s.ghost.grants.contains_key(&req.id) {
                        s.ghost.violations.insert("W3");
                    }
                    s.ghost.cancelled.insert(req.id.clone());
                    s.ghost.events.insert("cancelled");
                }
                Out::Grant { .. } => {
                    s.ghost.events.insert("cancel-returned-grant");
                }
                _ => {}
            }
        }
        s.net.push(Msg::Reply {
            client: index as u8,
            req,
            out,
        });
    }

    /// Faults applied after the core commits, per [`Mutation`].
    fn mutate_after(
        &self,
        before: &BTreeMap<String, String>,
        after: &mut BTreeMap<String, String>,
        req: &Prepared,
        out: &Out,
    ) {
        let restore_sessions = |after: &mut BTreeMap<String, String>| {
            after.retain(|k, _| !k.starts_with("session/"));
            for (k, v) in before.range("session/".to_string()..) {
                if !k.starts_with("session/") {
                    break;
                }
                after.insert(k.clone(), v.clone());
            }
        };
        match (self.config.mutation, &req.op) {
            (Mutation::ForgetReceipts, _) => restore_sessions(after),
            (Mutation::SnapshotRestore, Op::Release { .. })
                if matches!(out, Out::Released { .. }) =>
            {
                for key in ["owner", "fence", "revision"] {
                    after.remove(key);
                }
            }
            (Mutation::ReleaseClearsOwner, Op::Release { .. }) => {
                after.insert("owner".into(), "null".into());
            }
            (Mutation::LostAck, Op::Ack { .. }) => restore_sessions(after),
            (Mutation::AckReleases, Op::Ack { .. }) => {
                after.insert("owner".into(), "null".into());
            }
            (Mutation::SwapTickets, _) => {
                let (old, new) = (queue(before), queue(after));
                if old.len() < 2 && new.len() >= 2 {
                    set_ticket(after, &new[0].2, new[1].0);
                    set_ticket(after, &new[1].2, new[0].0);
                }
            }
            (Mutation::ExtraReceipt, op)
                if !matches!(op, Op::Ack { .. } | Op::Open) && out.decided().is_some() =>
            {
                let seq = req.seq;
                edit_session(after, &req.session, |v| {
                    let acknowledged = v["info"]["acknowledged"].as_u64().unwrap_or(0);
                    let Some(entries) = v["entries"].as_object_mut() else {
                        return;
                    };
                    let next = (seq + 1).to_string();
                    if seq < acknowledged + WINDOW
                        && !entries.contains_key(&next)
                        && let Some(entry) = entries.get(&seq.to_string()).cloned()
                    {
                        entries.insert(next, entry);
                    }
                });
            }
            _ => {}
        }
    }

    /// Situations and checks that need the request, its reply and the store
    /// before the transaction: W2's no-barging situation, session expiry
    /// (SE1) and session capacity (SE3).
    fn observe(
        &self,
        s: &mut State,
        before: &BTreeMap<String, String>,
        now: u64,
        index: usize,
        req: &Prepared,
        out: &Out,
    ) {
        let events = &mut s.ghost.events;
        if matches!(req.op, Op::Try | Op::Permit)
            && *out == Out::Contended
            && free_at(before, now)
            && queue(before).iter().any(|(_, deadline, _)| *deadline > now)
        {
            // A slot was free, but an eligible waiter was ahead of this TryAcquire.
            events.insert("try-behind-queue");
        }
        // SE1: an attempt whose session has expired never executes.
        if !matches!(req.op, Op::Open) && !req.session.is_empty() {
            let expired = session_expiry(before, &req.session).is_none_or(|e| e <= now);
            if expired {
                match out {
                    Out::Rejected(r) if r == "SessionExpired" => {
                        events.insert("session-expired");
                    }
                    o if o.transient() => {}
                    _ => {
                        s.ghost.violations.insert("SE1");
                    }
                }
            }
        }
        match (&req.op, out) {
            (Op::Open, Out::Rejected(r)) if r == "Exhausted" => {
                events.insert("open-exhausted");
            }
            // SE3: the last free session slot goes only to a current owner.
            (Op::Open, Out::Opened(_))
                if live_sessions(before, now) >= session::MAX_SESSIONS - 1 =>
            {
                if owners(before)
                    .iter()
                    .flatten()
                    .any(|o| o.subject == SUBJECTS[index] && o.expires > now)
                {
                    events.insert("owner-used-reserved-slot");
                } else {
                    s.ghost.violations.insert("SE3");
                }
            }
            (Op::Renew { .. }, Out::Rejected(r)) if r == "Exhausted" => {
                events.insert("last-position-refused");
            }
            (Op::Release { .. }, Out::Released { .. }) if req.seq == WINDOW => {
                events.insert("release-at-last-position");
            }
            _ => {}
        }
    }

    /// SE3: whenever a client holds an unexpired lease, its subject can still
    /// release it. Probes run the real core on copies of the store: a Release
    /// at the lowest unused window position of any live session of the
    /// owner's subject, or, in the sessions scenario, a Release from a newly
    /// opened session. Capacity is judged per subject: a client that has lost
    /// track of every session its subject holds is not covered.
    fn owner_can_release(&self, s: &State) -> bool {
        if !matches!(self.config.scenario, Scenario::Sessions | Scenario::Window) {
            return true;
        }
        for (i, c) in s.clients.iter().enumerate() {
            let Some(token) = &c.lease else { continue };
            let store = &s.stores[self.config.store_of(i)];
            // Judge at authority time: after a platform clock regression the
            // authority refuses everything (C1) and has already judged expiry
            // at its stored high-water mark.
            let now = s.now.max(stored_clock(store));
            let Some(owner) = owners(store)
                .into_iter()
                .flatten()
                .find(|o| o.token == *token && o.expires > now)
            else {
                continue;
            };
            let in_session = session_records(store).iter().any(|v| {
                let Some(id) = v["info"]["id"].as_str() else {
                    return false;
                };
                v["subject"].as_str() == Some(SUBJECTS[i])
                    && v["info"]["expires_at_ms"].as_u64().is_some_and(|e| e > now)
                    && {
                        let (acknowledged, entries) = entries(store, id);
                        ((acknowledged + 1)..=(acknowledged + WINDOW))
                            .find(|n| !entries.contains_key(n))
                            .is_some_and(|n| self.probe_release(store, i, id, n, &owner, now))
                    }
            });
            if in_session {
                continue;
            }
            if self.config.scenario == Scenario::Sessions {
                let mut copy = store.clone();
                let open = Prepared {
                    step: 0,
                    session: String::new(),
                    seq: 0,
                    id: "probe-open".into(),
                    holder: "worker".into(),
                    op: Op::Open,
                    variant: 0,
                };
                if let Ok(Output::Session(info)) =
                    self.transact(&mut copy, SUBJECTS[i], "", &open, now)
                    && self.probe_release(&copy, i, &info.id, 1, &owner, now)
                {
                    continue;
                }
            }
            return false;
        }
        true
    }
    fn probe_release(
        &self,
        store: &BTreeMap<String, String>,
        client: usize,
        session: &str,
        seq: u64,
        owner: &Owner,
        now: u64,
    ) -> bool {
        let mut copy = store.clone();
        let release = Prepared {
            step: 0,
            session: session.into(),
            seq,
            id: "probe-release".into(),
            holder: "worker".into(),
            op: Op::Release {
                token: owner.token.clone(),
            },
            variant: 0,
        };
        self.transact(&mut copy, SUBJECTS[client], session, &release, now)
            .is_ok_and(|o| matches!(to_out(o, false), Out::Released { .. }))
    }

    fn alarm(&self, s: &mut State, k: usize) -> bool {
        let before = s.stores[k].clone();
        let real = s.now;
        let now = if self.config.mutation == Mutation::ClampClock {
            real.max(stored_clock(&before))
        } else {
            real
        };
        let mut work = before.clone();
        let result = {
            let mut next = capabilities(&work);
            let mut tx = Mem(&mut work);
            waiting::drive_with_tokens(&mut tx, now, &mut next)
        };
        if result.is_ok() {
            s.stores[k] = work;
        }
        if s.stores[k] == before {
            return false;
        }
        let granted = s.ghost.grants.len();
        self.check(s, k, &before, real, now, None, None);
        if s.ghost.grants.len() > granted {
            s.ghost.events.insert("alarm-grant");
        }
        if session_records(&s.stores[k]).len() < session_records(&before).len() {
            s.ghost.events.insert("session-cleaned");
        }
        true
    }

    /// Transition checks shared by requests and alarms.
    #[allow(clippy::too_many_arguments)]
    fn check(
        &self,
        s: &mut State,
        k: usize,
        before: &BTreeMap<String, String>,
        real: u64,
        now: u64,
        request: Option<(usize, &Prepared)>,
        out: Option<&Out>,
    ) {
        let after = s.stores[k].clone();
        // C1: regressed platform time fails closed and changes nothing.
        if real < stored_clock(before) {
            let rejected = out.is_none_or(|o| o.transient());
            if !rejected || after != *before {
                s.ghost.violations.insert("C1");
            }
        }
        let req = request.map(|(_, r)| r);
        let subject = request.map(|(i, _)| SUBJECTS[i]);
        let (old, new) = (owners(before), owners(&after));
        for (i, a) in old.iter().enumerate() {
            let Some(a) = a else { continue };
            if a.expires <= real {
                continue;
            }
            let by_holder = subject == Some(a.subject.as_str());
            let released = by_holder
                && matches!(req.map(|r| &r.op), Some(Op::Release { token }) if *token == a.token);
            let renewed = by_holder
                && matches!(req.map(|r| &r.op), Some(Op::Renew { token }) if *token == a.token);
            let ack = matches!(req.map(|r| &r.op), Some(Op::Ack { .. }));
            let v = &mut s.ghost.violations;
            match new.get(i).cloned().flatten() {
                Some(b) if b.token == a.token => {
                    if b != *a && !renewed {
                        v.insert("L2");
                    }
                }
                Some(_) if !released => {
                    v.insert(if ack { "SE2" } else { "L1" });
                }
                None if !released => {
                    v.insert(if ack { "SE2" } else { "L2" });
                }
                _ => {}
            }
        }
        let fences = slot_fences(before);
        let waiting = queue(&after);
        for (_, _, id) in &waiting {
            if !s.ghost.registered.contains(id) {
                s.ghost.registered.push(id.clone());
            }
        }
        for (i, b) in new.iter().enumerate() {
            let Some(b) = b else { continue };
            if old.get(i).cloned().flatten().map(|a| a.token) == Some(b.token.clone()) {
                continue;
            }
            // W2: a grant never passes an eligible waiter that registered
            // earlier. A grant that never waited ranks behind every waiter.
            let position = s
                .ghost
                .registered
                .iter()
                .position(|id| *id == b.id)
                .unwrap_or(usize::MAX);
            if position == 1 {
                s.ghost.events.insert("queue-second-grant");
            }
            if s.ghost.registered.iter().take(position).any(|earlier| {
                waiting
                    .iter()
                    .any(|(_, deadline, id)| id == earlier && *deadline > now)
            }) {
                s.ghost.violations.insert("W2");
            }
            // A new grant.
            let v = &mut s.ghost.violations;
            if let Some(token) = s.ghost.grants.get(&b.id)
                && *token != b.token
            {
                v.insert("R1");
            }
            if s.ghost.fences.last().is_some_and(|max| b.fence <= *max) {
                v.insert("F1");
            }
            if self.config.semaphore()
                && (s.ghost.fences.contains(&b.fence)
                    || fences.get(i).is_some_and(|f| b.fence <= *f))
            {
                v.insert("F3");
            }
            if s.ghost.cancelled.contains(&b.id) {
                v.insert("W3");
            }
            s.ghost.grants.insert(b.id.clone(), b.token.clone());
            s.ghost.fences.insert(b.fence);
        }
        // W1: no transaction ends with a free slot and an eligible waiter.
        let committed = out.is_none_or(|o| !o.transient());
        if committed
            && free_at(&after, now)
            && pending(&after).iter().any(|deadline| *deadline > now)
        {
            s.ghost.violations.insert("W1");
        }
    }
}

fn violated(s: &State, name: &str) -> bool {
    s.ghost.violations.contains(name)
}

impl Model for PintleModel {
    type State = State;
    type Action = Act;

    fn init_states(&self) -> Vec<State> {
        let mut stores = Vec::new();
        let mut sessions = vec![String::new(); self.config.clients()];
        // Sessions opened before the run happen at `opened`; the window
        // scenario fills its session earlier, while another holder still owns
        // the lock, so the run starts with the lock free.
        let opened = if self.config.scenario == Scenario::Window {
            START - 2 * STEP
        } else {
            START
        };
        let open = |tx: &mut Mem<'_>, subject: &str| match waiting::apply_with_tokens(
            tx,
            subject,
            Action::Open,
            opened,
            &mut || Ok(format!("{:064x}", 0)),
        )
        .expect("open session")
        {
            Output::Session(info) => info.id,
            other => panic!("open: {other:?}"),
        };
        for k in 0..self.config.stores() {
            let mut store = BTreeMap::new();
            let mut tx = Mem(&mut store);
            if self.config.semaphore() {
                semaphore::initialize(&mut tx).expect("initialize semaphore");
            }
            for _ in 0..self.config.fillers {
                open(&mut tx, FILLER);
            }
            if self.config.scenario == Scenario::Sessions {
                // Clients open their sessions inside the run.
                stores.push(store);
                continue;
            }
            for (i, session) in sessions.iter_mut().enumerate() {
                let id = open(&mut tx, SUBJECTS[i]);
                if self.config.store_of(i) == k {
                    *session = id;
                }
            }
            if self.config.window_fill > 0 {
                self.fill_window(&mut store, &sessions[0], opened);
            }
            stores.push(store);
        }
        let scenario = self.config.scenario;
        let first = |i: usize| match scenario {
            Scenario::Semaphore => Op::Permit,
            Scenario::Wait if i == 1 => Op::Wait { cancel: false },
            Scenario::Queue if i > 0 => Op::Wait { cancel: false },
            Scenario::QueueSemaphore if i < 2 => Op::Permit,
            Scenario::QueueSemaphore => Op::Wait { cancel: false },
            Scenario::Sessions => Op::Open,
            _ => Op::Try,
        };
        let clients = sessions
            .into_iter()
            .enumerate()
            .map(|(i, session)| {
                let mut c = Client {
                    session,
                    next_seq: if i == 0 { self.config.window_fill } else { 0 },
                    current: None,
                    sent: false,
                    cancelled: false,
                    lease: None,
                    receipts: BTreeMap::new(),
                    decided: BTreeMap::new(),
                    resume: (scenario == Scenario::Sessions).then_some(Op::Try),
                    after_tick: false,
                };
                self.prepare(&mut c, i, 0, first(i));
                c
            })
            .collect::<Vec<_>>();
        vec![State {
            now: START,
            retries: vec![self.config.retries; clients.len()],
            stores,
            net: Vec::new(),
            clients,
            ghost: Ghost::default(),
            drops: self.config.drops,
            duplicates: self.config.duplicates,
            regressions: self.config.regressions,
            conflicts: self.config.conflicts,
            cancels: self.config.cancels,
            early_acks: self.config.early_acks,
            jumps: self.config.jumps,
            reopens: self.config.reopens,
            limit: self.config.max_time,
        }]
    }

    fn actions(&self, s: &State, actions: &mut Vec<Act>) {
        for i in 0..s.net.len() {
            if i > 0 && s.net[i] == s.net[i - 1] {
                continue;
            }
            actions.push(Act::Deliver(i));
            if s.drops > 0 {
                actions.push(Act::Drop(i));
            }
            if s.duplicates > 0 && matches!(s.net[i], Msg::Request { .. }) {
                actions.push(Act::Duplicate(i));
            }
        }
        if s.now < s.limit {
            for (i, c) in s.clients.iter().enumerate() {
                let Some(current) = &c.current else { continue };
                if s.reopens > 0 && i == 0 && c.lease.is_some() && !c.session.is_empty() {
                    actions.push(Act::Reopen(i));
                }
                if !c.sent {
                    if !c.after_tick {
                        actions.push(Act::Send(i));
                    }
                    continue;
                }
                if s.retries[i] > 0 {
                    actions.push(Act::Retry(i));
                }
                if s.conflicts > 0 && i == 1 && matches!(current.op, Op::Try) {
                    actions.push(Act::Conflict(i));
                }
                if s.early_acks > 0 && !matches!(current.op, Op::Ack { .. }) {
                    actions.push(Act::EarlyAck(i));
                }
                if s.cancels > 0 && !c.cancelled && matches!(current.op, Op::Wait { .. }) {
                    actions.push(Act::Cancel(i));
                }
            }
            actions.push(Act::Tick);
            if s.jumps > 0 && self.next_session_expiry(s).is_some() {
                actions.push(Act::Jump);
            }
        }
        if s.regressions > 0 && s.now > START {
            actions.push(Act::Regress);
        }
        for (k, store) in s.stores.iter().enumerate() {
            if self.alarm_due(store, s.now) {
                actions.push(Act::Alarm(k));
            }
        }
    }

    fn next_state(&self, last: &State, action: Act) -> Option<State> {
        let mut s = last.clone();
        match action {
            Act::Deliver(i) => match s.net.remove(i) {
                Msg::Request { client, req } => self.deliver(&mut s, client.into(), req),
                Msg::Reply { client, req, out } => self.receive(&mut s, client.into(), req, out),
            },
            Act::Drop(i) => {
                s.net.remove(i);
                s.drops -= 1;
            }
            Act::Duplicate(i) => {
                s.net.push(s.net[i].clone());
                s.duplicates -= 1;
            }
            Act::Send(i) | Act::Retry(i) => {
                if action == Act::Retry(i) {
                    s.retries[i] -= 1;
                }
                let req = s.clients[i].current.clone()?;
                s.clients[i].sent = true;
                s.net.push(Msg::Request {
                    client: i as u8,
                    req,
                });
            }
            Act::Conflict(i) => {
                let mut req = s.clients[i].current.clone()?;
                req.holder = "variant".into();
                req.variant = 1;
                if self.config.mutation == Mutation::NewAttemptOnRetry {
                    s.clients[i].next_seq += 1;
                    req.seq = s.clients[i].next_seq;
                    req.id = format!("{}-{}", SUBJECTS[i], req.seq);
                }
                s.conflicts -= 1;
                s.net.push(Msg::Request {
                    client: i as u8,
                    req,
                });
            }
            Act::EarlyAck(i) => {
                // Acknowledge through the unresolved current attempt. The client
                // ignores the reply; the SE2 check judges the authority's answer.
                let through = s.clients[i].current.as_ref()?.seq;
                s.early_acks -= 1;
                s.net.push(Msg::Request {
                    client: i as u8,
                    req: Prepared {
                        step: u8::MAX,
                        session: s.clients[i].session.clone(),
                        seq: 0,
                        id: format!("{}-early-ack", SUBJECTS[i]),
                        holder: "worker".into(),
                        op: Op::Ack { through },
                        variant: 0,
                    },
                });
            }
            Act::Cancel(i) => {
                let mut req = s.clients[i].current.clone()?;
                req.op = Op::Wait { cancel: true };
                s.clients[i].cancelled = true;
                s.cancels -= 1;
                s.net.push(Msg::Request {
                    client: i as u8,
                    req,
                });
            }
            Act::Tick => {
                s.now += STEP;
                Self::clock_moved(&mut s);
            }
            Act::Jump => {
                s.now = self.next_session_expiry(&s)?;
                s.limit = s.now + STEP;
                s.jumps -= 1;
                Self::clock_moved(&mut s);
            }
            Act::Reopen(i) => {
                let mut client = s.clients[i].clone();
                let current = client.current.take()?;
                client.session.clear();
                client.resume = Some(current.op);
                self.prepare(&mut client, i, current.step + 1, Op::Open);
                s.clients[i] = client;
                s.reopens -= 1;
            }
            Act::Regress => {
                s.now -= STEP;
                s.regressions -= 1;
            }
            Act::Alarm(k) => {
                if !self.alarm(&mut s, k) {
                    return None;
                }
            }
        }
        s.net.sort();
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("L1", |_, s| !violated(s, "L1")),
            Property::always("L2", |_, s| !violated(s, "L2")),
            Property::always("F1", |_, s| !violated(s, "F1")),
            Property::always("F3", |_, s| !violated(s, "F3")),
            Property::always("R1", |_, s| !violated(s, "R1")),
            Property::always("R2", |_, s| !violated(s, "R2")),
            Property::always("SE1", |_, s| !violated(s, "SE1")),
            Property::always("SE2", |_, s| !violated(s, "SE2")),
            Property::always("C1", |_, s| !violated(s, "C1")),
            Property::always("W3", |_, s| !violated(s, "W3")),
            Property::always("W2", |_, s| !violated(s, "W2")),
            Property::always("SE3", |m: &Self, s: &State| m.owner_can_release(s)),
            // W1: an eligible waiter on a free slot is never stranded. Either the
            // transaction that freed it granted it, or the alarm is already due.
            Property::always("W1", |m: &Self, s: &State| {
                !violated(s, "W1")
                    && s.stores.iter().all(|store| {
                        !(free_at(store, s.now) && pending(store).iter().any(|d| *d > s.now))
                            || m.alarm_due(store, s.now)
                    })
            }),
            // SM1: across every authority for the semaphore, at most CAPACITY
            // unexpired permits exist.
            Property::always("SM1", |_, s: &State| {
                s.stores
                    .iter()
                    .flat_map(owners)
                    .flatten()
                    .filter(|o| o.expires > s.now)
                    .count()
                    <= CAPACITY as usize
            }),
            Property::sometimes("reach:handoff", |_, s: &State| s.ghost.grants.len() >= 2),
            Property::sometimes("reach:acknowledged", |_, s: &State| {
                !s.ghost.acked.is_empty()
            }),
            Property::sometimes("reach:full-semaphore", |_, s: &State| {
                owners(&s.stores[0])
                    .iter()
                    .flatten()
                    .filter(|o| o.expires > s.now)
                    .count()
                    == CAPACITY as usize
            }),
            Property::sometimes("reach:replay", |_, s: &State| {
                s.ghost.events.contains("replay")
            }),
            Property::sometimes("reach:conflict", |_, s: &State| {
                s.ghost.events.contains("conflict")
            }),
            Property::sometimes("reach:regression-rejected", |_, s: &State| {
                s.ghost.events.contains("regression-rejected")
            }),
            Property::sometimes("reach:acknowledged-replay-rejected", |_, s: &State| {
                s.ghost.events.contains("acknowledged-replay-rejected")
            }),
            Property::sometimes("reach:early-ack-rejected", |_, s: &State| {
                s.ghost.events.contains("early-ack-rejected")
            }),
            Property::sometimes("reach:early-ack-accepted", |_, s: &State| {
                s.ghost.events.contains("early-ack-accepted")
            }),
            Property::sometimes("reach:cancelled", |_, s: &State| {
                s.ghost.events.contains("cancelled")
            }),
            Property::sometimes("reach:cancel-returned-grant", |_, s: &State| {
                s.ghost.events.contains("cancel-returned-grant")
            }),
            Property::sometimes("reach:alarm-grant", |_, s: &State| {
                s.ghost.events.contains("alarm-grant")
            }),
            Property::sometimes("reach:wait-expired", |_, s: &State| {
                s.ghost.events.contains("wait-expired")
            }),
            Property::sometimes("reach:queue-second-grant", |_, s: &State| {
                s.ghost.events.contains("queue-second-grant")
            }),
            Property::sometimes("reach:try-behind-queue", |_, s: &State| {
                s.ghost.events.contains("try-behind-queue")
            }),
            Property::sometimes("reach:session-expired", |_, s: &State| {
                s.ghost.events.contains("session-expired")
            }),
            Property::sometimes("reach:session-cleaned", |_, s: &State| {
                s.ghost.events.contains("session-cleaned")
            }),
            Property::sometimes("reach:open-exhausted", |_, s: &State| {
                s.ghost.events.contains("open-exhausted")
            }),
            Property::sometimes("reach:owner-used-reserved-slot", |_, s: &State| {
                s.ghost.events.contains("owner-used-reserved-slot")
            }),
            Property::sometimes("reach:last-position-refused", |_, s: &State| {
                s.ghost.events.contains("last-position-refused")
            }),
            Property::sometimes("reach:release-at-last-position", |_, s: &State| {
                s.ghost.events.contains("release-at-last-position")
            }),
            // W5: once time has run out and no request is in flight, nothing due
            // or eligible is still pending. Alarms alone must get there.
            Property::eventually("W5", |_, s: &State| {
                s.now >= s.limit
                    && !s.net.iter().any(|msg| matches!(msg, Msg::Request { .. }))
                    && s.stores.iter().all(|store| {
                        let free = free_at(store, s.now);
                        pending(store).iter().all(|d| *d > s.now && !free)
                    })
            }),
        ]
    }
}

// ---------------------------------------------------------------- running

/// The outcome of one exhaustive run.
#[derive(Debug)]
pub struct Report {
    pub unique_states: usize,
    pub states: usize,
    pub max_depth: usize,
    pub seconds: f64,
    /// Properties with a counterexample, and the counterexample's length.
    pub discoveries: BTreeMap<&'static str, usize>,
    /// `reach:` situations the run found an example of.
    pub reached: BTreeSet<&'static str>,
}

fn run(config: Config, stop_at: Option<&'static str>) -> Report {
    run_model(PintleModel::new(config), stop_at, Search::BreadthFirst)
}

/// How a run explores. Breadth first finds the shortest counterexamples and
/// suits the bounded CI runs. Depth first visits the same states but keeps only
/// the current path plus state fingerprints, so the large nightly runs fit in a
/// standard CI runner's memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Search {
    BreadthFirst,
    DepthFirst,
}

/// Run any model with the given search, optionally stopping at the first
/// counterexample to `stop_at`.
fn run_model<M>(model: M, stop_at: Option<&'static str>, search: Search) -> Report
where
    M: Model + Send + Sync + 'static,
    M::State: Clone + std::fmt::Debug + std::hash::Hash + PartialEq + Send + Sync + 'static,
    M::Action: Clone + std::fmt::Debug + PartialEq + Send + Sync + 'static,
{
    use stateright::{Checker, HasDiscoveries};
    let started = std::time::Instant::now();
    let mut builder = model
        .checker()
        .threads(std::thread::available_parallelism().map_or(1, |n| n.get()));
    if let Some(property) = stop_at {
        builder = builder.finish_when(HasDiscoveries::AnyOf([property].into()));
    }
    match search {
        Search::BreadthFirst => report(builder.spawn_bfs().join(), started),
        Search::DepthFirst => report(builder.spawn_dfs().join(), started),
    }
}

fn report<M, C>(checker: C, started: std::time::Instant) -> Report
where
    M: Model,
    M::State: Clone + std::fmt::Debug + std::hash::Hash + PartialEq,
    M::Action: Clone + std::fmt::Debug + PartialEq,
    C: stateright::Checker<M>,
{
    let discoveries: BTreeMap<&'static str, usize> = checker
        .discoveries()
        .into_iter()
        .map(|(name, path)| (name, path.into_actions().len()))
        .collect();
    Report {
        unique_states: checker.unique_state_count(),
        states: checker.state_count(),
        max_depth: checker.max_depth(),
        seconds: started.elapsed().as_secs_f64(),
        discoveries: discoveries
            .iter()
            .filter(|(name, _)| !name.starts_with("reach:"))
            .map(|(name, len)| (*name, *len))
            .collect(),
        reached: discoveries
            .keys()
            .filter_map(|name| name.strip_prefix("reach:"))
            .collect(),
    }
}

/// Explore every reachable state of `config`, breadth first.
pub fn check(config: Config) -> Report {
    run(config, None)
}

/// Explore every reachable state of `config`, depth first (nightly runs).
pub fn check_depth_first(config: Config) -> Report {
    run_model(PintleModel::new(config), None, Search::DepthFirst)
}

/// Search until `property` has a counterexample, stopping early when found.
pub fn find(config: Config, property: &'static str) -> Report {
    run(config, Some(property))
}
