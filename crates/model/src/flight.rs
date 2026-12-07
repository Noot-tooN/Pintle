//! Multi-actor model of singleflight cache fills (SF1 to SF3).
//!
//! The authority is the real `pintle_core::singleflight::durable::Authority`,
//! driven the way `pintle_gateway::singleflight::transact` drives it: restore
//! the stored snapshot (or start empty on first use), apply one action, and
//! persist the snapshot after every call, including rejections. A failed
//! restore leaves storage unchanged. Admission capabilities are derived from
//! the generation and the caller's admission index, so equal states merge;
//! the adapter uses random 256-bit values.
//!
//! Callers follow the Go `CacheFill` helper: read the open generation, join it
//! with a prepared request (retried unchanged), then the producer completes
//! with its value while waiters observe until the flight finishes. A producer
//! may pause for any length of time before completing, which also covers a
//! producer that never returns. Time advances in 10-second steps, so the
//! 30-second fill deadline and 60-second recovery window fall on step
//! boundaries.
use pintle_core::singleflight::{
    FILL_TIMEOUT_MS, Observation, Outcome, RECOVERY_MS,
    durable::{Action, Authority, Rejection, Reply},
};
use serde_json::Value;
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};

pub const START: u64 = 1_000;
pub const STEP: u64 = 10_000;
const SUBJECTS: [&str; 3] = ["alice", "bob", "carol"];

/// Deliberate faults outside the core. `None` is the real system.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    None,
    /// The adapter treats existing storage as uninitialized and starts from an
    /// empty snapshot, the case the gateway's `initialized` flag guards.
    SkipRestore,
    /// A completion's snapshot write is lost after its reply was sent.
    DropCompletion,
    /// The adapter judges completions at the time the producer sent them
    /// instead of authority time.
    ClientClock,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub mutation: Mutation,
    pub callers: usize,
    pub drops: u8,
    pub duplicates: u8,
    pub cancels: u8,
    /// Waiters that try to complete the flight with their own ticket.
    pub rogue: u8,
    pub max_time: u64,
}

impl Config {
    /// Two callers through the fill deadline and the whole recovery window,
    /// with a lost message and a waiter cancellation.
    pub fn bounded() -> Self {
        Self {
            mutation: Mutation::None,
            callers: 2,
            drops: 1,
            duplicates: 0,
            cancels: 1,
            rogue: 0,
            max_time: START + 10 * STEP,
        }
    }
    /// Retried admissions and completions (a duplicated request delivered
    /// late), and a waiter that tries to complete, through the fill deadline.
    pub fn replaying() -> Self {
        Self {
            drops: 0,
            duplicates: 1,
            cancels: 0,
            rogue: 1,
            max_time: START + 4 * STEP,
            ..Self::bounded()
        }
    }
    /// Duplicates, a lost message and a cancellation together over the full
    /// window, for nightly runs. Adding the waiter completion as well did not
    /// finish in 5 minutes; [`Config::replaying`] covers it.
    pub fn deep() -> Self {
        Self {
            duplicates: 1,
            ..Self::bounded()
        }
    }
    pub fn with(mut self, mutation: Mutation) -> Self {
        self.mutation = mutation;
        self
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub enum Op {
    Generation,
    Join { generation: u64, request: String },
    Complete { ticket: String },
    Observe { ticket: String },
    Cancel { ticket: String },
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct Req {
    step: u8,
    op: Op,
    /// When the caller sent a completion; used only by [`Mutation::ClientClock`].
    sent_at: u64,
}

/// A reply, reduced to what callers and checks need.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub enum Out {
    Generation(u64),
    Joined { ticket: String, producer: bool },
    Pending,
    Cancelled,
    Finished(String),
    Refused(String),
    Unavailable,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub enum Msg {
    Request { client: u8, req: Req },
    Reply { client: u8, req: Req, out: Out },
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Client {
    current: Option<Req>,
    sent: bool,
    /// Admission attempts so far; each fresh attempt gets a new request ID.
    attempt: u8,
    ticket: Option<String>,
    producer: bool,
}

#[derive(Clone, Debug, Default, Hash, PartialEq, Eq)]
pub struct Ghost {
    /// Generation to the (client, request) admitted as its producer.
    producers: BTreeMap<u64, (u8, String)>,
    /// Ticket to (generation, producer).
    tickets: BTreeMap<String, (u64, bool)>,
    /// (client, request) to the ticket its admission returned.
    admissions: BTreeMap<(u8, String), String>,
    /// Generation to its first recorded terminal outcome and time.
    outcomes: BTreeMap<u64, (String, u64)>,
    /// Generation to the terminal outcome some reply reported.
    replied: BTreeMap<u64, String>,
    pub violations: BTreeSet<&'static str>,
    pub events: BTreeSet<&'static str>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct State {
    pub now: u64,
    pub record: Option<String>,
    pub net: Vec<Msg>,
    pub clients: Vec<Client>,
    pub ghost: Ghost,
    drops: u8,
    duplicates: u8,
    cancels: u8,
    rogue: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Act {
    Deliver(usize),
    Drop(usize),
    Duplicate(usize),
    Send(usize),
    Cancel(usize),
    Rogue(usize),
    Tick,
}

pub struct FlightModel {
    pub config: Config,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    Running(u64),
    Finished(String, u64),
}

fn num(v: &Value) -> u64 {
    v.as_u64().unwrap_or(0)
}
fn label(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Value(v) => format!("value:{v:?}"),
        other => format!("{other:?}"),
    }
}
fn parse(record: &Option<String>) -> Value {
    record
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or(Value::Null)
}
/// Every retained generation's phase, read from the stored snapshot.
fn phases(record: &Option<String>) -> BTreeMap<u64, Phase> {
    let v = parse(record);
    let mut out = BTreeMap::new();
    if let Some(flights) = v["group"]["flights"].as_object() {
        for (id, f) in flights {
            let Ok(id) = id.parse() else { continue };
            let phase = &f["phase"];
            let p = if phase["Running"].is_object() {
                Phase::Running(num(&phase["Running"]["deadline"]))
            } else {
                let finished = &phase["Finished"];
                let outcome: Outcome =
                    serde_json::from_value(finished["outcome"].clone()).expect("stored outcome");
                Phase::Finished(label(&outcome), num(&finished["at"]))
            };
            out.insert(id, p);
        }
    }
    out
}
/// A capability that depends only on the stored snapshot: the generation a
/// fresh admission would join, and its index there.
fn nonce(record: &Option<String>) -> String {
    let v = parse(record);
    let last = num(&v["group"]["last_generation"]);
    let running = phases(record)
        .get(&last)
        .is_some_and(|p| matches!(p, Phase::Running(_)));
    let generation = if running { last } else { last + 1 };
    let index = v["members"][generation.to_string()]
        .as_array()
        .map_or(0, Vec::len);
    format!("{generation:032x}{index:032x}")
}
fn to_out(reply: Result<Reply, Rejection>) -> Out {
    match reply {
        Ok(Reply::Generation(g)) => Out::Generation(g),
        Ok(Reply::Joined { ticket, producer }) => Out::Joined { ticket, producer },
        Ok(Reply::Observation(Observation::Pending)) => Out::Pending,
        Ok(Reply::Observation(Observation::Cancelled)) => Out::Cancelled,
        Ok(Reply::Observation(Observation::Finished(o))) => Out::Finished(label(&o)),
        Err(Rejection::Core(e)) => Out::Refused(format!("{e:?}")),
        Err(e) => Out::Refused(format!("{e:?}")),
    }
}

impl FlightModel {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    /// One authority transaction, as `pintle_gateway::singleflight::transact`
    /// runs it.
    fn transact(
        &self,
        record: &mut Option<String>,
        now: u64,
        subject: &str,
        action: Action,
    ) -> Result<Result<Reply, Rejection>, String> {
        let nonce = nonce(record);
        let initialized = record.is_some() && self.config.mutation != Mutation::SkipRestore;
        let mut group = if initialized {
            Authority::restore(record.as_deref().unwrap_or_default())?
        } else {
            Authority::default()
        };
        let reply = group.apply(now, subject, action, &nonce);
        *record = Some(serde_json::to_string(&group).map_err(|e| e.to_string())?);
        Ok(reply)
    }

    fn action(&self, index: usize, req: &Req) -> Action {
        match &req.op {
            Op::Generation => Action::Generation,
            Op::Join {
                generation,
                request,
            } => Action::Join {
                generation: *generation,
                request_id: request.clone(),
            },
            Op::Complete { ticket } => Action::Complete {
                ticket: ticket.clone(),
                // Each producer fills with its own value, so two producers for
                // one generation could not both go unnoticed.
                outcome: Outcome::Value(vec![index as u8]),
            },
            Op::Observe { ticket } => Action::Observe(ticket.clone()),
            Op::Cancel { ticket } => Action::Cancel(ticket.clone()),
        }
    }

    fn prepare(&self, client: &mut Client, step: u8, op: Op) {
        client.current = Some(Req {
            step,
            op,
            sent_at: 0,
        });
        client.sent = false;
    }

    fn deliver(&self, s: &mut State, index: usize, req: Req) {
        let subject = SUBJECTS[index];
        let before = s.record.clone();
        let now = s.now;
        let at = if self.config.mutation == Mutation::ClientClock
            && matches!(req.op, Op::Complete { .. })
        {
            req.sent_at
        } else {
            now
        };
        let mut work = before.clone();
        let out = match self.transact(&mut work, at, subject, self.action(index, &req)) {
            Ok(reply) => {
                let out = to_out(reply);
                let lost = self.config.mutation == Mutation::DropCompletion
                    && matches!(req.op, Op::Complete { .. });
                if !lost {
                    s.record = work;
                }
                out
            }
            Err(_) => Out::Unavailable,
        };
        self.check(s, &before, now, index, &req, &out);
        s.net.push(Msg::Reply {
            client: index as u8,
            req,
            out,
        });
    }

    fn check(
        &self,
        s: &mut State,
        before: &Option<String>,
        now: u64,
        index: usize,
        req: &Req,
        out: &Out,
    ) {
        let g = &mut s.ghost;
        let (old, new) = (phases(before), phases(&s.record));
        // SF3: a generation past its fill deadline is LeaderExpired, whatever
        // the transaction was; a late completion cannot take effect.
        for (id, phase) in &old {
            if let Phase::Running(deadline) = phase
                && now >= *deadline
                && new
                    .get(id)
                    .is_some_and(|p| *p != Phase::Finished("LeaderExpired".into(), *deadline))
            {
                g.violations.insert("SF3");
            }
        }
        // SF2: the first terminal outcome recorded for a generation is final.
        for (id, phase) in &new {
            match (phase, g.outcomes.get(id)) {
                (Phase::Finished(o, at), None) => {
                    g.outcomes.insert(*id, (o.clone(), *at));
                }
                (Phase::Finished(o, _), Some((first, _))) if o != first => {
                    g.violations.insert("SF2");
                }
                (Phase::Running(_), Some(_)) => {
                    g.violations.insert("SF2");
                }
                _ => {}
            }
        }
        match (&req.op, out) {
            (
                Op::Join {
                    generation,
                    request,
                },
                Out::Joined { ticket, producer },
            ) => {
                // SF1: an admission is deduplicated, and each generation has
                // one producer.
                let key = (index as u8, request.clone());
                match g.admissions.get(&key) {
                    Some(first) if first != ticket => {
                        g.violations.insert("SF1");
                    }
                    Some(_) => {
                        g.events.insert("join-replayed");
                    }
                    None => {
                        g.admissions.insert(key.clone(), ticket.clone());
                    }
                }
                if *producer {
                    match g.producers.get(generation) {
                        Some(first) if *first != key => {
                            g.violations.insert("SF1");
                        }
                        _ => {
                            g.producers.insert(*generation, key);
                        }
                    }
                }
                g.tickets.insert(ticket.clone(), (*generation, *producer));
                if *generation >= 2 {
                    g.events.insert("new-generation");
                }
            }
            (Op::Complete { ticket }, reply) => {
                let role = g.tickets.get(ticket).copied();
                if role.is_some_and(|(_, producer)| !producer) {
                    if *reply == Out::Refused("WrongRole".into()) {
                        g.events.insert("waiter-complete-refused");
                    } else if !matches!(reply, Out::Unavailable) {
                        g.violations.insert("SF1");
                    }
                }
                if *reply == Out::Finished("LeaderExpired".into()) {
                    g.events.insert("late-complete-refused");
                }
            }
            (Op::Observe { ticket }, Out::Refused(r)) if r == "UnknownTicket" => {
                // SF2: a participant can read the outcome until 60 seconds
                // after the flight finished (at its deadline, at the latest).
                if let Some((id, _)) = g.tickets.get(ticket).copied() {
                    let finished =
                        g.outcomes
                            .get(&id)
                            .map(|(_, at)| *at)
                            .or_else(|| match old.get(&id) {
                                Some(Phase::Running(deadline)) => Some(*deadline),
                                _ => None,
                            });
                    if finished.is_some_and(|at| now < at + RECOVERY_MS) {
                        g.violations.insert("SF2");
                    } else {
                        g.events.insert("recovery-expired");
                    }
                }
            }
            (Op::Cancel { .. }, Out::Cancelled) => {
                g.events.insert("cancelled");
            }
            _ => {}
        }
        // SF2 from what replies report: one terminal outcome per generation,
        // and no Pending after a terminal outcome was reported.
        if let Op::Complete { ticket } | Op::Observe { ticket } | Op::Cancel { ticket } = &req.op
            && let Some((id, producer)) = g.tickets.get(ticket).copied()
        {
            match out {
                Out::Finished(o) => {
                    if g.replied.get(&id).is_some_and(|first| first != o) {
                        g.violations.insert("SF2");
                    }
                    g.replied.insert(id, o.clone());
                    if o.starts_with("value") && !producer {
                        g.events.insert("waiter-received-value");
                    }
                    if o == "LeaderExpired" && matches!(req.op, Op::Observe { .. }) {
                        g.events.insert("waiter-saw-leader-expired");
                    }
                }
                Out::Pending if g.replied.contains_key(&id) || g.outcomes.contains_key(&id) => {
                    g.violations.insert("SF2");
                }
                _ => {}
            }
        }
    }

    /// The caller's program after a reply to its current request.
    fn receive(&self, s: &mut State, index: usize, req: Req, out: Out) {
        let client = &mut s.clients[index];
        let current = client
            .current
            .as_ref()
            .is_some_and(|c| c.step == req.step && c.op == req.op);
        if !current || out == Out::Unavailable {
            return;
        }
        let step = req.step + 1;
        let subject = SUBJECTS[index];
        match (&req.op, out) {
            (Op::Generation, Out::Generation(generation)) => {
                let request = format!("{subject}-{}", client.attempt);
                self.prepare(
                    client,
                    step,
                    Op::Join {
                        generation,
                        request,
                    },
                );
            }
            (Op::Join { .. }, Out::Joined { ticket, producer }) => {
                client.ticket = Some(ticket.clone());
                client.producer = producer;
                let op = if producer {
                    Op::Complete { ticket }
                } else {
                    Op::Observe { ticket }
                };
                self.prepare(client, step, op);
            }
            // The generation closed before admission: recheck the cache, then
            // start a fresh admission.
            (Op::Join { .. }, Out::Refused(r)) if r == "ClosedGeneration" => {
                client.attempt += 1;
                self.prepare(client, step, Op::Generation);
            }
            // Still running: observe again.
            (Op::Observe { .. }, Out::Pending) => client.sent = false,
            _ => client.current = None,
        }
    }
}

fn violated(s: &State, name: &str) -> bool {
    s.ghost.violations.contains(name)
}

impl Model for FlightModel {
    type State = State;
    type Action = Act;

    fn init_states(&self) -> Vec<State> {
        let clients = (0..self.config.callers)
            .map(|_| {
                let mut c = Client {
                    current: None,
                    sent: false,
                    attempt: 0,
                    ticket: None,
                    producer: false,
                };
                self.prepare(&mut c, 0, Op::Generation);
                c
            })
            .collect();
        vec![State {
            now: START,
            record: None,
            net: Vec::new(),
            clients,
            ghost: Ghost::default(),
            drops: self.config.drops,
            duplicates: self.config.duplicates,
            cancels: self.config.cancels,
            rogue: self.config.rogue,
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
            // Only mutating requests are duplicated: a repeated read
            // (Generation, Observe) is an ordinary resend already explored.
            if s.duplicates > 0
                && matches!(
                    &s.net[i],
                    Msg::Request { req, .. }
                        if matches!(req.op, Op::Join { .. } | Op::Complete { .. } | Op::Cancel { .. })
                )
            {
                actions.push(Act::Duplicate(i));
            }
        }
        if s.now < self.config.max_time {
            for (i, c) in s.clients.iter().enumerate() {
                let Some(current) = &c.current else { continue };
                if !c.sent {
                    actions.push(Act::Send(i));
                }
                if c.ticket.is_some() && !c.producer {
                    if s.cancels > 0 && matches!(current.op, Op::Observe { .. }) {
                        actions.push(Act::Cancel(i));
                    }
                    if s.rogue > 0 {
                        actions.push(Act::Rogue(i));
                    }
                }
            }
            actions.push(Act::Tick);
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
            Act::Send(i) => {
                let mut req = s.clients[i].current.clone()?;
                if matches!(req.op, Op::Complete { .. }) {
                    req.sent_at = s.now;
                }
                s.clients[i].sent = true;
                s.net.push(Msg::Request {
                    client: i as u8,
                    req,
                });
            }
            Act::Cancel(i) => {
                let client = &mut s.clients[i];
                let ticket = client.ticket.clone()?;
                let step = client.current.as_ref()?.step + 1;
                self.prepare(client, step, Op::Cancel { ticket });
                s.cancels -= 1;
            }
            Act::Rogue(i) => {
                // A waiter misuses its ticket to complete; the client program
                // does not wait for the reply.
                let ticket = s.clients[i].ticket.clone()?;
                s.net.push(Msg::Request {
                    client: i as u8,
                    req: Req {
                        step: u8::MAX,
                        op: Op::Complete { ticket },
                        sent_at: s.now,
                    },
                });
                s.rogue -= 1;
            }
            Act::Tick => s.now += STEP,
        }
        s.net.sort();
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("SF1", |_, s| !violated(s, "SF1")),
            Property::always("SF2", |_, s| !violated(s, "SF2")),
            Property::always("SF3", |_, s| !violated(s, "SF3")),
            Property::sometimes("reach:waiter-received-value", |_, s: &State| {
                s.ghost.events.contains("waiter-received-value")
            }),
            Property::sometimes("reach:waiter-saw-leader-expired", |_, s: &State| {
                s.ghost.events.contains("waiter-saw-leader-expired")
            }),
            Property::sometimes("reach:late-complete-refused", |_, s: &State| {
                s.ghost.events.contains("late-complete-refused")
            }),
            Property::sometimes("reach:new-generation", |_, s: &State| {
                s.ghost.events.contains("new-generation")
            }),
            Property::sometimes("reach:join-replayed", |_, s: &State| {
                s.ghost.events.contains("join-replayed")
            }),
            Property::sometimes("reach:waiter-complete-refused", |_, s: &State| {
                s.ghost.events.contains("waiter-complete-refused")
            }),
            Property::sometimes("reach:recovery-expired", |_, s: &State| {
                s.ghost.events.contains("recovery-expired")
            }),
            Property::sometimes("reach:cancelled", |_, s: &State| {
                s.ghost.events.contains("cancelled")
            }),
        ]
    }
}

/// The fill deadline is a whole number of steps, so ticks land on it exactly.
const _: () = assert!(FILL_TIMEOUT_MS.is_multiple_of(STEP) && RECOVERY_MS.is_multiple_of(STEP));

/// Explore every reachable state of `config`, breadth first.
pub fn check(config: Config) -> crate::Report {
    crate::run_model(FlightModel::new(config), None, crate::Search::BreadthFirst)
}

/// Explore every reachable state of `config`, depth first (nightly runs).
pub fn check_depth_first(config: Config) -> crate::Report {
    crate::run_model(FlightModel::new(config), None, crate::Search::DepthFirst)
}

/// Search until `property` has a counterexample, stopping early when found.
pub fn find(config: Config, property: &'static str) -> crate::Report {
    crate::run_model(
        FlightModel::new(config),
        Some(property),
        crate::Search::BreadthFirst,
    )
}
