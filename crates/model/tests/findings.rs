//! Deterministic reproductions of behaviors the P6 model found in the real
//! core. These call `pintle-core` directly, as the adapter does.
//!
//! P6-1 (fixed): an acknowledgement that raced a queue grant discarded that grant.
//! `waiting::apply_with_tokens` drives the FIFO queue before acknowledging. A
//! waiter that acknowledges its still-pending attempt, arriving just as the
//! holder's lease expires, is granted the lock and has the grant trimmed from
//! its session in the same transaction. The client never received the grant,
//! so it cannot learn the capability and the lock is held until the lease
//! expires. Only a client that breaks the acknowledgement contract (acknowledge
//! only consumed outcomes) reaches this. It is not a double grant and fences
//! stay monotonic.
use pintle_core::{
    Transaction,
    lease::{Command, Reply},
    session::{
        Frame, Output,
        waiting::{self, Action, State},
    },
};
use std::collections::BTreeMap;

struct Mem(BTreeMap<String, String>);
impl Transaction for Mem {
    fn get(&self, key: &str) -> Result<Option<String>, String> {
        Ok(self.0.get(key).cloned())
    }
    fn put(&mut self, key: &str, value: &str) -> Result<(), String> {
        self.0.insert(key.into(), value.into());
        Ok(())
    }
}

/// One committed transaction; a failed one leaves the records unchanged.
fn apply(store: &mut Mem, subject: &str, action: Action<'_>, now: u64, token: u8) -> Output {
    let mut work = Mem(store.0.clone());
    let output = waiting::apply_with_tokens(&mut work, subject, action, now, &mut || {
        Ok(format!("{token:064x}"))
    })
    .expect("transaction");
    *store = work;
    output
}

fn session(store: &mut Mem, subject: &str) -> String {
    match apply(store, subject, Action::Open, 1_000, 0) {
        Output::Session(info) => info.id,
        other => panic!("open: {other:?}"),
    }
}

fn acquire(id: &str) -> Command {
    Command::Acquire {
        id: id.into(),
        holder: "worker".into(),
        ttl_ms: 100,
    }
}

/// Alice holds the lock until 1,100. Bob waits, then acknowledges his pending
/// wait early. Returns the records and bob's session and frame.
fn race() -> (Mem, String, Frame, Output) {
    let mut store = Mem(BTreeMap::new());
    let alice = session(&mut store, "alice");
    let bob = session(&mut store, "bob");
    let held = Frame {
        session_id: alice,
        sequence: 1,
        acknowledged: 0,
    };
    let granted = apply(
        &mut store,
        "alice",
        Action::Execute {
            frame: &held,
            command: &acquire("alice-1"),
        },
        1_000,
        1,
    );
    assert!(matches!(granted, Output::Operation(Reply::Applied { .. })));
    let wait = Frame {
        session_id: bob.clone(),
        sequence: 1,
        acknowledged: 0,
    };
    let pending = apply(
        &mut store,
        "bob",
        Action::Acquire {
            frame: &wait,
            command: &acquire("bob-1"),
            duration: 300,
            cancel: false,
        },
        1_000,
        2,
    );
    assert!(
        matches!(pending, Output::Waiting(State::Pending)),
        "{pending:?}"
    );
    // Alice's lease expires at 1,100, the instant bob's early acknowledgement lands.
    let ack = apply(
        &mut store,
        "bob",
        Action::Acknowledge {
            id: &bob,
            through: 1,
        },
        1_100,
        3,
    );
    (store, bob, wait, ack)
}

/// The acknowledgement is refused: it would cover a wait that was still pending
/// when the client sent it. Bob then recovers the grant he never saw.
#[test]
fn p6_1_ack_racing_queue_grant_is_refused_and_grant_recoverable() {
    let (mut store, _, wait, ack) = race();
    assert!(
        matches!(&ack, Output::Rejected(r) if format!("{r:?}") == "InvalidArgument"),
        "{ack:?}"
    );
    let status = apply(
        &mut store,
        "bob",
        Action::Execute {
            frame: &wait,
            command: &Command::Status { id: "bob-1".into() },
        },
        1_100,
        4,
    );
    let Output::Operation(Reply::Applied { receipt, .. }) = &status else {
        panic!("grant not recoverable: {status:?}");
    };
    assert!(format!("{receipt:?}").contains("bob-1"), "{receipt:?}");
}
