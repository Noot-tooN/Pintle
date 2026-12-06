//! Bounded checks that close the first P6 gaps: FIFO order (W2), session
//! capacity, window and expiry (SE3, SE1), Renew, and singleflight (SF1 to
//! SF3). Each property also has a deliberately broken variant it must catch.
use pintle_model::{Config, Mutation, Report, Scenario, check, find, flight};

fn holds(label: &str, report: Report, reach: &[&str]) {
    println!("{label}: {report:?}");
    assert!(
        report.discoveries.is_empty(),
        "{label}: {:?}",
        report.discoveries
    );
    for situation in reach {
        assert!(
            report.reached.contains(situation),
            "{label} never reached {situation}"
        );
    }
}

#[test]
fn queue_scenario_holds() {
    holds(
        "queue",
        check(Config::bounded(Scenario::Queue)),
        &["queue-second-grant", "try-behind-queue", "alarm-grant"],
    );
}

#[test]
fn semaphore_queue_scenario_holds() {
    holds(
        "semaphore queue",
        check(Config::bounded(Scenario::QueueSemaphore)),
        &["queue-second-grant", "full-semaphore", "alarm-grant"],
    );
}

#[test]
fn sessions_scenario_holds() {
    holds(
        "sessions",
        check(Config::bounded(Scenario::Sessions)),
        &[
            "open-exhausted",
            "owner-used-reserved-slot",
            "session-expired",
            "session-cleaned",
            "handoff",
        ],
    );
}

#[test]
fn window_scenario_holds() {
    holds(
        "window",
        check(Config::bounded(Scenario::Window)),
        &[
            "last-position-refused",
            "release-at-last-position",
            "replay",
        ],
    );
}

#[test]
fn renewing_lock_scenario_holds() {
    holds(
        "renewing lock",
        check(Config::bounded_renewing()),
        &["handoff", "replay"],
    );
}

#[test]
fn singleflight_holds() {
    holds(
        "singleflight",
        flight::check(flight::Config::bounded()),
        &[
            "waiter-received-value",
            "waiter-saw-leader-expired",
            "late-complete-refused",
            "new-generation",
            "recovery-expired",
            "cancelled",
        ],
    );
}

#[test]
fn replaying_singleflight_holds() {
    holds(
        "replaying singleflight",
        flight::check(flight::Config::replaying()),
        &[
            "join-replayed",
            "waiter-complete-refused",
            "late-complete-refused",
            "waiter-received-value",
        ],
    );
}

#[test]
fn every_new_property_detects_its_mutation() {
    let mut missed = Vec::new();
    for &(scenario, mutation, property) in &[
        (Scenario::Queue, Mutation::SkipQueueOnTry, "W2"),
        (Scenario::Queue, Mutation::SwapTickets, "W2"),
        (Scenario::QueueSemaphore, Mutation::SkipQueueOnTry, "W2"),
        (Scenario::Window, Mutation::ExtraReceipt, "SE3"),
    ] {
        let report = find(Config::bounded(scenario).with(mutation), property);
        println!(
            "{scenario:?} + {mutation:?} -> {property}: {:?} ({} states, {:.2}s)",
            report.discoveries.get(property),
            report.unique_states,
            report.seconds
        );
        if !report.discoveries.contains_key(property) {
            missed.push(format!("{scenario:?} + {mutation:?} -> {property}"));
        }
    }
    for &(mutation, property) in &[
        (flight::Mutation::SkipRestore, "SF1"),
        (flight::Mutation::DropCompletion, "SF2"),
        (flight::Mutation::ClientClock, "SF3"),
    ] {
        let report = flight::find(flight::Config::bounded().with(mutation), property);
        println!(
            "singleflight + {mutation:?} -> {property}: {:?} ({} states, {:.2}s)",
            report.discoveries.get(property),
            report.unique_states,
            report.seconds
        );
        if !report.discoveries.contains_key(property) {
            missed.push(format!("singleflight + {mutation:?} -> {property}"));
        }
    }
    assert!(missed.is_empty(), "undetected mutations: {missed:?}");
}
