//! Bounded multi-actor checks of the real core, plus one deliberately broken
//! variant per property to show that each check can fail.
use pintle_model::{Config, Mutation, Scenario, check, find};

/// Every property holds, and the run reached each listed situation, so the
/// properties were not satisfied vacuously.
fn passes(config: Config, reach: &[&str]) {
    let label = format!("{:?} ack={}", config.scenario, config.ack);
    let report = check(config);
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
fn lock_scenario_holds() {
    passes(
        Config::bounded(Scenario::Lock),
        &["handoff", "replay", "conflict", "regression-rejected"],
    );
}

#[test]
fn acknowledging_lock_scenario_holds() {
    passes(
        Config::bounded(Scenario::Lock).acknowledging(),
        &[
            "handoff",
            "replay",
            "acknowledged",
            "acknowledged-replay-rejected",
        ],
    );
}

#[test]
fn wait_scenario_holds() {
    passes(
        Config::bounded(Scenario::Wait),
        &[
            "handoff",
            "cancelled",
            "cancel-returned-grant",
            "alarm-grant",
            "regression-rejected",
        ],
    );
}

/// A waiter acknowledges its still-pending attempt early. The authority must
/// refuse while the wait is pending; the race in finding P6-1 is reachable.
#[test]
fn acknowledging_wait_scenario_holds() {
    passes(
        Config::bounded(Scenario::Wait).acknowledging(),
        &[
            "handoff",
            "alarm-grant",
            "early-ack-rejected",
            "early-ack-accepted",
            "ack-discarded-unseen-grant",
        ],
    );
}

#[test]
fn semaphore_scenario_holds() {
    passes(
        Config::bounded(Scenario::Semaphore),
        &["full-semaphore", "handoff"],
    );
}

/// Each row breaks the system around the core and names the property that
/// must then have a counterexample.
const MUTATIONS: &[(Scenario, Mutation, &str)] = &[
    (Scenario::Single, Mutation::ForgetReceipts, "R1"),
    (Scenario::Lock, Mutation::FastClock, "L1"),
    (Scenario::Lock, Mutation::ReleaseClearsOwner, "L2"),
    (Scenario::Lock, Mutation::SnapshotRestore, "F1"),
    (Scenario::Lock, Mutation::ForgetReceipts, "R1"),
    (Scenario::Lock, Mutation::NewAttemptOnRetry, "R2"),
    (Scenario::Lock, Mutation::LostAck, "SE1"),
    (Scenario::Lock, Mutation::AckReleases, "SE2"),
    (Scenario::Lock, Mutation::ClampClock, "C1"),
    (Scenario::Wait, Mutation::CancelIgnored, "W3"),
    (Scenario::Wait, Mutation::BlindAlarm, "W1"),
    (Scenario::Wait, Mutation::BlindAlarm, "W5"),
    (Scenario::Semaphore, Mutation::SplitBrain, "SM1"),
    (Scenario::Semaphore, Mutation::SplitBrain, "F3"),
];

#[test]
fn every_property_detects_its_mutation() {
    let mut missed = Vec::new();
    for &(scenario, mutation, property) in MUTATIONS {
        let mut config = Config::bounded(scenario).with(mutation);
        if matches!(mutation, Mutation::LostAck | Mutation::AckReleases) {
            config = config.acknowledging();
        }
        let report = find(config, property);
        println!(
            "{scenario:?} + {mutation:?} -> {property}: {:?} ({} states, {:.2}s)",
            report.discoveries.get(property),
            report.unique_states,
            report.seconds
        );
        if !report.discoveries.contains_key(property) {
            missed.push((scenario, mutation, property));
        }
    }
    assert!(missed.is_empty(), "undetected mutations: {missed:?}");
}
