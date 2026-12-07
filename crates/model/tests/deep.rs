//! Nightly multi-actor checks with every fault budget enabled together.
//! Run with `./bin/just test-model-deep`; each takes minutes.
use pintle_model::{Config, Scenario, check_depth_first, flight};

fn passes(label: &str, config: Config) {
    let report = check_depth_first(config);
    println!("{label}: {report:?}");
    assert!(
        report.discoveries.is_empty(),
        "{label}: {:?}",
        report.discoveries
    );
}

#[test]
#[ignore = "nightly"]
fn deep_lock() {
    passes("deep lock", Config::deep(Scenario::Lock));
}

#[test]
#[ignore = "nightly"]
fn deep_renewing_lock() {
    passes("deep renewing lock", Config::deep_renewing());
}

#[test]
#[ignore = "nightly"]
fn deep_wait() {
    passes("deep wait", Config::deep(Scenario::Wait));
}

#[test]
#[ignore = "nightly"]
fn deep_semaphore() {
    passes("deep semaphore", Config::deep(Scenario::Semaphore));
}

#[test]
#[ignore = "nightly"]
fn deep_queue() {
    passes("deep queue", Config::deep(Scenario::Queue));
}

#[test]
#[ignore = "nightly"]
fn deep_semaphore_queue() {
    passes(
        "deep semaphore queue",
        Config::deep(Scenario::QueueSemaphore),
    );
}

#[test]
#[ignore = "nightly"]
fn deep_sessions() {
    passes("deep sessions", Config::deep(Scenario::Sessions));
}

#[test]
#[ignore = "nightly"]
fn deep_singleflight() {
    let report = flight::check_depth_first(flight::Config::deep());
    println!("deep singleflight: {report:?}");
    assert!(report.discoveries.is_empty(), "{:?}", report.discoveries);
}
