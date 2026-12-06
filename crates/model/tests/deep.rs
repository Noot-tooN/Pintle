//! Nightly multi-actor checks with every fault budget enabled together.
//! Run with `./bin/just test-model-deep`; each takes minutes.
use pintle_model::{Config, Scenario, check};

fn passes(label: &str, config: Config) {
    let report = check(config);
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
