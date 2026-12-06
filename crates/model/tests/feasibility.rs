//! P6 feasibility: Stateright drives the unchanged synchronous pintle-core.
use pintle_model::{Config, Mutation, Scenario, check, find};

#[test]
fn single_client_lossy_network_preserves_r1() {
    let report = check(Config::bounded(Scenario::Single));
    println!("single client: {report:?}");
    assert!(report.discoveries.is_empty(), "{:?}", report.discoveries);
    assert!(report.unique_states > 10);
}

#[test]
fn single_client_without_deduplication_violates_r1() {
    let report = find(
        Config::bounded(Scenario::Single).with(Mutation::ForgetReceipts),
        "R1",
    );
    println!("single client, receipts forgotten: {report:?}");
    assert!(
        report.discoveries.contains_key("R1"),
        "{:?}",
        report.discoveries
    );
}
