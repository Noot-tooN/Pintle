//! Print a counterexample: `cargo run --release -p pintle-model --example trace -- wait-ack SE2`.
use pintle_model::{Config, PintleModel, Scenario};
use stateright::{Checker, HasDiscoveries, Model};

fn main() {
    let mut args = std::env::args().skip(1);
    let config = match args.next().as_deref() {
        Some("lock") => Config::bounded(Scenario::Lock),
        Some("lock-ack") => Config::bounded(Scenario::Lock).acknowledging(),
        Some("wait") => Config::bounded(Scenario::Wait),
        Some("wait-ack") => Config::bounded(Scenario::Wait).acknowledging(),
        Some("semaphore") => Config::bounded(Scenario::Semaphore),
        other => panic!("unknown configuration {other:?}"),
    };
    let property: &'static str = Box::leak(args.next().expect("property").into_boxed_str());
    let checker = PintleModel::new(config)
        .checker()
        .threads(std::thread::available_parallelism().map_or(1, |n| n.get()))
        .finish_when(HasDiscoveries::AnyOf([property].into()))
        .spawn_bfs()
        .join();
    let Some(path) = checker.discovery(property) else {
        println!("no counterexample for {property}");
        return;
    };
    for (state, action) in path.into_vec() {
        println!("now={} net={:?}", state.now, state.net);
        for (k, store) in state.stores.iter().enumerate() {
            for (key, value) in store {
                if key.starts_with("session/") || key == "owner" || key == "clock" {
                    println!("  store{k} {key} = {value}");
                }
            }
        }
        println!("  violations={:?}", state.ghost.violations);
        if let Some(action) = action {
            println!("--> {action:?}");
        }
    }
}
