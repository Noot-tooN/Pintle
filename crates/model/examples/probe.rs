//! Measure one configuration: `cargo run --release -p pintle-model --example probe -- lock 2000000`.
use pintle_model::{Config, PintleModel, Scenario};
use stateright::{Checker, Model};

fn main() {
    let mut args = std::env::args().skip(1);
    let scenario = match args.next().as_deref() {
        Some("single") => Scenario::Single,
        Some("lock") => Scenario::Lock,
        Some("wait") => Scenario::Wait,
        Some("semaphore") => Scenario::Semaphore,
        other => panic!("unknown scenario {other:?}"),
    };
    let cap: usize = args.next().map_or(1_000_000, |n| n.parse().unwrap());
    let mut config = Config::bounded(scenario);
    for setting in args {
        let (k, v) = setting.split_once('=').expect("key=value");
        let v: u64 = v.parse().unwrap();
        match k {
            "drops" => config.drops = v as u8,
            "dups" => config.duplicates = v as u8,
            "retries" => config.retries = v as u8,
            "regress" => config.regressions = v as u8,
            "conflicts" => config.conflicts = v as u8,
            "cancels" => config.cancels = v as u8,
            "max" => config.max_time = v,
            "ttl" => config.ttl = v as u32,
            "renew" => config.renew = v == 1,
            "ack" => config.ack = v == 1,
            "early" => config.early_acks = v as u8,
            _ => panic!("unknown setting {k}"),
        }
    }
    println!("{config:?}");
    let started = std::time::Instant::now();
    let checker = PintleModel::new(config)
        .checker()
        .threads(std::thread::available_parallelism().map_or(1, |n| n.get()))
        .target_state_count(cap)
        .spawn_bfs()
        .join();
    println!(
        "unique {} total {} depth {} done {} {:.1}s discoveries {:?}",
        checker.unique_state_count(),
        checker.state_count(),
        checker.max_depth(),
        checker.is_done(),
        started.elapsed().as_secs_f64(),
        checker.discoveries().keys().collect::<Vec<_>>()
    );
}
