//! Foresight steering random systems through random trouble.

use foresight_engine::draw::{Purpose, uniform};
use foresight_engine::*;
use foresight_trials::*;
use std::sync::atomic::{AtomicU64, Ordering};

const QUICK: Settings = Settings {
    horizon: 10 * SECOND,
    worlds: 4,
    threads: 1,
    max_extra: 1,
    replica_cost: 2.0,
    max_attempts: 4_000.0,
};

/// A random system with room to spare, and trouble that is over by 25 seconds.
fn random_case(seed: u64) -> Scenario {
    let r =
        |i: u64, low: f64, high: f64| low + uniform(seed, Purpose::Ensemble, i, 0) * (high - low);
    let (replicas, slots) = (r(0, 1.0, 6.0) as u32, r(1, 1.0, 8.0) as u32);
    let service = r(2, 10.0, 90.0);
    let capacity = f64::from(replicas * slots) * 1000.0 / service;
    let base = World {
        arrival_rate: (capacity * r(3, 0.3, 0.7)).min(400.0),
        service_mean: service as u64 * MILLI,
        spread: Spread::LogNormal(r(4, 0.0, 1.2)),
        replicas,
        slots_per_replica: slots,
        queue_per_replica: r(5, 10.0, 300.0) as u32,
        client_timeout: (service * r(6, 12.0, 30.0)) as u64 * MILLI,
        max_retries: r(7, 0.0, 6.0) as u8,
        retry_chance: r(8, 0.4, 1.0),
        backoff: r(9, 20.0, 300.0) as u64 * MILLI,
        boot_time: r(10, 1.0, 8.0) as u64 * SECOND,
        drops_abandoned: false,
    };
    let script = match r(11, 0.0, 3.0) as u32 {
        0 => vec![
            (12, Change::Slowness(r(12, 2.0, 6.0))),
            (20, Change::Slowness(1.0)),
        ],
        1 => vec![(12, Change::Load(r(12, 1.5, 4.0))), (20, Change::Load(1.0))],
        _ => vec![
            (12, Change::Replicas(r(12, 0.0, f64::from(replicas)) as u32)),
            (20, Change::Replicas(replicas)),
        ],
    };
    Scenario {
        name: "random",
        base,
        script,
        seconds: 60,
    }
}

#[test]
fn random_systems_always_recover() {
    compare(Protection::Foresight, 0, 0.05, false);
}

/// Told nothing, it needs some ordinary time to learn what ordinary is, and it may
/// do a little worse than limits made by someone who knew the service.
#[test]
fn random_systems_recover_even_when_nobody_describes_them() {
    compare(Protection::Unaided, 30, 0.10, false);
}

#[test]
fn systems_that_drop_abandoned_work_always_recover() {
    compare(Protection::Foresight, 0, 0.05, true);
    compare(Protection::Unaided, 30, 0.10, true);
}

/// Put in front of a service that has just started and is still slow, it has never seen
/// an ordinary day.
#[test]
fn systems_met_during_a_cold_start_recover() {
    for drops in [false, true] {
        check(Protection::Unaided, 0.10, |seed| {
            let mut s = random_case(seed);
            s.base.drops_abandoned = drops;
            let slow = 2.5 + 2.5 * uniform(seed, Purpose::Ensemble, 14, 0);
            s.script = vec![
                (0, Change::Slowness(slow)),
                (6, Change::Slowness(slow / 2.0)),
                (12, Change::Slowness(1.0)),
            ];
            s
        });
    }
}

fn compare(protection: Protection, quiet: u64, allowance: f64, drops: bool) {
    check(protection, allowance, |seed| {
        let mut s = random_case(seed);
        s.seconds += quiet;
        s.script.iter_mut().for_each(|c| c.0 += quiet);
        s.base.drops_abandoned = drops;
        s
    });
}

fn check(protection: Protection, allowance: f64, case: impl Fn(u64) -> Scenario + Sync) {
    let cases: u64 = std::env::var("LOOPS").map_or(60, |v| v.parse().unwrap());
    let next = AtomicU64::new(0);
    let workers =
        std::thread::available_parallelism().map_or(4, |n| n.get().saturating_sub(2).max(1));
    let rows: Vec<(u64, f64, f64, f64, Scenario)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut mine = Vec::new();
                    loop {
                        let seed = next.fetch_add(1, Ordering::Relaxed);
                        if seed >= cases {
                            return mine;
                        }
                        let s = case(seed);
                        let share = |x: Score| x.answered as f64 / x.arrivals.max(1) as f64;
                        let ours = run(&s, protection, seed, QUICK, None);
                        let fixed = run(&s, Protection::Fixed, seed, QUICK, None);
                        mine.push((seed, share(ours), share(fixed), ours.final_share, s));
                    }
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("trial panicked"))
            .collect()
    });
    let n = rows.len() as f64;
    println!(
        "{protection:?} {:.4}, fixed limits {:.4}",
        rows.iter().map(|r| r.1).sum::<f64>() / n,
        rows.iter().map(|r| r.2).sum::<f64>() / n
    );
    let mut bad = 0;
    for (seed, ours, fixed, end, s) in &rows {
        if *end < 0.95 || ours + allowance < *fixed {
            bad += 1;
            println!(
                "seed {seed}: ours {ours:.3} fixed {fixed:.3} at end {end:.3} {:?} {:?}",
                s.base, s.script
            );
        }
    }
    assert_eq!(bad, 0, "{bad} of {} systems did badly", rows.len());
}

#[test]
fn an_outage_does_not_make_it_switch_back_and_forth() {
    for scenario in scenarios() {
        for seed in 1..=2 {
            let score = run(&scenario, Protection::Foresight, seed, QUICK, None);
            println!("{} {seed}: {} changes", scenario.name, score.policy_changes);
            assert!(score.policy_changes <= 12, "{}: {score:?}", scenario.name);
        }
    }
}
