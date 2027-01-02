//! Foresight steering random systems through random trouble.

use foresight_engine::draw::{Purpose, uniform};
use foresight_engine::*;
use foresight_trials::*;
use std::sync::atomic::{AtomicUsize, Ordering};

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

/// Most servers queue without a limit. After a long freeze that queue can take longer to
/// clear than the planner looks ahead, and it must still be cleared.
#[test]
fn a_backlog_longer_than_the_plan_is_cleared() {
    // The last ones recovered too slowly once.
    long_freeze(Protection::Foresight, 0, 0.05, &[22, 152, 202], None);
}

/// A wrong idea of the service's size must not keep itself alive either.
#[test]
fn a_backlog_is_cleared_even_when_nobody_describes_the_service() {
    // The last ones never came back once.
    long_freeze(Protection::Unaided, 30, 0.10, &[107, 159, 208, 227], None);
}

#[test]
fn a_second_freeze_soon_after_the_first_is_survived() {
    long_freeze(Protection::Foresight, 0, 0.05, &[22, 152, 202], Some(10));
    long_freeze(
        Protection::Unaided,
        30,
        0.10,
        &[107, 159, 208, 227],
        Some(10),
    );
}

fn long_freeze(
    protection: Protection,
    quiet: u64,
    allowance: f64,
    known: &[u64],
    again_after: Option<u64>,
) {
    check_also(protection, allowance, known, |seed| {
        let mut s = random_case(seed);
        s.base.queue_per_replica = 1_000_000;
        s.base.max_retries = s.base.max_retries.max(3);
        s.base.retry_chance = s.base.retry_chance.max(0.8);
        s.script = vec![
            // A request met by the freeze takes three seconds.
            (
                quiet + 12,
                Change::Slowness(3e6 / s.base.service_mean as f64),
            ),
            (quiet + 24, Change::Slowness(1.0)),
        ];
        s.seconds = quiet + 100;
        if let Some(pause) = again_after {
            let first = s.script.clone();
            s.script.extend(
                first
                    .into_iter()
                    .map(|(at, change)| (at + 12 + pause, change)),
            );
            s.seconds += 12 + pause;
        }
        s
    });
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
    check_also(protection, allowance, &[], case);
}

/// The usual random systems, and some that went wrong before.
fn check_also(
    protection: Protection,
    allowance: f64,
    known: &[u64],
    case: impl Fn(u64) -> Scenario + Sync,
) {
    let cases: u64 = std::env::var("LOOPS").map_or(60, |v| v.parse().unwrap());
    let seeds: Vec<u64> = (0..cases)
        .chain(known.iter().copied().filter(|&seed| seed >= cases))
        .collect();
    let next = AtomicUsize::new(0);
    let workers =
        std::thread::available_parallelism().map_or(4, |n| n.get().saturating_sub(2).max(1));
    let rows: Vec<(u64, f64, f64, f64, Scenario)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut mine = Vec::new();
                    loop {
                        let Some(&seed) = seeds.get(next.fetch_add(1, Ordering::Relaxed)) else {
                            return mine;
                        };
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

/// An outage may need several steps, each tighter than the last. What it should not need
/// is letting go and taking hold again, over and over.
#[test]
fn an_outage_does_not_make_it_switch_back_and_forth() {
    const SEEDS: u64 = 10;
    std::thread::scope(|scope| {
        for scenario in scenarios() {
            scope.spawn(move || {
                let (mut turns, mut changes) = (0, 0);
                for seed in 1..=SEEDS {
                    let mut steps = Vec::new();
                    let run = run(
                        &scenario,
                        Protection::Foresight,
                        seed,
                        QUICK,
                        Some(&mut steps),
                    );
                    changes += u64::from(run.policy_changes);
                    turns += turns_in(&steps);
                }
                let (name, troubles) = (scenario.name, troubles_in(&scenario));
                println!("{name}: {changes} changes, {turns} turns in {SEEDS} runs");
                // One turn to let go after each trouble, one to take hold of the next,
                // and now and then one too many.
                assert!(turns <= 2 * troubles * SEEDS, "{name}: {turns} turns");
                assert!(changes <= 12 * SEEDS, "{name}: {changes} changes");
            });
        }
    });
}

/// How often tightening gave way to letting go, or the other way round.
fn turns_in(steps: &[Step]) -> u64 {
    let hold = |p: Policy| {
        let limit = p.inflight_limit.unwrap_or(u32::MAX);
        (p.extra_replicas, std::cmp::Reverse(limit))
    };
    let policies: Vec<Policy> = steps
        .iter()
        .filter_map(|s| Some(s.decision.as_ref()?.policy))
        .collect();
    let mut ways: Vec<std::cmp::Ordering> = policies
        .windows(2)
        .map(|p| hold(p[1]).cmp(&hold(p[0])))
        .filter(|way| way.is_ne())
        .collect();
    ways.dedup();
    ways.len().saturating_sub(1) as u64
}

fn troubles_in(scenario: &Scenario) -> u64 {
    let normal = scenario.base.replicas;
    let worse = |c: &&(u64, Change)| match c.1 {
        Change::Load(x) | Change::Slowness(x) => x > 1.0,
        Change::Replicas(n) => n < normal,
        Change::Retries(_) => false,
    };
    scenario.script.iter().filter(worse).count() as u64
}
