//! `trials [seeds]` prints a comparison table and writes the raw scores.
//! `trials speed` times one plan for systems of different sizes.
//! `trials trace <scenario> [seed]` prints one Foresight run step by step.

use foresight_engine::*;
use foresight_trials::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|a| a == "trace") {
        let name = args.get(1).expect("name a scenario");
        let all = scenarios();
        let scenario = all
            .iter()
            .find(|s| s.name == name)
            .expect("unknown scenario");
        let seed = args.get(2).map_or(1, |s| s.parse().expect("seed"));
        return trace(scenario, seed);
    }
    if args.first().is_some_and(|a| a == "speed") {
        return speed();
    }
    let seeds: u64 = args
        .first()
        .map_or(50, |s| s.parse().expect("number of seeds"));
    let settings = Settings {
        threads: 1,
        ..Settings::default()
    };
    // ONLY=steady,traffic limits a run to scenarios whose names contain a word.
    let only = std::env::var("ONLY").unwrap_or_default();
    let mut scenarios = scenarios();
    scenarios.retain(|s| only.split(',').any(|word| s.name.contains(word)));
    let jobs: Vec<_> = (0..scenarios.len())
        .flat_map(|s| {
            PROTECTIONS
                .iter()
                .flat_map(move |&p| (1..=seeds).map(move |seed| (s, p, seed)))
        })
        .collect();
    // WHO=unaided limits it to protections whose names contain a word.
    let who = std::env::var("WHO").unwrap_or_default().to_lowercase();
    let protections: Vec<Protection> = PROTECTIONS
        .into_iter()
        .filter(|p| {
            who.split(',')
                .any(|w| format!("{p:?}").to_lowercase().contains(w))
        })
        .collect();
    let jobs: Vec<_> = jobs
        .into_iter()
        .filter(|j: &(usize, Protection, u64)| protections.contains(&j.1))
        .collect();
    let (next, started) = (AtomicUsize::new(0), Instant::now());
    let workers =
        std::thread::available_parallelism().map_or(4, |n| n.get().saturating_sub(2).max(1));
    let mut scores: Vec<(usize, Score)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut mine = Vec::new();
                    while let Some((i, &(s, p, seed))) = {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        jobs.get(i).map(|j| (i, j))
                    } {
                        mine.push((i, run(&scenarios[s], p, seed, settings, None)));
                    }
                    mine
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("trial panicked"))
            .collect()
    });
    scores.sort_by_key(|s| s.0);
    println!(
        "{:<16} {:<22} {:>16} {:>8} {:>8} {:>8} {:>8}",
        "scenario", "protection", "answered %", "at end %", "extra s", "changes", "fallback"
    );
    for (s, scenario) in scenarios.iter().enumerate() {
        for &p in &protections {
            let group: Vec<Score> = jobs
                .iter()
                .zip(&scores)
                .filter(|(j, _)| j.0 == s && j.1 == p)
                .map(|(_, x)| x.1)
                .collect();
            let share: Vec<f64> = group
                .iter()
                .map(|x| 100.0 * x.answered as f64 / x.arrivals as f64)
                .collect();
            let n = group.len() as f64;
            let mean = |f: &dyn Fn(&Score) -> f64| group.iter().map(f).sum::<f64>() / n;
            let m = share.iter().sum::<f64>() / n;
            let sd =
                (share.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (n - 1.0).max(1.0)).sqrt();
            println!(
                "{:<16} {:<22} {:>8.2} ± {:<5.2} {:>8.1} {:>8.1} {:>8.1} {:>8.1}",
                scenario.name,
                format!("{p:?}"),
                m,
                1.96 * sd / n.sqrt(),
                100.0 * mean(&|x| x.final_share),
                mean(&|x| x.extra_replica_seconds),
                mean(&|x| f64::from(x.policy_changes)),
                mean(&|x| x.fallback_seconds),
            );
        }
    }
    eprintln!(
        "{} runs in {:.1} s",
        jobs.len(),
        started.elapsed().as_secs_f64()
    );
    let rows: Vec<_> = jobs.iter().zip(&scores)
        .map(|(j, x)| serde_json::json!({"scenario": scenarios[j.0].name, "protection": j.1, "seed": j.2, "score": x.1}))
        .collect();
    if let Ok(path) = std::env::var("OUT") {
        let text: Vec<String> = rows.iter().map(|r| r.to_string()).collect();
        std::fs::write(path, text.join("\n") + "\n").expect("write results");
    }
}

fn trace(scenario: &Scenario, seed: u64) {
    let mut steps = Vec::new();
    let protection = if std::env::var("UNAIDED").is_ok() {
        Protection::Unaided
    } else if std::env::var("NO_SCALING").is_ok() {
        Protection::ForesightNoScaling
    } else {
        Protection::Foresight
    };
    let score = run(
        scenario,
        protection,
        seed,
        Settings::default(),
        Some(&mut steps),
    );
    for s in &steps {
        let (Some(d), Some(w)) = (s.decision.as_ref(), s.world) else {
            println!("{:>5.1}s learning", s.at);
            continue;
        };
        // ALL=1 also lists every option considered whenever the setting changes.
        if d.changed && std::env::var("ALL").is_ok() {
            for f in &d.futures {
                let p = f.policy;
                let early: Vec<i32> = f
                    .path
                    .iter()
                    .step_by(2)
                    .take(8)
                    .map(|p| p[1] as i32)
                    .collect();
                println!(
                    "        r{:?} l{:?} +{} cost {:.0} healthy {:.2} unanswered {:.0} {early:?}",
                    p.retry_percent,
                    p.inflight_limit,
                    p.extra_replicas,
                    f.cost,
                    f.healthy,
                    f.unanswered
                );
            }
        }
        let (nothing, active) = (&d.futures[0], &d.futures[d.active]);
        println!(
            "{:>5.1}s in {:>3} out {:>3} inside {:>3} {:?}{} r{:?} l{:?} +{} | nothing: cost {:>6.0} healthy {:.2} falls {:?} | chosen cost {:>6.0} healthy {:.2} | {:?}",
            s.at,
            s.arrivals,
            s.answered,
            s.inflight,
            d.mode,
            if d.changed { " *" } else { "" },
            d.policy.retry_percent,
            d.policy.inflight_limit,
            d.policy.extra_replicas,
            nothing.cost,
            nothing.healthy,
            nothing.collapses_at.map(|t| t as f64 / 1e6),
            active.cost,
            active.healthy,
            d.check
                .map(|c| (c.predicted as i32, c.measured as i32, c.bad))
        );
        println!(
            "        believes {}x{} slots, {:.0} ms each, {:.0} a second, patience {:.1} s, retries {} at {:.2} after {} ms",
            w.replicas,
            w.slots_per_replica,
            w.service_mean as f64 / 1e3,
            w.arrival_rate,
            w.client_timeout as f64 / 1e6,
            w.max_retries,
            w.retry_chance,
            w.backoff / MILLI
        );
    }
    println!("{score:?}");
}

/// How long one plan takes as systems grow, in the middle of an overload.
fn speed() {
    for (rate, slots) in [
        (190.0, 4),
        (1_900.0, 40),
        (1_900.0, 41),
        (19_000.0, 397),
        (60_000.0, 1_250),
    ] {
        let world = World {
            arrival_rate: rate,
            slots_per_replica: slots,
            queue_per_replica: slots * 50,
            ..normal()
        };
        let mut sim = Sim::new(world, Policy::default(), 1);
        sim.watch();
        sim.advance(4 * SECOND);
        sim.set_service_mean(4 * world.service_mean);
        sim.advance(8 * SECOND);
        let estimate = Estimate {
            world: *sim.world(),
            arrival_error: 0.1,
            service_error: 0.1,
        };
        let mut controller =
            Controller::new(Settings::default(), Controller::fixed_limits(&world), 1);
        let seen = sim.observe();
        let mut times: Vec<f64> = (0..9)
            .map(|i| {
                let started = Instant::now();
                controller.step(sim.now() + i * SECOND / 2, &estimate, &seen, 0);
                started.elapsed().as_secs_f64() * 1000.0
            })
            .collect();
        times.sort_by(f64::total_cmp);
        println!(
            "{rate:>6} requests a second, {slots} slots: {:.0} ms with {} inside",
            times[4],
            seen.inflight.len()
        );
    }
}
