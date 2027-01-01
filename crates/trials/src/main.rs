//! `trials [seeds]` prints a comparison table and writes the raw scores.
//! `trials trace <scenario> [seed]` prints one Foresight run step by step.

use foresight_engine::Settings;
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
        for &p in &PROTECTIONS {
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
    let protection = if std::env::var("NO_SCALING").is_ok() {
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
        let d = s.decision.as_ref().expect("steering");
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
                .map(|c| (c.predicted as i32, c.measured as i32, c.bad)),
        );
    }
    println!("{score:?}");
}
