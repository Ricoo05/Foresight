//! Facts that must hold for every world, and results from queueing theory.

mod common;
use common::*;
use foresight_engine::*;

fn check_books(sim: &Sim, context: &str) {
    let t = sim.totals();
    assert_eq!(
        t.arrivals,
        t.answered + t.failed + sim.open(),
        "requests {context}"
    );
    assert_eq!(
        t.attempts,
        t.admitted + t.refused_by_gate,
        "attempts {context}"
    );
    let left = t.answered + t.wasted + t.lost + t.dropped + t.refused_by_backend;
    assert_eq!(
        t.admitted,
        left + u64::from(sim.inflight()),
        "admitted {context}"
    );
}

#[test]
fn nothing_is_lost_or_invented_in_any_world() {
    let cases = std::env::var("CASES").map_or(20_000, |v| v.parse().unwrap());
    let mut g = Gen(0xb00c);
    for case in 0..cases {
        let (w, p, seed) = (random_world(&mut g), random_policy(&mut g), g.next());
        let mut sim = Sim::new(w, p, seed);
        sim.watch();
        let mut at = 0;
        let mut before = sim.totals();
        for step in 0..6 {
            at += g.below(2_000) * MILLI;
            sim.advance(at);
            let context = format!("case {case} step {step} seed {seed} {w:?} {p:?}");
            check_books(&sim, &context);
            let after = sim.totals();
            assert!(after.answered >= before.answered && after.attempts >= before.attempts);
            before = after;
            if let Some(limit) = p.inflight_limit
                && step == 0
            {
                assert!(sim.inflight() <= limit, "{context}");
            }
            match g.below(7) {
                0 => sim.set_policy(random_policy(&mut g)),
                1 => sim.set_replicas(g.below(6) as u32),
                2 => sim.set_arrival_rate(g.range(0.0, 500.0)),
                3 => sim.set_arrival_rate(0.0),
                4 => sim.set_service_mean(g.below(200_000)),
                5 => sim.set_client_retries(g.below(6) as u8, g.range(0.0, 1.0)),
                _ => {
                    // Whatever a proxy sees must be a valid place to resume from.
                    let seen = sim.observe();
                    assert_eq!(seen.inflight.len() as u32, sim.inflight());
                    let mut copy = Sim::resume(*sim.world(), sim.policy(), &seen, seed);
                    let start = copy.open() + copy.totals().failed;
                    assert_eq!(copy.inflight(), sim.inflight(), "{context}");
                    copy.advance(3 * SECOND);
                    let t = copy.totals();
                    assert_eq!(
                        t.arrivals + start,
                        t.answered + t.failed + copy.open(),
                        "{context}"
                    );
                }
            }
            check_books(&sim, &format!("after change, {context}"));
        }
    }
}

#[test]
fn a_backend_that_notices_departures_wastes_nothing() {
    let mut g = Gen(0xd20b);
    let (mut dropped, mut wasted) = (0, 0);
    for _ in 0..2_000 {
        let (mut w, p, seed) = (random_world(&mut g), random_policy(&mut g), g.next());
        w.drops_abandoned = true;
        let mut sim = Sim::new(w, p, seed);
        sim.advance(8 * SECOND);
        assert_eq!(sim.totals().wasted, 0, "{w:?} {p:?} seed {seed}");
        assert_eq!(sim.totals().dropped, sim.totals().timeouts);
        dropped += sim.totals().dropped;
        w.drops_abandoned = false;
        let mut sim = Sim::new(w, p, seed);
        sim.advance(8 * SECOND);
        assert_eq!(sim.totals().dropped, 0);
        wasted += sim.totals().wasted;
    }
    assert!(dropped > 10_000 && wasted > 10_000, "{dropped} {wasted}");
}

#[test]
fn same_seed_same_result_and_stopping_changes_nothing() {
    let mut g = Gen(77);
    for _ in 0..2_000 {
        let (w, p, seed) = (random_world(&mut g), random_policy(&mut g), g.next());
        let mut whole = Sim::new(w, p, seed);
        whole.advance(8 * SECOND);
        let mut pieces = Sim::new(w, p, seed);
        let mut at = 0;
        while at < 8 * SECOND {
            at = (at + 1 + g.below(900_000)).min(8 * SECOND);
            pieces.advance(at);
            pieces = pieces.clone();
        }
        assert_eq!(whole.totals(), pieces.totals());
        assert_eq!(whole.buckets(), pieces.buckets());
        assert_eq!(whole.observe(), pieces.observe());
    }
}

#[test]
fn buckets_add_up_to_the_totals() {
    let mut g = Gen(99);
    for _ in 0..2_000 {
        let mut sim = Sim::new(random_world(&mut g), random_policy(&mut g), g.next());
        sim.advance(10 * SECOND);
        let t = sim.totals();
        assert_eq!(sim.buckets().len(), 40);
        let sum =
            |f: fn(&Bucket) -> u32| sim.buckets().iter().map(|b| u64::from(f(b))).sum::<u64>();
        // An event at exactly ten seconds falls in the next, unfinished slice.
        assert!(t.arrivals - sum(|b| b.arrivals) <= 1);
        assert!(t.answered - sum(|b| b.answered) <= 24);
        assert!(t.wasted - sum(|b| b.wasted) <= 24);
    }
}

/// A plain queue: endless patience, no retries, no limits.
fn queue(rate: f64, service: Micros, servers: u32, spread: Spread) -> World {
    World {
        arrival_rate: rate,
        service_mean: service,
        spread,
        replicas: 1,
        slots_per_replica: servers,
        queue_per_replica: u32::MAX / 2,
        client_timeout: 1 << 50,
        max_retries: 0,
        retry_chance: 0.0,
        backoff: 0,
        boot_time: SECOND,
        drops_abandoned: false,
    }
}

/// Average requests in the system, sampled often, after a warm-up.
fn mean_inflight(w: World, seconds: u64) -> f64 {
    let mut sum = 0.0;
    let seeds = 6;
    for seed in 0..seeds {
        let mut sim = Sim::new(w, Policy::default(), seed);
        sim.advance(200 * SECOND);
        let samples = seconds * 20;
        let mut total = 0u64;
        for i in 1..=samples {
            sim.advance(200 * SECOND + i * SECOND / 20);
            total += u64::from(sim.inflight());
        }
        sum += total as f64 / samples as f64;
    }
    sum / seeds as f64
}

#[test]
fn single_server_queue_matches_theory() {
    for load in [0.3, 0.6, 0.8] {
        let l = mean_inflight(
            queue(100.0 * load, 10 * MILLI, 1, Spread::Exponential),
            6_000,
        );
        let theory = load / (1.0 - load);
        assert!(
            (l / theory - 1.0).abs() < 0.04,
            "load {load}: {l} vs {theory}"
        );
    }
}

#[test]
fn many_server_queue_matches_erlang_c() {
    let (servers, service) = (12u32, 40 * MILLI);
    for load in [0.5, 0.8, 0.9] {
        let a = load * f64::from(servers);
        let mut term = 1.0;
        let mut sum = 0.0;
        for k in 0..servers {
            sum += term;
            term *= a / f64::from(k + 1);
        }
        let wait = term / (1.0 - load) / (sum + term / (1.0 - load));
        let theory = a + wait * load / (1.0 - load);
        let w = queue(load * 300.0, service, servers, Spread::Exponential);
        let l = mean_inflight(w, 6_000);
        assert!(
            (l / theory - 1.0).abs() < 0.03,
            "load {load}: {l} vs {theory}"
        );
    }
}

#[test]
fn service_spread_matches_pollaczek_khinchine() {
    for (spread, cv2) in [
        (Spread::Fixed, 0.0),
        (Spread::LogNormal(0.5), 0.25),
        (Spread::LogNormal(1.5), 2.25),
    ] {
        let load = 0.7;
        let theory = load + load * load * (1.0 + cv2) / (2.0 * (1.0 - load));
        let l = mean_inflight(queue(70.0, 10 * MILLI, 1, spread), 8_000);
        assert!(
            (l / theory - 1.0).abs() < 0.05,
            "{spread:?}: {l} vs {theory}"
        );
    }
}

#[test]
fn a_short_slowdown_causes_a_lasting_outage() {
    // The behaviour this project is about. Load is well under capacity before and
    // after, yet only the system with retries fails to come back.
    let answered_late = |w: World, policy: Policy| {
        let mut sim = Sim::new(w, policy, 4);
        sim.advance(20 * SECOND);
        sim.set_service_mean(w.service_mean * 4);
        sim.advance(28 * SECOND);
        sim.set_service_mean(w.service_mean);
        sim.advance(90 * SECOND);
        let before = sim.totals();
        sim.advance(120 * SECOND);
        let after = sim.totals();
        (after.answered - before.answered) as f64 / (after.arrivals - before.arrivals) as f64
    };
    let stuck = answered_late(demo(), Policy::default());
    let patient = answered_late(
        World {
            max_retries: 0,
            ..demo()
        },
        Policy::default(),
    );
    let capped = answered_late(
        demo(),
        Policy {
            retry_percent: Some(10),
            ..Policy::default()
        },
    );
    println!("stuck {stuck:.3} no-retry {patient:.3} capped {capped:.3}");
    assert!(stuck < 0.2, "{stuck}");
    assert!(patient > 0.99, "{patient}");
    assert!(capped > 0.99, "{capped}");
}

#[test]
fn changing_the_arrival_rate_takes_effect_at_once() {
    for (from, to) in [(5.0, 500.0), (500.0, 5.0), (0.0, 200.0), (200.0, 0.0)] {
        let mut arrived = 0;
        for seed in 0..40 {
            let w = World {
                service_mean: 1,
                arrival_rate: from,
                ..demo()
            };
            let mut sim = Sim::new(w, Policy::default(), seed);
            sim.advance(3 * SECOND);
            let before = sim.totals().arrivals;
            sim.set_arrival_rate(to);
            sim.advance(3 * SECOND + SECOND / 2);
            arrived += sim.totals().arrivals - before;
        }
        let expected = to * 20.0;
        assert!(
            (arrived as f64 - expected).abs() <= 4.0 * f64::sqrt(expected),
            "{from} to {to}: {arrived}"
        );
    }
}

#[test]
fn resuming_keeps_order_and_patience() {
    let w = World {
        arrival_rate: 0.0,
        service_mean: 100 * MILLI,
        spread: Spread::Fixed,
        replicas: 1,
        slots_per_replica: 1,
        max_retries: 0,
        ..demo()
    };
    let seen = |ages: &[u64]| Observed {
        inflight: ages
            .iter()
            .map(|&a| Inflight {
                age: a * MILLI,
                attempt: 0,
                client_waiting: true,
            })
            .collect(),
        ..Observed::default()
    };
    // Listed out of order on purpose. The oldest is being served. The next has
    // 70 ms of patience left but needs at least 100 ms, so it must time out.
    for seed in 0..50 {
        let mut sim = Sim::resume(w, Policy::default(), &seen(&[100, 930, 960]), seed);
        sim.advance(SECOND);
        let t = sim.totals();
        assert_eq!(t.answered + t.failed, 3);
        assert!(t.failed >= 1 && t.answered >= 1, "{t:?}");
        assert_eq!(t.wasted, t.failed);
    }

    // Nine queued behind one slot finish in age order, 100 ms apart. Only the
    // oldest would time out if they had been served newest first.
    let ages: Vec<u64> = (0..9).map(|i| 50 * i).collect();
    let mut sim = Sim::resume(w, Policy::default(), &seen(&ages), 3);
    sim.advance(2 * SECOND);
    let t = sim.totals();
    // The k-th oldest finishes by 100(k+1) ms and has 600 + 50k ms left.
    assert_eq!(t.answered, 9, "{t:?}");
}

#[test]
fn resumed_runs_predict_the_original() {
    // From many points along a messy run, compare what the resumed copies expect
    // for the next two seconds with what the original then does.
    let (mut predicted, mut real, mut off) = (0.0, 0.0, 0.0);
    let mut n = 0.0;
    for seed in 0..12 {
        let mut truth = Sim::new(
            demo(),
            Policy {
                retry_percent: Some(20),
                ..Policy::default()
            },
            seed,
        );
        truth.watch();
        for step in 1..60u64 {
            truth.advance(step * SECOND / 2);
            if step == 10 {
                truth.set_service_mean(120 * MILLI)
            }
            if step == 20 {
                truth.set_service_mean(40 * MILLI)
            }
            let seen = truth.observe();
            let mut guess = 0.0;
            for s in 0..8 {
                let mut copy = Sim::resume(*truth.world(), truth.policy(), &seen, 1000 + s);
                copy.advance(2 * SECOND);
                guess += copy.totals().answered as f64 / 8.0;
            }
            let mut next = truth.clone();
            next.advance(truth.now() + 2 * SECOND);
            let actual = (next.totals().answered - truth.totals().answered) as f64;
            predicted += guess;
            real += actual;
            off += (guess - actual).abs();
            n += 1.0;
        }
    }
    println!(
        "mean {:.1} vs {:.1}, typical miss {:.1}",
        predicted / n,
        real / n,
        off / n
    );
    assert!(
        (predicted / real - 1.0).abs() < 0.03,
        "biased: {predicted} vs {real}"
    );
    assert!(off / real < 0.08, "typical miss {}", off / real);
}
