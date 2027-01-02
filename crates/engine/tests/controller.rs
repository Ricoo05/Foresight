//! The estimator, planner and controller, one at a time.

mod common;
use common::*;
use foresight_engine::plan::{candidates, explore};
use foresight_engine::*;

fn exact(world: World) -> Estimate {
    Estimate {
        world,
        arrival_error: 0.05,
        service_error: 0.05,
    }
}

fn settings(threads: usize) -> Settings {
    Settings {
        threads,
        worlds: 4,
        horizon: 10 * SECOND,
        ..Settings::default()
    }
}

/// The demo system just after a slowdown has filled its queues.
fn in_trouble(seed: u64) -> Sim {
    let mut sim = Sim::new(demo(), Policy::default(), seed);
    sim.watch();
    sim.advance(5 * SECOND);
    sim.set_service_mean(160 * MILLI);
    sim.advance(12 * SECOND);
    sim.set_service_mean(demo().service_mean);
    sim
}

#[test]
fn plans_do_not_depend_on_the_number_of_threads() {
    let sim = in_trouble(1);
    let seen = sim.observe();
    let policies = candidates(&demo(), 0, Policy::default(), 1);
    let one = explore(&exact(demo()), &seen, &policies, &settings(1), 9);
    for threads in [2, 3, 7, 64] {
        assert_eq!(
            one,
            explore(&exact(demo()), &seen, &policies, &settings(threads), 9)
        );
    }
}

#[test]
fn plans_make_sense_in_any_world() {
    let cases = std::env::var("CASES").map_or(400, |v| v.parse::<u64>().unwrap() / 5);
    let mut g = Gen(0x91a7);
    for case in 0..cases {
        let (world, active) = (random_world(&mut g), random_policy(&mut g));
        let mut sim = Sim::new(world, active, g.next());
        sim.watch();
        sim.advance(g.below(4_000) * MILLI);
        let seen = sim.observe();
        let policies = candidates(&world, seen.extra_ready, active, g.below(2) as u8);
        assert!(policies.contains(&active) && policies.contains(&Policy::default()));
        let s = Settings {
            worlds: 3,
            threads: 1,
            horizon: 4 * SECOND,
            max_attempts: 60.0,
            ..Settings::default()
        };
        for f in explore(&exact(world), &seen, &policies, &s, case) {
            assert!(
                f.cost.is_finite() && f.cost >= 0.0 && f.unanswered >= 0.0,
                "{f:?}"
            );
            assert!((0.0..=1.0).contains(&f.healthy), "{f:?}");
            assert_eq!(f.path.len(), 8);
            assert!(
                f.path
                    .iter()
                    .all(|p| p[0] <= p[1] && p[1] <= p[2] && p[0] >= 0.0),
                "{f:?}"
            );
            assert!(f.collapses_at.is_none_or(|t| t < s.horizon), "{f:?}");
        }
    }
}

#[test]
fn a_smaller_copy_gives_the_same_answer() {
    let world = World {
        arrival_rate: 1900.0,
        slots_per_replica: 40,
        queue_per_replica: 2000,
        ..demo()
    };
    // Checked while healthy and while overloaded, with slots that do and do not
    // divide evenly.
    for service in [40, 70] {
        for slots in [40, 41, 37] {
            let world = World {
                service_mean: service * MILLI,
                slots_per_replica: slots,
                ..world
            };
            for max_extra in [0, 1] {
                same_at_both_sizes(world, max_extra);
            }
        }
    }
}

fn same_at_both_sizes(world: World, max_extra: u8) {
    let mut sim = Sim::new(world, Policy::default(), 5);
    sim.watch();
    sim.advance(3 * SECOND);
    let seen = sim.observe();
    let policies = candidates(&world, 0, Policy::default(), max_extra);
    let full = Settings {
        max_attempts: f64::MAX,
        ..settings(4)
    };
    let small = Settings {
        max_attempts: 1_000.0,
        ..settings(4)
    };
    let a = explore(&exact(world), &seen, &policies, &full, 1);
    let b = explore(&exact(world), &seen, &policies, &small, 1);
    for (a, b) in a.iter().zip(&b) {
        let middle = |f: &Future| f.path.iter().map(|p| p[1]).sum::<f32>() / f.path.len() as f32;
        assert!(
            (middle(a) - middle(b)).abs() < 0.1 * world.arrival_rate as f32,
            "{:?}: {} vs {}",
            a.policy,
            middle(a),
            middle(b)
        );
    }
}

#[test]
fn doing_nothing_is_predicted_to_stay_broken_and_a_cap_to_fix_it() {
    for seed in 0..10 {
        let sim = in_trouble(seed);
        let policies = candidates(&demo(), 0, Policy::default(), 0);
        let futures = explore(
            &exact(demo()),
            &sim.observe(),
            &policies,
            &settings(4),
            seed,
        );
        assert_eq!(futures[0].healthy, 0.0, "nothing: {:?}", futures[0]);
        assert!(futures[0].collapses_at.is_some());
        let best = futures
            .iter()
            .min_by(|a, b| a.cost.total_cmp(&b.cost))
            .unwrap();
        assert!(
            best.healthy == 1.0 && best.policy != Policy::default(),
            "{best:?}"
        );
    }
}

#[test]
fn estimator_recovers_the_real_settings() {
    let truth = World {
        arrival_rate: 260.0,
        service_mean: 70 * MILLI,
        spread: Spread::LogNormal(0.8),
        client_timeout: 700 * MILLI,
        max_retries: 5,
        retry_chance: 0.6,
        backoff: 200 * MILLI,
        ..demo()
    };
    for seed in 0..10 {
        let mut sim = Sim::new(truth, Policy::default(), seed);
        sim.watch();
        let mut e = Estimator::new(demo());
        sim.advance(25 * SECOND);
        for (at, event) in sim.take_events() {
            match event {
                Event::Arrival => e.arrival(at),
                Event::Served { took } => e.served(at, took),
                Event::Entered
                | Event::Left { .. }
                | Event::TakenIn { .. }
                | Event::TurnedAway { .. } => {}
                Event::Answered { waited } => e.answered(at, waited),
                Event::HungUp { waited } => e.hung_up(at, waited),
                Event::Retried { attempt, wait } => e.retried(at, attempt, wait),
                Event::WalkedAway => e.walked_away(at),
            }
        }
        let w = e.estimate(25 * SECOND, truth.replicas).world;
        let near = |a: f64, b: f64, by: f64| (a / b - 1.0).abs() < by;
        assert!(near(w.arrival_rate, 260.0, 0.1), "{w:?}");
        assert!(near(w.service_mean as f64, 70e3, 0.15), "{w:?}");
        assert!(near(w.retry_chance, 0.6, 0.15), "{w:?}");
        assert!(near(w.backoff as f64, 200e3, 0.15), "{w:?}");
        let Spread::LogNormal(cv) = w.spread else {
            panic!("{w:?}")
        };
        assert!(near(cv, 0.8, 0.25), "{w:?}");
        assert_eq!((w.client_timeout, w.max_retries), (700 * MILLI, 5));
    }
}

#[test]
fn estimator_survives_silence_and_odd_clocks() {
    let mut g = Gen(4);
    for _ in 0..2_000 {
        let mut e = Estimator::new(demo());
        let mut now = g.below(100) * SECOND;
        for _ in 0..60 {
            // Mostly forwards, sometimes a long pause, sometimes slightly back.
            now = match g.below(12) {
                0 => now + 500 * SECOND,
                1 => now.saturating_sub(g.below(300) * MILLI),
                _ => now + g.below(400) * MILLI,
            };
            match g.below(6) {
                0 => e.arrival(now),
                1 => e.served(now, g.below(u64::from(u32::MAX))),
                2 if g.below(2) == 0 => e.answered(now, g.below(5) * SECOND),
                2 => e.hung_up(now, g.below(5) * SECOND),
                3 => e.retried(now, g.below(256) as u8, g.below(9) * SECOND),
                4 => e.walked_away(now),
                _ => {}
            }
            let x = e.estimate(now, 3);
            let w = x.world;
            assert!(w.arrival_rate.is_finite() && w.arrival_rate >= 0.0, "{w:?}");
            assert!(w.service_mean > 0 && w.client_timeout > 0, "{w:?}");
            assert!((0.0..=1.0).contains(&w.retry_chance), "{w:?}");
            assert!(
                (0.05..=0.5).contains(&x.arrival_error) && (0.05..=0.5).contains(&x.service_error)
            );
        }
    }
}

/// Drive a controller on a calm system, reporting `share` of the real answers.
fn drive(
    c: &mut Controller,
    sim: &mut Sim,
    answered: &mut u64,
    steps: u64,
    share: f64,
) -> Vec<Decision> {
    (0..steps)
        .map(|_| {
            let before = sim.totals().answered;
            sim.advance(sim.now() + SECOND / 2);
            *answered += ((sim.totals().answered - before) as f64 * share) as u64;
            let d = c.step(sim.now(), &exact(demo()), &sim.observe(), *answered);
            sim.set_policy(d.policy);
            d
        })
        .collect()
}

#[test]
fn wrong_predictions_hand_over_to_fixed_limits_and_right_ones_win_back() {
    let fixed = Controller::fixed_limits(&demo());
    let mut c = Controller::new(
        Settings {
            worlds: 2,
            ..settings(2)
        },
        fixed,
        1,
    );
    let mut sim = Sim::new(demo(), Policy::default(), 3);
    sim.watch();
    let mut answered = 0;
    let calm = drive(&mut c, &mut sim, &mut answered, 40, 1.0);
    assert!(calm.iter().all(|d| d.mode == Mode::Steering && !d.changed));
    let wrong = drive(&mut c, &mut sim, &mut answered, 12, 0.3);
    let fell = wrong
        .iter()
        .position(|d| d.mode == Mode::Fallback)
        .expect("should stand down");
    assert!(fell <= 10, "took {fell} steps");
    assert_eq!(wrong[fell].policy, fixed);
    assert!(wrong[fell].changed);
    let right = drive(&mut c, &mut sim, &mut answered, 16, 1.0);
    assert_eq!(right.last().unwrap().mode, Mode::Steering);
}

#[test]
fn standing_down_keeps_running_replicas() {
    let fixed = Controller::fixed_limits(&demo());
    let mut c = Controller::new(settings(4), fixed, 1);
    // Far more traffic than three replicas can serve.
    let world = World {
        arrival_rate: 380.0,
        ..demo()
    };
    let mut sim = Sim::new(world, Policy::default(), 3);
    sim.watch();
    for _ in 0..6 {
        sim.advance(sim.now() + SECOND / 2);
        let d = c.step(
            sim.now(),
            &exact(world),
            &sim.observe(),
            sim.totals().answered,
        );
        sim.set_policy(d.policy);
    }
    assert_eq!(c.active().extra_replicas, 1);
    assert_eq!(
        c.stand_down(),
        Policy {
            extra_replicas: 1,
            ..fixed
        }
    );
    assert_eq!(c.mode(), Mode::Fallback);
}

#[test]
fn a_late_check_is_scaled_and_a_very_late_one_is_ignored() {
    for (gap, expect_check) in [(1_000, true), (1_300, true), (1_900, true), (5_000, false)] {
        let mut c = Controller::new(settings(4), Policy::default(), 1);
        let mut sim = Sim::new(demo(), Policy::default(), 8);
        sim.watch();
        // One step to start the clock, and one after the learning period.
        c.step(0, &exact(demo()), &sim.observe(), 0);
        sim.advance(12 * SECOND);
        c.step(
            sim.now(),
            &exact(demo()),
            &sim.observe(),
            sim.totals().answered,
        );
        sim.advance(sim.now() + gap * MILLI);
        let d = c.step(
            sim.now(),
            &exact(demo()),
            &sim.observe(),
            sim.totals().answered,
        );
        assert_eq!(d.check.is_some(), expect_check, "gap {gap}");
        assert!(d.check.is_none_or(|c| !c.bad), "gap {gap}: {:?}", d.check);
    }
}

#[test]
fn estimator_forgets_clients_that_changed_their_ways() {
    let mut e = Estimator::new(demo());
    for i in 0..100 {
        e.retried(i * SECOND / 10, 6, 100 * MILLI);
    }
    assert_eq!(e.estimate(10 * SECOND, 3).world.max_retries, 7);
    for i in 100..800 {
        e.retried(i * SECOND / 10, 1, 100 * MILLI);
    }
    assert_eq!(e.estimate(80 * SECOND, 3).world.max_retries, 2);
    // With nobody retrying at all, go back to what was assumed.
    assert_eq!(
        e.estimate(200 * SECOND, 3).world.max_retries,
        demo().max_retries
    );
}

#[test]
fn a_cold_start_is_not_mistaken_for_bad_predictions() {
    let mut c = Controller::new(settings(4), Controller::fixed_limits(&demo()), 1);
    let mut sim = Sim::new(
        World {
            arrival_rate: 20.0,
            ..demo()
        },
        Policy::default(),
        8,
    );
    sim.watch();
    let mut e = Estimator::new(demo());
    for step in 1..=40 {
        sim.advance(step * SECOND / 2);
        sim.set_arrival_rate((20.0 * step as f64).min(190.0));
        for (at, event) in sim.take_events() {
            if event == Event::Arrival {
                e.arrival(at);
            }
        }
        let d = c.step(
            sim.now(),
            &e.estimate(sim.now(), 3),
            &sim.observe(),
            sim.totals().answered,
        );
        assert_eq!(
            (d.mode, d.changed),
            (Mode::Steering, false),
            "step {step}: {:?}",
            d.check
        );
    }
}

#[test]
fn clients_who_leave_early_do_not_make_everyone_look_impatient() {
    let mut e = Estimator::new(demo());
    let mut g = Gen(5);
    // A busy service whose answers take up to 300 ms, and then, all at once, a
    // crowd that leaves after a few milliseconds. Closed tabs, or a client deploy.
    for i in 0..1_000 {
        e.answered(i * 5 * MILLI, g.below(300) * MILLI);
    }
    for _ in 0..200 {
        e.hung_up(5 * SECOND, g.below(20) * MILLI);
    }
    assert_eq!(
        e.estimate(5 * SECOND, 3).world.client_timeout,
        demo().client_timeout
    );
    // Real timeouts are still learned, even among those early leavers.
    for i in 0..60 {
        e.hung_up(6 * SECOND + i, 2_500 * MILLI);
    }
    for i in 0..400 {
        e.answered(6 * SECOND + i, 400 * MILLI + g.below(2_000) * MILLI);
    }
    assert_eq!(
        e.estimate(7 * SECOND, 3).world.client_timeout,
        2_500 * MILLI
    );
    // And remembered through the quiet that follows.
    assert_eq!(
        e.estimate(90 * SECOND, 3).world.client_timeout,
        2_500 * MILLI
    );
}

#[test]
fn fixed_limits_never_shut_everyone_out() {
    let mut g = Gen(12);
    for _ in 0..20_000 {
        let w = World {
            service_mean: 1 + g.below(30 * SECOND),
            ..random_world(&mut g)
        };
        let p = Controller::fixed_limits(&w);
        assert!(
            p.inflight_limit.unwrap() >= (w.replicas * w.slots_per_replica).max(1),
            "{w:?} {p:?}"
        );
    }
}

#[test]
fn a_new_replica_always_comes_with_limits() {
    let mut g = Gen(13);
    for _ in 0..2_000 {
        let w = random_world(&mut g);
        for p in candidates(&w, 0, Policy::default(), 1) {
            let limited = p.retry_percent.is_some() && p.inflight_limit.is_some();
            assert!(p.extra_replicas == 0 || limited, "{p:?}");
        }
    }
}

/// A queue that takes some 25 seconds to clear, when plans look 10 seconds ahead.
#[test]
fn a_queue_that_outlasts_the_plan_still_makes_a_difference() {
    let world = World {
        queue_per_replica: 1_000_000,
        ..demo()
    };
    for seed in 0..10 {
        let mut sim = Sim::new(world, Policy::default(), seed);
        sim.watch();
        sim.advance(5 * SECOND);
        sim.set_service_mean(3 * SECOND);
        sim.advance(17 * SECOND);
        sim.set_service_mean(world.service_mean);
        let seen = sim.observe();
        assert!(seen.inflight.len() > 6_000, "{}", seen.inflight.len());
        let policies = candidates(&world, 0, Policy::default(), 0);
        let futures = explore(&exact(world), &seen, &policies, &settings(4), seed);
        assert!(futures.iter().all(|f| f.healthy == 0.0), "too easy");
        let limited = futures.iter().filter(|f| f.policy.inflight_limit.is_some());
        let best = limited.map(|f| f.cost).fold(f32::MAX, f32::min);
        assert!(best < 0.8 * futures[0].cost, "{best} {}", futures[0].cost);
    }
}

/// A service with 12 slots, mistaken for one with 3,072 slow ones.
const MISTAKEN: World = World {
    arrival_rate: 400.0,
    service_mean: 1_400 * MILLI,
    spread: Spread::LogNormal(0.5),
    replicas: 4,
    slots_per_replica: 768,
    queue_per_replica: 100_000,
    client_timeout: 200 * MILLI,
    max_retries: 5,
    retry_chance: 0.8,
    backoff: 250 * MILLI,
    boot_time: 6 * SECOND,
    drops_abandoned: false,
};
const TRUE_SIZE: World = World {
    service_mean: 11 * MILLI,
    slots_per_replica: 3,
    ..MISTAKEN
};

fn inside(gone: usize, waiting: usize) -> Observed {
    let request = |client_waiting| Inflight {
        age: if client_waiting { 50 } else { 1_400 } * MILLI,
        attempt: 1,
        client_waiting,
    };
    Observed {
        inflight: [vec![request(false); gone], vec![request(true); waiting]].concat(),
        ..Observed::default()
    }
}

#[test]
fn a_hopeless_queue_is_cleared_and_the_door_opens_again() {
    let mut c = Controller::new(settings(4), Controller::fixed_limits(&MISTAKEN), 1);
    let mut now = 0;
    let mut step = |world, seen: &Observed, answered| {
        now += SECOND / 2;
        c.step(now, &exact(world), seen, answered).policy
    };
    step(MISTAKEN, &inside(1_500, 36), 500);
    let shut = (0..10).position(|_| {
        step(MISTAKEN, &inside(1_500, 36), 500).inflight_limit == Some(MISTAKEN.replicas)
    });
    assert!(shut.is_some_and(|steps| steps >= 2), "{shut:?}");
    // It stays shut while the queue drains, and no longer.
    let slow = World {
        service_mean: 2 * SECOND,
        ..TRUE_SIZE
    };
    let draining = step(TRUE_SIZE, &inside(900, 4), 500);
    assert_eq!(draining.inflight_limit, Some(4));
    for _ in 0..8 {
        // Only slow ones are left, so the service still looks slow and no plan helps.
        let limit = step(slow, &inside(5, 4), 500).inflight_limit;
        assert!(limit.is_none_or(|l| l >= 12), "left at {limit:?}");
    }
    // The same again soon after, as when a service freezes twice.
    step(TRUE_SIZE, &inside(0, 5), 900);
    let again = (0..10).any(|_| step(TRUE_SIZE, &inside(600, 9), 900).inflight_limit == Some(4));
    assert!(again, "the second freeze was not noticed");
    let limit = step(slow, &inside(5, 4), 900).inflight_limit;
    assert!(limit.is_none_or(|l| l >= 12), "left at {limit:?}");
}

/// Ending it must not take away protection that is still needed.
#[test]
fn opening_the_door_keeps_the_limits_that_are_needed() {
    let busy = World {
        arrival_rate: 2_000.0,
        ..TRUE_SIZE
    };
    let mut c = Controller::new(settings(4), Controller::fixed_limits(&busy), 1);
    let steps = [(1_500, 36); 12]
        .into_iter()
        .chain([(300, 9), (100, 9), (20, 9)]);
    let mut last = Policy::default();
    for (i, (gone, waiting)) in steps.enumerate() {
        let now = (i as u64 + 1) * SECOND / 2;
        last = c.step(now, &exact(busy), &inside(gone, waiting), 0).policy;
    }
    let limit = last.inflight_limit.expect("still overloaded");
    assert!((12..500).contains(&limit), "{limit}");
}

/// Nobody is turned away for this while there are people it could still help.
#[test]
fn a_queue_of_waiting_visitors_is_not_cleared() {
    let slots = TRUE_SIZE.replicas * TRUE_SIZE.slots_per_replica;
    for (gone, waiting, answers) in [(600, 900, 0), (1_500, 36, 100), (7, 3, 0)] {
        let mut c = Controller::new(settings(4), Controller::fixed_limits(&TRUE_SIZE), 1);
        for i in 1..=20 {
            let seen = inside(gone, waiting);
            let d = c.step(i * SECOND / 2, &exact(TRUE_SIZE), &seen, i * answers);
            let limit = d.policy.inflight_limit;
            assert!(
                limit.is_none_or(|l| l >= slots),
                "{gone} {waiting}: {limit:?}"
            );
        }
    }
}
