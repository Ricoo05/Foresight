use foresight_engine::*;
use foresight_trials::*;

fn settings() -> Settings {
    Settings {
        worlds: 1,
        threads: 1,
        horizon: SECOND,
        ..Settings::default()
    }
}

#[test]
fn learning_does_not_change_the_workload() {
    let s = Scenario {
        name: "early flash",
        base: World {
            arrival_rate: 20.,
            ..normal()
        },
        script: vec![(1, Change::Load(4.)), (6, Change::Load(1.))],
        seconds: 20,
    };
    let mut mismatches = 0;
    for seed in 77101..77106 {
        let mut trace = vec![];
        let plain = run(&s, Protection::None, seed, settings(), None);
        let learned = run(&s, Protection::Unaided, seed, settings(), Some(&mut trace));
        println!(
            "flash seed={seed} direct={} learning={} trace={}",
            plain.arrivals,
            learned.arrivals,
            trace.len()
        );
        mismatches += usize::from(plain.arrivals != learned.arrivals || trace.len() != 40);
    }
    assert_eq!(mismatches, 0);
}

#[test]
fn zero_second_change_takes_effect_before_first_arrival() {
    let s = Scenario {
        name: "offline",
        base: normal(),
        script: vec![(0, Change::Load(0.))],
        seconds: 20,
    };
    let counts: Vec<_> = (77101..77106)
        .map(|seed| run(&s, Protection::None, seed, settings(), None).arrivals)
        .collect();
    println!("zero load at t=0, arrivals {counts:?}");
    assert_eq!(counts, vec![0; 5]);
}

#[test]
fn foresight_predicts_the_same_input_for_unavailable_extra_capacity() {
    let w = World {
        arrival_rate: 7200.,
        replicas: 3,
        slots_per_replica: 11,
        boot_time: 30 * SECOND,
        service_mean: 5 * MILLI,
        max_retries: 0,
        ..normal()
    };
    let choices = plan::candidates(&w, 0, Policy::default(), 1);
    let ps = [choices[6], choices[8]];
    assert_eq!(
        ps[0],
        Policy {
            extra_replicas: 0,
            ..ps[1]
        }
    );
    let est = Estimate {
        world: w,
        service_error: 0.,
        arrival_error: 0.,
    };
    let mut bad = 0;
    for seed in 77101..77106 {
        let f = plan::explore(
            &est,
            &Observed::default(),
            &ps,
            &Settings {
                horizon: 15 * SECOND,
                max_attempts: 4000.,
                ..settings()
            },
            seed,
        );
        println!(
            "boot after horizon seed={seed} losses={:?}",
            f.iter().map(|x| x.unanswered).collect::<Vec<_>>()
        );
        bad += usize::from(f[0].unanswered != f[1].unanswered || f[0].path != f[1].path);
    }
    assert_eq!(bad, 0);
}

#[test]
fn rate_is_not_inflated_by_rounding_each_interarrival() {
    let world = World {
        arrival_rate: 60_000.,
        replicas: 0,
        max_retries: 0,
        ..normal()
    };
    let mut bad = 0;
    for seed in 77101..77106 {
        let mut sim = Sim::new(world, Policy::default(), seed);
        sim.advance(10 * SECOND);
        println!(
            "seed={seed} expected=600000 observed={}",
            sim.totals().arrivals
        );
        bad += usize::from(sim.totals().arrivals.abs_diff(600000) > 6000);
    }
    assert_eq!(bad, 0);
}

fn pending(age: u64) -> Observed {
    Observed {
        inflight: vec![Inflight {
            age,
            attempt: 0,
            client_waiting: true,
        }],
        ..Observed::default()
    }
}

#[test]
fn exponential_residual_is_memoryless() {
    let world = World {
        arrival_rate: 0.,
        service_mean: 100 * MILLI,
        spread: Spread::Exponential,
        client_timeout: 10 * SECOND,
        max_retries: 0,
        ..normal()
    };
    let mut answered = 0;
    for seed in 77101..87101 {
        let mut s = Sim::resume(world, Policy::default(), &pending(SECOND), seed);
        s.advance(100 * MILLI);
        answered += s.totals().answered;
    }
    println!("exponential completions in one mean={answered}/10000 vs expected 6321");
    assert!(answered.abs_diff(6321) < 200);
}

#[test]
fn resumed_requests_keep_their_age_and_work() {
    let world = World {
        arrival_rate: 0.,
        service_mean: 100 * MILLI,
        spread: Spread::Fixed,
        max_retries: 0,
        ..normal()
    };
    let mut bad = 0;
    for seed in 77101..77106 {
        let mut s = Sim::resume(world, Policy::default(), &pending(40 * MILLI), seed);
        let age = s.observe().inflight[0].age;
        s.watch();
        s.advance(SECOND);
        let events = s.take_events();
        println!("resume seed={seed} age={age} events={events:?}");
        bad += usize::from(
            age != 40 * MILLI
                || !events
                    .iter()
                    .any(|(at, e)| matches!(e, Event::Answered{waited} if *waited==at+40*MILLI))
                || !events
                    .iter()
                    .any(|(_, e)| matches!(e,Event::Served{took} if *took==100*MILLI)),
        );
    }
    assert_eq!(bad, 0);
}

#[test]
fn changed_fallback_does_not_score_an_obsolete_forecast() {
    let w = normal();
    let estimate = Estimate {
        world: w,
        arrival_error: 0.,
        service_error: 0.,
    };
    let mut c = Controller::new(settings(), Controller::fixed_limits(&w), 77101);
    c.stand_down();
    c.step(0, &estimate, &Observed::default(), 0);
    c.step(11 * SECOND, &estimate, &Observed::default(), 0);
    c.set_fixed(Policy {
        inflight_limit: Some(1),
        ..Policy::default()
    });
    let d = c.step(12 * SECOND, &estimate, &Observed::default(), 20);
    println!("new fixed {:?} check {:?}", d.policy, d.check);
    assert!(d.check.is_none());
}

#[test]
fn long_silence_does_not_replace_learned_capacity_with_guess() {
    let mut e = Estimator::learning(1);
    for i in 0..200 {
        let t = i * 100 * MILLI;
        e.entered(t);
        e.left(t + 10 * MILLI, true);
        if i % 5 == 4 {
            e.estimate(t + 100 * MILLI, 1);
        }
    }
    let before = e.ordinary().unwrap();
    for t in (25..=700).step_by(5) {
        e.estimate(t * SECOND, 1);
    }
    let after = e.ordinary().unwrap();
    println!(
        "ordinary before idle {} after idle {}",
        before.capacity(1),
        after.capacity(1)
    );
    assert_eq!(before.capacity(1), after.capacity(1));
}

#[test]
fn large_per_replica_queues_do_not_wrap_to_zero() {
    let world = World {
        replicas: 2,
        slots_per_replica: 1,
        queue_per_replica: 1 << 31,
        arrival_rate: 50.,
        service_mean: SECOND,
        spread: Spread::Fixed,
        max_retries: 0,
        ..normal()
    };
    let mut bad = 0;
    for seed in 77101..77106 {
        let mut sim = Sim::new(world, Policy::default(), seed);
        sim.advance(SECOND);
        println!(
            "queue seed={seed} arrivals={} queued={} refused={}",
            sim.totals().arrivals,
            sim.queued(),
            sim.totals().refused_by_backend
        );
        bad += usize::from(sim.totals().refused_by_backend != 0);
    }
    assert_eq!(bad, 0);
}

#[test]
fn slot_products_do_not_wrap_to_zero() {
    let w = World {
        replicas: 2,
        slots_per_replica: 1 << 31,
        service_mean: SECOND,
        ..normal()
    };
    let sim = Sim::new(w, Policy::default(), 1);
    assert_eq!(w.capacity(2), 4294967296.0);
    assert_eq!(
        sim.slots(),
        usize::try_from(1_u64 << 32).unwrap_or(usize::MAX)
    );
    assert!(
        plan::candidates(&w, 0, Policy::default(), 0)
            .iter()
            .all(|p| p.inflight_limit.is_none_or(|l| l == u32::MAX))
    );
}
