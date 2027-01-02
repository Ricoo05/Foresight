//! Before there is enough evidence for a full plan.
use foresight_engine::Settings;
use foresight_trials::{Change, Protection, Scenario, normal, run};

#[test]
fn protect_a_cold_queue_without_restricting_healthy_starts() {
    let settings = Settings {
        threads: 1,
        ..Settings::default()
    };
    let mut cold_gain = [0_i64; 2];
    for seed in 84000..84020 {
        let mut site = Scenario {
            name: "starting up",
            base: normal(),
            seconds: 10,
            script: Vec::new(),
        };
        let compare = |s: &Scenario| {
            let plain = run(s, Protection::None, seed, settings, None);
            let protected = run(s, Protection::Unaided, seed, settings, None);
            assert_eq!(plain.arrivals, protected.arrivals);
            protected.answered as i64 - plain.answered as i64
        };
        for (i, gain) in cold_gain.iter_mut().enumerate() {
            site.base.drops_abandoned = i == 1;
            site.script.clear();
            assert_eq!(compare(&site), 0, "healthy seed {seed}");
            site.script = vec![(0, Change::Slowness(4.0)), (6, Change::Slowness(2.0))];
            *gain += compare(&site);
        }
    }
    assert!(
        cold_gain.iter().all(|&n| n > 0),
        "extra answers during learning {cold_gain:?}"
    );
}

#[test]
fn small_cold_queue_keeps_recovering_through_the_first_plan() {
    use foresight_engine::{MILLI, SECOND, Spread, World};
    let site = Scenario {
        name: "one slow worker",
        base: World {
            replicas: 1,
            slots_per_replica: 1,
            arrival_rate: 8.,
            service_mean: 75 * MILLI,
            spread: Spread::LogNormal(0.2),
            client_timeout: SECOND,
            ..normal()
        },
        seconds: 60,
        script: vec![
            (0, Change::Slowness(4.0)),
            (6, Change::Slowness(2.0)),
            (12, Change::Slowness(1.0)),
        ],
    };
    let settings = Settings {
        threads: 1,
        ..Settings::default()
    };
    let mut protected = 0;
    let mut fixed = 0;
    let mut arrivals = 0;
    for seed in 91100..91120 {
        let test = |policy| run(&site, policy, seed, settings, None);
        let (a, b) = (test(Protection::Unaided), test(Protection::Fixed));
        assert_eq!(a.arrivals, b.arrivals);
        arrivals += a.arrivals;
        protected += a.answered;
        fixed += b.answered;
    }
    println!("learned {protected}, fixed {fixed}, arrivals {arrivals}");
    assert!(protected * 10 + arrivals >= fixed * 10);
}
