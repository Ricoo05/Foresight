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
