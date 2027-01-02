//! Sites that hold only so many visitors, or whose visitors hardly wait.
use foresight_engine::{MILLI, SECOND, Settings, Spread, World};
use foresight_trials::{Change, Protection, Scenario, normal, run};

/// Visitors answered with each protection over 20 runs, as shares of all who came.
fn shares<const N: usize>(site: &Scenario, seeds: u64, kinds: [Protection; N]) -> [f64; N] {
    let settings = Settings {
        horizon: 10 * SECOND,
        worlds: 4,
        threads: 1,
        ..Settings::default()
    };
    let (mut answered, mut came) = ([0; N], 0);
    for seed in seeds..seeds + 20 {
        for (sum, kind) in answered.iter_mut().zip(kinds) {
            let score = run(site, kind, seed, settings, None);
            *sum += score.answered;
            came += score.arrivals;
        }
    }
    let shares = answered.map(|a| a as f64 * N as f64 / came as f64);
    println!("{}: {shares:.3?}", site.name);
    shares
}

/// It answers at once that it is full, so nothing piles up. Limiting it or its
/// visitors' retries can only leave it idle.
#[test]
fn a_site_that_cannot_fill_up_is_left_alone() {
    for slots in [1, 2] {
        let site = Scenario {
            name: "turns visitors away when full",
            base: World {
                replicas: 1,
                slots_per_replica: slots,
                queue_per_replica: 0,
                arrival_rate: 6.0 * f64::from(slots),
                service_mean: 100 * MILLI,
                spread: Spread::LogNormal(0.5),
                client_timeout: SECOND,
                ..normal()
            },
            seconds: 50,
            script: vec![(15, Change::Load(4.0)), (25, Change::Load(1.0))],
        };
        let [plain, protected] = shares(&site, 71_000, [Protection::None, Protection::Unaided]);
        assert!(protected > plain - 0.01, "{protected} against {plain}");
    }
}

/// With a limit of one visitor per slot, each slot stands idle until the next one comes.
#[test]
fn slots_do_not_stand_idle_when_visitors_hardly_wait() {
    let site = Scenario {
        name: "visitors hardly wait",
        base: World {
            replicas: 1,
            slots_per_replica: 2,
            queue_per_replica: 50,
            arrival_rate: 12.0,
            service_mean: 100 * MILLI,
            client_timeout: 200 * MILLI,
            drops_abandoned: true,
            ..normal()
        },
        seconds: 50,
        script: vec![(15, Change::Load(2.5)), (35, Change::Load(1.0))],
    };
    let [fixed, protected] = shares(&site, 72_000, [Protection::Fixed, Protection::Unaided]);
    assert!(protected > fixed - 0.01, "{protected} against {fixed}");
}
