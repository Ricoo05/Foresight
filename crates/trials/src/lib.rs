//! A simulated service with a controller attached. In unaided trials the
//! estimator still knows whether abandoned jobs are dropped. Simulation
//! events distinguish retries from new arrivals without guessing.

use foresight_engine::*;
use serde::{Deserialize, Serialize};

/// The demo system, in the state its operator believes to be normal.
pub fn normal() -> World {
    World {
        arrival_rate: 190.0,
        service_mean: 40 * MILLI,
        spread: Spread::LogNormal(0.5),
        replicas: 3,
        slots_per_replica: 4,
        queue_per_replica: 200,
        client_timeout: SECOND,
        max_retries: 3,
        retry_chance: 1.0,
        backoff: 100 * MILLI,
        boot_time: 6 * SECOND,
        drops_abandoned: false,
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Change {
    /// Multiplies the normal arrival rate.
    Load(f64),
    /// Multiplies the normal service time.
    Slowness(f64),
    Replicas(u32),
    Retries(u8),
}

#[derive(Clone, Debug)]
pub struct Scenario {
    pub name: &'static str,
    /// The system before anything happens to it.
    pub base: World,
    /// What happens and when, in seconds.
    pub script: Vec<(u64, Change)>,
    pub seconds: u64,
}

pub fn scenarios() -> Vec<Scenario> {
    use Change::*;
    let s = |name, script: &[(u64, Change)]| Scenario {
        name,
        base: normal(),
        script: script.to_vec(),
        seconds: 90,
    };
    vec![
        s("steady", &[]),
        s(
            "short slowdown",
            &[(20, Slowness(4.0)), (28, Slowness(1.0))],
        ),
        s("long slowdown", &[(20, Slowness(2.5)), (65, Slowness(1.0))]),
        s("traffic spike", &[(20, Load(2.2)), (32, Load(1.0))]),
        s("lasting growth", &[(20, Load(1.9))]),
        s("replica dies", &[(20, Replicas(2)), (60, Replicas(3))]),
        s(
            "eager clients",
            &[(10, Retries(5)), (20, Slowness(4.0)), (26, Slowness(1.0))],
        ),
        s(
            "repeated blips",
            &[
                (20, Slowness(4.0)),
                (24, Slowness(1.0)),
                (40, Slowness(4.0)),
                (44, Slowness(1.0)),
                (60, Slowness(4.0)),
                (64, Slowness(1.0)),
            ],
        ),
    ]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Protection {
    None,
    Fixed,
    /// A retry budget and a limit that shrinks on timeouts and grows when full,
    /// the self-adjusting kind found in common libraries.
    Adaptive,
    Foresight,
    /// Foresight without the ability to add replicas.
    ForesightNoScaling,
    /// The same, but told nothing about the service, as when put before a website.
    Unaided,
}

pub const PROTECTIONS: [Protection; 6] = [
    Protection::None,
    Protection::Fixed,
    Protection::Adaptive,
    Protection::Foresight,
    Protection::ForesightNoScaling,
    Protection::Unaided,
];

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Score {
    pub arrivals: u64,
    pub answered: u64,
    /// Requests answered over the last 15 seconds, as a share of arrivals.
    pub final_share: f64,
    pub extra_replica_seconds: f64,
    pub policy_changes: u32,
    pub fallback_seconds: f64,
}

/// One line of a trace, for looking at a run in detail.
#[derive(Clone, Debug)]
pub struct Step {
    pub at: f64,
    pub answered: u64,
    pub arrivals: u64,
    pub inflight: u32,
    pub decision: Option<Decision>,
    /// What the planner believed.
    pub world: Option<World>,
}

pub fn run(
    scenario: &Scenario,
    protection: Protection,
    seed: u64,
    settings: Settings,
    mut trace: Option<&mut Vec<Step>>,
) -> Score {
    const TICK: Micros = SECOND / 2;
    let base = scenario.base;
    let fixed = Controller::fixed_limits(&base);
    let unaided = protection == Protection::Unaided;
    let start = if matches!(protection, Protection::Fixed | Protection::Adaptive) {
        fixed
    } else {
        Policy::default()
    };
    let steers = matches!(
        protection,
        Protection::Foresight | Protection::ForesightNoScaling | Protection::Unaided
    );
    let settings = Settings {
        max_extra: if unaided || protection == Protection::ForesightNoScaling {
            0
        } else {
            settings.max_extra
        },
        ..settings
    };
    let mut sim = Sim::new(base, start, seed);
    sim.watch();
    let mut estimator = if unaided {
        Estimator::learning(base.replicas)
    } else {
        Estimator::new(base)
    };
    estimator.set_drops_abandoned(base.drops_abandoned);
    let mut controller = Controller::new(settings, fixed, seed ^ 0xabcd);
    let mut script = scenario.script.iter().peekable();
    let (mut extra, mut changes, mut fallback) = (0.0, 0, 0.0);
    let mut late = Totals::default();
    for tick in 1..=scenario.seconds * 2 {
        let now = tick * TICK;
        // Apply changes at the start of the interval, even on the first tick
        // and while the controller is still gathering evidence.
        while let Some(&&(_, change)) = script.peek().filter(|s| s.0 <= (tick - 1) / 2) {
            script.next();
            match change {
                Change::Load(x) => sim.set_arrival_rate(base.arrival_rate * x),
                Change::Slowness(x) => {
                    sim.set_service_mean((base.service_mean as f64 * x) as Micros)
                }
                Change::Replicas(n) => sim.set_replicas(n),
                Change::Retries(n) => sim.set_client_retries(n, base.retry_chance),
            }
        }
        let before = sim.totals();
        sim.advance(now);
        for (at, event) in sim.take_events() {
            match event {
                Event::Arrival => estimator.arrival(at),
                Event::Entered => {
                    estimator.entered(at);
                }
                Event::Left { done } => estimator.left(at, done),
                Event::TakenIn { inside } => estimator.taken_in(inside),
                Event::TurnedAway { inside } => estimator.turned_away(inside, 0),
                // Only a service that reports its own times reveals this one.
                Event::Served { took } if !unaided => estimator.served(at, took),
                Event::Served { .. } => {}
                Event::Answered { waited } => estimator.answered(at, waited),
                Event::HungUp { waited } => estimator.hung_up(at, waited),
                Event::Retried { attempt, wait } => estimator.retried(at, attempt, wait),
                Event::WalkedAway => estimator.walked_away(at),
            }
        }
        let mut decision = None;
        let mut world = None;
        if steers {
            let estimate = estimator.estimate(now, sim.world().replicas);
            if let Some(usual) = estimator.ordinary() {
                controller.set_fixed(Controller::fixed_limits(&usual));
            }
            if estimator.ready() {
                world = Some(estimate.world);
                let d = controller.step(now, &estimate, &sim.observe(), sim.totals().answered);
                sim.set_policy(d.policy);
                changes += u32::from(d.changed);
                fallback += f64::from(u8::from(d.mode == Mode::Fallback)) / 2.0;
                decision = Some(d);
            } else {
                let provisional =
                    estimator.startup_policy(now, estimate.world.replicas, &sim.observe());
                let provisional = controller.during_startup(provisional);
                changes += u32::from(sim.policy() != provisional);
                sim.set_policy(provisional);
            }
        }
        if protection == Protection::Adaptive {
            let policy = sim.policy();
            let limit = policy.inflight_limit.expect("always limited");
            let slots = base.replicas.saturating_mul(base.slots_per_replica);
            let timed_out = sim.totals().timeouts > before.timeouts;
            let limit = if timed_out {
                ((u64::from(limit) * 7 / 10) as u32).max(slots)
            } else if u64::from(sim.inflight()) * 10 >= u64::from(limit) * 8 {
                limit.saturating_add((limit / 10).max(1))
            } else {
                limit
            };
            sim.set_policy(Policy {
                inflight_limit: Some(limit),
                ..policy
            });
        }
        extra += f64::from(sim.policy().extra_replicas) / 2.0;
        if let Some(trace) = trace.as_deref_mut() {
            let t = sim.totals();
            trace.push(Step {
                at: now as f64 / SECOND as f64,
                answered: t.answered - before.answered,
                arrivals: t.arrivals - before.arrivals,
                inflight: sim.inflight(),
                decision,
                world,
            });
        }
        if tick == scenario.seconds.saturating_sub(15) * 2 {
            late = sim.totals();
        }
    }
    let t = sim.totals();
    Score {
        arrivals: t.arrivals,
        answered: t.answered,
        final_share: (t.answered - late.answered) as f64
            / (t.arrivals - late.arrivals).max(1) as f64,
        extra_replica_seconds: extra,
        policy_changes: changes,
        fallback_seconds: fallback,
    }
}
