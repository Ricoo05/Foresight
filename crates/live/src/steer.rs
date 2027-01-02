//! Runs the planner beside the proxy, and takes over if it stops.

use crate::proxy::{Counters, Proxy};
use foresight_engine::{Controller, Decision, Micros, Mode, Policy, Settings, World};
use serde::{Deserialize, Serialize};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

const EVERY: Duration = Duration::from_millis(500);
/// Without a new plan for this long, fixed limits take over.
const PATIENCE: Duration = Duration::from_secs(2);

/// Ways to break the planner on purpose.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    #[default]
    None,
    Freeze,
    Crash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    PredictionsWrong,
    PlannerStopped,
    PlannerCrashed,
}

/// The latest plan, with what it was based on.
#[derive(Clone)]
pub struct Plan {
    pub number: u64,
    pub at: Micros,
    pub decision: Decision,
    pub world: World,
    pub counters: Counters,
    pub took: Duration,
}

struct State {
    plan: Option<Arc<Plan>>,
    last: Instant,
    stood_down: bool,
    mode: Mode,
    reason: Option<Reason>,
    fault: Fault,
}

pub struct Steering {
    state: Mutex<State>,
    fixed: Mutex<Policy>,
}

impl Steering {
    /// Without a `normal` world, no fixed limits apply until one has been learned.
    pub fn start(
        proxy: &Arc<Proxy>,
        settings: Settings,
        normal: Option<&World>,
        seed: u64,
    ) -> Arc<Self> {
        let fixed = normal.map_or(Policy::default(), Controller::fixed_limits);
        let steering = Arc::new(Self {
            state: Mutex::new(State {
                plan: None,
                last: Instant::now(),
                stood_down: false,
                mode: Mode::Steering,
                reason: None,
                fault: Fault::None,
            }),
            fixed: Mutex::new(fixed),
        });
        let controller = Controller::new(settings, fixed, seed);
        let (weak_self, weak_proxy) = (Arc::downgrade(&steering), Arc::downgrade(proxy));
        spawn("planner", move || {
            plan_forever(&weak_self, &weak_proxy, controller)
        });
        let (weak_self, weak_proxy) = (Arc::downgrade(&steering), Arc::downgrade(proxy));
        spawn("watchdog", move || watch_forever(&weak_self, &weak_proxy));
        steering
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn plan(&self) -> Option<Arc<Plan>> {
        self.state().plan.clone()
    }

    pub fn mode(&self) -> (Mode, Option<Reason>) {
        let state = self.state();
        (state.mode, state.reason)
    }

    pub fn fault(&self) -> Fault {
        self.state().fault
    }

    pub fn set_fault(&self, fault: Fault) {
        self.state().fault = fault;
    }
}

fn spawn(name: &str, work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .name(name.into())
        .spawn(work)
        .expect("start a thread");
}

fn plan_forever(steering: &Weak<Steering>, proxy: &Weak<Proxy>, mut controller: Controller) {
    let mut number = 0;
    let mut next = Instant::now() + EVERY;
    loop {
        std::thread::sleep(next.saturating_duration_since(Instant::now()));
        next = (next + EVERY).max(Instant::now());
        let (Some(steering), Some(proxy)) = (steering.upgrade(), proxy.upgrade()) else {
            return;
        };
        let fault = steering.fault();
        if fault == Fault::Freeze {
            continue;
        }
        let began = Instant::now();
        let look = proxy.look();
        if let Some(ordinary) = &look.ordinary {
            let fixed = Controller::fixed_limits(ordinary);
            *steering.fixed.lock().unwrap_or_else(|e| e.into_inner()) = fixed;
            controller.set_fixed(fixed);
        }
        if !look.ready {
            proxy.set_policy(controller.during_startup(look.startup_policy));
            steering.state().last = Instant::now();
            continue;
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            assert!(fault != Fault::Crash, "crashed on request");
            controller.step(look.now, &look.estimate, &look.seen, look.counters.answered)
        }));
        let mut state = steering.state();
        state.last = Instant::now();
        // The watchdog has already stepped in, so this plan comes too late.
        let stood_down = std::mem::take(&mut state.stood_down);
        let Ok(decision) = result else {
            state.mode = Mode::Fallback;
            state.reason = Some(Reason::PlannerCrashed);
            proxy.set_policy(controller.stand_down());
            continue;
        };
        if stood_down {
            proxy.set_policy(controller.stand_down());
            continue;
        }
        if decision.mode == Mode::Steering {
            state.reason = None;
        } else if state.mode == Mode::Steering {
            state.reason = Some(Reason::PredictionsWrong);
        }
        state.mode = decision.mode;
        proxy.set_policy(decision.policy);
        number += 1;
        state.plan = Some(Arc::new(Plan {
            number,
            at: look.now,
            decision,
            world: look.estimate.world,
            counters: look.counters,
            took: began.elapsed(),
        }));
    }
}

fn watch_forever(steering: &Weak<Steering>, proxy: &Weak<Proxy>) {
    loop {
        std::thread::sleep(Duration::from_millis(200));
        let (Some(steering), Some(proxy)) = (steering.upgrade(), proxy.upgrade()) else {
            return;
        };
        let mut state = steering.state();
        if !state.stood_down && state.last.elapsed() > PATIENCE {
            state.stood_down = true;
            state.mode = Mode::Fallback;
            state.reason = Some(Reason::PlannerStopped);
            let extra_replicas = proxy.policy().extra_replicas;
            let fixed = *steering.fixed.lock().unwrap_or_else(|e| e.into_inner());
            proxy.set_policy(Policy {
                extra_replicas,
                ..fixed
            });
        }
    }
}
