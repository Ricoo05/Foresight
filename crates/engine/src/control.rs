//! Turns plans into steady decisions, and steps aside when the plans are wrong.

use crate::estimate::Estimate;
use crate::gate::Policy;
use crate::plan::{Future, POINT, Settings, candidates, explore, restraint};
use crate::sim::{Micros, Observed, SECOND, World};
use serde::Serialize;
use std::collections::VecDeque;

/// Predictions are checked this long after they are made.
pub const CHECK_AFTER: Micros = SECOND;
/// Share of a second's requests by which a prediction may miss.
const MAX_MISS: f64 = 0.35;
const REMEMBERED: usize = 12;
const BAD_TO_STOP: usize = 7;
const GOOD_TO_RESUME: usize = 6;
/// Predictions are not held against the planner while it is still learning what
/// normal traffic looks like.
const LEARNING: Micros = 10 * SECOND;
/// Plans in a row that must agree before a limit is relaxed.
const CALM_PLANS: u32 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Steering,
    /// Predictions have been wrong too often. Fixed limits are in force.
    Fallback,
}

#[derive(Clone, Debug, Serialize)]
pub struct Decision {
    pub policy: Policy,
    pub mode: Mode,
    pub changed: bool,
    pub futures: Vec<Future>,
    /// Index in `futures` of the policy in force.
    pub active: usize,
    /// Predicted and measured answers over the last checked second.
    pub check: Option<Check>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Check {
    pub predicted: f32,
    pub measured: f32,
    pub bad: bool,
}

struct Promise {
    made: Micros,
    answered_before: u64,
    predicted: f64,
    scale: f64,
}

pub struct Controller {
    settings: Settings,
    fixed: Policy,
    active: Policy,
    mode: Mode,
    calm: u32,
    promises: VecDeque<Promise>,
    checks: VecDeque<bool>,
    first_step: Option<Micros>,
    seed: u64,
}

impl Controller {
    pub fn new(settings: Settings, fixed: Policy, seed: u64) -> Self {
        Self {
            settings,
            fixed,
            active: Policy::default(),
            mode: Mode::Steering,
            calm: 0,
            promises: VecDeque::new(),
            checks: VecDeque::new(),
            first_step: None,
            seed,
        }
    }

    /// Change what to fall back to, as more is learned.
    pub fn set_fixed(&mut self, fixed: Policy) {
        self.fixed = fixed;
        if self.mode == Mode::Fallback {
            self.active = Policy {
                extra_replicas: self.active.extra_replicas,
                ..fixed
            };
        }
    }

    pub fn active(&self) -> Policy {
        self.active
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// Fixed limits for a system of known size: a fifth of requests may be
    /// retries, and at most half a client's patience may be spent waiting.
    pub fn fixed_limits(normal: &World) -> Policy {
        let patience = normal.client_timeout as f64 / SECOND as f64;
        let limit = normal.capacity(normal.replicas) * patience * 0.5;
        // Never so low that a free slot stays empty.
        let slots = normal
            .replicas
            .saturating_mul(normal.slots_per_replica)
            .max(1);
        Policy {
            retry_percent: Some(20),
            inflight_limit: Some((limit as u32).max(slots)),
            extra_replicas: 0,
        }
    }

    /// Stop steering until predictions have proved themselves again. For use when
    /// the planner could not run at all.
    pub fn stand_down(&mut self) -> Policy {
        self.mode = Mode::Fallback;
        self.checks.clear();
        self.promises.clear();
        self.calm = 0;
        // Replicas already running stay. Taking capacity away from a system that
        // is behaving strangely is not a safe default.
        self.active = Policy {
            extra_replicas: self.active.extra_replicas,
            ..self.fixed
        };
        self.active
    }

    /// Plan from the current situation. `answered` is the running total of
    /// answered requests and is used to check earlier predictions.
    pub fn step(
        &mut self,
        now: Micros,
        estimate: &Estimate,
        seen: &Observed,
        answered: u64,
    ) -> Decision {
        let learning = now < *self.first_step.get_or_insert(now) + LEARNING;
        let check = self.check(now, answered);
        let before = self.active;
        match self.mode {
            Mode::Steering if self.checks.iter().filter(|bad| **bad).count() >= BAD_TO_STOP => {
                self.stand_down();
            }
            Mode::Fallback
                if self.checks.len() >= GOOD_TO_RESUME
                    && self
                        .checks
                        .iter()
                        .rev()
                        .take(GOOD_TO_RESUME)
                        .all(|bad| !bad) =>
            {
                self.mode = Mode::Steering;
                self.calm = 0;
            }
            _ => {}
        }
        let policies = candidates(
            &estimate.world,
            seen.extra_ready,
            self.active,
            self.settings.max_extra,
        );
        self.seed = self.seed.wrapping_add(0x1000);
        let futures = explore(estimate, seen, &policies, &self.settings, self.seed);
        if self.mode == Mode::Steering {
            self.active = self.choose(&futures, estimate);
        }
        let active = policies
            .iter()
            .position(|p| *p == self.active)
            .expect("active is a candidate");
        if self.active != before {
            // Earlier predictions assumed a setting that is no longer in force.
            self.promises.clear();
        }
        if !learning {
            self.promise(now, &futures[active], estimate, answered);
        }
        Decision {
            policy: self.active,
            mode: self.mode,
            changed: self.active != before,
            futures,
            active,
            check,
        }
    }

    fn choose(&mut self, futures: &[Future], estimate: &Estimate) -> Policy {
        let current = futures
            .iter()
            .find(|f| f.policy == self.active)
            .expect("active is a candidate");
        let best = futures
            .iter()
            .min_by(|a, b| a.cost.total_cmp(&b.cost))
            .expect("never empty");
        let seconds = self.settings.horizon as f64 / SECOND as f64;
        let margin = (0.02 * estimate.world.arrival_rate * seconds).max(5.0) as f32;
        if current.cost - best.cost > margin {
            self.calm = 0;
            return best.policy;
        }
        // Nothing is clearly better. See whether something gentler is as good.
        let gentler = futures
            .iter()
            .filter(|f| restraint(f.policy) < restraint(current.policy))
            .filter(|f| f.healthy >= 1.0 && f.cost <= current.cost + margin / 2.0)
            .min_by_key(|f| restraint(f.policy));
        let Some(gentler) = gentler else {
            self.calm = 0;
            return self.active;
        };
        self.calm += 1;
        if self.calm < CALM_PLANS {
            return self.active;
        }
        self.calm = 0;
        gentler.policy
    }

    fn promise(&mut self, now: Micros, future: &Future, estimate: &Estimate, answered: u64) {
        let points = (CHECK_AFTER / POINT) as usize;
        let per_point = POINT as f64 / SECOND as f64;
        let predicted = future
            .path
            .iter()
            .take(points)
            .map(|p| f64::from(p[1]) * per_point)
            .sum();
        self.promises.push_back(Promise {
            made: now,
            answered_before: answered,
            predicted,
            scale: (estimate.world.arrival_rate * CHECK_AFTER as f64 / SECOND as f64).max(20.0),
        });
    }

    fn check(&mut self, now: Micros, answered: u64) -> Option<Check> {
        let mut latest = None;
        while self
            .promises
            .front()
            .is_some_and(|p| p.made + CHECK_AFTER <= now)
        {
            let p = self.promises.pop_front().expect("just seen");
            let elapsed = now - p.made;
            // A very late check covers a stretch of time nobody predicted.
            if elapsed > 2 * CHECK_AFTER {
                continue;
            }
            let rate = CHECK_AFTER as f64 / elapsed as f64;
            let measured = answered.saturating_sub(p.answered_before) as f64 * rate;
            let bad = (measured - p.predicted).abs() > MAX_MISS * p.scale;
            self.checks.push_back(bad);
            if self.checks.len() > REMEMBERED {
                self.checks.pop_front();
            }
            latest = Some(Check {
                predicted: p.predicted as f32,
                measured: measured as f32,
                bad,
            });
        }
        latest
    }
}
