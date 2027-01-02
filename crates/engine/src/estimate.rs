//! Learns what the world looks like from what a proxy can see.

use crate::learn::Learner;
use crate::sim::{MILLI, Micros, SECOND, Spread, World};
use std::collections::VecDeque;

const SLICE: Micros = SECOND / 4;
const SLICES: usize = 40;

/// The best guess at the world, with the relative error of its two main numbers.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Estimate {
    pub world: World,
    pub arrival_error: f64,
    pub service_error: f64,
}

#[derive(Clone, Debug)]
pub struct Estimator {
    /// Used for anything not seen yet.
    prior: World,
    started: Option<Micros>,
    /// Arrivals per slice. The last entry is the slice being filled.
    arrivals: VecDeque<u32>,
    slice: u64,
    service: VecDeque<(Micros, Micros)>,
    /// How each recent wait ended: when, how long it was, and whether the client
    /// gave up (true) or got its answer (false).
    waits: VecDeque<(Micros, Micros, bool)>,
    client_timeout: Micros,
    /// The work in one request by the latest estimate.
    work: Micros,
    /// What clients did after a failure: the wait before a retry, or nothing.
    outcomes: VecDeque<(Micros, Option<Micros>)>,
    /// Retry numbers seen, kept as (when, number) with larger numbers in front.
    highest: VecDeque<(Micros, u8)>,
    /// Present when nobody has said what the service can do.
    learner: Option<Learner>,
    /// What the service could do, noted every few seconds.
    usual: VecDeque<(Micros, World)>,
}

impl Estimator {
    pub fn new(prior: World) -> Self {
        Self {
            prior,
            started: None,
            arrivals: VecDeque::from([0]),
            slice: 0,
            service: VecDeque::new(),
            waits: VecDeque::new(),
            client_timeout: prior.client_timeout,
            work: prior.service_mean,
            outcomes: VecDeque::new(),
            highest: VecDeque::new(),
            learner: None,
            usual: VecDeque::new(),
        }
    }

    /// For a service nobody has described. Everything is learned by watching, and
    /// until then a typical website is assumed.
    pub fn learning(replicas: u32) -> Self {
        let typical = World {
            arrival_rate: 1.0,
            service_mean: 100 * MILLI,
            spread: Spread::LogNormal(1.0),
            replicas,
            slots_per_replica: 8,
            queue_per_replica: 100_000,
            client_timeout: 5 * SECOND,
            max_retries: 2,
            retry_chance: 0.5,
            backoff: SECOND,
            boot_time: 30 * SECOND,
            drops_abandoned: false,
        };
        Self {
            learner: Some(Learner::default()),
            ..Self::new(typical)
        }
    }

    /// Whether the service stops working on requests whose client has left. It
    /// takes an experiment to tell, so whoever can run one says so here.
    pub fn set_drops_abandoned(&mut self, drops: bool) {
        self.prior.drops_abandoned = drops;
    }

    /// A request went in. Returns whether it is likely to be worked on at once.
    pub fn entered(&mut self, now: Micros) -> bool {
        self.learner.as_mut().is_none_or(|l| {
            let room = l.has_room();
            l.entered(now);
            room
        })
    }

    /// A request is no longer being worked on. `done` is false if it was cut short.
    pub fn left(&mut self, now: Micros, done: bool) {
        if let Some(l) = &mut self.learner {
            l.left(now, done);
        }
    }

    /// The service said that it was busy, after this long and with so many others inside
    /// that replica. If it said so at once, it may have been full.
    pub fn turned_away(&mut self, inside: u32, waited: Micros) {
        if let Some(l) = self.learner.as_mut().filter(|_| waited * 2 < self.work) {
            l.turned_away(inside);
        }
    }

    /// The service worked on a request that met so many others inside that replica.
    pub fn taken_in(&mut self, inside: u32) {
        if let Some(l) = &mut self.learner {
            l.taken_in(inside);
        }
    }

    /// Whether enough is known to plan with.
    pub fn ready(&self) -> bool {
        self.learner.as_ref().is_none_or(Learner::ready)
    }

    /// While learning, intervene only if visitors are giving up in numbers
    /// and work is backing up. Reassess at every tick.
    pub fn startup_policy(
        &self,
        now: Micros,
        replicas: u32,
        seen: &crate::Observed,
    ) -> crate::Policy {
        let open = crate::Policy::default();
        let Some(learner) = self.learner.as_ref() else {
            return open;
        };
        if learner.ready() || seen.inflight.is_empty() {
            return open;
        }
        let mut total = 0;
        let mut gone = 0;
        for &(_, _, left) in self
            .waits
            .iter()
            .rev()
            .take_while(|w| now.saturating_sub(w.0) <= 2 * SECOND)
        {
            total += 1;
            gone += u32::from(left);
        }
        let Some(patience) = self.typical_patience() else {
            return open;
        };
        // An abandoned backlog can last beyond the sample window. Services
        // that cancel immediately can instead have a queue full of clients
        // close to giving up. A few early disconnects are not enough.
        let abandoned = seen.inflight.iter().filter(|a| !a.client_waiting).count();
        let backlog = abandoned >= 5 && abandoned * 2 >= seen.inflight.len();
        let waiting = seen.inflight.iter().any(|a| a.age >= patience / 2);
        if !backlog && (gone < 5 || gone * 4 < total || !waiting) {
            return open;
        }
        // Follow the fixed policy's half-patience rule with observed throughput.
        let limit = learner.recent_rate() * patience as f64 / SECOND as f64 / 2.0;
        crate::Policy {
            retry_percent: Some(20),
            inflight_limit: Some((limit as u32).max(replicas).max(1)),
            extra_replicas: 0,
        }
    }

    /// Median recent measured capacity. With five-second sampling, 120
    /// observations cover ten busy minutes. Idle time contributes no guesses.
    pub fn ordinary(&self) -> Option<World> {
        let mut seen: Vec<&World> = self.usual.iter().map(|u| &u.1).collect();
        seen.sort_by(|a, b| a.capacity(1).total_cmp(&b.capacity(1)));
        seen.get(seen.len() / 2).map(|w| **w)
    }

    fn roll(&mut self, now: Micros) {
        let slice = now / SLICE;
        if self.started.is_none() {
            self.started = Some(now);
            self.slice = slice;
        }
        // After a long silence every old slice is empty anyway.
        let steps = slice.saturating_sub(self.slice).min(SLICES as u64 + 1);
        for _ in 0..steps {
            self.arrivals.push_back(0);
        }
        while self.arrivals.len() > SLICES + 1 {
            self.arrivals.pop_front();
        }
        self.slice = self.slice.max(slice);
    }

    /// A new request, not a retry.
    pub fn arrival(&mut self, now: Micros) {
        self.roll(now);
        *self.arrivals.back_mut().expect("never empty") += 1;
    }

    /// The backend reported how long it worked on a request.
    pub fn served(&mut self, now: Micros, took: Micros) {
        self.service.push_back((now, took.max(1)));
        if self.service.len() > 4096 {
            self.service.pop_front();
        }
    }

    /// A client hung up after waiting this long.
    pub fn hung_up(&mut self, now: Micros, waited: Micros) {
        push_limited(&mut self.waits, (now, waited, true), 4096);
    }

    /// A client got its answer after waiting this long.
    pub fn answered(&mut self, now: Micros, waited: Micros) {
        push_limited(&mut self.waits, (now, waited, false), 4096);
    }

    /// A client came back `wait` after attempt number `attempt` failed.
    pub fn retried(&mut self, now: Micros, attempt: u8, wait: Micros) {
        push_limited(
            &mut self.outcomes,
            (now, Some(wait >> attempt.min(10))),
            200,
        );
        let number = attempt.saturating_add(1);
        while self.highest.back().is_some_and(|h| h.1 <= number) {
            self.highest.pop_back();
        }
        self.highest.push_back((now, number));
    }

    /// A client with tries left did not come back.
    pub fn walked_away(&mut self, now: Micros) {
        push_limited(&mut self.outcomes, (now, None), 200);
    }

    /// The most retries any client has made lately.
    pub fn max_retries(&self) -> u8 {
        self.highest.front().map_or(self.prior.max_retries, |h| h.1)
    }

    pub fn estimate(&mut self, now: Micros, replicas: u32) -> Estimate {
        self.roll(now);
        while self
            .service
            .front()
            .is_some_and(|s| s.0 + 30 * SECOND < now)
        {
            self.service.pop_front();
        }
        while self
            .highest
            .front()
            .is_some_and(|h| h.0 + 60 * SECOND < now)
        {
            self.highest.pop_front();
        }
        while self
            .outcomes
            .front()
            .is_some_and(|o| o.0 + 30 * SECOND < now)
        {
            self.outcomes.pop_front();
        }
        while self.waits.front().is_some_and(|w| w.0 + 30 * SECOND < now) {
            self.waits.pop_front();
        }
        if let Some(timeout) = self.typical_patience() {
            self.client_timeout = timeout;
        }
        let (arrival_rate, arrival_error) = self.arrival_rate(now);
        let (mut service_mean, cv, mut service_error) = self.service_time(now);
        let mut slots_per_replica = self.prior.slots_per_replica;
        let mut queue_per_replica = self.prior.queue_per_replica;
        let mut measured = false;
        if let Some(l) = &mut self.learner {
            l.set_replicas(now, replicas);
            if let Some(a) = l.ability(now) {
                (slots_per_replica, service_mean, service_error) =
                    (a.slots, a.service_mean, a.error);
                measured = true;
            } else if let Some(last) = self.ordinary() {
                // No recent completions. Keep the last measured baseline
                // without feeding a made-up observation back into it.
                slots_per_replica = last.slots_per_replica;
                service_mean = last.service_mean;
                service_error = 0.5;
            }
        }
        if let Some(room) = self.learner.as_ref().and_then(Learner::room) {
            slots_per_replica = slots_per_replica.min(room);
            queue_per_replica = room - slots_per_replica;
        }
        self.work = service_mean;
        let retried: Vec<Micros> = self.outcomes.iter().filter_map(|o| o.1).collect();
        // Four imaginary clients who behave as assumed keep early guesses sane.
        let chance = (retried.len() as f64 + 4.0 * self.prior.retry_chance)
            / (self.outcomes.len() as f64 + 4.0);
        let backoff = if retried.len() >= 5 {
            retried.iter().sum::<u64>() / retried.len() as u64
        } else {
            self.prior.backoff
        };
        let estimate = Estimate {
            world: World {
                arrival_rate,
                slots_per_replica,
                queue_per_replica,
                service_mean,
                spread: Spread::LogNormal(cv),
                replicas,
                client_timeout: self.client_timeout,
                max_retries: self.max_retries(),
                retry_chance: chance.clamp(0.0, 1.0),
                backoff,
                ..self.prior
            },
            arrival_error,
            service_error,
        };
        let due = self.usual.back().is_none_or(|u| u.0 + 5 * SECOND <= now);
        if measured && replicas > 0 && due && self.learner.as_ref().is_some_and(Learner::ready) {
            push_limited(&mut self.usual, (now, estimate.world), 120);
        }
        estimate
    }

    /// How long half of all clients are willing to wait, by the Kaplan-Meier
    /// method. Clients often leave early for reasons of their own, such as a closed
    /// tab. Those who waited longer and were answered show that most would not have.
    /// Returns nothing when too few gave up to tell.
    fn typical_patience(&self) -> Option<Micros> {
        if self.waits.iter().filter(|w| w.2).count() < 5 {
            return None;
        }
        let mut waits: Vec<(Micros, bool)> = self.waits.iter().map(|w| (w.1, !w.2)).collect();
        waits.sort_unstable();
        let mut staying = 1.0;
        for (i, &(waited, answered)) in waits.iter().enumerate() {
            if !answered {
                staying *= 1.0 - 1.0 / (waits.len() - i) as f64;
                if staying <= 0.5 {
                    return Some(waited.max(MILLI));
                }
            }
        }
        None
    }

    /// Use the long window, unless the short one shows the rate has moved.
    fn arrival_rate(&self, now: Micros) -> (f64, f64) {
        let Some(started) = self.started else {
            return (self.prior.arrival_rate, 0.25);
        };
        // Count whole slices, plus the part of the current one that has passed.
        let partial = now.saturating_sub(self.slice * SLICE);
        let window = |slices: usize| {
            let taken = slices.min(self.arrivals.len() - 1);
            let count: u32 = self.arrivals.iter().rev().take(taken + 1).sum();
            let span = (taken as u64 * SLICE + partial)
                .min(now.saturating_sub(started))
                .max(SLICE);
            (f64::from(count), span as f64 / SECOND as f64)
        };
        let (long, long_span) = window(SLICES);
        let (short, short_span) = window(6);
        let expected = long / long_span * short_span;
        let moved = (short - expected).abs() > 3.0 * libm::sqrt(expected.max(4.0));
        let (count, span) = if moved {
            (short, short_span)
        } else {
            (long, long_span)
        };
        (
            count / span,
            (1.0 / libm::sqrt(count.max(1.0))).clamp(0.05, 0.5),
        )
    }

    /// Mean, coefficient of variation and relative error of the service time.
    fn service_time(&self, now: Micros) -> (Micros, f64, f64) {
        let prior_cv = match self.prior.spread {
            Spread::Fixed => 0.0,
            Spread::Exponential => 1.0,
            Spread::LogNormal(cv) => cv,
        };
        let stats = |since: Micros| {
            let values = self.service.iter().rev().take_while(|s| s.0 + since >= now);
            let (mut n, mut sum, mut squares) = (0.0, 0.0, 0.0);
            for &(_, took) in values {
                n += 1.0;
                sum += took as f64;
                squares += took as f64 * took as f64;
            }
            let mean = sum / f64::max(n, 1.0);
            let variance = (squares / f64::max(n, 1.0) - mean * mean).max(0.0);
            (n, mean, libm::sqrt(variance))
        };
        let (mut n, mut mean, mut deviation) = stats(4 * SECOND);
        if n < 8.0 {
            (n, mean, deviation) = stats(30 * SECOND);
        }
        if n < 8.0 {
            return (self.prior.service_mean, prior_cv, 0.25);
        }
        let (short_n, short_mean, short_deviation) = stats(SECOND);
        let noise = deviation.max(0.1 * mean) / libm::sqrt(short_n.max(1.0));
        if short_n >= 8.0 && (short_mean - mean).abs() > 3.0 * noise {
            (n, mean, deviation) = (short_n, short_mean, short_deviation);
        }
        let cv = (deviation / mean).clamp(0.0, 3.0);
        (mean as Micros, cv, (cv / libm::sqrt(n)).clamp(0.05, 0.5))
    }
}

fn push_limited<T>(list: &mut VecDeque<T>, item: T, limit: usize) {
    list.push_back(item);
    if list.len() > limit {
        list.pop_front();
    }
}
