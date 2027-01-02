//! A discrete-event model of one overloaded service and the clients retrying it.
//!
//! Clients send requests, wait for a fixed time, give up and try again. The
//! backend is a first-in first-out queue served by a limited number of slots. It
//! keeps working on requests whose client has already left, because most real
//! servers never notice. That wasted work is what makes an overload outlive its
//! cause. A world can also describe a server that does notice and stops.
//!
//! Time is in whole microseconds and equal-time events have a fixed order, so the
//! same inputs always give the same result.

use crate::draw::{Purpose, exponential, normal, uniform};
use crate::gate::{Gate, Policy, Verdict};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

pub type Micros = u64;
pub const SECOND: Micros = 1_000_000;
pub const MILLI: Micros = 1_000;
const NEVER: Micros = Micros::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum Spread {
    /// Every request takes exactly the mean.
    Fixed,
    Exponential,
    /// Coefficient of variation (standard deviation over mean).
    LogNormal(f64),
}

/// Everything about the outside world that the policy does not control.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct World {
    /// New requests per second, not counting retries.
    pub arrival_rate: f64,
    /// Mean time a request holds a slot.
    pub service_mean: Micros,
    pub spread: Spread,
    pub replicas: u32,
    pub slots_per_replica: u32,
    /// Requests each replica will hold in its queue before refusing more.
    pub queue_per_replica: u32,
    pub client_timeout: Micros,
    pub max_retries: u8,
    /// Chance that a client tries again after a failure, if it has tries left.
    pub retry_chance: f64,
    /// Mean wait before the first retry. It doubles with each further retry.
    pub backoff: Micros,
    /// How long a new replica takes to start serving.
    pub boot_time: Micros,
    /// Whether the backend stops working on a request once its client has left.
    #[serde(default)]
    pub drops_abandoned: bool,
}

impl World {
    /// Requests per second the backend can finish at this size.
    pub fn capacity(&self, replicas: u32) -> f64 {
        f64::from(replicas) * f64::from(self.slots_per_replica) * SECOND as f64
            / self.service_mean as f64
    }

    fn service_time(&self, seed: u64, id: u64, attempt: u8) -> Micros {
        let mean = self.service_mean as f64;
        let u = || uniform(seed, Purpose::Service, id, attempt);
        let t = match self.spread {
            Spread::Fixed => mean,
            Spread::Exponential => exponential(u(), mean),
            Spread::LogNormal(cv) => {
                let variance = libm::log1p(cv * cv);
                let z = normal(u());
                mean * libm::exp(libm::sqrt(variance) * z - variance / 2.0)
            }
        };
        (t as Micros).max(1)
    }

    /// Shortest and longest wait before a given retry. Jitter is uniform between.
    pub fn backoff_range(&self, failed_attempt: u8) -> (Micros, Micros) {
        let mean = self.backoff.saturating_mul(1 << failed_attempt.min(10));
        (mean / 2, mean.saturating_add(mean / 2).max(1))
    }
}

#[derive(Clone, Copy, Debug)]
struct Attempt {
    id: u64,
    started: Micros,
    /// Time already spent in the system when resuming a snapshot.
    prior_age: Micros,
    number: u8,
    /// Time spent being served, known once a slot is taken.
    service: Micros,
    client_waiting: bool,
    at_backend: bool,
    timer_pending: bool,
}

/// Counts since the start. Every field only ever grows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    /// New requests, not counting retries.
    pub arrivals: u64,
    /// Requests answered while the client was still waiting.
    pub answered: u64,
    /// Requests whose client ran out of tries.
    pub failed: u64,
    pub attempts: u64,
    pub admitted: u64,
    pub refused_by_gate: u64,
    pub refused_by_backend: u64,
    pub timeouts: u64,
    /// Work finished for a client that had already left.
    pub wasted: u64,
    /// Admitted requests lost when a replica died.
    pub lost: u64,
    /// Admitted requests the backend dropped because their client had left.
    pub dropped: u64,
}

/// What happened in one slice of time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bucket {
    pub arrivals: u32,
    pub answered: u32,
    pub failed: u32,
    pub refused: u32,
    pub wasted: u32,
    /// Requests at the backend when the slice ended, being served or queued.
    pub inflight: u32,
}

/// What a proxy can see of a running system at one moment.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Observed {
    pub inflight: Vec<Inflight>,
    /// Recent failures whose client has not come back yet.
    pub failures: Vec<Failure>,
    pub retry_tokens: u32,
    /// Extra replicas already serving.
    pub extra_ready: u8,
    /// Time left for each extra replica that is still starting.
    pub starting: Vec<Micros>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inflight {
    pub age: Micros,
    pub attempt: u8,
    pub client_waiting: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub age: Micros,
    pub attempt: u8,
}

/// Something a proxy would notice as it happens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Arrival,
    /// The backend took a request in.
    Entered,
    /// It had room for that request, with so many others inside one replica.
    TakenIn {
        inside: u32,
    },
    /// It was full and turned the request away at once.
    TurnedAway {
        inside: u32,
    },
    /// The backend is no longer working on a request.
    Left {
        done: bool,
    },
    Served {
        took: Micros,
    },
    Answered {
        waited: Micros,
    },
    HungUp {
        waited: Micros,
    },
    Retried {
        attempt: u8,
        wait: Micros,
    },
    WalkedAway,
}

#[derive(Clone, Debug, Default)]
struct Watch {
    events: Vec<(Micros, Event)>,
    failures: VecDeque<(Micros, u64, u8)>,
}

#[derive(Clone, Debug)]
pub struct Sim {
    world: World,
    seed: u64,
    now: Micros,
    gate: Gate,
    totals: Totals,

    attempts: Vec<Attempt>,
    free: Vec<u32>,
    /// Admitted attempts waiting for a slot, oldest first.
    queue: VecDeque<u32>,
    /// Attempts holding a slot, by finish time.
    serving: BinaryHeap<Reverse<(Micros, u32)>>,
    /// Client timers. The timeout is constant, so start order is expiry order.
    timers: VecDeque<(Micros, u32)>,
    /// Clients waiting to try again: (when, id, attempt number).
    retries: BinaryHeap<Reverse<(Micros, u64, u8)>>,
    next_arrival: Micros,
    /// Sub-microsecond phase of the Poisson process.
    arrival_fraction: f64,
    next_id: u64,
    extra_ready: u8,
    starting: Vec<Micros>,

    bucket_width: Micros,
    bucket: Bucket,
    bucket_end: Micros,
    buckets: Vec<Bucket>,
    watch: Option<Watch>,
}

impl Sim {
    /// An empty system at time zero.
    pub fn new(world: World, policy: Policy, seed: u64) -> Self {
        let mut sim = Self {
            world,
            seed,
            now: 0,
            gate: Gate::new(policy),
            totals: Totals::default(),
            attempts: Vec::new(),
            free: Vec::new(),
            queue: VecDeque::new(),
            serving: BinaryHeap::new(),
            timers: VecDeque::new(),
            retries: BinaryHeap::new(),
            next_arrival: NEVER,
            arrival_fraction: 0.0,
            next_id: 0,
            extra_ready: 0,
            starting: Vec::new(),
            bucket_width: SECOND / 4,
            bucket: Bucket::default(),
            bucket_end: SECOND / 4,
            buckets: Vec::new(),
            watch: None,
        };
        sim.schedule_arrival();
        sim.scale_to(policy.extra_replicas);
        sim
    }

    /// A system already under way. Details a proxy cannot see, such as how much
    /// of a request is done, are drawn from the seed.
    pub fn resume(world: World, policy: Policy, seen: &Observed, seed: u64) -> Self {
        const SEEN_INFLIGHT: u64 = 1 << 40;
        const SEEN_FAILURE: u64 = 1 << 41;
        let mut sim = Self::new(
            world,
            Policy {
                extra_replicas: 0,
                ..policy
            },
            seed,
        );
        sim.gate = Gate::with_tokens(policy, seen.retry_tokens);
        sim.extra_ready = seen.extra_ready;
        sim.starting = seen.starting.clone();
        sim.starting.sort_unstable();
        sim.scale_to(policy.extra_replicas);

        let mut inflight = seen.inflight.clone();
        inflight.sort_by_key(|r| Reverse(r.age));
        for (i, seen) in inflight.iter().enumerate() {
            let id = SEEN_INFLIGHT + i as u64;
            let index = sim.store(Attempt {
                id,
                started: 0,
                prior_age: seen.age,
                number: seen.attempt,
                service: 0,
                client_waiting: seen.client_waiting,
                at_backend: true,
                timer_pending: seen.client_waiting,
            });
            if seen.client_waiting {
                let left = world.client_timeout.saturating_sub(seen.age);
                sim.timers.push_back((left, index));
            }
            if sim.serving.len() < sim.slots() {
                let sample = world.service_time(seed, id, seen.attempt);
                let u = uniform(seed, Purpose::Residual, id, seen.attempt);
                // Age includes any queue time, so the exact start is unknown.
                // Service can never have started before the request arrived.
                let (full, left) = match world.spread {
                    Spread::Exponential => {
                        // Memorylessness gives a fresh remaining duration.
                        let elapsed =
                            (exponential(u, world.service_mean as f64) as Micros).min(seen.age);
                        (sample.saturating_add(elapsed), sample)
                    }
                    _ => {
                        let elapsed = ((sample as f64 * u) as Micros)
                            .min(seen.age)
                            .min(sample - 1);
                        (sample, sample - elapsed)
                    }
                };
                sim.attempts[index as usize].service = full;
                sim.serving.push(Reverse((left, index)));
            } else {
                sim.queue.push_back(index);
            }
        }
        for (i, seen) in seen.failures.iter().enumerate() {
            let id = SEEN_FAILURE + i as u64;
            let (low, high) = world.backoff_range(seen.attempt);
            if seen.attempt >= world.max_retries
                || seen.age >= high
                || uniform(seed, Purpose::Retry, id, seen.attempt) >= world.retry_chance
            {
                continue;
            }
            // The client has not come back yet, so its wait is longer than this.
            let low = low.max(seen.age);
            let u = uniform(seed, Purpose::Backoff, id, seen.attempt);
            let wait = low + (u * (high - low) as f64) as Micros;
            sim.retries
                .push(Reverse((wait - seen.age, id, seen.attempt + 1)));
        }
        sim
    }

    pub fn now(&self) -> Micros {
        self.now
    }

    pub fn world(&self) -> &World {
        &self.world
    }

    pub fn policy(&self) -> Policy {
        self.gate.policy()
    }

    pub fn totals(&self) -> Totals {
        self.totals
    }

    /// Finished time slices, oldest first.
    pub fn buckets(&self) -> &[Bucket] {
        &self.buckets
    }

    pub fn inflight(&self) -> u32 {
        (self.queue.len() + self.serving.len()) as u32
    }

    pub fn queued(&self) -> u32 {
        self.queue.len() as u32
    }

    pub fn busy(&self) -> u32 {
        self.serving.len() as u32
    }

    pub fn slots(&self) -> usize {
        (self.live_replicas() as usize).saturating_mul(self.world.slots_per_replica as usize)
    }

    pub fn live_replicas(&self) -> u32 {
        self.world
            .replicas
            .saturating_add(u32::from(self.extra_ready))
    }

    /// Requests whose client is still waiting or about to try again.
    pub fn open(&self) -> u64 {
        let waiting = self.attempts.iter().filter(|a| a.client_waiting).count();
        (waiting + self.retries.len()) as u64
    }

    pub fn set_policy(&mut self, policy: Policy) {
        self.gate.set(policy);
        self.scale_to(policy.extra_replicas);
    }

    pub fn set_arrival_rate(&mut self, rate: f64) {
        let old = self.world.arrival_rate;
        self.world.arrival_rate = rate;
        if self.next_arrival == NEVER || rate <= 0.0 {
            self.schedule_arrival();
        } else {
            // Waiting times have no memory, so the remaining wait just rescales.
            let left = ((self.next_arrival - self.now) as f64 + self.arrival_fraction) * old / rate;
            self.arrival_fraction = left.fract();
            self.next_arrival = self.now.saturating_add(left as Micros);
        }
    }

    /// Affects requests that start being served from now on.
    pub fn set_service_mean(&mut self, mean: Micros) {
        self.world.service_mean = mean.max(1);
    }

    /// Change how eagerly clients retry. The timeout itself cannot change.
    pub fn set_client_retries(&mut self, max_retries: u8, chance: f64) {
        self.world.max_retries = max_retries;
        self.world.retry_chance = chance;
    }

    /// Grow or shrink the normal replica count. Shrinking is a crash: the lost
    /// replicas take their share of requests down with them.
    pub fn set_replicas(&mut self, replicas: u32) {
        let before = self.live_replicas();
        self.world.replicas = replicas;
        let after = self.live_replicas();
        if after < before {
            let lost = before - after;
            let mut dropped = Vec::new();
            let mut kept = 0u32;
            let doomed = |i: usize| (i as u32 % before) < lost;
            let mut serving = std::mem::take(&mut self.serving).into_sorted_vec();
            serving.reverse();
            for (i, entry) in serving.into_iter().enumerate() {
                if doomed(i) {
                    dropped.push(entry.0.1);
                } else {
                    kept += 1;
                    self.serving.push(entry);
                }
            }
            debug_assert_eq!(kept as usize, self.serving.len());
            let queue = std::mem::take(&mut self.queue);
            for (i, index) in queue.into_iter().enumerate() {
                if doomed(i) {
                    dropped.push(index)
                } else {
                    self.queue.push_back(index)
                }
            }
            for index in dropped {
                self.totals.lost += 1;
                self.leave_backend(index, false);
            }
        }
        self.fill_slots();
    }

    /// Start noting what a proxy would notice, for `observe` and `take_events`.
    pub fn watch(&mut self) {
        self.watch.get_or_insert_default();
    }

    /// Everything noticed since the last call.
    pub fn take_events(&mut self) -> Vec<(Micros, Event)> {
        self.watch
            .as_mut()
            .map(|w| std::mem::take(&mut w.events))
            .unwrap_or_default()
    }

    fn notice(&mut self, event: Event) {
        if let Some(watch) = &mut self.watch {
            watch.events.push((self.now, event));
        }
    }

    /// The view a proxy would have of this system right now.
    pub fn observe(&self) -> Observed {
        let mut inflight = Vec::with_capacity(self.inflight() as usize);
        for a in self.attempts.iter().filter(|a| a.at_backend) {
            let age = a.prior_age.saturating_add(self.now - a.started);
            inflight.push(Inflight {
                age,
                attempt: a.number,
                client_waiting: a.client_waiting,
            });
        }
        inflight.sort_by_key(|r| (Reverse(r.age), r.attempt, r.client_waiting));
        let failures = self.watch.iter().flat_map(|w| &w.failures);
        Observed {
            inflight,
            failures: failures
                .map(|&(at, _, attempt)| Failure {
                    age: self.now - at,
                    attempt,
                })
                .collect(),
            retry_tokens: self.gate.tokens(),
            extra_ready: self.extra_ready,
            starting: self.starting.iter().map(|t| t - self.now).collect(),
        }
    }

    /// Process every event up to and including `until`.
    pub fn advance(&mut self, until: Micros) {
        loop {
            let finish = self.serving.peek().map_or(NEVER, |e| e.0.0);
            let timer = self.timers.front().map_or(NEVER, |e| e.0);
            let ready = self.starting.first().copied().unwrap_or(NEVER);
            let retry = self.retries.peek().map_or(NEVER, |e| e.0.0);
            let next = finish
                .min(timer)
                .min(ready)
                .min(retry)
                .min(self.next_arrival);
            if next > until || next == NEVER {
                break;
            }
            self.move_clock(next);
            // An answer that arrives exactly at the deadline still counts.
            if next == finish {
                let Reverse((_, index)) = self.serving.pop().expect("peeked");
                self.leave_backend(index, true);
                self.fill_slots();
            } else if next == timer {
                self.expire_timer();
            } else if next == ready {
                self.starting.remove(0);
                self.extra_ready += 1;
                self.fill_slots();
            } else if next == retry {
                let Reverse((_, id, number)) = self.retries.pop().expect("peeked");
                self.came_back(id);
                self.send(id, number);
            } else {
                let id = self.next_id;
                self.next_id += 1;
                self.totals.arrivals += 1;
                self.bucket.arrivals += 1;
                self.notice(Event::Arrival);
                self.schedule_arrival();
                self.send(id, 0);
            }
        }
        self.move_clock(until.max(self.now));
    }

    fn move_clock(&mut self, to: Micros) {
        while to >= self.bucket_end {
            self.bucket.inflight = self.inflight();
            self.buckets.push(std::mem::take(&mut self.bucket));
            self.bucket_end += self.bucket_width;
        }
        self.now = to;
    }

    fn schedule_arrival(&mut self) {
        self.next_arrival = if self.world.arrival_rate > 0.0 {
            let u = uniform(self.seed, Purpose::Arrival, self.next_id, 0);
            // Round the event time, not every gap. Discarding the fraction
            // on every draw adds about 3% traffic at 60,000 requests/s.
            let gap =
                self.arrival_fraction + exponential(u, SECOND as f64 / self.world.arrival_rate);
            self.arrival_fraction = gap.fract();
            self.now.saturating_add(gap as Micros)
        } else {
            self.arrival_fraction = 0.0;
            NEVER
        };
    }

    fn scale_to(&mut self, wanted: u8) {
        let mut have = self.extra_ready as usize + self.starting.len();
        while have < wanted as usize {
            self.starting.push(self.now + self.world.boot_time);
            have += 1;
        }
        while have > wanted as usize {
            // Cancel a replica that is still starting before removing a live one.
            // A live one finishes the requests it is serving.
            if self.starting.pop().is_none() {
                self.extra_ready -= 1;
            }
            have -= 1;
        }
    }

    fn store(&mut self, attempt: Attempt) -> u32 {
        if let Some(index) = self.free.pop() {
            self.attempts[index as usize] = attempt;
            index
        } else {
            self.attempts.push(attempt);
            (self.attempts.len() - 1) as u32
        }
    }

    fn release(&mut self, index: u32) {
        let a = &self.attempts[index as usize];
        if !a.at_backend && !a.timer_pending {
            debug_assert!(!a.client_waiting);
            self.free.push(index);
        }
    }

    fn send(&mut self, id: u64, number: u8) {
        self.totals.attempts += 1;
        let inflight = self.inflight();
        if self.gate.admit(number > 0, inflight) != Verdict::Admit {
            self.totals.refused_by_gate += 1;
            self.bucket.refused += 1;
            return self.client_failed(id, number);
        }
        self.totals.admitted += 1;
        let inside = inflight / self.live_replicas().max(1);
        let has_slot = self.serving.len() < self.slots();
        let room = self
            .live_replicas()
            .saturating_mul(self.world.queue_per_replica);
        if !has_slot && self.queued() >= room {
            self.totals.refused_by_backend += 1;
            self.bucket.refused += 1;
            self.notice(Event::Entered);
            self.notice(Event::Left { done: false });
            // With no replica up, there is nothing that could be full.
            if self.live_replicas() > 0 {
                self.notice(Event::TurnedAway { inside });
            }
            return self.client_failed(id, number);
        }
        let index = self.store(Attempt {
            id,
            started: self.now,
            prior_age: 0,
            number,
            service: 0,
            client_waiting: true,
            at_backend: true,
            timer_pending: true,
        });
        self.timers
            .push_back((self.now + self.world.client_timeout, index));
        self.queue.push_back(index);
        self.notice(Event::Entered);
        self.notice(Event::TakenIn { inside });
        self.fill_slots();
    }

    fn fill_slots(&mut self) {
        while self.serving.len() < self.slots() {
            let Some(index) = self.queue.pop_front() else {
                break;
            };
            let a = &mut self.attempts[index as usize];
            let time = self.world.service_time(self.seed, a.id, a.number);
            a.service = time;
            self.serving.push(Reverse((self.now + time, index)));
        }
    }

    fn leave_backend(&mut self, index: u32, finished: bool) {
        let a = &mut self.attempts[index as usize];
        a.at_backend = false;
        let was_waiting = std::mem::take(&mut a.client_waiting);
        let (id, number, took) = (a.id, a.number, a.service);
        let waited = a.prior_age.saturating_add(self.now - a.started);
        self.notice(Event::Left { done: finished });
        if finished {
            self.notice(Event::Served { took });
        }
        match (finished, was_waiting) {
            (true, true) => {
                self.totals.answered += 1;
                self.bucket.answered += 1;
                self.notice(Event::Answered { waited });
            }
            (true, false) => {
                self.totals.wasted += 1;
                self.bucket.wasted += 1;
            }
            (false, true) => self.client_failed(id, number),
            (false, false) => {}
        }
        self.release(index);
    }

    fn expire_timer(&mut self) {
        let (_, index) = self.timers.pop_front().expect("peeked");
        let a = &mut self.attempts[index as usize];
        a.timer_pending = false;
        if std::mem::take(&mut a.client_waiting) {
            let (id, number) = (a.id, a.number);
            self.totals.timeouts += 1;
            self.notice(Event::HungUp {
                waited: self.world.client_timeout,
            });
            self.client_failed(id, number);
            if self.world.drops_abandoned {
                return self.drop_work(index);
            }
        }
        self.release(index);
    }

    /// Forget a request whose client has left, and give its place to the next.
    fn drop_work(&mut self, index: u32) {
        // Clients leave in the order they came, so it is near the front.
        if let Some(i) = self.queue.iter().position(|&q| q == index) {
            self.queue.remove(i);
        } else {
            self.serving.retain(|e| e.0.1 != index);
        }
        self.totals.dropped += 1;
        self.leave_backend(index, false);
        self.fill_slots();
    }

    fn client_failed(&mut self, id: u64, number: u8) {
        if let Some(watch) = &mut self.watch {
            watch.failures.push_back((self.now, id, number));
            while watch
                .failures
                .front()
                .is_some_and(|f| f.0 + 5 * SECOND < self.now)
            {
                watch.failures.pop_front();
            }
        }
        let has_tries = number < self.world.max_retries;
        if has_tries && uniform(self.seed, Purpose::Retry, id, number) < self.world.retry_chance {
            let (low, high) = self.world.backoff_range(number);
            let u = uniform(self.seed, Purpose::Backoff, id, number);
            let wait = low + (u * (high - low) as f64) as Micros;
            self.retries
                .push(Reverse((self.now + wait, id, number + 1)));
        } else {
            self.totals.failed += 1;
            self.bucket.failed += 1;
            if has_tries {
                self.notice(Event::WalkedAway);
            }
        }
    }

    fn came_back(&mut self, id: u64) {
        if let Some(watch) = &mut self.watch
            && let Some(i) = watch.failures.iter().position(|f| f.1 == id)
        {
            let (at, _, attempt) = watch.failures.remove(i).expect("just found");
            self.notice(Event::Retried {
                attempt,
                wait: self.now - at,
            });
        }
    }
}
