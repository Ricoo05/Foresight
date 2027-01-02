//! A second simulator, written for clarity instead of speed. It keeps one record
//! per client and scans everything for the next event. The engine must agree with
//! it exactly, because both draw the same random numbers for the same request.

mod common;
use common::*;
use foresight_engine::draw::{Purpose, exponential, normal, uniform};
use foresight_engine::*;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Place {
    Nowhere,
    Queue(u64),
    Slot(Micros),
}

struct Try {
    id: u64,
    number: u8,
    deadline: Micros,
    order: u64,
    client_here: bool,
    place: Place,
}

struct Slow {
    w: World,
    p: Policy,
    seed: u64,
    now: Micros,
    tries: Vec<Try>,
    comebacks: Vec<(Micros, u64, u8)>,
    replicas_ready: Vec<Micros>,
    arrival: Option<Micros>,
    arrival_time: f64,
    next_id: u64,
    order: u64,
    tokens: u32,
    t: Totals,
}

impl Slow {
    fn new(w: World, p: Policy, seed: u64) -> Self {
        let mut s = Slow {
            w,
            p,
            seed,
            now: 0,
            tries: vec![],
            comebacks: vec![],
            replicas_ready: vec![],
            arrival: None,
            arrival_time: 0.0,
            next_id: 0,
            order: 0,
            tokens: if p.retry_percent == Some(0) { 0 } else { 1000 },
            t: Totals::default(),
        };
        s.plan_arrival();
        s.scale();
        s
    }
    fn plan_arrival(&mut self) {
        self.arrival = (self.w.arrival_rate > 0.0).then(|| {
            let u = uniform(self.seed, Purpose::Arrival, self.next_id, 0);
            // Accumulate absolute arrival times independently of the fast clock.
            self.arrival_time += exponential(u, 1e6 / self.w.arrival_rate);
            self.arrival_time as u64
        });
    }
    fn change_rate(&mut self, rate: f64) {
        let old = std::mem::replace(&mut self.w.arrival_rate, rate);
        // Keep the remaining fraction of the draw on an absolute clock.
        // After a pause the next draw starts at the current time.
        if rate > 0.0 && self.arrival.is_some() {
            let now = self.now as f64;
            self.arrival_time = now + (self.arrival_time - now) * old / rate;
            self.arrival = Some(self.arrival_time as Micros);
        } else {
            self.arrival_time = self.now as f64;
            self.plan_arrival();
        }
    }
    fn scale(&mut self) {
        // Latest to be ready goes first, which also cancels starting ones first.
        while self.replicas_ready.len() > self.p.extra_replicas as usize {
            self.replicas_ready.pop();
        }
        while self.replicas_ready.len() < self.p.extra_replicas as usize {
            self.replicas_ready.push(self.now + self.w.boot_time);
        }
    }
    fn live(&self, ready_events_done: bool) -> u32 {
        let up = |t: &&Micros| {
            if ready_events_done {
                **t <= self.now
            } else {
                **t < self.now
            }
        };
        self.w.replicas + self.replicas_ready.iter().filter(up).count() as u32
    }
    fn count(&self, f: impl Fn(&Place) -> bool) -> usize {
        self.tries.iter().filter(|t| f(&t.place)).count()
    }
    fn serve(&mut self, ready_done: bool) {
        while self.count(|p| matches!(p, Place::Slot(_)))
            < (self.live(ready_done) * self.w.slots_per_replica) as usize
        {
            let first = self
                .tries
                .iter_mut()
                .filter(|t| matches!(t.place, Place::Queue(_)));
            let Some(t) = first.min_by_key(|t| match t.place {
                Place::Queue(o) => o,
                _ => 0,
            }) else {
                return;
            };
            let m = self.w.service_mean as f64;
            let u = uniform(self.seed, Purpose::Service, t.id, t.number);
            let time = match self.w.spread {
                Spread::Fixed => m,
                Spread::Exponential => exponential(u, m),
                Spread::LogNormal(cv) => {
                    let v = libm::log1p(cv * cv);
                    m * libm::exp(libm::sqrt(v) * normal(u) - v / 2.0)
                }
            };
            t.place = Place::Slot(self.now + (time as u64).max(1));
        }
    }
    fn failed(&mut self, id: u64, number: u8) {
        if number >= self.w.max_retries
            || uniform(self.seed, Purpose::Retry, id, number) >= self.w.retry_chance
        {
            self.t.failed += 1;
            return;
        }
        let mean = self.w.backoff * 2u64.pow(number as u32);
        let (low, high) = (mean / 2, (mean + mean / 2).max(1));
        let wait =
            low + (uniform(self.seed, Purpose::Backoff, id, number) * (high - low) as f64) as u64;
        self.comebacks.push((self.now + wait, id, number + 1));
    }
    fn arrive(&mut self, id: u64, number: u8) {
        self.t.attempts += 1;
        let inside = self.count(|p| *p != Place::Nowhere);
        let retry = number > 0;
        if !retry {
            self.tokens = (self.tokens + self.p.retry_percent.map_or(100, |p| p as u32)).min(1000);
        }
        let full = self.p.inflight_limit.is_some_and(|l| inside >= l as usize);
        let broke = retry && self.p.retry_percent.is_some() && self.tokens < 100;
        if full || broke {
            self.t.refused_by_gate += 1;
            return self.failed(id, number);
        }
        if retry && self.p.retry_percent.is_some() {
            self.tokens -= 100;
        }
        self.t.admitted += 1;
        let serving = self.count(|p| matches!(p, Place::Slot(_)));
        let live = self.live(true);
        let slots = (live * self.w.slots_per_replica) as usize;
        if serving >= slots && inside - serving >= (live * self.w.queue_per_replica) as usize {
            self.t.refused_by_backend += 1;
            return self.failed(id, number);
        }
        self.order += 1;
        self.tries.push(Try {
            id,
            number,
            deadline: self.now + self.w.client_timeout,
            order: self.order,
            client_here: true,
            place: Place::Queue(self.order),
        });
        self.serve(true);
    }
    fn run(&mut self, until: Micros) {
        loop {
            let finish = self
                .tries
                .iter()
                .enumerate()
                .filter_map(|(i, t)| match t.place {
                    Place::Slot(at) => Some((at, i)),
                    _ => None,
                })
                .min_by_key(|&(at, _)| at);
            let timer = self
                .tries
                .iter()
                .enumerate()
                .filter(|(_, t)| t.client_here)
                .map(|(i, t)| (t.deadline, t.order, i))
                .min();
            let ready = self
                .replicas_ready
                .iter()
                .copied()
                .filter(|&t| t > self.now)
                .min();
            let back = self.comebacks.iter().copied().min();
            let options = [
                finish.map(|f| (f.0, 0)),
                timer.map(|t| (t.0, 1)),
                ready.map(|t| (t, 2)),
                back.map(|b| (b.0, 3)),
                self.arrival.map(|t| (t, 4)),
            ];
            let Some((at, kind)) = options.into_iter().flatten().min() else {
                break;
            };
            if at > until {
                break;
            }
            self.now = at;
            match kind {
                0 => {
                    let t = &mut self.tries[finish.unwrap().1];
                    t.place = Place::Nowhere;
                    if t.client_here {
                        self.t.answered += 1
                    } else {
                        self.t.wasted += 1
                    }
                    t.client_here = false;
                    // A replica due at this same instant is not serving yet.
                    self.serve(ready.is_none_or(|r| r != at));
                }
                1 => {
                    let t = &mut self.tries[timer.unwrap().2];
                    t.client_here = false;
                    let (id, number) = (t.id, t.number);
                    self.t.timeouts += 1;
                    self.failed(id, number);
                    if self.w.drops_abandoned {
                        self.tries[timer.unwrap().2].place = Place::Nowhere;
                        self.t.dropped += 1;
                        self.serve(ready.is_none_or(|r| r != at));
                    }
                }
                2 => self.serve(true),
                3 => {
                    let b = back.unwrap();
                    self.comebacks.retain(|c| *c != b);
                    self.arrive(b.1, b.2);
                }
                _ => {
                    let id = self.next_id;
                    self.next_id += 1;
                    self.t.arrivals += 1;
                    self.plan_arrival();
                    self.arrive(id, 0);
                }
            }
            self.tries
                .retain(|t| t.client_here || t.place != Place::Nowhere);
        }
        self.now = until;
    }
}

#[test]
fn engine_matches_the_slow_simulator_exactly() {
    compare(false);
}

#[test]
fn changing_rates_match_the_slow_simulator_exactly() {
    compare(true);
}

fn compare(vary_rate: bool) {
    let cases = std::env::var("CASES").map_or(3_000, |v| v.parse().unwrap());
    let mut g = Gen(0x5eed);
    for case in 0..cases {
        let mut w = random_world(&mut g);
        // With an instant boot the slow version cannot tell "due now" from "done".
        w.boot_time = w.boot_time.max(1);
        let p = random_policy(&mut g);
        let seed = g.next();
        let (mut fast, mut slow) = (Sim::new(w, p, seed), Slow::new(w, p, seed));
        let mut at = 0;
        for step in 0..4 {
            at += g.below(1500) * MILLI + 1;
            fast.advance(at);
            slow.run(at);
            let busy = slow.count(|p| matches!(p, Place::Slot(_))) as u32;
            let queued = slow.count(|p| matches!(p, Place::Queue(_))) as u32;
            assert_eq!(
                fast.totals(),
                slow.t,
                "case {case} step {step} {w:?} {p:?} seed {seed}"
            );
            assert_eq!(
                (fast.busy(), fast.queued()),
                (busy, queued),
                "case {case} step {step}"
            );
            if g.below(2) == 0 {
                let p = random_policy(&mut g);
                fast.set_policy(p);
                slow.p = p;
                if p.retry_percent == Some(0) {
                    slow.tokens = 0
                }
                slow.scale();
            }
            if g.below(3) == 0 {
                let mean = g.pick(&[2, 40, 120]) * MILLI;
                fast.set_service_mean(mean);
                slow.w.service_mean = mean;
            }
            if vary_rate && g.below(3) == 0 {
                let rate = g.pick(&[0.0, 20.0, 300.0]) * g.range(0.5, 1.5);
                fast.set_arrival_rate(rate);
                slow.change_rate(rate);
            }
        }
    }
}
