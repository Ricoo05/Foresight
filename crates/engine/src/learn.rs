//! Learns how much a service can do, from outside, without being told anything.
//!
//! All that can be seen is how many requests are inside and when each one leaves.
//! If a replica can work on `k` requests at once, requests finish at a rate in
//! proportion to `min(inside, k)`. So every `k` on a ladder is tried at the same
//! time: each predicts how many requests the next half second will finish, and the ones
//! that keep predicting well are believed.

use crate::sim::{Micros, SECOND};
use std::collections::VecDeque;

const LADDER: [u32; 27] = [
    1, 2, 3, 4, 5, 6, 8, 10, 12, 16, 20, 24, 32, 40, 48, 64, 96, 128, 192, 256, 384, 512, 768,
    1024, 2048, 4096, 8192,
];
const STEPS: usize = LADDER.len();
const SLICE: Micros = SECOND / 4;
const SLICES: usize = 120;
/// Slices that are judged together.
const JUDGED: u64 = 2;
/// Old evidence fades by this much each half second in which something finished.
const FADE: f64 = 0.999;
/// What a size pays when it can only explain half a second by a change in the service,
/// and how much more it pays the larger that change would have to be. Services do
/// change, but a small change is likelier than a huge one.
const CHANGE_LOSS: f64 = 3.0;
const CHANGE_SCALE: f64 = 2.0;
/// Sizes this close to the best one are still believable. At 4, one quiet service in
/// a thousand was underrated by bad luck. At 8, a service with one slot was overrated.
const BELIEVABLE: f64 = 6.0;
/// Refusals that must be seen before a service is taken to be full at some point.
const REFUSALS: usize = 30;
/// And how many requests may have been taken in with even more inside. Each new refusal makes up
/// for a tenth of them, so this allows one for about every seven refusals.
const REGARDLESS: f64 = 1.5;

#[derive(Clone, Copy, Debug)]
struct Slice {
    start: Micros,
    /// For each size on the ladder, the request-seconds of work it implies.
    work: [f64; STEPS],
    done: f64,
}

impl Slice {
    fn new(start: Micros) -> Self {
        Self {
            start,
            work: [0.0; STEPS],
            done: 0.0,
        }
    }
}

/// What has been learned about one replica.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ability {
    /// Requests it can work on at once.
    pub slots: u32,
    /// Work in one request.
    pub service_mean: Micros,
    /// Relative error of the work.
    pub error: f64,
}

#[derive(Clone, Debug)]
pub struct Learner {
    inside: u32,
    replicas: u32,
    now: Micros,
    began: Option<Micros>,
    done: u64,
    /// The last one is being filled.
    slices: VecDeque<Slice>,
    score: [f64; STEPS],
    /// For each size, recent work and finished requests, for foretelling the
    /// next half second.
    recent: [(f64, f64); STEPS],
    /// The most requests inside one replica, slowly forgotten.
    peak: f64,
    step: usize,
    /// How many others were inside the replica at each of the last refusals.
    refused: VecDeque<u32>,
    /// Requests taken in although more were inside, slowly forgotten.
    regardless: f64,
}

impl Default for Learner {
    fn default() -> Self {
        Self {
            inside: 0,
            replicas: 1,
            now: 0,
            began: None,
            done: 0,
            slices: VecDeque::from([Slice::new(0)]),
            score: [0.0; STEPS],
            recent: [(0.0, 0.0); STEPS],
            peak: 0.0,
            step: 0,
            refused: VecDeque::new(),
            regardless: 0.0,
        }
    }
}

impl Learner {
    /// A request went in.
    pub fn entered(&mut self, now: Micros) {
        self.began.get_or_insert(now);
        self.advance(now);
        self.inside += 1;
        let each = f64::from(self.inside) / f64::from(self.replicas);
        self.peak = self.peak.max(each);
    }

    /// A request is no longer being worked on. `done` is false if it was cut short.
    pub fn left(&mut self, now: Micros, done: bool) {
        self.advance(now);
        self.inside = self.inside.saturating_sub(1);
        if done {
            self.slices.back_mut().expect("never empty").done += 1.0;
            self.done += 1;
        }
    }

    /// The service turned a request away at once, with so many others inside that replica.
    pub fn turned_away(&mut self, inside: u32) {
        self.refused.push_back(inside);
        if self.refused.len() > 50 {
            self.refused.pop_front();
        }
        self.regardless *= 0.9;
    }

    /// The service took a request in, with so many others inside that replica.
    pub fn taken_in(&mut self, inside: u32) {
        if self.fewest_refused().is_none_or(|full| inside <= full) {
            return;
        }
        // So those refusals had another reason, or the service has changed.
        self.regardless += 1.0;
        if self.regardless > REGARDLESS {
            self.refused.clear();
            self.regardless = 0.0;
        }
    }

    /// Nearly the fewest that were inside at a refusal. Most counts are too high, as
    /// others that were turned away may not have heard of it yet.
    fn fewest_refused(&self) -> Option<u32> {
        let mut inside: Vec<u32> = self.refused.iter().copied().collect();
        inside.sort_unstable();
        inside.get(inside.len() / 10).copied()
    }

    /// How many requests one replica holds, waiting ones included, before it turns the
    /// next one away. Nothing if it has not been seen to do so.
    pub fn room(&self) -> Option<u32> {
        // One that refuses while it is empty has another reason.
        self.fewest_refused()
            .filter(|&full| full > 0 && self.refused.len() >= REFUSALS)
    }

    pub fn set_replicas(&mut self, now: Micros, replicas: u32) {
        self.advance(now);
        self.replicas = replicas.max(1);
    }

    /// Completions in the most recent half-open two-second window.
    /// Do not extrapolate from a partial first second.
    pub(crate) fn recent_rate(&self) -> f64 {
        let since = self.now.saturating_sub(2 * SECOND);
        let completed: f64 = self
            .slices
            .iter()
            .rev()
            .take_while(|s| s.start >= since)
            .map(|s| s.done)
            .sum();
        completed * SECOND as f64 / self.now.saturating_sub(since).max(SECOND) as f64
    }

    /// Whether enough has been seen to say anything.
    pub fn ready(&self) -> bool {
        self.done >= 50
            && self
                .began
                .is_some_and(|b| self.now.saturating_sub(b) >= 10 * SECOND)
    }

    /// Whether a request that goes in now is likely to be worked on at once.
    pub fn has_room(&self) -> bool {
        f64::from(self.inside) < 0.7 * f64::from(LADDER[self.step]) * f64::from(self.replicas)
    }

    fn advance(&mut self, now: Micros) {
        while self.now < now {
            let end = self.slices.back().expect("never empty").start + SLICE;
            if now >= end + SLICES as u64 * SLICE && self.inside == 0 {
                // Nothing happened for longer than is remembered.
                self.slices.clear();
                self.slices.push_back(Slice::new(now / SLICE * SLICE));
                self.now = now;
                return;
            }
            let until = now.min(end);
            let span = until.saturating_sub(self.now) as f64 / SECOND as f64;
            let slice = self.slices.back_mut().expect("never empty");
            for (work, k) in slice.work.iter_mut().zip(LADDER) {
                *work += span * f64::from(self.inside.min(k.saturating_mul(self.replicas)));
            }
            self.now = self.now.max(until);
            if until == end {
                self.slices.push_back(Slice::new(end));
                if self.slices.len() > SLICES + 1 {
                    self.slices.pop_front();
                }
                if end.is_multiple_of(JUDGED * SLICE) {
                    self.judge();
                }
            }
        }
    }

    /// Work and finished requests in the closed slices `skip..skip + take`, newest first.
    fn sum(&self, step: usize, skip: usize, take: usize) -> (f64, f64) {
        self.slices
            .iter()
            .rev()
            .skip(1 + skip)
            .take(take)
            .fold((0.0, 0.0), |(w, d), s| (w + s.work[step], d + s.done))
    }

    /// See how well each size foretold the half second that just ended.
    fn judge(&mut self) {
        let (any_work, finished) = self.sum(STEPS - 1, 0, JUDGED as usize);
        if any_work > 0.0 {
            let known = self.recent[0].1 >= 8.0;
            if known {
                self.score.iter_mut().for_each(|s| *s *= FADE);
            }
            for step in 0..STEPS {
                let (work, _) = self.sum(step, 0, JUDGED as usize);
                let (past_work, past_done) = self.recent[step];
                let expected = work * past_done / past_work.max(1e-9);
                // The square root makes counts of any size equally noisy. The
                // expectation comes from a limited past, so it is noisy too.
                let miss = 2.0 * (libm::sqrt(finished + 0.375) - libm::sqrt(expected + 0.375));
                let noise = 1.0 + expected / past_done.max(1.0);
                let usual = miss * miss / (2.0 * noise);
                let ratio = libm::log((finished + 1.0) / (expected + 1.0)).abs();
                let change = CHANGE_LOSS + CHANGE_SCALE * ratio;
                if known {
                    self.score[step] -= usual.min(change);
                }
                // After a change, only the newest half second says anything.
                let keep = if known && usual > change { 0.0 } else { 0.85 };
                self.recent[step] = (past_work * keep + work, past_done * keep + finished);
            }
        }
        self.peak = f64::max(
            self.peak * FADE,
            f64::from(self.inside) / f64::from(self.replicas),
        );
        self.step = self.best();
    }

    /// Until the service has been seen to struggle, every large size explains what
    /// happened equally well. Then assume that it can do twice what it has done.
    /// Once the large sizes have been ruled out, take the likeliest.
    fn best(&self) -> usize {
        let top = self.score.iter().copied().fold(f64::MIN, f64::max);
        let tried = LADDER
            .iter()
            .position(|&k| f64::from(k) >= 2.0 * self.peak)
            .unwrap_or(STEPS - 1);
        if self.score[tried] >= top - BELIEVABLE {
            return tried;
        }
        (0..tried)
            .rev()
            .max_by(|&a, &b| self.score[a].total_cmp(&self.score[b]))
            .unwrap_or(tried)
    }

    /// Returns nothing until something has finished.
    pub fn ability(&mut self, now: Micros) -> Option<Ability> {
        self.advance(now);
        // The slice being filled counts too, so that a sudden stop shows at once.
        let current = *self.slices.back().expect("never empty");
        let sum = |slices: usize| {
            let (work, done) = self.sum(self.step, 0, slices);
            (work + current.work[self.step], done + current.done)
        };
        let (mut work, mut done) = sum(16);
        if done < 8.0 {
            (work, done) = sum(SLICES);
        }
        if done < 1.0 {
            return None;
        }
        let (short_work, short_done) = sum(4);
        let expected = short_work * done / work.max(1e-9);
        let miss = 2.0 * (libm::sqrt(short_done + 0.375) - libm::sqrt(expected + 0.375));
        if miss.abs() > 3.0 {
            // One more request at the old pace, for the case that none finished.
            (work, done) = (short_work + work / done, short_done + 1.0);
        }
        Some(Ability {
            slots: LADDER[self.step],
            service_mean: ((work / done * SECOND as f64) as Micros).max(1),
            error: (1.0 / libm::sqrt(done)).clamp(0.05, 0.5),
        })
    }
}
