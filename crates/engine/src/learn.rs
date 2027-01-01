//! Learns how much a service can do, from outside, without being told anything.
//!
//! All that can be seen is how many requests are inside and when each one leaves.
//! If a replica can work on `k` requests at once, requests finish at a rate in
//! proportion to `min(inside, k)`. So every `k` on a ladder is tried at the same
//! time: each predicts how many requests the next second will finish, and the ones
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
/// Old evidence fades by this much each second in which something finished.
const FADE: f64 = 0.998;
/// One odd second, such as the start of a slowdown, may not decide the matter.
const WORST_LOSS: f64 = 4.0;
/// Sizes this close to the best one are still believable.
const BELIEVABLE: f64 = 4.0;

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
    /// The most requests inside one replica, slowly forgotten.
    peak: f64,
    step: usize,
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
            peak: 0.0,
            step: 0,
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

    pub fn set_replicas(&mut self, now: Micros, replicas: u32) {
        self.advance(now);
        self.replicas = replicas.max(1);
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
        f64::from(self.inside) < 0.7 * f64::from(LADDER[self.step] * self.replicas)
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
                if end.is_multiple_of(SECOND) {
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

    /// See how well each size foretold the second that just ended.
    fn judge(&mut self) {
        let largest = STEPS - 1;
        let (_, before) = self.sum(largest, 4, 12);
        let (work, _) = self.sum(largest, 0, 4);
        if before >= 8.0 && work > 0.0 {
            for step in 0..STEPS {
                let (past_work, past_done) = self.sum(step, 4, 12);
                let (work, done) = self.sum(step, 0, 4);
                let expected = work * past_done / past_work.max(1e-9);
                // The square root makes counts of any size equally noisy.
                let miss = 2.0 * (libm::sqrt(done + 0.375) - libm::sqrt(expected + 0.375));
                // The expectation comes from a limited past, so it is noisy too.
                let noise = 1.0 + expected / past_done;
                self.score[step] =
                    FADE * self.score[step] - (miss * miss / (2.0 * noise)).min(WORST_LOSS);
            }
        }
        self.peak = f64::max(
            self.peak * FADE,
            f64::from(self.inside) / f64::from(self.replicas),
        );
        self.step = self.best();
    }

    /// The largest believable size, but not far beyond what has been tried.
    fn best(&self) -> usize {
        let top = self.score.iter().copied().fold(f64::MIN, f64::max);
        let tried = LADDER
            .iter()
            .position(|&k| f64::from(k) >= 2.0 * self.peak)
            .unwrap_or(STEPS - 1);
        (0..=tried)
            .rev()
            .find(|&s| self.score[s] >= top - BELIEVABLE)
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
