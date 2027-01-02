//! The learner against services whose true ability is known.

use foresight_engine::draw::{Purpose, uniform};
use foresight_engine::learn::{Ability, Learner};
use foresight_engine::{Estimator, MILLI, Micros, SECOND};
use std::collections::VecDeque;

/// A queue in front of some slots, written to be obviously right.
struct Service {
    learner: Learner,
    slots: usize,
    mean: f64,
    seed: u64,
    drawn: u64,
    next: Micros,
    queue: VecDeque<()>,
    busy: Vec<Micros>,
    most_inside: usize,
}

impl Service {
    fn new(seed: u64, slots: usize, mean: f64) -> Self {
        Self {
            learner: Learner::default(),
            slots,
            mean,
            seed,
            drawn: 0,
            next: 0,
            queue: VecDeque::new(),
            busy: Vec::new(),
            most_inside: 0,
        }
    }

    fn draw(&mut self) -> f64 {
        self.drawn += 1;
        uniform(self.seed, Purpose::Service, self.drawn, 0).max(1e-9)
    }

    /// Run until `end`, offered this share of what the service could do.
    fn run(&mut self, end: Micros, load: f64) {
        loop {
            let done = self.busy.iter().copied().min().unwrap_or(Micros::MAX);
            let now = self.next.min(done);
            if now >= end {
                return;
            }
            if done <= self.next {
                let i = self.busy.iter().position(|&t| t == done).unwrap();
                self.busy.swap_remove(i);
                self.learner.left(now, true);
            } else {
                let gap = -self.draw().ln() * self.mean / (self.slots as f64 * load);
                self.next = now + (gap as Micros).max(1);
                self.queue.push_back(());
                self.learner.entered(now);
            }
            while self.busy.len() < self.slots && self.queue.pop_front().is_some() {
                // Between half and one and a half times the mean.
                let takes = self.mean * (0.5 + self.draw());
                self.busy.push(now + takes as Micros);
            }
            self.most_inside = self.most_inside.max(self.busy.len() + self.queue.len());
        }
    }

    fn ability(&mut self, now: Micros) -> Ability {
        self.learner.ability(now).expect("something finished")
    }
}

fn cases() -> u64 {
    let more = std::env::var("CASES")
        .ok()
        .and_then(|c| c.parse::<u64>().ok());
    more.map_or(60, |c| (c / 50).max(60))
}

/// A random service and its seed.
fn random(case: u64) -> Service {
    let draw = |n: u64| uniform(77 + n, Purpose::Arrival, case, 0);
    let slots = 2f64.powf(draw(0) * 6.0).round() as usize;
    let mean = MILLI as f64 * 10.0 * 20f64.powf(draw(1));
    Service::new(case, slots, mean)
}

/// How far apart two numbers are, as a factor of at least one.
fn factor(a: f64, b: f64) -> f64 {
    (a / b).max(b / a)
}

#[test]
fn a_service_that_was_once_too_busy_is_measured_well() {
    let mut off = Vec::new();
    for case in 0..cases() {
        let mut s = random(case);
        s.run(20 * SECOND, 0.6);
        s.run(30 * SECOND, 1.3);
        let a = s.ability(30 * SECOND);
        let pace = f64::from(a.slots) / a.service_mean as f64;
        let truth = s.slots as f64 / s.mean;
        let what = format!(
            "case {case}: {} slots of {:.0} µs, learned {a:?}",
            s.slots, s.mean
        );
        assert!(factor(pace, truth) < 1.35, "{what}");
        off.push(factor(f64::from(a.slots), s.slots as f64));
    }
    // The split into slots and time is harder to see than the pace they make.
    off.sort_by(f64::total_cmp);
    assert!(
        off[off.len() / 2] < 1.3,
        "typical error {}",
        off[off.len() / 2]
    );
    assert!(
        off[off.len() * 9 / 10] < 2.1,
        "nine in ten {}",
        off[off.len() * 9 / 10]
    );
}

#[test]
fn a_service_never_seen_struggling_is_not_underrated() {
    for case in 0..cases() {
        let mut s = random(case);
        s.slots = s.slots.max(4);
        s.run(30 * SECOND, 0.3);
        let a = s.ability(30 * SECOND);
        assert!(s.learner.ready());
        let inside = s.busy.len() + s.queue.len();
        assert!(
            inside > s.slots / 2 || s.learner.has_room(),
            "case {case}: {a:?}"
        );
        let seen = s.most_inside.min(s.slots) as u32;
        assert!(
            a.slots >= seen,
            "case {case}: {a:?}, but {seen} were inside"
        );
        let time = a.service_mean as f64;
        assert!(
            factor(time, s.mean) < 1.4,
            "case {case}: {a:?}, truly {:.0}",
            s.mean
        );
    }
}

#[test]
fn a_sudden_slowdown_shows_within_three_seconds() {
    for case in 0..cases() {
        let mut s = random(case);
        // Enough finished requests in three seconds to tell anything at all.
        s.slots = s.slots.max(8);
        s.mean = s.mean.min(60.0 * MILLI as f64);
        s.run(20 * SECOND, 1.1);
        s.run(30 * SECOND, 0.6);
        let before = s.ability(30 * SECOND);
        s.mean *= 4.0;
        let pace = |a: Ability| f64::from(a.slots) / a.service_mean as f64;
        // A rough idea soon, while the last good seconds still count, then a good one.
        for (at, close) in [(32, 2.0), (33, 2.0), (35, 1.8)] {
            s.run(at * SECOND, 0.6 * 4.0);
            let after = s.ability(at * SECOND);
            let slower = pace(before) / pace(after);
            assert!(
                factor(slower, 4.0) < close,
                "case {case}: {slower:.1} times slower, {before:?} then {after:?}"
            );
        }
    }
}

/// About one service in a hundred is underrated after a freeze. Ruling that out would
/// take slower learning, which costs answers in every real overload.
#[test]
fn one_short_freeze_rarely_makes_a_service_look_small() {
    // Too few services would say little about so small a share.
    let cases = cases().max(600);
    let mut fooled = Vec::new();
    for case in 0..cases {
        let mut s = random(case);
        s.slots = s.slots.max(24);
        s.mean = s.mean.min(60.0 * MILLI as f64);
        s.run(20 * SECOND, 0.4);
        // Everything inside takes a second longer, as when a disk or a lock stalls.
        s.busy.iter_mut().for_each(|t| *t += SECOND);
        s.run(24 * SECOND, 0.4);
        let after = s.ability(24 * SECOND);
        if f64::from(after.slots) < 0.6 * s.slots as f64 {
            fooled.push((case, s.slots, after));
        }
    }
    assert!(fooled.len() as u64 * 33 <= cases, "{fooled:?}");
}

#[test]
fn nothing_is_claimed_before_anything_is_known() {
    let mut learner = Learner::default();
    assert!(learner.ability(SECOND).is_none() && !learner.ready());
    for i in 0..49 {
        learner.entered(20 * SECOND + i * MILLI);
        learner.left(20 * SECOND + i * MILLI + 500, true);
    }
    learner.ability(40 * SECOND);
    assert!(!learner.ready(), "49 is not enough");
    learner.entered(40 * SECOND);
    learner.left(40 * SECOND + 500, true);
    assert!(learner.ready());
    // Fifty at once are not enough either. It takes time as well.
    let mut quick = Learner::default();
    for i in 0..60 {
        quick.entered(i * MILLI);
        quick.left(i * MILLI + 500, true);
    }
    quick.ability(9 * SECOND);
    assert!(!quick.ready());
    quick.ability(11 * SECOND);
    assert!(quick.ready());
}

/// A website is restarted soon after Foresight has come to know it. Limits for an
/// ordinary day must still be those of a site that is there.
#[test]
fn a_website_that_was_down_is_not_ordinary() {
    let mut estimator = Estimator::learning(1);
    let mut before = None;
    for i in 0..400 {
        let now = i * 50 * MILLI;
        estimator.arrival(now);
        estimator.entered(now);
        estimator.left(now + 20 * MILLI, true);
        if i % 10 == 9 {
            estimator.estimate(now + 20 * MILLI, 1);
            before = estimator.ordinary();
        }
    }
    let before = before.expect("it is known by now");
    for i in 40..100 {
        estimator.estimate(i * SECOND / 2, 0);
    }
    let after = estimator.ordinary().expect("it is still known");
    assert_eq!((before.replicas, after.replicas), (1, 1));
}

/// How many requests are inside, wandering around some level.
fn level(seed: u64, i: u64, usual: u32) -> u32 {
    let wave = uniform(seed, Purpose::Service, i, 0) + uniform(seed, Purpose::Service, i, 1);
    (f64::from(usual) * wave) as u32
}

#[test]
fn a_service_that_turns_visitors_away_when_full_shows_how_much_it_holds() {
    for holds in [1, 3, 10, 200] {
        let mut learner = Learner::default();
        for i in 0..500 {
            let inside = level(1, i, holds).min(holds);
            if inside == holds {
                // Some who were turned away just before still seem to be inside.
                let leaving = uniform(2, Purpose::Service, i, 0) * 3.0;
                learner.turned_away(inside + leaving as u32);
            } else {
                learner.taken_in(inside);
            }
        }
        assert_eq!(learner.room(), Some(holds));
        // A single count may be wrong. Several mean that it holds more now.
        learner.taken_in(holds + 1);
        assert_eq!(learner.room(), Some(holds));
        for _ in 0..3 {
            learner.taken_in(holds + 1);
        }
        assert_eq!(learner.room(), None);
    }
}

/// A limit per visitor or a fault in the site has nothing to do with how full it is.
#[test]
fn errors_at_random_do_not_look_like_a_full_service() {
    for usual in [1, 3, 10, 100] {
        for share in [0.02, 0.1, 0.3, 0.5] {
            let (mut learner, mut fooled) = (Learner::default(), 0);
            for i in 0..20_000 {
                let inside = level(2, i, usual);
                if uniform(3, Purpose::Service, i, 0) < share {
                    learner.turned_away(inside);
                } else {
                    learner.taken_in(inside);
                }
                fooled += u32::from(learner.room().is_some());
            }
            println!("{usual} inside, {share} fail: fooled {fooled} times in 20000");
            assert!(fooled < 200, "{usual} inside, {share} fail: {fooled}");
        }
    }
}
