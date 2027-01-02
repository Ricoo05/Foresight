//! Tries each possible action in simulated futures and picks one.

use crate::draw::{Purpose, normal, uniform};
use crate::estimate::Estimate;
use crate::gate::Policy;
use crate::sim::{Bucket, Micros, Observed, SECOND, Sim, World};
use serde::Serialize;

/// Width of one point on a future's path.
pub const POINT: Micros = SECOND / 2;
const BUCKETS_PER_POINT: usize = 2;

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// How far ahead to look.
    pub horizon: Micros,
    /// Different plausible worlds to try each action in.
    pub worlds: usize,
    pub threads: usize,
    /// Most extra replicas Foresight may start. Zero turns scaling off.
    pub max_extra: u8,
    /// What one second of an extra replica costs, in unanswered requests.
    pub replica_cost: f64,
    /// Most simulated requests in flight to copy. Larger backlogs are sampled.
    pub max_attempts: f64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            horizon: 15 * SECOND,
            worlds: 8,
            threads: 4,
            max_extra: 1,
            replica_cost: 2.0,
            max_attempts: 4_000.0,
        }
    }
}

/// One action and what the simulations say it leads to.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Future {
    pub policy: Policy,
    /// Answers per second at each point: low, middle and high across worlds.
    pub path: Vec<[f32; 3]>,
    /// Share of worlds in which the system ends up working properly.
    pub healthy: f32,
    /// When answers fall below half of what is possible and stay there.
    pub collapses_at: Option<Micros>,
    /// Requests that get no answer, averaged over worlds.
    pub unanswered: f32,
    pub cost: f32,
}

/// The actions worth trying from here. The first is always to do nothing.
pub fn candidates(world: &World, extra_now: u8, active: Policy, max_extra: u8) -> Vec<Policy> {
    let capacity = world.capacity(world.replicas.saturating_add(u32::from(extra_now)));
    let patience = world.client_timeout as f64 / SECOND as f64;
    let slots = world
        .replicas
        .saturating_mul(world.slots_per_replica)
        .max(1);
    // By Little's law this many requests inside means this share of a client's
    // patience is spent waiting. Steps of 25% stop the limit from twitching.
    let limit = |share: f64| {
        let steps =
            libm::round(libm::log(f64::max(capacity * patience * share, 1.0)) / libm::log(1.25));
        Some((libm::pow(1.25, steps) as u32).max(slots))
    };
    let (loose, tight) = (limit(0.6), limit(0.3));
    let p = |retry_percent, inflight_limit, extra_replicas| Policy {
        retry_percent,
        inflight_limit,
        extra_replicas,
    };
    let mut list = vec![
        p(None, None, 0),
        p(Some(20), None, 0),
        p(Some(10), None, 0),
        p(Some(0), None, 0),
        p(None, loose, 0),
        p(None, tight, 0),
        p(Some(10), loose, 0),
        p(Some(10), tight, 0),
    ];
    // When clients wait for little longer than the work takes, the tight limit is down to
    // the slots, and each slot stands idle until its next client comes. Letting one more
    // wait for each may be better or worse, depending on the service.
    let waiting = Some(slots.saturating_mul(2));
    if tight == Some(slots) && waiting != loose {
        list.push(p(None, waiting, 0));
        list.push(p(Some(10), waiting, 0));
    }
    if max_extra > 0 {
        // A replica takes seconds to start, so it always comes with limits that
        // protect the system until then. They cost nothing if they are not hit.
        list.push(p(Some(10), loose, 1));
        list.push(p(Some(10), tight, 1));
    }
    if !list.contains(&active) {
        list.push(active);
    }
    list
}

/// How much an action interferes. Used to break ties and to decide what counts
/// as letting go.
pub fn restraint(p: Policy) -> u32 {
    let retries = p
        .retry_percent
        .map_or(0, |percent| 1 + (100 - u32::from(percent)) / 10);
    retries + 12 * u32::from(p.inflight_limit.is_some()) + 30 * u32::from(p.extra_replicas)
}

/// A plausible version of the estimate. World 0 is the estimate itself; the rest
/// spread evenly over the likely errors.
fn vary(estimate: &Estimate, index: usize, count: usize) -> World {
    let mut world = estimate.world;
    if index > 0 {
        let share = |step: usize| ((index * step) % count) as f64 / count as f64;
        let nudge = uniform(0, Purpose::Ensemble, index as u64, 0) / count as f64;
        let z = |share: f64| normal((share + nudge).clamp(0.02, 0.98));
        world.arrival_rate *= libm::exp(z(share(1)) * estimate.arrival_error);
        let slower = libm::exp(z(share(3)) * estimate.service_error);
        world.service_mean = ((world.service_mean as f64 * slower) as Micros).max(1);
    }
    world
}

/// A copy of the situation at a fraction of the size, with the same ratios of
/// load, capacity and waiting time.
fn shrink(
    world: &mut World,
    seen: &Observed,
    policy: &mut Policy,
    scales: bool,
    settings: &Settings,
) -> (Observed, f64) {
    let tries = 1.0 + f64::from(world.max_retries) * world.retry_chance;
    let work = seen.inflight.len() as f64
        + world.arrival_rate * tries * settings.horizon as f64 / SECOND as f64 / 10.0;
    let want = (work / settings.max_attempts).ceil().max(1.0) as u32;
    if !scales && seen.extra_ready == 0 && seen.starting.is_empty() && world.replicas > 1 {
        // All replicas share one queue here, so they can count as one large one.
        world.slots_per_replica = world.slots_per_replica.saturating_mul(world.replicas);
        world.queue_per_replica = world.queue_per_replica.saturating_mul(world.replicas);
        world.replicas = 1;
    }
    let slots = world.slots_per_replica;
    // Keep a few slots, or rounding would spoil the copy. An even split is exact
    // and can go further.
    let even = (1..=want.min(slots))
        .rev()
        .find(|f| slots.is_multiple_of(*f));
    let factor = even.unwrap_or(1).max(want.min(slots / 8));
    if factor == 1 {
        return (seen.clone(), 1.0);
    }
    let step = factor as usize;
    let fewer = (f64::from(slots) / f64::from(factor)).round().max(1.0);
    // Make up for the rounding, so that capacity shrinks by exactly the factor.
    let correction = fewer * f64::from(factor) / f64::from(slots);
    world.service_mean = ((world.service_mean as f64 * correction) as Micros).max(1);
    world.arrival_rate /= f64::from(factor);
    world.slots_per_replica = fewer as u32;
    world.queue_per_replica /= factor;
    policy.inflight_limit = policy.inflight_limit.map(|l| l.div_ceil(factor));
    let mut inflight = seen.inflight.clone();
    inflight.sort_by_key(|r| std::cmp::Reverse(r.age));
    let small = Observed {
        inflight: inflight.into_iter().step_by(step).collect(),
        failures: seen.failures.iter().copied().step_by(step).collect(),
        ..seen.clone()
    };
    (small, f64::from(factor))
}

struct Outcome {
    points: Vec<f32>,
    healthy: bool,
    collapses_at: Option<Micros>,
    unanswered: f64,
    arrivals: f64,
    /// Seconds of work still inside at the end.
    backlog: f64,
}

fn judge(sim: &Sim, open_at_start: u64, scale: f64) -> Outcome {
    let world = sim.world();
    let capacity = world.capacity(world.replicas) / 1e6;
    let points: Vec<Bucket> = sim
        .buckets()
        .as_chunks::<BUCKETS_PER_POINT>()
        .0
        .iter()
        .map(|c| Bucket {
            arrivals: c.iter().map(|b| b.arrivals).sum(),
            answered: c.iter().map(|b| b.answered).sum(),
            ..Bucket::default()
        })
        .collect();
    let possible = |part: &[Bucket]| {
        let arrivals: u32 = part.iter().map(|b| b.arrivals).sum();
        f64::from(arrivals).min(capacity * (part.len() as u64 * POINT) as f64)
    };
    let answered = |part: &[Bucket]| f64::from(part.iter().map(|b| b.answered).sum::<u32>());
    let works = |part: &[Bucket], share: f64| answered(part) + 2.0 >= share * possible(part);
    let tail = &points[points.len().saturating_sub(8)..];
    let healthy = works(tail, 0.85);
    // Walk back from the end to find where the final bad stretch began.
    let bad = points
        .windows(2)
        .rev()
        .take_while(|w| !works(w, 0.5))
        .count();
    let collapses_at = (bad >= 4).then(|| (points.len() - 1 - bad) as u64 * POINT);
    let t = sim.totals();
    Outcome {
        healthy,
        collapses_at,
        unanswered: (t.arrivals + open_at_start).saturating_sub(t.answered) as f64 * scale,
        arrivals: t.arrivals as f64 * scale,
        backlog: f64::from(sim.inflight()) / world.capacity(sim.live_replicas().max(1)),
        points: points
            .iter()
            .map(|b| (f64::from(b.answered) * scale * (SECOND / POINT) as f64) as f32)
            .collect(),
    }
}

/// Simulate every policy in every plausible world. The result does not depend on
/// the number of threads.
pub fn explore(
    estimate: &Estimate,
    seen: &Observed,
    policies: &[Policy],
    settings: &Settings,
    seed: u64,
) -> Vec<Future> {
    let worlds = settings.worlds.max(1);
    let jobs: Vec<(usize, usize)> = (0..policies.len())
        .flat_map(|p| (0..worlds).map(move |w| (p, w)))
        .collect();
    // Give every policy the same sample and units within a world. Merging
    // replicas for only some actions changes their input and rounding.
    let scales = policies.iter().any(|p| p.extra_replicas > 0);
    let run = |&(p, w): &(usize, usize)| {
        let mut world = vary(estimate, w, worlds);
        let mut policy = policies[p];
        let (seen, scale) = shrink(&mut world, seen, &mut policy, scales, settings);
        let mut sim = Sim::resume(world, policy, &seen, seed.wrapping_add(w as u64));
        let open = sim.open();
        sim.advance(settings.horizon);
        judge(&sim, open, scale)
    };
    let threads = settings.threads.clamp(1, jobs.len().max(1));
    let mut outcomes: Vec<(usize, Outcome)> = if threads == 1 {
        jobs.iter()
            .enumerate()
            .map(|(i, job)| (i, run(job)))
            .collect()
    } else {
        let (jobs, run) = (&jobs, &run);
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..threads)
                .map(|t| {
                    scope.spawn(move || {
                        let mine = (t..jobs.len()).step_by(threads);
                        mine.map(|i| (i, run(&jobs[i]))).collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|w| w.join().expect("simulation panicked"))
                .collect()
        })
    };
    outcomes.sort_by_key(|o| o.0);
    let outcomes: Vec<Outcome> = outcomes.into_iter().map(|o| o.1).collect();
    policies
        .iter()
        .zip(outcomes.chunks(worlds))
        .map(|(&policy, outcomes)| summarise(policy, outcomes, settings))
        .collect()
}

fn summarise(policy: Policy, outcomes: &[Outcome], settings: &Settings) -> Future {
    let n = outcomes.len() as f64;
    let mean = |f: &dyn Fn(&Outcome) -> f64| outcomes.iter().map(f).sum::<f64>() / n;
    let unanswered = mean(&|o| o.unanswered);
    let worst = outcomes.iter().map(|o| o.unanswered).fold(0.0, f64::max);
    let stuck = mean(&|o| f64::from(u8::from(!o.healthy)));
    let arrivals = mean(&|o| o.arrivals);
    let left = mean(&|o| if o.healthy { 0.0 } else { o.backlog });
    let seconds = settings.horizon as f64 / SECOND as f64;
    // Requests lost, leaning towards the worst case; a charge for ending the
    // horizon still broken, since that loss continues, and for the time it then takes
    // to clear the backlog; the price of hardware. Without the charge for the backlog,
    // all plans look alike when none can clear it within the horizon.
    let cost = unanswered
        + 0.5 * (worst - unanswered)
        + 0.5 * stuck * arrivals
        + 0.5 * left * arrivals / seconds
        + f64::from(policy.extra_replicas) * settings.replica_cost * seconds
        + 0.001 * f64::from(restraint(policy));
    let length = outcomes.iter().map(|o| o.points.len()).min().unwrap_or(0);
    let path = (0..length)
        .map(|i| {
            let mut v: Vec<f32> = outcomes.iter().map(|o| o.points[i]).collect();
            v.sort_by(f32::total_cmp);
            let last = v.len() - 1;
            [v[last / 8], v[v.len() / 2], v[last - last / 8]]
        })
        .collect();
    let mut falls: Vec<Micros> = outcomes.iter().filter_map(|o| o.collapses_at).collect();
    falls.sort_unstable();
    Future {
        policy,
        path,
        healthy: (1.0 - stuck) as f32,
        collapses_at: (falls.len() * 2 >= outcomes.len()).then(|| falls[falls.len() / 2]),
        unanswered: unanswered as f32,
        cost: cost as f32,
    }
}
