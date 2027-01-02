use std::collections::VecDeque;
use std::time::{Duration, Instant};

// Simulated round trip times in the local model, in milliseconds.
pub const RTT: [[u64; 3]; 3] = [[6, 38, 76], [38, 6, 50], [76, 50, 6]];
const SECOND: Duration = Duration::from_secs(1);
const RAMP: Duration = Duration::from_secs(4);
// Four workers at 110 ms each. Keep two requests/s in reserve.
const CAPACITY: usize = 34;
const SPARE: usize = 12;

#[derive(Default)]
struct Region {
    up: bool,
    changed: Option<Instant>,
    arrivals: VecDeque<(Instant, usize)>,
}

impl Region {
    fn allowance(&self, now: Instant, limit: usize) -> usize {
        match self.changed {
            Some(at) if now - at < RAMP => {
                ((now - at).as_millis() * limit as u128 / RAMP.as_millis()) as usize
            }
            _ => limit,
        }
    }
}

#[derive(Default)]
pub struct Router {
    regions: [Region; 3],
    started: bool,
}

impl Router {
    pub fn observe(&mut self, site: usize, up: bool, now: Instant) {
        let region = &mut self.regions[site];
        if up != region.up {
            region.up = up;
            region.changed = self.started.then_some(now);
        }
        self.started |= self.regions.iter().all(|r| r.up);
    }

    pub fn ready(&self) -> bool {
        self.regions.iter().all(|r| r.up)
    }

    pub fn pick(
        &mut self,
        origin: usize,
        gradual: bool,
        busy: [usize; 3],
        now: Instant,
    ) -> Option<usize> {
        let mut order = [0, 1, 2];
        order.sort_by_key(|&i| RTT[origin][i]);
        let home = &self.regions[origin];
        let transfer = if home.up {
            SPARE
        } else {
            home.allowance(now, SPARE)
        };
        for i in order {
            let target = &mut self.regions[i];
            if !target.up {
                continue;
            }
            if !gradual {
                return Some(i);
            }
            target.arrivals.retain(|&(at, _)| now - at < SECOND);
            let limit = target.allowance(now, CAPACITY);
            if i == origin {
                // A healthy home keeps its own demand. Only meter its return.
                if limit < CAPACITY && target.arrivals.len() >= limit {
                    continue;
                }
            } else {
                let imported = target
                    .arrivals
                    .iter()
                    .filter(|&&(_, from)| from != i)
                    .count();
                if busy[i] >= 4 || target.arrivals.len() >= limit || imported >= transfer {
                    continue;
                }
            }
            target.arrivals.push_back((now, origin));
            return Some(i);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn healthy(t: Instant) -> Router {
        let mut r = Router::default();
        for i in 0..3 {
            r.observe(i, true, t);
        }
        r
    }

    #[test]
    fn failover_respects_distance_ramp_and_spare_workers() {
        let t = Instant::now();
        let mut r = healthy(t);
        assert_eq!(r.pick(0, true, [0; 3], t), Some(0));
        r.observe(0, false, t);
        assert_eq!(r.pick(0, false, [0; 3], t), Some(1));
        assert_eq!(r.pick(0, true, [0; 3], t), None);
        let t = t + SECOND;
        assert_eq!(r.pick(0, true, [0, 4, 0], t), Some(2));
        for i in [1, 1, 1, 2, 2] {
            assert_eq!(r.pick(0, true, [0; 3], t), Some(i));
        }
        assert_eq!(r.pick(0, true, [0; 3], t), None);
        assert_eq!(r.pick(1, true, [0; 3], t), Some(1));
        assert_eq!(r.pick(0, true, [0; 3], t + SECOND), Some(1));
    }

    #[test]
    fn recovering_site_does_not_get_everyone_back_at_once() {
        let t = Instant::now();
        let mut r = healthy(t);
        r.observe(0, false, t);
        r.observe(0, true, t + SECOND);
        assert_eq!(r.pick(0, true, [0; 3], t + SECOND), Some(1));
        for _ in 0..8 {
            assert_eq!(r.pick(0, true, [0; 3], t + SECOND * 2), Some(0));
        }
        assert_eq!(r.pick(0, true, [0; 3], t + SECOND * 2), Some(1));
        assert_eq!(r.pick(0, true, [0; 3], t + SECOND * 5), Some(0));
    }

    #[test]
    fn saturated_and_unhealthy_targets_take_no_transfers() {
        let t = Instant::now();
        let mut r = healthy(t);
        r.observe(0, false, t);
        r.observe(2, false, t);
        let t = t + RAMP;
        for _ in 0..CAPACITY {
            assert_eq!(r.pick(1, true, [0; 3], t), Some(1));
        }
        assert_eq!(r.pick(0, true, [0; 3], t), None);
        r.observe(1, false, t);
        assert_eq!(r.pick(0, false, [0; 3], t), None);
    }
}
