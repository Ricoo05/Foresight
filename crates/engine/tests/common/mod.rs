#![allow(dead_code)]
use foresight_engine::*;

/// The demo system: 12 slots, 300 requests/s of capacity, 190 requests/s of load.
pub fn demo() -> World {
    World {
        arrival_rate: 190.0,
        service_mean: 40 * MILLI,
        spread: Spread::LogNormal(0.5),
        replicas: 3,
        slots_per_replica: 4,
        queue_per_replica: 200,
        client_timeout: SECOND,
        max_retries: 3,
        retry_chance: 1.0,
        backoff: 100 * MILLI,
        boot_time: 6 * SECOND,
        drops_abandoned: false,
    }
}

/// A plain generator for building test cases, separate from the engine's own.
pub struct Gen(pub u64);

impl Gen {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        (self.next() >> 11) % n
    }
    pub fn range(&mut self, low: f64, high: f64) -> f64 {
        low + (high - low) * ((self.next() >> 11) as f64 / (1u64 << 53) as f64)
    }
    pub fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len() as u64) as usize]
    }
}

pub fn random_world(g: &mut Gen) -> World {
    World {
        arrival_rate: g.pick(&[0.0, 5.0, 60.0, 190.0, 400.0]) * g.range(0.5, 1.5),
        service_mean: g.pick(&[1, 5, 40, 200]) * MILLI,
        spread: g.pick(&[
            Spread::Fixed,
            Spread::Exponential,
            Spread::LogNormal(0.5),
            Spread::LogNormal(2.0),
        ]),
        replicas: g.below(5) as u32,
        slots_per_replica: 1 + g.below(6) as u32,
        queue_per_replica: g.pick(&[0, 1, 20, 200]),
        client_timeout: g.pick(&[1, 50, 1000, 3000]) * MILLI,
        max_retries: g.below(6) as u8,
        retry_chance: g.pick(&[0.0, 0.5, 1.0]),
        backoff: g.pick(&[0, 1, 100, 1000]) * MILLI,
        boot_time: g.pick(&[0, 500, 6000]) * MILLI,
        drops_abandoned: g.below(3) == 0,
    }
}

pub fn random_policy(g: &mut Gen) -> Policy {
    Policy {
        retry_percent: g.pick(&[None, Some(0), Some(10), Some(20), Some(100)]),
        inflight_limit: g.pick(&[None, Some(0), Some(1), Some(30), Some(150)]),
        extra_replicas: g.below(3) as u8,
    }
}
