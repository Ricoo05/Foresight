//! Random draws keyed by what they are for.
//!
//! Each draw is a hash of (seed, purpose, id, attempt) instead of the next value
//! of a shared stream. Two futures that differ only in policy therefore see the
//! same arrivals and the same service times, so any difference between them comes
//! from the policy. `libm` keeps the results identical across platforms.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    Arrival = 1,
    Service = 2,
    Backoff = 3,
    Retry = 4,
    Residual = 5,
    Ensemble = 6,
}

fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Uniform in the open interval (0, 1), so logarithms are always finite.
pub fn uniform(seed: u64, purpose: Purpose, id: u64, attempt: u8) -> f64 {
    let h = mix(mix(seed ^ ((purpose as u64) << 56) ^ u64::from(attempt) << 48).wrapping_add(id));
    ((h >> 12) as f64 + 0.5) / (1u64 << 52) as f64
}

pub fn exponential(u: f64, mean: f64) -> f64 {
    -libm::log(u) * mean
}

/// Inverse normal CDF (Acklam), relative error below 1.2e-9.
pub fn normal(p: f64) -> f64 {
    const A: [f64; 6] = [
        -3.969683028665376e1,
        2.209460984245205e2,
        -2.759285104469687e2,
        1.383_577_518_672_69e2,
        -3.066479806614716e1,
        2.506628277459239,
    ];
    const B: [f64; 5] = [
        -5.447609879822406e1,
        1.615858368580409e2,
        -1.556989798598866e2,
        6.680131188771972e1,
        -1.328068155288572e1,
    ];
    const C: [f64; 6] = [
        -7.784894002430293e-3,
        -3.223964580411365e-1,
        -2.400758277161838,
        -2.549732539343734,
        4.374664141464968,
        2.938163982698783,
    ];
    const D: [f64; 4] = [
        7.784695709041462e-3,
        3.224671290700398e-1,
        2.445134137142996,
        3.754408661907416,
    ];
    let tail = |q: f64| {
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    };
    if p < 0.02425 {
        tail(libm::sqrt(-2.0 * libm::log(p)))
    } else if p > 1.0 - 0.02425 {
        -tail(libm::sqrt(-2.0 * libm::log(1.0 - p)))
    } else {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draws_depend_on_every_key() {
        let base = uniform(1, Purpose::Service, 7, 0);
        assert_eq!(base, uniform(1, Purpose::Service, 7, 0));
        assert_ne!(base, uniform(2, Purpose::Service, 7, 0));
        assert_ne!(base, uniform(1, Purpose::Arrival, 7, 0));
        assert_ne!(base, uniform(1, Purpose::Service, 8, 0));
        assert_ne!(base, uniform(1, Purpose::Service, 7, 1));
    }

    #[test]
    fn distributions_have_the_right_moments() {
        let n = 200_000u64;
        let (mut u, mut u2, mut e, mut z, mut z2) = (0.0, 0.0, 0.0, 0.0, 0.0);
        for i in 0..n {
            let x = uniform(3, Purpose::Arrival, i, 0);
            assert!(x > 0.0 && x < 1.0);
            u += x;
            u2 += x * x;
            e += exponential(x, 5.0);
            z += normal(x);
            z2 += normal(x) * normal(x);
        }
        let n = n as f64;
        assert!((u / n - 0.5).abs() < 0.003);
        assert!((u2 / n - 1.0 / 3.0).abs() < 0.003);
        assert!((e / n - 5.0).abs() < 0.05);
        assert!((z / n).abs() < 0.01);
        assert!((z2 / n - 1.0).abs() < 0.02);
    }

    #[test]
    fn normal_matches_known_quantiles() {
        for (p, z) in [(0.5, 0.0), (0.975, 1.959963985), (0.001, -3.090232306)] {
            assert!((normal(p) - z).abs() < 1e-7, "{p}");
        }
    }
}
