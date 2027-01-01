use std::time::Duration;

use serde_json::{Value, json};

use crate::{
    Options,
    load::{Outcome, Sample},
};

fn percentile(values: &[Duration], percent: usize) -> Option<f64> {
    if values.is_empty() {
        None
    } else {
        Some(values[(values.len() * percent).div_ceil(100) - 1].as_secs_f64() * 1000.0)
    }
}

#[derive(Default)]
struct Bucket {
    visits: usize,
    arrivals: usize,
    answers: usize,
    errors: usize,
    refusals: usize,
}

pub fn summarize(
    options: &Options,
    route: &str,
    samples: Vec<Sample>,
    capacity: Vec<Value>,
    restored: Option<f64>,
) -> Value {
    let length = options.seconds as usize;
    let mut buckets: Vec<Bucket> = (0..length).map(|_| Bucket::default()).collect();
    let mut latency = vec![];
    let mut max_lag = Duration::ZERO;
    let mut timeouts = 0;
    let mut paths = std::collections::BTreeMap::new();
    let mut reasons = std::collections::BTreeMap::new();
    for sample in &samples {
        let due = sample.due.as_secs() as usize;
        let done = sample.done.as_secs() as usize;
        buckets.resize_with(buckets.len().max(done + 1), Bucket::default);
        buckets[due].arrivals += 1;
        *paths.entry(sample.path).or_insert(0usize) += 1;
        *reasons.entry(sample.reason).or_insert(0usize) += 1;
        if sample.reason == "arrival" {
            buckets[due].visits += 1;
        }
        match sample.outcome {
            Outcome::Answer => {
                buckets[done].answers += 1;
                latency.push(sample.done - sample.due);
            }
            Outcome::Refusal => buckets[done].refusals += 1,
            Outcome::Error | Outcome::Timeout => {
                buckets[done].errors += 1;
                timeouts += usize::from(sample.outcome == Outcome::Timeout);
            }
        }
        max_lag = max_lag.max(sample.lag);
    }
    latency.sort_unstable();
    let active = &buckets[..length];
    let outage = active.iter().filter(|b| b.answers * 10 < b.visits).count();
    let recovery = restored.and_then(|at| {
        active
            .iter()
            .enumerate()
            .skip(at.ceil() as usize)
            .find(|(_, b)| b.visits > 0 && b.answers * 5 >= b.visits * 4)
            .map(|(index, _)| (index + 1) as f64 - at)
    });
    let timeline: Vec<_> = buckets.iter().enumerate().map(|(second,b)| json!({
        "second": second, "draining": second>=length, "visits": b.visits, "arrivals": b.arrivals,
        "answers": b.answers, "refusals": b.refusals, "errors": b.errors,
    })).collect();
    json!({
        "site": options.kind.name(), "scenario": options.scenario, "seed": options.seed,
        "seconds": options.seconds, "base_rate": options.rate, "route": route,
        "visits": buckets.iter().map(|b|b.visits).sum::<usize>(),
        "arrivals": samples.len(), "by_reason": reasons, "by_path":paths,
        "answers": latency.len(), "refusals": buckets.iter().map(|b|b.refusals).sum::<usize>(),
        "errors": buckets.iter().map(|b|b.errors).sum::<usize>(), "timeouts": timeouts,
        "max_launch_lag_ms": max_lag.as_secs_f64()*1000.0,
        "p50_ms": percentile(&latency,50), "p95_ms": percentile(&latency,95),
        "p99_ms": percentile(&latency,99),
        "near_zero_seconds": outage, "recovery_seconds": recovery,
        "true_capacity": capacity, "timeline": timeline,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measures_from_due_time_even_after_scheduling_delay() {
        let options =
            Options::parse(["run", "--seconds", "3"].map(str::to_owned).into_iter()).unwrap();
        let sample = Sample {
            due: Duration::from_millis(75),
            done: Duration::from_millis(1200),
            lag: Duration::from_millis(500),
            outcome: Outcome::Answer,
            reason: "arrival",
            path: "/",
        };
        let result = summarize(&options, "direct", vec![sample], vec![], Some(1.0));
        assert_eq!(result["p95_ms"], 1125.0);
        assert_eq!(result["near_zero_seconds"], 1);
        assert_eq!(result["timeline"][1]["answers"], 1);
        assert!(result["recovery_seconds"].is_null());
    }
}
