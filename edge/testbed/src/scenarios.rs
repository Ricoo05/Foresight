use crate::{
    Options, load, report,
    sites::{Capacity, Front, Kind, Replica, Target},
    tls::Bundle,
};
use foresight_wire::{BoxError, Upstream, UpstreamOptions};
use serde_json::Value;
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

enum Action {
    Set(Capacity),
    Kill(usize),
    Restart(usize),
    TrafficRestored,
}

pub const NAMES: &[&str] = &[
    "steady",
    "short-slowdown",
    "early-slowdown",
    "long-slowdown",
    "traffic-spike",
    "lasting-growth",
    "replica-dies",
    "deploy",
    "cold-cache",
    "retry-storm",
];

fn events(options: &Options, normal: Capacity) -> Vec<(Duration, Action)> {
    let length = Duration::from_secs(options.seconds.into());
    if options.scenario == "early-slowdown" {
        let onset = (length / 10).min(Duration::from_secs(5));
        return vec![
            (onset, Action::Set(Capacity { ms: 120, ..normal })),
            (onset + length * 3 / 20, Action::Set(normal)),
        ];
    }
    use Action::*;
    match options.scenario.as_str() {
        "short-slowdown" => vec![(25, Set(Capacity { ms: 120, ..normal })), (40, Set(normal))],
        "long-slowdown" => vec![
            (
                20,
                Set(Capacity {
                    ms: 120,
                    limit: normal.limit / 2,
                    ..normal
                }),
            ),
            (70, Set(normal)),
        ],
        "traffic-spike" => vec![(42, TrafficRestored)],
        "replica-dies" => vec![(35, Kill(0))],
        "deploy" => vec![
            (25, Kill(0)),
            (35, Restart(0)),
            (55, Kill(1)),
            (65, Restart(1)),
        ],
        "cold-cache" => vec![(20, Set(Capacity { ms: 80, ..normal })), (40, Set(normal))],
        "retry-storm" => vec![
            (
                25,
                Set(Capacity {
                    mode: "hung",
                    ..normal
                }),
            ),
            (40, Set(normal)),
        ],
        _ => vec![],
    }
    .into_iter()
    .map(|(percent, action): (u32, Action)| (length * percent / 100, action))
    .collect()
}

// Capacity is a step function. Sampling the acknowledged changes after the
// run gives exact half-second timestamps, even when the runtime is busy.
fn sample(changes: &[Value], seconds: u32) -> Vec<Value> {
    let mut last = 0;
    (0..2 * seconds)
        .map(|tick| {
            let at = f64::from(tick) / 2.0;
            while last + 1 < changes.len()
                && changes[last + 1]["at_seconds"].as_f64().unwrap() <= at
            {
                last += 1;
            }
            let mut value = changes[last].clone();
            value["at_seconds"] = Value::from(at);
            value
        })
        .collect()
}

pub async fn run(
    options: &Options,
    plan: &[load::Arrival],
    route: &str,
) -> Result<Value, BoxError> {
    let tls = (options.kind == Kind::Https)
        .then(Bundle::new)
        .transpose()?;
    let client = Upstream::new(UpstreamOptions {
        extra_ca: tls.as_ref().map(|t| t.ca.path().to_owned()),
        ..Default::default()
    });
    let count = if matches!(options.scenario.as_str(), "replica-dies" | "deploy") {
        2
    } else {
        1
    };
    let mut replicas = Vec::new();
    let normal = Capacity::normal(options.kind);
    let mut state = if options.scenario == "cold-cache" {
        Capacity { ms: 200, ..normal }
    } else {
        normal
    };
    for _ in 0..count {
        let site = Replica::launch(options.kind, 0, tls.as_ref()).await?;
        site.configure(&client, state).await?;
        replicas.push(site);
    }
    let front = Front::open(route, Target::cluster(&replicas), &client, tls.as_ref()).await?;
    let mut changes = vec![state.point(0.0, options.kind, count)];
    let start = Instant::now();
    let controls = async {
        let mut recovery = None;
        for (at, action) in events(options, normal) {
            sleep_until(start + at).await;
            match action {
                Action::Set(next) => {
                    for site in &replicas {
                        site.configure(&client, next).await?;
                    }
                    state = next;
                    if state.ms == normal.ms && state.mode == "ok" {
                        recovery = Some(start.elapsed().as_secs_f64());
                    }
                }
                Action::Kill(index) => {
                    replicas[index].check()?;
                    replicas[index].stop().await?;
                }
                Action::Restart(index) => {
                    let port = replicas[index].port;
                    let new = Replica::launch(options.kind, port, tls.as_ref()).await?;
                    new.configure(&client, state).await?;
                    replicas[index] = new;
                    recovery = Some(start.elapsed().as_secs_f64());
                }
                Action::TrafficRestored => {
                    recovery = Some(at.as_secs_f64());
                    continue;
                }
            }
            let alive = replicas.iter().filter(|r| r.alive()).count();
            changes.push(state.point(start.elapsed().as_secs_f64(), options.kind, alive));
        }
        Ok::<_, BoxError>(recovery)
    };
    let traffic = load::drive(plan, start, &client, &front.target, options.seconds);
    let (recovery, samples) = tokio::try_join!(controls, traffic)?;
    let name = front.name;
    front.stop().await?;
    for site in &mut replicas {
        site.check()?;
        site.stop().await?;
    }
    let capacity = sample(&changes, options.seconds);
    let mut result = report::summarize(options, name, samples, capacity, recovery);
    result["capacity_changes"] = Value::Array(changes);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn early_slowdown_always_starts_before_learning_finishes() {
        for (seconds, onset) in [("1", 100), ("30", 3000), ("600", 5000)] {
            let opts = Options::parse(
                ["run", "--scenario", "early-slowdown", "--seconds", seconds]
                    .map(str::to_owned)
                    .into_iter(),
            )
            .unwrap();
            let schedule = events(&opts, Capacity::normal(Kind::Node));
            assert_eq!(schedule[0].0, Duration::from_millis(onset));
            assert!(matches!(
                schedule[0].1,
                Action::Set(Capacity { ms: 120, .. })
            ));
            assert!(matches!(
                schedule[1].1,
                Action::Set(Capacity { ms: 40, .. })
            ));
            assert!(schedule[1].0 > schedule[0].0);
        }
    }

    #[test]
    fn samples_after_acknowledgments_and_at_boundaries() {
        let normal = Capacity::normal(Kind::Node);
        let changes = vec![
            normal.point(0.0, Kind::Node, 2),
            normal.point(0.5, Kind::Node, 1),
            normal.point(1.001, Kind::Node, 2),
        ];
        let series = sample(&changes, 2);
        let rates: Vec<_> = series
            .iter()
            .map(|v| v["requests_per_second"].as_f64().unwrap())
            .collect();
        assert_eq!(rates, [200.0, 100.0, 100.0, 200.0]);
    }
}
