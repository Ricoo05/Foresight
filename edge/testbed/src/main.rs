#![forbid(unsafe_code)]

mod load;
mod report;
mod sites;

use std::path::PathBuf;
use std::time::Duration;

use foresight_wire::{BoxError, Upstream, UpstreamOptions};
use serde_json::{Value, json};
use tokio::time::Instant;

use sites::{Front, Kind, Replica};

const HELP: &str = "foresight-testbed run|compare [options]
  --site thread-pool|node-db
  --scenario steady|early-slowdown|short-slowdown
  --seconds N   run length, 1 to 600 (default 30)
  --rate N      mean primary visits per second before waves, 1 to 500 (default 45)
  --seed N      schedule seed (default 1)
  --proxy 'command {site} --listen {listen} --port {page}' or passthrough
  --out PATH    write JSON here instead of stdout
Without a proxy command, run goes direct and compare runs direct and passthrough.";

#[derive(Debug)]
struct Options {
    compare: bool,
    kind: Kind,
    scenario: String,
    seed: u64,
    seconds: u32,
    rate: u32,
    proxy: Option<String>,
    out: Option<PathBuf>,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, BoxError> {
        let compare = match args.next().as_deref() {
            Some("compare") => true,
            Some("run") => false,
            _ => return Err(HELP.into()),
        };
        let mut options = Self {
            compare,
            kind: Kind::Python,
            scenario: "steady".into(),
            seed: 1,
            seconds: 30,
            rate: 45,
            proxy: None,
            out: None,
        };
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for {flag}"))?;
            match flag.as_str() {
                "--site" => options.kind = Kind::parse(&value)?,
                "--scenario"
                    if matches!(
                        value.as_str(),
                        "steady" | "early-slowdown" | "short-slowdown"
                    ) =>
                {
                    options.scenario = value;
                }
                "--scenario" => return Err(format!("unknown scenario {value}").into()),
                "--seed" => options.seed = value.parse()?,
                "--seconds" => options.seconds = value.parse()?,
                "--rate" => options.rate = value.parse()?,
                "--out" => options.out = Some(value.into()),
                "--proxy" => options.proxy = Some(value),
                _ => return Err(format!("unknown flag {flag}").into()),
            }
        }
        if !(1..=600).contains(&options.seconds) || !(1..=500).contains(&options.rate) {
            return Err("seconds must be in 1..=600, rate in 1..=500".into());
        }
        Ok(options)
    }
}

async fn run(options: &Options, plan: &[load::Arrival], route: &str) -> Result<Value, BoxError> {
    let client = Upstream::new(UpstreamOptions::default());
    let mut replica = Replica::launch(options.kind, 0).await?;
    let initial = sites::Capacity::normal();
    replica.configure(&client, initial).await?;
    let front = Front::open(route, replica.target.clone(), &client).await?;
    let mut capacity = vec![initial.point(0.0)];
    let start = Instant::now();
    let controls = async {
        let mut recovery = None;
        if matches!(
            options.scenario.as_str(),
            "short-slowdown" | "early-slowdown"
        ) {
            let length = Duration::from_secs(options.seconds.into());
            let onset = if options.scenario == "early-slowdown" {
                (length / 10).min(Duration::from_secs(5))
            } else {
                length / 4
            };
            for (at, setting) in [
                (onset, sites::Capacity { ms: 120, ..initial }),
                (onset + length * 3 / 20, initial),
            ] {
                tokio::time::sleep_until(start + at).await;
                replica.configure(&client, setting).await?;
                let applied = start.elapsed().as_secs_f64();
                capacity.push(setting.point(applied));
                recovery = Some(applied);
            }
        }
        Ok::<_, BoxError>(recovery)
    };
    let traffic = load::drive(plan, start, &client, &front.target, options.seconds);
    let (recovery, samples) = tokio::try_join!(controls, traffic)?;
    replica.check()?;
    let name = front.name;
    front.stop().await?;
    replica.stop().await?;
    Ok(report::summarize(
        options, name, samples, capacity, recovery,
    ))
}

async fn execute(options: &Options) -> Result<Value, BoxError> {
    let plan = load::plan(options);
    let proxy = options.proxy.as_deref();
    if !options.compare {
        return run(options, &plan, proxy.unwrap_or("direct")).await;
    }
    let mut runs = vec![];
    for route in ["direct", "passthrough"]
        .into_iter()
        .chain(proxy.filter(|name| !matches!(*name, "direct" | "passthrough")))
    {
        runs.push(run(options, &plan, route).await?);
    }
    Ok(json!({ "runs": runs }))
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    if std::env::args().any(|arg| matches!(arg.as_str(), "--help" | "-h")) {
        println!("{HELP}");
        return Ok(());
    }
    let options = Options::parse(std::env::args().skip(1))?;
    let result = tokio::select! {
        result = execute(&options) => result,
        _ = tokio::signal::ctrl_c() => return Err("interrupted".into()),
    };
    let json = match result {
        Err(err) if err.is::<sites::MissingRuntime>() => {
            eprintln!("{err}");
            json!({"skipped": err.to_string(), "site": options.kind.name()})
        }
        result => result?,
    };
    let data = serde_json::to_string_pretty(&json)?;
    if let Some(path) = options.out {
        std::fs::write(path, data)?;
    } else {
        println!("{data}");
    }
    Ok(())
}
