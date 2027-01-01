use std::time::Duration;

use foresight_wire::{BoxError, Upstream};
use http_body_util::BodyExt;
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, sleep_until, timeout_at},
};

use crate::{
    Options,
    sites::{Kind, Target},
    streams,
};

// SplitMix64 and a fixed draw order keep the plan stable across routes.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^ (x >> 31)
    }
    fn unit(&mut self) -> f64 {
        ((self.next() >> 12) as f64 + 0.5) / (1u64 << 52) as f64
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Person {
    Browser,
    Refresh,
    Impatient,
    Api,
    Storm,
    Phone,
    Reader,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Arrival {
    visitor: usize,
    due: Duration,
    person: Person,
    jitter: u64,
    path: &'static str,
}

pub fn plan(options: &Options) -> Vec<Arrival> {
    let mut random = Rng(options.seed);
    let mut time = 0.0;
    let mut result = vec![];
    let length = f64::from(options.seconds);
    // Thin a Poisson process against a known upper envelope. The compressed
    // day and short bursts change the rate without synchronizing visitors.
    let ceiling = match options.scenario.as_str() {
        "traffic-spike" => 10.0,
        "lasting-growth" => 5.0,
        _ => 2.5,
    };
    loop {
        time += -random.unit().ln() / (f64::from(options.rate) * ceiling);
        if time >= length {
            return result;
        }
        let wave = 1.0 + 0.2 * (time / length * std::f64::consts::TAU).sin();
        let burst = if time % 7.0 > 6.7 { 2.0 } else { 1.0 };
        let fraction = time / length;
        let surge = match options.scenario.as_str() {
            "traffic-spike" if (0.25..0.42).contains(&fraction) => 4.0,
            "lasting-growth" if fraction >= 0.25 => 2.0,
            _ => 1.0,
        };
        if random.unit() * ceiling > wave * burst * surge {
            continue;
        }
        let person = match random.next() % 10 {
            0..=7 if options.scenario == "retry-storm" => Person::Storm,
            0 | 1 => Person::Browser,
            2 => Person::Refresh,
            3 => Person::Impatient,
            4..=6 => Person::Api,
            7 => Person::Phone,
            _ => Person::Reader,
        };
        let choice = random.next();
        let path = match (options.kind, (choice / 50) % 100) {
            (Kind::Mixed, 0) => "/report",
            (Kind::Mixed, 1..=20) => "/search",
            (Kind::Streams, 0..=4) => "/download",
            (Kind::Streams, 5..=29) => "/events",
            (Kind::Streams, 30..=59) => "/upload",
            (Kind::Streams, _) => "/chat",
            _ => "/",
        };
        result.push(Arrival {
            visitor: result.len() + 1,
            due: Duration::from_secs_f64(time),
            person,
            jitter: choice % 50,
            path,
        });
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Answer,
    Refusal,
    Error,
    Timeout,
}

pub struct Sample {
    pub due: Duration,
    pub done: Duration,
    pub lag: Duration,
    pub outcome: Outcome,
    pub path: &'static str,
    pub reason: &'static str,
}

async fn request(
    client: &Upstream,
    target: &Target,
    path: &str,
    phone: bool,
) -> Result<Outcome, BoxError> {
    let response = match path {
        "/chat" => return streams::chat(target, client).await,
        "/upload" => streams::upload(target, client).await?,
        _ => target.get(client, path).await?,
    };
    let mut size = 0;
    let status = response.status();
    let mut body = response.into_body();
    while let Some(frame) = body.frame().await {
        let frame = frame?;
        if let Some(data) = frame.data_ref() {
            size += data.len();
            if phone {
                sleep(Duration::from_millis(15 + data.len() as u64 / 128)).await;
            }
        }
    }
    Ok(
        if status.is_success()
            && ((path == "/download" && size != 8 * 1024 * 1024)
                || (path == "/events" && size != 45))
        {
            Outcome::Error
        } else if status.is_success() || status.is_redirection() {
            Outcome::Answer
        } else if matches!(status.as_u16(), 429 | 503) {
            Outcome::Refusal
        } else {
            Outcome::Error
        },
    )
}

async fn visit(arrival: Arrival, start: Instant, client: Upstream, target: Target) -> Vec<Sample> {
    let mut samples = vec![];
    let mut due = start + arrival.due;
    let mut path = arrival.path;
    let mut reason = "arrival";
    let visitor = arrival.person;
    let target = target.with_visitor(arrival.visitor);
    loop {
        sleep_until(due).await;
        let wait = match visitor {
            Person::Impatient => 80 + arrival.jitter,
            Person::Refresh if samples.is_empty() => 220,
            Person::Api => 550,
            Person::Storm => 180,
            Person::Phone => 2200,
            _ => 1200,
        };
        let deadline = due + Duration::from_millis(wait);
        let lag = due.elapsed();
        let transaction = request(&client, &target, path, visitor == Person::Phone);
        let outcome = if Instant::now() >= deadline {
            Outcome::Timeout
        } else {
            match timeout_at(deadline, transaction).await {
                Ok(Ok(value)) => value,
                Ok(Err(_)) => Outcome::Error,
                Err(_) => Outcome::Timeout,
            }
        };
        let now = Instant::now();
        let success = outcome == Outcome::Answer;
        samples.push(Sample {
            due: due - start,
            done: now - start,
            lag,
            outcome,
            path,
            reason,
        });
        due = now;
        match visitor {
            Person::Browser if success && samples.len() <= 3 => {
                reason = "asset";
                path =
                    ["/static/app.css", "/static/app.js", "/static/banner.jpg"][samples.len() - 1];
            }
            Person::Refresh if !success && samples.len() == 1 => reason = "refresh",
            Person::Api | Person::Storm
                if !success && samples.len() < if visitor == Person::Storm { 5 } else { 3 } =>
            {
                reason = "retry";
                due += Duration::from_millis((60 << (samples.len() - 1)) + arrival.jitter);
            }
            _ => return samples,
        }
    }
}

pub async fn drive(
    plan: &[Arrival],
    start: Instant,
    client: &Upstream,
    target: &Target,
    length: u32,
) -> Result<Vec<Sample>, BoxError> {
    let mut visitors = JoinSet::new();
    let mut samples = vec![];
    for &arrival in plan {
        sleep_until(start + arrival.due).await;
        // Only take already finished tasks until every arrival is dispatched.
        visitors.spawn(visit(arrival, start, client.clone(), target.clone()));
        while let Some(result) = visitors.try_join_next() {
            samples.extend(result?);
        }
    }
    sleep_until(start + Duration::from_secs(length.into())).await;
    while let Some(result) = visitors.join_next().await {
        samples.extend(result?);
    }
    Ok(samples)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stream_workloads_complete_directly_and_through_wire() -> Result<(), BoxError> {
        use crate::sites::{Front, MissingRuntime, Replica};
        let mut replica = match Replica::launch(Kind::Streams, 0, None).await {
            Err(error) if error.is::<MissingRuntime>() => {
                eprintln!("{error}");
                return Ok(());
            }
            site => site?,
        };
        let client = Upstream::new(Default::default());
        for route in ["direct", "passthrough"] {
            let front = Front::open(route, replica.target.clone(), &client, None).await?;
            for path in ["/upload", "/events", "/download", "/chat"] {
                let result = tokio::time::timeout(
                    Duration::from_secs(5),
                    request(&client, &front.target, path, false),
                )
                .await??;
                assert_eq!(result, Outcome::Answer, "{route} {path}");
            }
            front.stop().await?;
        }
        replica.stop().await?;
        Ok(())
    }

    #[test]
    fn scenarios_shape_primary_traffic() {
        let mut options = Options::parse(["run".to_string()].into_iter()).unwrap();
        let steady = plan(&options).len();
        options.scenario = "traffic-spike".into();
        assert!(plan(&options).len() > steady * 13 / 10);
        options.scenario = "lasting-growth".into();
        assert!(plan(&options).len() > steady * 14 / 10);
        options.scenario = "retry-storm".into();
        assert!(
            plan(&options)
                .iter()
                .filter(|a| a.person == Person::Storm)
                .count()
                > steady * 7 / 10
        );
    }

    #[test]
    fn plan_is_repeatable_with_gaps_and_overlaps() {
        let mut options = Options::parse(["run".to_string()].into_iter()).unwrap();
        let arrivals = plan(&options);
        assert_eq!(arrivals, plan(&options));
        options.seed += 1;
        assert_ne!(arrivals, plan(&options));
        assert!((1150..1650).contains(&arrivals.len()));
        let gaps: Vec<_> = arrivals
            .windows(2)
            .map(|w| (w[1].due - w[0].due).as_millis())
            .collect();
        assert!(gaps.contains(&0));
        assert!(gaps.iter().any(|gap| *gap > 100));
    }
}
