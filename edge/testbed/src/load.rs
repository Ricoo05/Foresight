use std::time::Duration;

use foresight_wire::{BoxError, Upstream};
use http_body_util::BodyExt;
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, sleep_until, timeout_at},
};

use crate::{Options, sites::Target};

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
    Phone,
    Reader,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Arrival {
    visitor: usize,
    due: Duration,
    person: Person,
    jitter: u64,
}

pub fn plan(options: &Options) -> Vec<Arrival> {
    let mut random = Rng(options.seed);
    let mut time = 0.0;
    let mut result = vec![];
    let length = f64::from(options.seconds);
    // Thin a Poisson process against a known upper envelope. The compressed
    // day and short bursts change the rate without synchronizing visitors.
    let ceiling = 2.5;
    loop {
        time += -random.unit().ln() / (f64::from(options.rate) * ceiling);
        if time >= length {
            return result;
        }
        let wave = 1.0 + 0.2 * (time / length * std::f64::consts::TAU).sin();
        let burst = if time % 7.0 > 6.7 { 2.0 } else { 1.0 };
        if random.unit() * ceiling > wave * burst {
            continue;
        }
        let person = match random.next() % 10 {
            0 | 1 => Person::Browser,
            2 => Person::Refresh,
            3 => Person::Impatient,
            4..=6 => Person::Api,
            7 => Person::Phone,
            _ => Person::Reader,
        };
        result.push(Arrival {
            visitor: result.len() + 1,
            due: Duration::from_secs_f64(time),
            person,
            jitter: random.next() % 50,
        });
    }
}

#[derive(PartialEq, Eq)]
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
    pub reason: &'static str,
}

async fn request(
    client: &Upstream,
    target: &Target,
    path: &str,
    phone: bool,
) -> Result<Outcome, BoxError> {
    let response = target.get(client, path).await?;
    let status = response.status();
    let mut body = response.into_body();
    while let Some(frame) = body.frame().await {
        let frame = frame?;
        if phone && let Some(data) = frame.data_ref() {
            sleep(Duration::from_millis(15 + data.len() as u64 / 128)).await;
        }
    }
    Ok(if status.is_success() || status.is_redirection() {
        Outcome::Answer
    } else if matches!(status.as_u16(), 429 | 503) {
        Outcome::Refusal
    } else {
        Outcome::Error
    })
}

async fn visit(arrival: Arrival, start: Instant, client: Upstream, target: Target) -> Vec<Sample> {
    let mut samples = vec![];
    let mut due = start + arrival.due;
    let mut path = "/";
    let mut reason = "arrival";
    let visitor = arrival.person;
    let target = target.with_visitor(arrival.visitor);
    loop {
        sleep_until(due).await;
        let wait = match visitor {
            Person::Impatient => 80 + arrival.jitter,
            Person::Refresh if samples.is_empty() => 220,
            Person::Api => 550,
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
            Person::Api if !success && samples.len() < 3 => {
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
