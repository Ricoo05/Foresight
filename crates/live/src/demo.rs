//! Three copies of a small article service, fed the same requests at the same
//! moments. One has no protection, one has fixed limits, one has Foresight.

use crate::feed::{Edit, Feed, Source, USUAL_PACE};
use crate::proxy::Proxy;
use crate::steer::{Fault, Steering};
use bytes::Bytes;
use foresight_engine::draw::{Purpose, normal, uniform};
use foresight_engine::{Controller, MILLI, Policy, SECOND, Settings, Spread, World};
use foresight_wire::{Door, Site};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

/// Requests a second that reach each service on an average day.
pub const USUAL_LOAD: f64 = 190.0;
/// Readers of a fresh edit arrive spread over this long.
const READERS_ARRIVE_OVER: f64 = 4.0;
/// Work a replica does itself. The rest of its time goes on the database.
const LOCAL_WORK_MS: f64 = 8.0;
const SPREAD: f64 = 0.5;
pub const LANES: [&str; 3] = ["none", "fixed", "foresight"];

pub fn normal_world() -> World {
    World {
        arrival_rate: USUAL_LOAD,
        service_mean: 40 * MILLI,
        spread: Spread::LogNormal(SPREAD),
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

/// What a visitor can change.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Controls {
    /// Multiplies traffic.
    pub traffic: f64,
    /// Multiplies how long a page takes to make.
    pub slowness: f64,
    pub replicas: u32,
    pub retries: u8,
    pub source: Source,
    pub planner: Fault,
}

/// A request to change some of the controls.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub traffic: Option<f64>,
    pub slowness: Option<f64>,
    pub replicas: Option<u32>,
    pub retries: Option<u8>,
    pub source: Option<Source>,
    pub planner: Option<Fault>,
}

/// What clients of one lane experienced.
#[derive(Default)]
pub struct Tally {
    pub arrivals: AtomicU64,
    pub tries: AtomicU64,
    pub answered: AtomicU64,
    pub failed: AtomicU64,
    /// Total waiting time of answered requests, in milliseconds.
    pub waited: AtomicU64,
}

pub struct Lane {
    pub name: &'static str,
    pub proxy: Arc<Proxy>,
    address: String,
    client: Client<Impatient, Empty<Bytes>>,
    tally: Mutex<Arc<Tally>>,
    usual: tokio::sync::Mutex<Vec<(u32, Backend)>>,
    store: String,
    starting: Mutex<Vec<Instant>>,
}

pub struct Demo {
    pub lanes: Vec<Arc<Lane>>,
    pub steering: Arc<Steering>,
    pub feed: Arc<Feed>,
    controls: Mutex<Controls>,
    slowness: Arc<Mutex<f64>>,
    outage: Mutex<Option<Instant>>,
    round: watch::Sender<u64>,
    sites: Mutex<Vec<(Box<str>, Instant)>>,
    seed: u64,
}

impl Demo {
    pub async fn start(source: Source, seed: u64) -> std::io::Result<Arc<Self>> {
        let normal = normal_world();
        let slowness = Arc::new(Mutex::new(1.0));
        let store = Backend::start(Work::Store {
            slowness: slowness.clone(),
            seed,
        })
        .await?;
        let policies = [
            Policy::default(),
            Controller::fixed_limits(&normal),
            Policy::default(),
        ];
        let mut lanes = Vec::new();
        for (name, policy) in LANES.into_iter().zip(policies) {
            let proxy = Proxy::new(normal, policy);
            let door = Door::open("127.0.0.1:0", None).await?;
            let lane = Arc::new(Lane {
                name,
                address: door.local_addr().to_string(),
                client: Client::builder(TokioExecutor::new())
                    .pool_timer(TokioTimer::new())
                    .pool_idle_timeout(Duration::from_secs(10))
                    .build(Impatient),
                tally: Mutex::default(),
                usual: tokio::sync::Mutex::default(),
                store: store.address.clone(),
                starting: Mutex::default(),
                proxy: proxy.clone(),
            });
            lane.set_replicas(|| normal.replicas).await?;
            tokio::spawn(proxy.clone().serve(door, watch::channel(false).1.clone()));
            tokio::spawn(proxy.probe(Duration::from_millis(250), Duration::from_millis(500)));
            tokio::spawn(lane.clone().scale());
            lanes.push(lane);
        }
        let steering = Steering::start(&lanes[2].proxy, Settings::default(), Some(&normal), seed);
        let demo = Arc::new(Self {
            lanes,
            steering,
            feed: Arc::new(Feed::new(source, seed)),
            controls: Mutex::new(Self::usual(source)),
            slowness,
            outage: Mutex::new(None),
            round: watch::channel(0).0,
            sites: Mutex::default(),
            seed,
        });
        let (tx, rx) = mpsc::channel(1_000);
        let (a, b) = (demo.feed.clone(), demo.feed.clone());
        let tx2 = tx.clone();
        tokio::spawn(async move { a.generate(tx).await });
        tokio::spawn(async move { b.listen(tx2).await });
        let d = demo.clone();
        tokio::spawn(async move {
            // The shared database lives as long as the demo does.
            let _store = store;
            d.read_edits(rx).await;
        });
        Ok(demo)
    }

    fn usual(source: Source) -> Controls {
        let w = normal_world();
        Controls {
            traffic: 1.0,
            slowness: 1.0,
            replicas: w.replicas,
            retries: w.max_retries,
            source,
            planner: Fault::None,
        }
    }

    pub fn controls(&self) -> Controls {
        *lock(&self.controls)
    }

    /// Seconds until a timed slowdown ends.
    pub fn outage_left(&self) -> Option<f64> {
        lock(&self.outage).map(|end| end.saturating_duration_since(Instant::now()).as_secs_f64())
    }

    pub async fn change(&self, change: Change) -> Result<Controls, &'static str> {
        let within =
            |v: Option<f64>, low: f64, high: f64| v.is_none_or(|v| (low..=high).contains(&v));
        if !within(change.traffic, 0.0, 4.0) {
            return Err("traffic must be between 0 and 4");
        }
        if !within(change.slowness, 1.0, 8.0) {
            return Err("slowness must be between 1 and 8");
        }
        if change.replicas.is_some_and(|r| !(1..=3).contains(&r)) {
            return Err("replicas must be between 1 and 3");
        }
        if change.retries.is_some_and(|r| r > 6) {
            return Err("retries must be between 0 and 6");
        }
        let after = {
            // Held throughout, so that two changes at once cannot end up half applied.
            let mut outage = lock(&self.outage);
            let mut c = lock(&self.controls);
            c.traffic = change.traffic.unwrap_or(c.traffic);
            c.slowness = change.slowness.unwrap_or(c.slowness);
            c.replicas = change.replicas.unwrap_or(c.replicas);
            c.retries = change.retries.unwrap_or(c.retries);
            c.source = change.source.unwrap_or(c.source);
            c.planner = change.planner.unwrap_or(c.planner);
            if change.slowness.is_some() {
                *outage = None;
                *lock(&self.slowness) = c.slowness;
            }
            self.feed.want(c.source);
            self.steering.set_fault(c.planner);
            *c
        };
        if change.replicas.is_some() {
            for lane in &self.lanes {
                lane.set_replicas(|| self.controls().replicas)
                    .await
                    .map_err(|_| "could not start a replica")?;
            }
        }
        Ok(after)
    }

    /// Slow the database down for a while, then put it back.
    pub fn slow_down_for(self: &Arc<Self>, seconds: f64, slowness: f64) {
        let end = Instant::now() + Duration::from_secs_f64(seconds);
        {
            let mut outage = lock(&self.outage);
            *outage = Some(end);
            *lock(&self.slowness) = slowness;
            lock(&self.controls).slowness = slowness;
        }
        let demo = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until(end.into()).await;
            let mut outage = lock(&demo.outage);
            // A newer slowdown, or a hand on the control, takes precedence.
            if *outage == Some(end) {
                *outage = None;
                *lock(&demo.slowness) = 1.0;
                lock(&demo.controls).slowness = 1.0;
            }
        });
    }

    /// Put every control back, restart every replica and start counting afresh.
    pub async fn reset(&self) -> std::io::Result<()> {
        {
            let mut outage = lock(&self.outage);
            let mut c = lock(&self.controls);
            *outage = None;
            *lock(&self.slowness) = 1.0;
            *c = Self::usual(c.source);
            self.steering.set_fault(Fault::None);
        }
        for lane in &self.lanes {
            *lock(&lane.tally) = Arc::default();
        }
        self.round.send_modify(|r| *r += 1);
        for lane in &self.lanes {
            lane.set_replicas(|| 0).await?;
            lane.set_replicas(|| self.controls().replicas).await?;
        }
        Ok(())
    }

    /// How often everything has been put back.
    pub fn resets(&self) -> u64 {
        *self.round.borrow()
    }

    /// Edits in the last ten seconds and the busiest sites among them.
    pub fn edits(&self) -> (usize, Vec<(Box<str>, usize)>) {
        let mut sites = lock(&self.sites);
        sites.retain(|s| s.1.elapsed() < Duration::from_secs(10));
        let mut counts: Vec<(Box<str>, usize)> = Vec::new();
        for (site, _) in sites.iter() {
            match counts.iter_mut().find(|c| c.0 == *site) {
                Some(c) => c.1 += 1,
                None => counts.push((site.clone(), 1)),
            }
        }
        counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        counts.truncate(5);
        (sites.len(), counts)
    }

    async fn read_edits(self: Arc<Self>, mut edits: mpsc::Receiver<Edit>) {
        let (mut pace, mut last, mut owed, mut id) = (USUAL_PACE, Instant::now(), 0.0, 0u64);
        while let Some(edit) = edits.recv().await {
            // Follow the slow daily rhythm of the wikis, so that an average minute
            // brings the usual load, but leave bursts as they are.
            let gap = last.elapsed().as_secs_f64();
            last = Instant::now();
            pace = (pace * (1.0 - gap / 60.0).max(0.0) + 1.0 / 60.0).clamp(4.0, 200.0);
            let traffic = self.controls().traffic;
            owed += USUAL_LOAD / pace * traffic;
            {
                let mut sites = lock(&self.sites);
                sites.push((edit.site, last));
                if sites.len() > 10_000 {
                    sites.drain(..5_000);
                }
            }
            while owed >= 1.0 {
                owed -= 1.0;
                id += 1;
                let delay = uniform(self.seed, Purpose::Residual, id, 0) * READERS_ARRIVE_OVER;
                let demo = self.clone();
                let mut round = self.round.subscribe();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs_f64(delay)).await;
                    // After a reset, of the crowd already on its way only as many come
                    // as on an ordinary day. Without this the crowd would knock the
                    // service over again. Without any of them there would be a lull.
                    let usual = uniform(demo.seed, Purpose::Residual, id, 1) * traffic < 1.0;
                    if round.has_changed().unwrap_or(false) && !usual {
                        return;
                    }
                    round.mark_unchanged();
                    let reads = demo.lanes.iter().map(|lane| demo.read_article(lane, id));
                    tokio::select! {
                        _ = futures_util::future::join_all(reads) => {}
                        // A reset sends home everyone who is still waiting.
                        _ = round.changed() => {}
                    }
                });
            }
        }
    }

    /// One reader: ask, wait up to a second, and try again if that fails.
    async fn read_article(&self, lane: &Lane, id: u64) {
        let world = normal_world();
        let tally = lane.tally();
        tally.arrivals.fetch_add(1, Relaxed);
        let began = Instant::now();
        let mut attempt = 0u8;
        loop {
            tally.tries.fetch_add(1, Relaxed);
            let request = Request::get(format!("http://{}/article/{id}", lane.address))
                .header("x-request-id", format!("{:x}-{id}", self.seed))
                .header("x-attempt", attempt.to_string())
                .body(Empty::new())
                .expect("a valid request");
            let ask = async {
                let response = lane.client.request(request).await.ok()?;
                let ok = response.status().is_success();
                response.into_body().collect().await.ok()?;
                ok.then_some(())
            };
            let patience = Duration::from_micros(world.client_timeout);
            if let Ok(Some(())) = tokio::time::timeout(patience, ask).await {
                tally.answered.fetch_add(1, Relaxed);
                tally
                    .waited
                    .fetch_add(began.elapsed().as_millis() as u64, Relaxed);
                return;
            }
            if attempt >= self.controls().retries {
                tally.failed.fetch_add(1, Relaxed);
                return;
            }
            let (low, high) = world.backoff_range(attempt);
            let u = uniform(self.seed, Purpose::Backoff, id, attempt);
            tokio::time::sleep(Duration::from_micros(
                low + (u * (high - low) as f64) as u64,
            ))
            .await;
            attempt += 1;
        }
    }
}

impl Lane {
    pub fn tally(&self) -> Arc<Tally> {
        lock(&self.tally).clone()
    }

    /// Seconds until each extra replica on its way is ready.
    pub fn starting(&self) -> Vec<f64> {
        let now = Instant::now();
        lock(&self.starting)
            .iter()
            .map(|t| t.saturating_duration_since(now).as_secs_f64())
            .collect()
    }

    /// Kill or start the usual replicas. Killing drops whatever they were doing.
    /// Asks for the number only once it is this call's turn, so the newest wins.
    async fn set_replicas(&self, count: impl Fn() -> u32) -> std::io::Result<()> {
        let mut usual = self.usual.lock().await;
        let count = count();
        while usual.len() > count as usize {
            if let Some((id, backend)) = usual.pop() {
                drop(backend);
                self.proxy.remove_replica(id);
            }
        }
        while usual.len() < count as usize {
            let backend = Backend::start(Work::render(&self.store)).await?;
            let id = self.proxy.add_replica(backend.site(), false);
            usual.push((id, backend));
        }
        Ok(())
    }

    /// Start and stop extra replicas as the setting asks.
    async fn scale(self: Arc<Self>) {
        let boot = Duration::from_micros(normal_world().boot_time);
        let mut policy = self.proxy.follow();
        let mut running: Vec<(u32, Backend)> = Vec::new();
        let mut leaving: Vec<(u32, Backend)> = Vec::new();
        loop {
            let want = usize::from(policy.borrow_and_update().extra_replicas);
            let mut due = lock(&self.starting).clone();
            while running.len() + due.len() > want && due.pop().is_some() {}
            while running.len() > want {
                leaving.extend(running.pop());
            }
            while running.len() + due.len() < want {
                due.push(Instant::now() + boot);
            }
            while due.first().is_some_and(|t| *t <= Instant::now()) {
                due.remove(0);
                match Backend::start(Work::render(&self.store)).await {
                    Ok(backend) => {
                        running.push((self.proxy.add_replica(backend.site(), true), backend))
                    }
                    Err(_) => due.push(Instant::now() + boot),
                }
            }
            leaving.retain(|(id, _)| {
                let done = self.proxy.drain_replica(*id);
                if done {
                    self.proxy.remove_replica(*id);
                }
                !done
            });
            let now = Instant::now();
            let ready = due
                .iter()
                .map(|t| self.proxy.now() + (*t - now).as_micros() as u64)
                .collect();
            self.proxy.set_starting(ready);
            *lock(&self.starting) = due;
            tokio::select! {
                changed = policy.changed() => if changed.is_err() { return },
                () = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        }
    }
}

type Inner = Client<HttpConnector, Empty<Bytes>>;

/// What a backend does with a request.
enum Work {
    Store {
        slowness: Arc<Mutex<f64>>,
        seed: u64,
    },
    Render {
        slots: Semaphore,
        waiting: AtomicU32,
        store: String,
        client: Box<Inner>,
    },
}

impl Work {
    fn render(store: &str) -> Self {
        Self::Render {
            slots: Semaphore::new(normal_world().slots_per_replica as usize),
            waiting: AtomicU32::new(0),
            store: store.into(),
            client: Box::new(
                Client::builder(TokioExecutor::new())
                    .pool_timer(TokioTimer::new())
                    .build_http(),
            ),
        }
    }

    async fn run(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        match self {
            Self::Store { slowness, seed } => {
                // The same article takes the same time in every lane.
                let id = req
                    .uri()
                    .path()
                    .rsplit('/')
                    .next()
                    .and_then(|t| t.parse().ok())
                    .unwrap_or(0);
                let attempt = number(&req, "x-attempt");
                let variance = (SPREAD * SPREAD).ln_1p();
                let z = normal(uniform(*seed, Purpose::Service, id, attempt));
                let factor = (variance.sqrt() * z - variance / 2.0).exp();
                let whole = normal_world().service_mean as f64 / MILLI as f64 * *lock(slowness);
                let wait = (whole * factor - LOCAL_WORK_MS).max(0.0);
                tokio::time::sleep(Duration::from_secs_f64(wait / 1000.0)).await;
                Response::new(Full::from("text"))
            }
            Self::Render {
                slots,
                waiting,
                store,
                client,
            } => {
                let permit = match slots.try_acquire() {
                    Ok(permit) => permit,
                    Err(_) => {
                        let place = Place::take(waiting);
                        if place.ahead >= normal_world().queue_per_replica {
                            return status(StatusCode::SERVICE_UNAVAILABLE);
                        }
                        slots.acquire().await.expect("never closed")
                    }
                };
                let began = Instant::now();
                tokio::time::sleep(Duration::from_secs_f64(LOCAL_WORK_MS / 1000.0)).await;
                let id = req.uri().path().rsplit('/').next().unwrap_or("0");
                let ask = Request::get(format!("http://{store}/text/{id}"))
                    .header("x-attempt", number(&req, "x-attempt").to_string())
                    .body(Empty::new());
                let Ok(ask) = ask else {
                    return status(StatusCode::BAD_REQUEST);
                };
                let text = match client.request(ask).await {
                    Ok(response) => response.into_body().collect().await,
                    Err(_) => return status(StatusCode::BAD_GATEWAY),
                };
                drop(permit);
                if text.is_err() {
                    return status(StatusCode::BAD_GATEWAY);
                }
                let took = began.elapsed().as_secs_f64() * 1000.0;
                Response::builder()
                    .header("content-type", "text/html; charset=utf-8")
                    .header("server-timing", format!("render;dur={took:.3}"))
                    .body(Full::from(
                        "<!doctype html><title>Article</title><p>Rendered.",
                    ))
                    .expect("a valid response")
            }
        }
    }
}

/// A place in a replica's queue, given back even if the request is dropped.
struct Place<'a> {
    waiting: &'a AtomicU32,
    ahead: u32,
}

impl<'a> Place<'a> {
    fn take(waiting: &'a AtomicU32) -> Self {
        Self {
            waiting,
            ahead: waiting.fetch_add(1, Relaxed),
        }
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.waiting.fetch_sub(1, Relaxed);
    }
}

fn number(req: &Request<Incoming>, name: &str) -> u8 {
    req.headers()
        .get(name)
        .and_then(|v| v.to_str().ok()?.parse().ok())
        .unwrap_or(0)
}

fn status(code: StatusCode) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::default());
    *response.status_mut() = code;
    response
}

/// A server of its own, on its own port. Dropping it kills it mid-work.
struct Backend {
    address: String,
    task: JoinHandle<()>,
}

impl Backend {
    fn site(&self) -> Site {
        let origin = format!("http://{}", self.address);
        origin.parse().expect("its own address")
    }

    async fn start(work: Work) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let work = Arc::new(work);
        let task = tokio::spawn(async move {
            // Connections belong to this task, so they end when it does.
            let mut connections = JoinSet::new();
            // Client cancellation must not kill this backend's work. Its
            // own shutdown, however, must stop even detached jobs.
            let (_lifetime, shutdown) = watch::channel(());
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        let work = work.clone();
                        let shutdown = shutdown.clone();
                        let service = service_fn(move |req| {
                            let work = work.clone();
                            // Like most services, it does not notice that a reader left.
                            let mut stopped = shutdown.clone();
                            let answer = tokio::spawn(async move {
                                tokio::select! {
                                    _ = stopped.changed() => status(StatusCode::SERVICE_UNAVAILABLE),
                                    response = work.run(req) => response,
                                }
                            });
                            async move {
                                let failed = |_| status(StatusCode::INTERNAL_SERVER_ERROR);
                                Ok::<_, Infallible>(answer.await.unwrap_or_else(failed))
                            }
                        });
                        connections.spawn(async move {
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                    Some(_) = connections.join_next() => {}
                }
            }
        });
        Ok(Self { address, task })
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Opens connections that close at once when dropped. Readers who give up leave
/// hundreds of them a second, and a polite close would hold on to every port for
/// half a minute.
#[derive(Clone)]
struct Impatient;

impl tower_service::Service<hyper::Uri> for Impatient {
    type Response = TokioIo<TcpStream>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: hyper::Uri) -> Self::Future {
        Box::pin(async move {
            let address = uri.authority().map_or(String::new(), |a| a.to_string());
            let stream = TcpStream::connect(address).await?;
            stream.set_nodelay(true)?;
            stream.set_zero_linger()?;
            Ok(TokioIo::new(stream))
        })
    }
}

pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod lifetime_tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn dropping_backend_cancels_jobs_even_if_clients_left() {
        let mut leaked = 0;
        for _ in 0..5 {
            let slowness = Arc::new(Mutex::new(1_000.0));
            let backend = Backend::start(Work::Store {
                slowness: slowness.clone(),
                seed: 1,
            })
            .await
            .unwrap();
            let mut client = TcpStream::connect(&backend.address).await.unwrap();
            client
                .write_all(b"GET /text/1 HTTP/1.1\r\nhost: localhost\r\n\r\n")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(client);
            // Render work should survive a client disconnect, but never
            // destruction of the entire backend.
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(Arc::strong_count(&slowness), 2);
            drop(backend);
            tokio::time::sleep(Duration::from_millis(200)).await;
            leaked += usize::from(Arc::strong_count(&slowness) != 1);
        }
        assert_eq!(leaked, 0);
    }
}
