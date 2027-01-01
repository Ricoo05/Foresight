//! The data path: accepts requests, asks the gate, forwards, and keeps count.
//!
//! Nothing here ever waits for the planner. It reads the setting in force and
//! gets on with it.

use bytes::Bytes;
use foresight_engine::gate::{Gate, Verdict};
use foresight_engine::{
    Estimate, Estimator, Failure, Inflight, MILLI, Micros, Observed, Policy, SECOND, World,
};
use http_body_util::{BodyExt, Either, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, oneshot, watch};

/// Shown to people who are turned away. It tries again by itself, and a little of
/// the wait is random so that everybody does not return at once.
const BUSY_PAGE: &str = include_str!("busy.html");
const MAX_CONNECTIONS: usize = 8_192;
const MAX_REMEMBERED: usize = 50_000;
/// A client that has not come back this long after a failure has given up.
const GONE_AFTER: Micros = 3 * SECOND;
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a name stays marked as belonging to several visitors.
const SHARED_FOR: Micros = 600 * SECOND;
/// An answer still being sent after this long is a download or a stream. Its pace
/// is the visitor's, so it no longer counts as work for the service.
const STREAMING_AFTER: Micros = SECOND / 2;

pub type Reply = Response<Either<Full<Bytes>, Tracked>>;
type Upstream = Client<HttpConnector, Incoming>;

/// Running totals, from the proxy's side of the wire.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub arrivals: u64,
    pub attempts: u64,
    pub answered: u64,
    /// Turned away by the gate.
    pub refused: u64,
    /// The client left before the answer was ready.
    pub hung_up: u64,
    /// The backend failed or could not be reached.
    pub errors: u64,
    /// Work finished for clients who had already left.
    pub wasted: u64,
}

struct Replica {
    id: u32,
    authority: String,
    extra: bool,
    up: bool,
    draining: bool,
    inflight: u32,
}

struct Active {
    since: Micros,
    attempt: u8,
    waiting: bool,
    /// When the service began to answer, and the time it says it took.
    answering: Option<(Micros, Option<Micros>)>,
    replica: u32,
    /// Sent to a replica with a free slot, so its time holds no queueing.
    unqueued: bool,
    id: Option<Box<str>>,
}

#[derive(Clone, Copy)]
struct Client_ {
    attempt: u8,
    /// Which attempt this describes, so that late news about an older one is ignored.
    key: u64,
    failed_at: Option<Micros>,
}

struct Core {
    gate: Gate,
    estimator: Estimator,
    replicas: Vec<Replica>,
    starting: Vec<Micros>,
    active: HashMap<u64, Active>,
    clients: HashMap<Box<str>, Client_>,
    /// Guessed names that turned out to belong to several visitors, and when.
    shared: HashMap<Box<str>, Micros>,
    failures: VecDeque<(Micros, Box<str>, u64)>,
    next_key: u64,
    counters: Counters,
}

pub struct Proxy {
    core: Mutex<Core>,
    started: Instant,
    upstream: Upstream,
    policy: watch::Sender<Policy>,
    /// Requests one replica handles at once, if somebody said.
    slots_per_replica: Option<u32>,
}

/// What the planner needs to know about this moment.
pub struct Look {
    pub now: Micros,
    pub estimate: Estimate,
    /// An ordinary day at this service, if that had to be learned.
    pub ordinary: Option<World>,
    /// False while too little has been seen to plan with.
    pub ready: bool,
    pub seen: Observed,
    pub counters: Counters,
}

struct Ticket {
    key: u64,
    authority: String,
}

impl Proxy {
    /// For a service whose ordinary day is known.
    pub fn new(normal: World, policy: Policy) -> Arc<Self> {
        let slots = Some(normal.slots_per_replica);
        Self::with(Estimator::new(normal), slots, policy)
    }

    /// For a website nobody has described. It is let be until it has been learned.
    pub fn learning(replicas: u32) -> Arc<Self> {
        Self::with(Estimator::learning(replicas), None, Policy::default())
    }

    fn with(estimator: Estimator, slots_per_replica: Option<u32>, policy: Policy) -> Arc<Self> {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(Duration::from_secs(1)));
        Arc::new(Self {
            core: Mutex::new(Core {
                gate: Gate::new(policy),
                estimator,
                replicas: Vec::new(),
                starting: Vec::new(),
                active: HashMap::new(),
                clients: HashMap::new(),
                shared: HashMap::new(),
                failures: VecDeque::new(),
                next_key: 0,
                counters: Counters::default(),
            }),
            started: Instant::now(),
            upstream: Client::builder(TokioExecutor::new())
                .pool_timer(TokioTimer::new())
                .pool_idle_timeout(Duration::from_secs(20))
                .build(connector),
            policy: watch::channel(policy).0,
            slots_per_replica,
        })
    }

    fn core(&self) -> MutexGuard<'_, Core> {
        // A panic while holding the lock leaves plain counters behind, and serving
        // with a slightly wrong count beats not serving at all.
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn now(&self) -> Micros {
        self.started.elapsed().as_micros() as Micros
    }

    pub fn policy(&self) -> Policy {
        *self.policy.borrow()
    }

    /// Be told whenever the setting changes.
    pub fn follow(&self) -> watch::Receiver<Policy> {
        self.policy.subscribe()
    }

    pub fn set_policy(&self, policy: Policy) {
        self.core().gate.set(policy);
        self.policy
            .send_if_modified(|p| std::mem::replace(p, policy) != policy);
    }

    pub fn add_replica(&self, authority: String, extra: bool) -> u32 {
        let mut core = self.core();
        let id = core.replicas.iter().map(|r| r.id + 1).max().unwrap_or(0);
        core.replicas.push(Replica {
            id,
            authority,
            extra,
            up: true,
            draining: false,
            inflight: 0,
        });
        id
    }

    /// Stop sending new requests. Returns true once nothing is left inside.
    pub fn drain_replica(&self, id: u32) -> bool {
        let mut core = self.core();
        let Some(r) = core.replicas.iter_mut().find(|r| r.id == id) else {
            return true;
        };
        r.draining = true;
        r.inflight == 0
    }

    pub fn remove_replica(&self, id: u32) {
        self.core().replicas.retain(|r| r.id != id);
    }

    /// Tell the planner which extra replicas are on their way, and when they are due.
    pub fn set_starting(&self, due: Vec<Micros>) {
        self.core().starting = due;
    }

    pub fn counters(&self) -> Counters {
        self.core().counters
    }

    /// Whether enough has been seen to plan with.
    pub fn ready(&self) -> bool {
        self.core().estimator.ready()
    }

    pub fn inflight(&self) -> u32 {
        self.core().active.len() as u32
    }

    /// Replicas able to serve: the usual ones, then extra ones.
    pub fn serving(&self) -> (u32, u32) {
        let core = self.core();
        let count = |extra| {
            core.replicas
                .iter()
                .filter(|r| r.up && !r.draining && r.extra == extra)
                .count() as u32
        };
        (count(false), count(true))
    }

    pub fn look(&self) -> Look {
        let now = self.now();
        self.let_streams_go(now);
        let mut core = self.core();
        core.forget_the_gone(now);
        let usual = core.replicas.iter().filter(|r| r.up && !r.extra).count() as u32;
        let extra_ready = core
            .replicas
            .iter()
            .filter(|r| r.up && r.extra && !r.draining)
            .count() as u8;
        let estimate = core.estimator.estimate(now, usual);
        let inflight = core.active.values().map(|a| Inflight {
            age: now.saturating_sub(a.since),
            attempt: a.attempt,
            client_waiting: a.waiting,
        });
        let failures = core.failures.iter().filter_map(|(at, id, key)| {
            let client = core
                .clients
                .get(id)
                .filter(|c| c.key == *key && c.failed_at.is_some())?;
            Some(Failure {
                age: now.saturating_sub(*at),
                attempt: client.attempt,
            })
        });
        let seen = Observed {
            inflight: inflight.collect(),
            failures: failures.collect(),
            retry_tokens: core.gate.tokens(),
            extra_ready,
            starting: core
                .starting
                .iter()
                .map(|due| due.saturating_sub(now))
                .collect(),
        };
        Look {
            now,
            estimate,
            ordinary: core.estimator.ordinary(),
            ready: core.estimator.ready(),
            seen,
            counters: core.counters,
        }
    }

    /// Accept connections until `stop` changes, then finish what is in progress.
    pub async fn serve(self: Arc<Self>, listener: TcpListener, mut stop: watch::Receiver<bool>) {
        let room = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            let permit = room.clone().acquire_owned().await.expect("never closed");
            let accepted = tokio::select! {
                a = listener.accept() => a,
                () = told_to_stop(&mut stop) => break,
            };
            let Ok((stream, from)) = accepted else {
                // Usually out of file descriptors. Give others time to close.
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            };
            let _ = stream.set_nodelay(true);
            let proxy = self.clone();
            let mut stop = stop.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let service = service_fn(move |req| proxy.clone().handle(req, from));
                let connection = hyper::server::conn::http1::Builder::new()
                    .timer(TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(30))
                    .serve_connection(TokioIo::new(stream), service);
                let mut connection = std::pin::pin!(connection);
                tokio::select! {
                    _ = connection.as_mut() => return,
                    () = told_to_stop(&mut stop) => connection.as_mut().graceful_shutdown(),
                }
                let _ = connection.await;
            });
        }
        drop(listener);
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.inflight() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Mark replicas up or down by trying to connect to them.
    pub async fn probe(self: Arc<Self>, every: Duration, patience: Duration) {
        loop {
            tokio::time::sleep(every).await;
            let list: Vec<(u32, String)> = self
                .core()
                .replicas
                .iter()
                .map(|r| (r.id, r.authority.clone()))
                .collect();
            let checks = list.into_iter().map(|(id, authority)| async move {
                let attempt = TcpStream::connect(&authority);
                let up = matches!(tokio::time::timeout(patience, attempt).await, Ok(Ok(_)));
                (id, up)
            });
            for (id, up) in futures_util::future::join_all(checks).await {
                if let Some(r) = self.core().replicas.iter_mut().find(|r| r.id == id) {
                    r.up = up;
                }
            }
        }
    }

    async fn handle(
        self: Arc<Self>,
        req: Request<Incoming>,
        from: SocketAddr,
    ) -> Result<Reply, Infallible> {
        let person = wants_page(req.headers());
        let ticket = match self.start(identity(&req, from.ip())) {
            Ok(ticket) => ticket,
            Err(why) => return Ok(refusal(StatusCode::SERVICE_UNAVAILABLE, why, person)),
        };
        let key = ticket.key;
        let (tx, rx) = oneshot::channel();
        // The work runs on its own, because a backend keeps working on a request
        // after its client has left, and that work still has to be counted.
        let proxy = self.clone();
        tokio::spawn(async move {
            if let Err(Ok(unwanted)) = tx.send(proxy.forward(ticket, req).await) {
                let mut body = unwanted.into_body();
                let drain = async { while let Some(Ok(_)) = body.frame().await {} };
                let _ = tokio::time::timeout(UPSTREAM_TIMEOUT, drain).await;
            }
        });
        let mut guard = HangUp {
            proxy: &self,
            key,
            armed: true,
        };
        let result = rx.await;
        guard.armed = false;
        Ok(match result {
            Ok(Ok(response)) => response.map(Either::Right),
            _ => refusal(StatusCode::BAD_GATEWAY, "backend unavailable", person),
        })
    }

    async fn forward(
        self: &Arc<Self>,
        ticket: Ticket,
        req: Request<Incoming>,
    ) -> Result<Response<Tracked>, ()> {
        let key = ticket.key;
        let (mut parts, body) = req.into_parts();
        clean_headers(&mut parts.headers);
        let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let uri = Uri::builder()
            .scheme("http")
            .authority(ticket.authority.as_str())
            .path_and_query(path)
            .build();
        let Ok(uri) = uri else {
            self.finish(key, false, None);
            return Err(());
        };
        parts.uri = uri;
        let sent = self.upstream.request(Request::from_parts(parts, body));
        match tokio::time::timeout(UPSTREAM_TIMEOUT, sent).await {
            Ok(Ok(mut response)) => {
                let status = response.status();
                let took = server_timing(response.headers());
                let ok = !status.is_server_error() && status != StatusCode::TOO_MANY_REQUESTS;
                // A page that fails for its own reasons was still worked on. One that
                // says it is overloaded was not.
                let busy = matches!(
                    status,
                    StatusCode::TOO_MANY_REQUESTS
                        | StatusCode::BAD_GATEWAY
                        | StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT
                );
                if is_event_stream(response.headers()) {
                    // It stays open for as long as the visitor likes.
                    self.finish(key, ok, took);
                }
                self.answering(key, ok, took);
                clean_headers(response.headers_mut());
                let proxy = self.clone();
                Ok(response.map(|inner| Tracked {
                    inner,
                    proxy,
                    key,
                    ok,
                    done: !busy,
                    took,
                    ended: false,
                }))
            }
            Ok(Err(error)) => {
                if error.is_connect() {
                    self.mark_down(key);
                }
                self.finish(key, false, None);
                Err(())
            }
            Err(_) => {
                self.finish(key, false, None);
                Err(())
            }
        }
    }

    fn start(&self, id: Option<Identity>) -> Result<Ticket, &'static str> {
        let now = self.now();
        let mut guard = self.core();
        let core = &mut *guard;
        let key = core.next_key;
        core.next_key += 1;
        let sure = id.as_ref().is_some_and(|id| id.sure);
        let id = id.filter(|id| id.sure || core.is_one_visitor(now, &id.text));
        let id = id.map(|id| id.text);
        let before = id
            .as_ref()
            .and_then(|id| core.clients.get(id).copied())
            // Only after a failure is a second request likely to be a second try.
            .filter(|c| sure || c.failed_at.is_some());
        let attempt = before.map_or(0, |c| c.attempt.saturating_add(1));
        match before {
            None => {
                core.counters.arrivals += 1;
                core.estimator.arrival(now);
            }
            Some(Client_ {
                failed_at: Some(at),
                attempt,
                ..
            }) => {
                core.estimator.retried(now, attempt, now.saturating_sub(at));
            }
            // The client is back before its last connection was seen to close.
            Some(_) => {}
        }
        core.counters.attempts += 1;
        if let Some(id) = &id {
            core.clients.insert(
                id.clone(),
                Client_ {
                    attempt,
                    key,
                    failed_at: None,
                },
            );
        }
        let inside = core.active.len() as u32;
        let refused = match core.gate.admit(attempt > 0, inside) {
            Verdict::Admit => None,
            Verdict::RetryBudgetSpent => Some("too many retries"),
            Verdict::TooManyInflight => Some("too busy"),
        };
        if let Some(why) = refused {
            core.counters.refused += 1;
            core.client_failed(now, id.as_deref(), key);
            return Err(why);
        }
        let turn = key as usize;
        let count = core.replicas.len().max(1);
        let choice = (0..core.replicas.len())
            .map(|i| (i + turn) % count)
            .filter(|&i| core.replicas[i].up && !core.replicas[i].draining)
            .min_by_key(|&i| core.replicas[i].inflight);
        let Some(choice) = choice else {
            core.counters.errors += 1;
            core.client_failed(now, id.as_deref(), key);
            return Err("no backend is up");
        };
        let has_room = core.estimator.entered(now);
        let replica = &mut core.replicas[choice];
        let unqueued = match self.slots_per_replica {
            Some(slots) => replica.inflight < slots,
            None => has_room,
        };
        replica.inflight += 1;
        let (replica, authority) = (replica.id, replica.authority.clone());
        core.active.insert(
            key,
            Active {
                since: now,
                attempt,
                waiting: true,
                answering: None,
                replica,
                unqueued,
                id,
            },
        );
        Ok(Ticket { key, authority })
    }

    /// The answer has begun to arrive.
    fn answering(&self, key: u64, ok: bool, took: Option<Micros>) {
        let now = self.now();
        if let Some(active) = self.core().active.get_mut(&key).filter(|_| ok) {
            active.answering = Some((now, took));
        }
    }

    /// Stop counting answers that have become downloads or streams.
    fn let_streams_go(&self, now: Micros) {
        let streams: Vec<(u64, Option<Micros>)> = self
            .core()
            .active
            .iter()
            .filter_map(|(key, a)| Some((*key, a.answering?)))
            .filter(|(_, (at, _))| at + STREAMING_AFTER < now)
            .map(|(key, (_, took))| (key, took))
            .collect();
        for (key, took) in streams {
            self.finish(key, true, took);
        }
    }

    fn mark_down(&self, key: u64) {
        let mut core = self.core();
        let Some(id) = core.active.get(&key).map(|a| a.replica) else {
            return;
        };
        if let Some(r) = core.replicas.iter_mut().find(|r| r.id == id) {
            r.up = false;
        }
    }

    /// The client left. The backend may still be working.
    fn hang_up(&self, key: u64) {
        let now = self.now();
        let mut core = self.core();
        let Some(active) = core.active.get_mut(&key).filter(|a| a.waiting) else {
            return;
        };
        active.waiting = false;
        let (waited, id) = (now.saturating_sub(active.since), active.id.take());
        core.counters.hung_up += 1;
        core.estimator.hung_up(now, waited);
        core.client_failed(now, id.as_deref(), key);
    }

    /// The backend is done with this request, one way or another.
    /// `done` is false when the service was overloaded or out of reach.
    fn finish(&self, key: u64, ok: bool, took: Option<Micros>) {
        self.settle(key, ok, ok, took);
    }

    fn settle(&self, key: u64, ok: bool, done: bool, took: Option<Micros>) {
        let now = self.now();
        let mut core = self.core();
        let Some(active) = core.active.remove(&key) else {
            return;
        };
        core.estimator.left(now, done);
        if let Some(r) = core.replicas.iter_mut().find(|r| r.id == active.replica) {
            r.inflight = r.inflight.saturating_sub(1);
        }
        if ok {
            // Backends that do not report their own timing are timed from here, but
            // only when the request did not have to queue first.
            let own = active.unqueued.then(|| {
                let end = active.answering.map_or(now, |a| a.0);
                end.saturating_sub(active.since)
            });
            if let Some(took) = took.or(own) {
                core.estimator.served(now, took);
            }
        }
        if !active.waiting {
            core.counters.wasted += 1;
        } else if ok {
            core.counters.answered += 1;
            core.estimator
                .answered(now, now.saturating_sub(active.since));
            if let Some(id) = active.id
                && core.clients.get(&id).is_some_and(|c| c.key == key)
            {
                core.clients.remove(&id);
            }
        } else {
            core.counters.errors += 1;
            core.client_failed(now, active.id.as_deref(), key);
        }
    }
}

impl Core {
    /// Whether a guessed name seems to belong to one visitor. A browser drops its
    /// first request when it asks again, so two that wait at the same time must come
    /// from two visitors, such as colleagues behind one address.
    fn is_one_visitor(&mut self, now: Micros, name: &str) -> bool {
        if self
            .clients
            .get(name)
            .is_some_and(|c| c.failed_at.is_none())
        {
            if self.shared.len() >= MAX_REMEMBERED {
                self.shared.clear();
            }
            self.shared.insert(name.into(), now);
        }
        self.shared.get(name).is_none_or(|at| at + SHARED_FOR < now)
    }

    fn client_failed(&mut self, now: Micros, id: Option<&str>, key: u64) {
        let Some(id) = id else { return };
        let Some(client) = self.clients.get_mut(id).filter(|c| c.key == key) else {
            return;
        };
        client.failed_at = Some(now);
        self.failures.push_back((now, id.into(), key));
        if self.failures.len() > MAX_REMEMBERED {
            self.forget_oldest();
        }
    }

    fn forget_oldest(&mut self) -> Option<Client_> {
        let (_, id, key) = self.failures.pop_front()?;
        let client = *self
            .clients
            .get(&id)
            .filter(|c| c.key == key && c.failed_at.is_some())?;
        self.clients.remove(&id);
        Some(client)
    }

    fn forget_the_gone(&mut self, now: Micros) {
        while self
            .failures
            .front()
            .is_some_and(|f| f.0 + GONE_AFTER < now)
        {
            if let Some(client) = self.forget_oldest()
                && client.attempt < self.estimator.max_retries()
            {
                self.estimator.walked_away(now);
            }
        }
    }
}

/// Waits for the signal. If nobody is left to give it, waits for ever.
async fn told_to_stop(stop: &mut watch::Receiver<bool>) {
    if stop.wait_for(|s| *s).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Reports that the client left, unless told that it got its answer.
struct HangUp<'a> {
    proxy: &'a Proxy,
    key: u64,
    armed: bool,
}

impl Drop for HangUp<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.proxy.hang_up(self.key);
        }
    }
}

/// A response body that reports when it has been delivered.
pub struct Tracked {
    inner: Incoming,
    proxy: Arc<Proxy>,
    key: u64,
    ok: bool,
    done: bool,
    took: Option<Micros>,
    ended: bool,
}

impl Body for Tracked {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx));
        match &frame {
            None => self.ended = true,
            Some(Err(_)) => {
                self.ok = false;
                self.done = false;
            }
            Some(Ok(_)) => {}
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        if self.ok && !self.ended && !self.inner.is_end_stream() {
            self.proxy.hang_up(self.key);
        }
        self.proxy.settle(self.key, self.ok, self.done, self.took);
    }
}

fn refusal(status: StatusCode, why: &'static str, person: bool) -> Reply {
    let text: Bytes = if person { BUSY_PAGE.into() } else { why.into() };
    let mut response = Response::new(Either::Left(Full::new(text)));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert("x-foresight", HeaderValue::from_static(why));
    headers.insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let kind = if person {
        "text/html; charset=utf-8"
    } else {
        "text/plain; charset=utf-8"
    };
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
    response
}

/// Whether a person is about to look at the answer.
fn wants_page(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/html"))
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim_start().starts_with("text/event-stream"))
}

/// Who is asking, for recognising a second try.
struct Identity {
    text: Box<str>,
    /// The client named the request itself. Otherwise this is a good guess.
    sure: bool,
}

/// Programs can name their requests. People press refresh, so the same page asked
/// for by the same browser at the same address is taken to be the same wish.
fn identity<B>(req: &Request<B>, from: IpAddr) -> Option<Identity> {
    if let Some(text) = request_id(req.headers()) {
        return Some(Identity { text, sure: true });
    }
    let mut hash = DefaultHasher::new();
    from.hash(&mut hash);
    req.method().as_str().hash(&mut hash);
    req.uri()
        .path_and_query()
        .map(|p| p.as_str())
        .hash(&mut hash);
    for name in ["x-forwarded-for", "user-agent", "cookie"] {
        req.headers()
            .get(name)
            .map(|v| v.as_bytes())
            .hash(&mut hash);
    }
    let text = format!("guess {:x}", hash.finish()).into();
    Some(Identity { text, sure: false })
}

fn request_id(headers: &HeaderMap) -> Option<Box<str>> {
    let value = headers
        .get("x-request-id")
        .or_else(|| headers.get("idempotency-key"))?;
    let text = value.to_str().ok()?;
    (!text.is_empty() && text.len() <= 128).then(|| text.into())
}

/// Reads `dur` in milliseconds from the first metric that has one.
fn server_timing(headers: &HeaderMap) -> Option<Micros> {
    let text = headers.get("server-timing")?.to_str().ok()?;
    let value = text
        .split([';', ','])
        .find_map(|part| part.trim().strip_prefix("dur="))?;
    let ms: f64 = value.trim_matches('"').parse().ok()?;
    (ms.is_finite() && (0.0..3_600_000.0).contains(&ms)).then_some((ms * MILLI as f64) as Micros)
}

/// Drop headers that describe one connection and must not be passed on.
fn clean_headers(headers: &mut HeaderMap) {
    let named: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();
    for name in named {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(list: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in list {
            map.append(*name, HeaderValue::from_bytes(value.as_bytes()).unwrap());
        }
        map
    }

    #[test]
    fn server_timing_accepts_only_sane_numbers() {
        let read = |text: &str| server_timing(&headers(&[("server-timing", text)]));
        assert_eq!(read("render;dur=41.5"), Some(41_500));
        assert_eq!(read("cache;desc=hit, render; dur=3"), Some(3_000));
        assert_eq!(read("render;dur=\"7\""), Some(7_000));
        for bad in [
            "", "render", "dur=", "dur=-1", "dur=NaN", "dur=inf", "dur=1e99", "dur=x",
        ] {
            assert_eq!(read(bad), None, "{bad}");
        }
    }

    #[test]
    fn connection_headers_are_removed_with_everything_they_name() {
        let mut map = headers(&[
            ("connection", "close, X-Secret"),
            ("x-secret", "1"),
            ("te", "trailers"),
            ("transfer-encoding", "chunked"),
            ("accept", "*/*"),
        ]);
        clean_headers(&mut map);
        assert_eq!(
            map.keys().map(|k| k.as_str()).collect::<Vec<_>>(),
            ["accept"]
        );
    }

    #[test]
    fn odd_request_ids_are_ignored() {
        assert_eq!(
            request_id(&headers(&[("x-request-id", "abc")])).as_deref(),
            Some("abc")
        );
        assert_eq!(
            request_id(&headers(&[("idempotency-key", "k")])).as_deref(),
            Some("k")
        );
        assert!(request_id(&headers(&[("x-request-id", "")])).is_none());
        assert!(request_id(&headers(&[("x-request-id", &"a".repeat(129))])).is_none());
        assert!(request_id(&headers(&[("x-request-id", "\u{e9}")])).is_none());
    }
}
