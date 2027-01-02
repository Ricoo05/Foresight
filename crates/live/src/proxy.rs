//! The data path: accepts requests, asks the gate, forwards, and keeps count.
//!
//! Nothing here ever waits for the planner. It reads the setting in force and
//! gets on with it.

use bytes::Bytes;
use foresight_engine::gate::{Gate, Verdict};
use foresight_engine::{
    Estimate, Estimator, Failure, Inflight, MILLI, Micros, Observed, Policy, SECOND, World,
};
use foresight_wire::{
    Body, BoxError, Door, SendError, Site, Upstream, UpstreamOptions, Visit, exchange,
};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body as _, Frame, SizeHint};
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Request, Response, StatusCode};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, watch};
use tokio::task::AbortHandle;

/// Shown to people who are turned away. It tries again by itself, and a little of
/// the wait is random so that everybody does not return at once.
const BUSY_PAGE: &str = include_str!("busy.html");
const MAX_REMEMBERED: usize = 50_000;
/// A client that has not come back this long after a failure has given up.
const GONE_AFTER: Micros = 3 * SECOND;
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a name stays marked as belonging to several visitors.
const SHARED_FOR: Micros = 600 * SECOND;
/// An answer still being sent after this long is a download or a stream. Its pace
/// is the visitor's, so it no longer counts as work for the service.
const STREAMING_AFTER: Micros = SECOND / 2;
/// Cancelling closes a connection, and its port stays taken for up to a minute. There are
/// about 16,000 of them for each service, and running out would look like an outage.
const MAX_CANCELLED: u32 = 5_000;
const PORT_RESTS: Micros = 60 * SECOND;
/// How many requests must be cancelled ahead of others for a trial to tell anything.
const ENOUGH: usize = 16;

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
    site: Site,
    extra: bool,
    up: bool,
    draining: bool,
    /// Requests inside, oldest first.
    inside: BTreeSet<u64>,
    /// Those whose visitors have left, and whose answers are still awaited.
    abandoned: BTreeSet<u64>,
    /// Those the service was told to forget. It may still be working on them.
    cancelled: BTreeSet<u64>,
    /// How many were cancelled lately, and since when that is counted.
    closed: (Micros, u32),
    /// When the last ones finished.
    finished: VecDeque<Micros>,
}

struct Active {
    since: Micros,
    attempt: u8,
    waiting: bool,
    /// When the service began to answer, and the time it says it took.
    answering: Option<(Micros, Option<Micros>)>,
    replica: u32,
    /// How many others were inside that replica when it came.
    met: u32,
    /// Sent to a replica with a free slot, so its time holds no queueing.
    unqueued: bool,
    id: Option<Box<str>>,
    work: Option<AbortHandle>,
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
    /// Answers that have begun, oldest first, to find those that have become streams.
    begun: VecDeque<(Micros, u64)>,
    clients: HashMap<Box<str>, Client_>,
    /// Guessed names that turned out to belong to several visitors, and when.
    shared: HashMap<Box<str>, Micros>,
    failures: VecDeque<(Micros, Box<str>, u64)>,
    next_key: u64,
    /// Never given out twice, or late news about an old replica would hit a new one.
    next_replica: u32,
    counters: Counters,
    notices: Notices,
}

/// Whether the service drops a request once its visitor has left. Some do, and then they
/// must be told. Most carry on regardless, and then only the answer shows when they are
/// done, so it is awaited. Which kind this is cannot be asked, so it is tried out.
#[derive(Default)]
struct Notices {
    /// Trials in a row that say yes.
    yes: u32,
    /// Trials that did not say yes. After each one, more must agree, and the next one
    /// waits longer.
    no: u32,
    /// No trial starts before this.
    rests_until: Micros,
    sure: bool,
    trial: Option<Trial>,
}

/// Abandoned requests were cancelled ahead of others in the queue. If those others
/// finish as if the queue had become shorter, the service noticed.
struct Trial {
    replica: u32,
    ends: Micros,
    /// The usual time between two finishing.
    gap: Micros,
    /// Requests that had enough cancelled ones ahead of them.
    behind: HashSet<u64>,
    ahead: usize,
    finished: usize,
    /// When something last finished, or must have.
    last: Micros,
}

impl Notices {
    fn says_yes(&mut self) {
        self.yes += 1;
        self.sure = self.yes >= 2 + self.no.min(3);
    }

    fn says_no(&mut self, now: Micros) {
        self.yes = 0;
        self.no += 1;
        self.rests_until = now + (SECOND << self.no.min(6));
    }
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
    pub startup_policy: Policy,
    pub seen: Observed,
    pub counters: Counters,
}

struct Ticket {
    key: u64,
    site: Site,
}

impl Proxy {
    /// For a service whose ordinary day is known.
    pub fn new(normal: World, policy: Policy) -> Arc<Self> {
        let slots = Some(normal.slots_per_replica);
        let upstream = UpstreamOptions {
            connect_timeout: Duration::from_secs(1),
            ..Self::patience()
        };
        Self::with(Estimator::new(normal), slots, policy, upstream)
    }

    /// For a website nobody has described. It is let be until it has been learned.
    pub fn learning(replicas: u32, upstream: UpstreamOptions) -> Arc<Self> {
        let estimator = Estimator::learning(replicas);
        Self::with(estimator, None, Policy::default(), upstream)
    }

    /// How long to wait for a service.
    pub fn patience() -> UpstreamOptions {
        UpstreamOptions {
            header_timeout: UPSTREAM_TIMEOUT,
            ..UpstreamOptions::default()
        }
    }

    fn with(
        estimator: Estimator,
        slots_per_replica: Option<u32>,
        policy: Policy,
        upstream: UpstreamOptions,
    ) -> Arc<Self> {
        Arc::new(Self {
            core: Mutex::new(Core {
                gate: Gate::new(policy),
                estimator,
                replicas: Vec::new(),
                starting: Vec::new(),
                active: HashMap::new(),
                begun: VecDeque::new(),
                clients: HashMap::new(),
                shared: HashMap::new(),
                failures: VecDeque::new(),
                next_key: 0,
                next_replica: 0,
                counters: Counters::default(),
                notices: Notices::default(),
            }),
            started: Instant::now(),
            upstream: Upstream::new(upstream),
            policy: watch::channel(policy).0,
            slots_per_replica,
        })
    }

    /// What is wrong with the way to the service, such as a missing certificate file.
    pub fn fault(&self) -> Option<&str> {
        self.upstream.fault()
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

    pub fn add_replica(&self, site: Site, extra: bool) -> u32 {
        let mut core = self.core();
        let id = core.next_replica;
        core.next_replica += 1;
        core.replicas.push(Replica {
            id,
            site,
            extra,
            up: true,
            draining: false,
            inside: BTreeSet::new(),
            abandoned: BTreeSet::new(),
            cancelled: BTreeSet::new(),
            closed: (0, 0),
            finished: VecDeque::new(),
        });
        id
    }

    /// Stop sending new requests. Returns true once nothing is left inside.
    pub fn drain_replica(&self, id: u32) -> bool {
        let mut core = self.core();
        core.tidy(self.now());
        let Some(r) = core.replicas.iter_mut().find(|r| r.id == id) else {
            return true;
        };
        r.draining = true;
        r.inside.is_empty()
    }

    pub fn remove_replica(&self, id: u32) {
        let now = self.now();
        let mut core = self.core();
        // Nothing will be heard of the cancelled ones again. The others end by themselves.
        core.let_go(now, id, u64::MAX, false);
        // Removing the replica cuts the trial short. It tells us nothing.
        core.notices.trial.take_if(|trial| trial.replica == id);
        core.replicas.retain(|r| r.id != id);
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

    /// Whether the service was found to drop requests whose visitors have left.
    pub fn notices_departures(&self) -> bool {
        self.core().notices.sure
    }

    pub fn inflight(&self) -> u32 {
        let mut core = self.core();
        core.tidy(self.now());
        core.active.len() as u32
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
        let mut core = self.core();
        core.tidy(now);
        let usual = core.replicas.iter().filter(|r| r.up && !r.extra).count() as u32;
        let extra_ready = core
            .replicas
            .iter()
            .filter(|r| r.up && r.extra && !r.draining)
            .count() as u8;
        let drops = core.notices.sure;
        core.estimator.set_drops_abandoned(drops);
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
            startup_policy: core.estimator.startup_policy(now, usual, &seen),
            seen,
            counters: core.counters,
        }
    }

    /// Serve visitors until `stop` changes, then finish what is in progress.
    pub async fn serve(self: Arc<Self>, door: Door, stop: watch::Receiver<bool>) {
        let proxy = self.clone();
        // Fixed limits and watchdog fallback must still let long downloads
        // go when the planner stops taking snapshots. Tie maintenance to
        // this server's lifetime so shutdown never leaves a task behind.
        let serve = door.serve(move |visit| proxy.clone().handle(visit), stop);
        tokio::pin!(serve);
        loop {
            tokio::select! {
                () = &mut serve => break,
                () = tokio::time::sleep(Duration::from_millis(250)) => {
                    self.core().tidy(self.now());
                }
            }
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.inflight() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Mark replicas up or down by trying to connect to them.
    pub async fn probe(self: Arc<Self>, every: Duration, patience: Duration) {
        loop {
            tokio::time::sleep(every).await;
            let list: Vec<(u32, Site)> = self
                .core()
                .replicas
                .iter()
                .map(|r| (r.id, r.site.clone()))
                .collect();
            let upstream = &self.upstream;
            let checks = list.into_iter().map(|(id, site)| async move {
                let attempt = upstream.reachable(&site);
                (
                    id,
                    tokio::time::timeout(patience, attempt).await == Ok(true),
                )
            });
            for (id, up) in futures_util::future::join_all(checks).await {
                if let Some(r) = self.core().replicas.iter_mut().find(|r| r.id == id) {
                    r.up = up;
                }
            }
        }
    }

    async fn handle(self: Arc<Self>, visit: Visit) -> Response<Body> {
        let person = wants_page(visit.request.headers());
        let ticket = match self.start(identity(&visit.request, visit.from.ip())) {
            Ok(ticket) => ticket,
            Err(why) => return refusal(StatusCode::SERVICE_UNAVAILABLE, why, person),
        };
        let key = ticket.key;
        let (tx, rx) = oneshot::channel();
        // The work runs on its own, because most services keep working on a request
        // after its client has left, and that work still has to be counted.
        let proxy = self.clone();
        let work = tokio::spawn(async move {
            if let Err(Ok(unwanted)) = tx.send(proxy.forward(ticket, visit).await) {
                // The visitor left before the headers. An event stream has no end.
                if is_event_stream(unwanted.headers()) {
                    return;
                }
                let mut body = unwanted.into_body();
                let drain = async { while let Some(Ok(_)) = body.frame().await {} };
                let _ = tokio::time::timeout(UPSTREAM_TIMEOUT, drain).await;
            }
        });
        if let Some(active) = self.core().active.get_mut(&key) {
            active.work = Some(work.abort_handle());
        }
        let mut guard = HangUp {
            proxy: &self,
            key,
            armed: true,
        };
        let result = rx.await;
        guard.armed = false;
        match result {
            Ok(Ok(response)) => response,
            _ => refusal(StatusCode::BAD_GATEWAY, "backend unavailable", person),
        }
    }

    async fn forward(
        self: &Arc<Self>,
        ticket: Ticket,
        visit: Visit,
    ) -> Result<Response<Body>, SendError> {
        let Ticket { key, site } = ticket;
        // A site over HTTPS answers to its own name. A local one may well want to
        // know which name the visitor used.
        let keep_host = !site.is_https();
        let response = match exchange(visit, &self.upstream, &site, keep_host).await {
            Ok(response) => response,
            Err(error) => {
                if matches!(error, SendError::Connect(_)) {
                    self.mark_down(key);
                }
                self.finish(key, false, None);
                return Err(error);
            }
        };
        let status = response.status();
        let took = server_timing(response.headers());
        if status == StatusCode::SWITCHING_PROTOCOLS {
            // The two now talk for as long as they like, which is not work that can
            // be counted in requests.
            self.finish(key, true, took);
            return Ok(response);
        }
        let ok = !status.is_server_error() && status != StatusCode::TOO_MANY_REQUESTS;
        // A page that fails for its own reasons was still worked on. One that says
        // it is overloaded was not.
        let busy = matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS
                | StatusCode::BAD_GATEWAY
                | StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT
        );
        self.note_room(key, status);
        if is_event_stream(response.headers()) {
            // It stays open for as long as the visitor likes.
            self.finish(key, ok, took);
        }
        self.answering(key, ok, took);
        let proxy = self.clone();
        Ok(response.map(|inner| {
            let tracked = Tracked {
                inner,
                proxy,
                key,
                ok,
                done: !busy,
                took,
                ended: false,
            };
            tracked.boxed_unsync()
        }))
    }

    fn start(&self, id: Option<Identity>) -> Result<Ticket, &'static str> {
        let now = self.now();
        let mut guard = self.core();
        let core = &mut *guard;
        core.tidy(now);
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
            .min_by_key(|&i| core.replicas[i].inside.len());
        let Some(choice) = choice else {
            core.counters.errors += 1;
            core.client_failed(now, id.as_deref(), key);
            return Err("no backend is up");
        };
        let has_room = core.estimator.entered(now);
        let replica = &mut core.replicas[choice];
        let unqueued = match self.slots_per_replica {
            Some(slots) => replica.inside.len() < slots as usize,
            None => has_room,
        };
        let met = replica.inside.len() as u32;
        replica.inside.insert(key);
        let (replica, site) = (replica.id, replica.site.clone());
        core.active.insert(
            key,
            Active {
                since: now,
                attempt,
                waiting: true,
                answering: None,
                replica,
                met,
                unqueued,
                id,
                work: None,
            },
        );
        Ok(Ticket { key, site })
    }

    /// Whether the service had room for this request tells how much it holds.
    fn note_room(&self, key: u64, status: StatusCode) {
        let now = self.now();
        let mut core = self.core();
        let Some((met, since)) = core.active.get(&key).map(|a| (a.met, a.since)) else {
            return;
        };
        match status {
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
                core.estimator.turned_away(met, now.saturating_sub(since))
            }
            // Something behind the service failed, which says nothing about it.
            StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT => {}
            _ => core.estimator.taken_in(met),
        }
    }

    /// The answer has begun to arrive.
    fn answering(&self, key: u64, ok: bool, took: Option<Micros>) {
        let mut core = self.core();
        let now = self.now();
        if let Some(active) = core.active.get_mut(&key).filter(|_| ok) {
            active.answering = Some((now, took));
            core.begun.push_back((now, key));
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
        let (waited, id, replica) = (
            now.saturating_sub(active.since),
            active.id.take(),
            active.replica,
        );
        if let Some(r) = core.replicas.iter_mut().find(|r| r.id == replica) {
            r.abandoned.insert(key);
        }
        core.counters.hung_up += 1;
        core.estimator.hung_up(now, waited);
        core.client_failed(now, id.as_deref(), key);
        if core.notices.sure && core.may_cancel(now, replica, 1) {
            core.cancel(key);
            core.take_out(now, key, false);
            core.counters.wasted += 1;
        } else {
            core.try_cancelling(now, replica);
        }
    }

    /// The backend is done with this request, one way or another.
    /// `done` is false when the service was overloaded or out of reach.
    fn finish(&self, key: u64, ok: bool, took: Option<Micros>) {
        self.settle(key, ok, ok, took);
    }

    fn settle(&self, key: u64, ok: bool, done: bool, took: Option<Micros>) {
        let now = self.now();
        self.core().settle(now, key, ok, done, took);
    }
}

impl Core {
    /// Everything that is due because time has passed. Each request does this first, so
    /// that the limits hold even if the planner never looks. It costs little, because
    /// each thing that is due is at the front of a queue and is dealt with once.
    fn tidy(&mut self, now: Micros) {
        self.let_streams_go(now);
        self.forget_the_gone(now);
        self.settle_the_trial(now);
    }

    /// Stop counting answers that have become downloads or streams.
    fn let_streams_go(&mut self, now: Micros) {
        while self
            .begun
            .front()
            .is_some_and(|b| b.0 + STREAMING_AFTER < now)
        {
            let key = self.begun.pop_front().expect("just seen").1;
            if let Some((_, took)) = self.active.get(&key).and_then(|a| a.answering) {
                self.settle(now, key, true, true, took);
            }
        }
    }

    fn settle(&mut self, now: Micros, key: u64, ok: bool, done: bool, took: Option<Micros>) {
        let Some(active) = self.take_out(now, key, done) else {
            return;
        };
        if done {
            self.finished(now, key, active.replica);
        }
        if ok {
            // Backends that do not report their own timing are timed from here, but
            // only when the request did not have to queue first.
            let own = active.unqueued.then(|| {
                let end = active.answering.map_or(now, |a| a.0);
                end.saturating_sub(active.since)
            });
            if let Some(took) = took.or(own) {
                self.estimator.served(now, took);
            }
        }
        if !active.waiting {
            self.counters.wasted += 1;
        } else if ok {
            self.counters.answered += 1;
            self.estimator
                .answered(now, now.saturating_sub(active.since));
            if let Some(id) = active.id
                && self.clients.get(&id).is_some_and(|c| c.key == key)
            {
                self.clients.remove(&id);
            }
        } else {
            self.counters.errors += 1;
            self.client_failed(now, active.id.as_deref(), key);
        }
    }

    fn take_out(&mut self, now: Micros, key: u64, done: bool) -> Option<Active> {
        let active = self.active.remove(&key)?;
        self.estimator.left(now, done);
        if let Some(r) = self.replicas.iter_mut().find(|r| r.id == active.replica) {
            r.inside.remove(&key);
            r.abandoned.remove(&key);
            r.cancelled.remove(&key);
        }
        Some(active)
    }

    fn may_cancel(&mut self, now: Micros, replica: u32, more: usize) -> bool {
        let Some(r) = self.replicas.iter_mut().find(|r| r.id == replica) else {
            return false;
        };
        if r.closed.0 + PORT_RESTS <= now {
            r.closed = (now, 0);
        }
        let total = r.closed.1.saturating_add(more as u32);
        let may = total <= MAX_CANCELLED;
        if may {
            r.closed.1 = total;
        }
        may
    }

    /// Tell the service to forget a request.
    fn cancel(&mut self, key: u64) {
        if let Some(work) = self.active.get_mut(&key).and_then(|a| a.work.take()) {
            work.abort();
        }
    }

    fn finished(&mut self, now: Micros, key: u64, replica: u32) {
        let Some(r) = self.replicas.iter_mut().find(|r| r.id == replica) else {
            return;
        };
        r.finished.push_back(now);
        while r.finished.len() > 1024 || r.finished.front().is_some_and(|t| t + SECOND < now) {
            r.finished.pop_front();
        }
        let Some(trial) = self.notices.trial.as_mut().filter(|t| t.replica == replica) else {
            return;
        };
        trial.last = now;
        if trial.behind.contains(&key) {
            trial.finished += usize::from(now <= trial.ends);
            // Services take requests in turn, so those ahead of it are done.
            self.let_go(now, replica, key, true);
        }
    }

    /// Stop counting the cancelled requests that came before this one.
    fn let_go(&mut self, now: Micros, replica: u32, before: u64, done: bool) {
        let Some(r) = self.replicas.iter().find(|r| r.id == replica) else {
            return;
        };
        for key in r.cancelled.range(..before).copied().collect::<Vec<_>>() {
            self.take_out(now, key, done);
            self.counters.wasted += 1;
        }
    }

    /// Cancel the abandoned requests at a replica, if that will teach something.
    fn try_cancelling(&mut self, now: Micros, replica: u32) {
        let Some(r) = self.replicas.iter_mut().find(|r| r.id == replica) else {
            return;
        };
        if self.notices.trial.is_some()
            || now < self.notices.rests_until
            || r.abandoned.len() < ENOUGH
            || r.finished.len() < 8
            || r.finished.back().is_some_and(|t| t + SECOND < now)
        {
            return;
        }
        let (mut ahead, mut others, mut behind) = (0, 0, HashSet::new());
        for key in &r.inside {
            // With too many others ahead, an unsteady pace would hide the difference.
            if !behind.is_empty() || ahead >= ENOUGH.max(others) {
                if !r.abandoned.contains(key) {
                    behind.insert(*key);
                }
            } else if r.abandoned.contains(key) {
                ahead += 1;
            } else {
                others += 1;
            }
        }
        let (gap, count) = (
            now.saturating_sub(r.finished[0]) / r.finished.len() as u64,
            r.abandoned.len(),
        );
        if behind.len() < ahead || ahead < ENOUGH || !self.may_cancel(now, replica, count) {
            return;
        }
        self.notices.trial = Some(Trial {
            replica,
            ends: now + gap * (ahead + others) as u64,
            gap,
            behind,
            ahead,
            finished: 0,
            last: now,
        });
        let Some(r) = self.replicas.iter_mut().find(|r| r.id == replica) else {
            return;
        };
        r.cancelled = std::mem::take(&mut r.abandoned);
        for key in r.cancelled.clone() {
            self.cancel(key);
        }
    }

    /// Pass on the departures that were held back until now.
    fn drop_abandoned(&mut self, now: Micros) {
        let held: Vec<(u32, u64)> = self
            .replicas
            .iter()
            .flat_map(|r| r.abandoned.iter().map(|key| (r.id, *key)))
            .collect();
        for (replica, key) in held {
            if self.may_cancel(now, replica, 1) {
                self.cancel(key);
                self.take_out(now, key, false);
                self.counters.wasted += 1;
            }
        }
    }

    /// The oldest request at a replica, if it was cancelled.
    fn next_cancelled(&self, replica: u32) -> Option<u64> {
        let r = self.replicas.iter().find(|r| r.id == replica)?;
        r.inside
            .first()
            .copied()
            .filter(|k| r.cancelled.contains(k))
    }

    /// Cancelled requests count until the service must be done with them.
    fn settle_the_trial(&mut self, now: Micros) {
        let Some(trial) = &self.notices.trial else {
            return;
        };
        let (replica, gap, mut last) = (trial.replica, trial.gap, trial.last);
        if trial.finished * 2 >= trial.ahead {
            self.notices.says_yes();
            self.notices.trial = None;
            self.let_go(now, replica, u64::MAX, false);
            if self.notices.sure {
                self.drop_abandoned(now);
            }
            return;
        }
        // Nothing tells when they finish while no others are ahead of them.
        while let Some(key) = self.next_cancelled(replica).filter(|_| last + gap <= now) {
            last += gap;
            self.take_out(now, key, true);
            self.counters.wasted += 1;
        }
        let left = self.replicas.iter().find(|r| r.id == replica);
        let over = left.is_none_or(|r| r.cancelled.is_empty());
        let trial = self.notices.trial.as_mut().expect("just seen");
        trial.last = last;
        if now >= trial.ends && over {
            // Sites that carry on score below 15% almost every time, and sites that drop
            // work rarely below 50%. In between, the trial says nothing.
            if trial.finished * 4 < trial.ahead {
                self.notices.says_no(now);
            }
            self.notices.trial = None;
        }
    }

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
struct Tracked {
    inner: Body,
    proxy: Arc<Proxy>,
    key: u64,
    ok: bool,
    done: bool,
    took: Option<Micros>,
    ended: bool,
}

impl hyper::body::Body for Tracked {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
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

fn refusal(status: StatusCode, why: &'static str, person: bool) -> Response<Body> {
    let text: Bytes = if person { BUSY_PAGE.into() } else { why.into() };
    let mut response = Response::new(Full::new(text).map_err(Into::into).boxed_unsync());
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

    #[test]
    fn a_trial_at_a_removed_replica_is_not_a_no() {
        let proxy = Proxy::learning(1, Proxy::patience());
        let id = proxy.add_replica("http://127.0.0.1:9".parse().unwrap(), false);
        let enter = || proxy.start(None).expect("no limits").key;
        let inside: Vec<u64> = (0..2 * ENOUGH).map(|_| enter()).collect();
        for _ in 0..8 {
            proxy.finish(enter(), true, None);
        }
        for key in &inside[..ENOUGH] {
            proxy.hang_up(*key);
        }
        assert!(proxy.core().notices.trial.is_some());
        proxy.remove_replica(id);
        // The other half can still finish after removal.
        for key in &inside[ENOUGH..] {
            proxy.finish(*key, true, None);
        }
        assert_eq!(proxy.inflight(), 0);
        assert_eq!(proxy.counters().wasted, ENOUGH as u64);
        // Long after the trial would have ended.
        proxy.core().settle_the_trial(600 * SECOND);
        let core = proxy.core();
        assert!(core.notices.trial.is_none());
        assert_eq!((core.notices.no, core.notices.rests_until), (0, 0));
    }
}
