//! The page and its data. Answers only to this computer.

use crate::demo::{Change, Controls, Demo, lock};
use crate::feed::Source;
use crate::proxy::Proxy;
use crate::steer::{Reason, Steering};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use foresight_engine::{Check, Future, Mode, Policy, World};
use futures_util::{Stream, StreamExt, stream};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

const TICK: Duration = Duration::from_millis(250);
const FRAMES_KEPT: usize = 240;
const NOTES_KEPT: usize = 40;
/// Requests a page must send to change anything. Other sites cannot add it.
const TOKEN_HEADER: &str = "x-foresight-control";

/// The present moment, sent four times a second.
#[derive(Clone, Serialize)]
struct FrameOut {
    /// Milliseconds since the start.
    t: u64,
    /// The one that Foresight steers comes last.
    lanes: Vec<LaneOut>,
    mode: Mode,
    reason: Option<Reason>,
    #[serde(flatten)]
    demo: Option<DemoOut>,
    #[serde(skip_serializing_if = "Option::is_none")]
    site: Option<SiteOut>,
}

/// What only the demo has.
#[derive(Clone, Serialize)]
struct DemoOut {
    edits: usize,
    sites: Vec<(Box<str>, usize)>,
    source: Source,
    controls: Controls,
    /// Seconds left of a timed slowdown.
    outage: Option<f64>,
}

/// What only a protected website has.
#[derive(Clone, Serialize)]
struct SiteOut {
    /// The website's own addresses.
    at: Vec<String>,
    /// Where visitors connect.
    listen: String,
    /// False while it is being learned.
    ready: bool,
}

/// Running totals for a lane, and its state right now.
#[derive(Clone, Serialize)]
struct LaneOut {
    arrivals: u64,
    tries: u64,
    answered: u64,
    failed: u64,
    waited: u64,
    refused: u64,
    wasted: u64,
    inside: u32,
    up: u32,
    extra: u32,
    starting: Vec<f64>,
    policy: Policy,
}

#[derive(Serialize)]
struct PlanOut<'a> {
    number: u64,
    t: u64,
    took_ms: f64,
    futures: &'a [Future],
    active: usize,
    check: Option<Check>,
    world: World,
}

/// Something worth telling the visitor about.
#[derive(Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Note {
    Policy {
        t: u64,
        from: Policy,
        to: Policy,
    },
    Mode {
        t: u64,
        mode: Mode,
        reason: Option<Reason>,
    },
    Controls {
        t: u64,
        from: Controls,
        to: Controls,
    },
    Source {
        t: u64,
        source: Source,
    },
    Reset {
        t: u64,
    },
}

type Message = (&'static str, Arc<str>);

/// A website being protected.
pub struct Site {
    pub proxy: Arc<Proxy>,
    pub steering: Arc<Steering>,
    /// The website's own addresses.
    pub at: Vec<String>,
    /// Where visitors connect.
    pub listen: String,
}

enum Shown {
    Demo(Arc<Demo>),
    Site(Site),
}

impl Shown {
    fn steering(&self) -> &Steering {
        match self {
            Self::Demo(demo) => &demo.steering,
            Self::Site(site) => &site.steering,
        }
    }

    /// The traffic that Foresight steers.
    fn proxy(&self) -> &Arc<Proxy> {
        match self {
            Self::Demo(demo) => &demo.lanes[2].proxy,
            Self::Site(site) => &site.proxy,
        }
    }
}

struct App {
    shown: Shown,
    began: Instant,
    port: u16,
    send: broadcast::Sender<Message>,
    past: Mutex<Past>,
}

#[derive(Default)]
struct Past {
    frames: VecDeque<Arc<str>>,
    notes: VecDeque<Arc<str>>,
    plan: Option<Arc<str>>,
}

/// The page of the demo, with its controls.
pub fn router(demo: Arc<Demo>, port: u16) -> Router {
    let controls = Router::new()
        .route("/api/controls", post(change))
        .route("/api/slowdown", post(slowdown))
        .route("/api/reset", post(reset))
        .with_state(demo.clone());
    pages(Shown::Demo(demo), controls, port)
}

/// The page of a real website. It shows, and changes nothing.
pub fn site_router(site: Site, port: u16) -> Router {
    pages(Shown::Site(site), Router::new(), port)
}

fn pages(shown: Shown, controls: Router, port: u16) -> Router {
    let app = Arc::new(App {
        shown,
        began: Instant::now(),
        port,
        send: broadcast::channel(256).0,
        past: Mutex::default(),
    });
    tokio::spawn(app.clone().publish());
    let files = [
        (
            "/",
            "text/html; charset=utf-8",
            &include_bytes!("../ui/index.html")[..],
        ),
        (
            "/app.js",
            "text/javascript; charset=utf-8",
            include_bytes!("../ui/app.js"),
        ),
        (
            "/app.css",
            "text/css; charset=utf-8",
            include_bytes!("../ui/app.css"),
        ),
        (
            "/icon.svg",
            "image/svg+xml",
            include_bytes!("../ui/icon.svg"),
        ),
        (
            "/hanken-grotesk-latin-wght-normal.woff2",
            "font/woff2",
            include_bytes!("../ui/hanken-grotesk-latin-wght-normal.woff2"),
        ),
    ];
    let mut router = Router::new()
        .route("/api/stream", get(stream_all))
        .route("/api/state", get(latest));
    for (path, kind, bytes) in files {
        let headers = [
            (header::CONTENT_TYPE, kind),
            (header::CACHE_CONTROL, "no-cache"),
        ];
        router = router.route(path, get(move || async move { (headers, bytes) }));
    }
    router
        .with_state(app.clone())
        .merge(controls)
        .layer(DefaultBodyLimit::max(4096))
        .layer(middleware::from_fn_with_state(app, guard))
}

/// Turn away anything that does not come from this page on this computer.
/// Without this, any website open in the same browser could work the controls.
async fn guard(State(app): State<Arc<App>>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    let text = |name| {
        headers
            .get(name)
            .and_then(|v: &HeaderValue| v.to_str().ok())
    };
    let local = |host: &str| {
        let names = ["127.0.0.1", "localhost"];
        names
            .iter()
            .any(|name| host == format!("{name}:{}", app.port))
    };
    if !text(header::HOST).is_some_and(local) {
        return (StatusCode::FORBIDDEN, "unknown host").into_response();
    }
    if req.method() != axum::http::Method::GET && req.method() != axum::http::Method::HEAD {
        let ours =
            text(header::ORIGIN).is_none_or(|o| o.strip_prefix("http://").is_some_and(local));
        if !ours || !headers.contains_key(TOKEN_HEADER) {
            return (StatusCode::FORBIDDEN, "not from this page").into_response();
        }
    }
    let mut response = next.run(req).await;
    let out = response.headers_mut();
    let policy = "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
    out.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(policy),
    );
    out.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    out.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

fn parse<T: for<'a> Deserialize<'a>>(
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<T, (StatusCode, String)> {
    let kind = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if kind.split(';').next().map(str::trim) != Some("application/json") {
        return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, "send JSON".into()));
    }
    serde_json::from_slice(body).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
}

async fn change(
    State(demo): State<Arc<Demo>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Controls>, (StatusCode, String)> {
    let change: Change = parse(&headers, &body)?;
    demo.change(change)
        .await
        .map(Json)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.into()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Slowdown {
    seconds: f64,
    slowness: f64,
}

async fn slowdown(
    State(demo): State<Arc<Demo>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Controls>, (StatusCode, String)> {
    let s: Slowdown = parse(&headers, &body)?;
    if !(1.0..=60.0).contains(&s.seconds) || !(1.0..=8.0).contains(&s.slowness) {
        return Err((
            StatusCode::BAD_REQUEST,
            "seconds must be 1 to 60 and slowness 1 to 8".into(),
        ));
    }
    demo.slow_down_for(s.seconds, s.slowness);
    Ok(Json(demo.controls()))
}

async fn reset(State(demo): State<Arc<Demo>>) -> Result<Json<Controls>, (StatusCode, String)> {
    demo.reset()
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(demo.controls()))
}

async fn latest(State(app): State<Arc<App>>) -> Response {
    let past = lock(&app.past);
    let part = |p: Option<&Arc<str>>| p.map_or("null".to_string(), |p| p.to_string());
    let text = format!(
        "{{\"frame\":{},\"plan\":{}}}",
        part(past.frames.back()),
        part(past.plan.as_ref())
    );
    ([(header::CONTENT_TYPE, "application/json")], text).into_response()
}

async fn stream_all(
    State(app): State<Arc<App>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // Subscribe and copy the past under one lock, so nothing is missed or repeated.
    let (live, first) = {
        let past = lock(&app.past);
        let join =
            |list: &VecDeque<Arc<str>>| list.iter().map(|s| &**s).collect::<Vec<_>>().join(",");
        let plan = past.plan.as_deref().unwrap_or("null");
        let first = format!(
            "{{\"frames\":[{}],\"notes\":[{}],\"plan\":{plan}}}",
            join(&past.frames),
            join(&past.notes)
        );
        (app.send.subscribe(), first)
    };
    let first = stream::once(async move { Ok(Event::default().event("past").data(first)) });
    let rest = stream::unfold(live, |mut live| async move {
        loop {
            match live.recv().await {
                Ok((name, text)) => {
                    return Some((Ok(Event::default().event(name).data(&*text)), live));
                }
                // A reader that is too slow skips ahead to the present.
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(first.chain(rest)).keep_alive(KeepAlive::default())
}

impl App {
    fn time(&self) -> u64 {
        self.began.elapsed().as_millis() as u64
    }

    fn note(&self, note: &Note) {
        let text: Arc<str> = serde_json::to_string(note).expect("plain data").into();
        let mut past = lock(&self.past);
        past.notes.push_back(text.clone());
        if past.notes.len() > NOTES_KEPT {
            past.notes.pop_front();
        }
        let _ = self.send.send(("note", text));
    }

    fn frame(&self) -> FrameOut {
        let (mode, reason) = self.shown.steering().mode();
        let (lanes, demo, site) = match &self.shown {
            Shown::Demo(demo) => (demo_lanes(demo), Some(demo_out(demo)), None),
            Shown::Site(site) => (vec![site_lane(&site.proxy)], None, Some(site_out(site))),
        };
        FrameOut {
            t: self.time(),
            lanes,
            mode,
            reason,
            demo,
            site,
        }
    }

    async fn publish(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(TICK);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last: Option<FrameOut> = None;
        // The controls as last written in the log. A slider on the move is noted once,
        // when it comes to rest.
        let mut noted = None;
        let mut resets = 0;
        let mut planned = 0;
        loop {
            ticker.tick().await;
            let frame = self.frame();
            if let Some(before) = &last {
                self.compare(before, &frame);
            }
            if let (Shown::Demo(demo), Some(now)) = (&self.shown, &frame.demo) {
                let t = frame.t;
                let to = now.controls;
                let from = *noted.get_or_insert(to);
                let before = last.as_ref().and_then(|f| f.demo.as_ref());
                if from != to && before.is_some_and(|b| b.controls == to) {
                    self.note(&Note::Controls { t, from, to });
                    noted = Some(to);
                }
                let count = demo.resets();
                if std::mem::replace(&mut resets, count) != count {
                    self.note(&Note::Reset { t });
                }
            }
            let text: Arc<str> = serde_json::to_string(&frame).expect("plain data").into();
            {
                let mut past = lock(&self.past);
                past.frames.push_back(text.clone());
                if past.frames.len() > FRAMES_KEPT {
                    past.frames.pop_front();
                }
                let _ = self.send.send(("frame", text));
            }
            if let Some(plan) = self.shown.steering().plan().filter(|p| p.number != planned) {
                planned = plan.number;
                let age = self.shown.proxy().now().saturating_sub(plan.at) / 1000;
                let out = PlanOut {
                    number: plan.number,
                    t: self.time().saturating_sub(age),
                    took_ms: plan.took.as_secs_f64() * 1000.0,
                    futures: &plan.decision.futures,
                    active: plan.decision.active,
                    check: plan.decision.check,
                    world: plan.world,
                };
                let text: Arc<str> = serde_json::to_string(&out).expect("plain data").into();
                let mut past = lock(&self.past);
                past.plan = Some(text.clone());
                let _ = self.send.send(("plan", text));
            }
            last = Some(frame);
        }
    }

    fn compare(&self, before: &FrameOut, after: &FrameOut) {
        let t = after.t;
        let source = |f: &FrameOut| f.demo.as_ref().map(|d| d.source);
        if let Some(now) = source(after).filter(|_| source(before) != source(after)) {
            self.note(&Note::Source { t, source: now });
        }
        if (before.mode, before.reason) != (after.mode, after.reason) {
            self.note(&Note::Mode {
                t,
                mode: after.mode,
                reason: after.reason,
            });
        }
        let steered = |f: &FrameOut| f.lanes.last().map(|lane| lane.policy);
        if let (Some(from), Some(to)) = (steered(before), steered(after))
            && from != to
        {
            self.note(&Note::Policy { t, from, to });
        }
    }
}

fn demo_lanes(demo: &Demo) -> Vec<LaneOut> {
    let lane = |lane: &Arc<crate::demo::Lane>| {
        let (tally, counters) = (lane.tally(), lane.proxy.counters());
        let (up, extra) = lane.proxy.serving();
        LaneOut {
            arrivals: tally.arrivals.load(Relaxed),
            tries: tally.tries.load(Relaxed),
            answered: tally.answered.load(Relaxed),
            failed: tally.failed.load(Relaxed),
            waited: tally.waited.load(Relaxed),
            refused: counters.refused,
            wasted: counters.wasted,
            inside: lane.proxy.inflight(),
            up,
            extra,
            starting: lane.starting(),
            policy: lane.proxy.policy(),
        }
    };
    demo.lanes.iter().map(lane).collect()
}

fn demo_out(demo: &Demo) -> DemoOut {
    let (edits, sites) = demo.edits();
    DemoOut {
        edits,
        sites,
        source: demo.feed.actual(),
        controls: demo.controls(),
        outage: demo.outage_left(),
    }
}

/// Real visitors report nothing, so everything is what the proxy itself has seen.
fn site_lane(proxy: &Proxy) -> LaneOut {
    let counters = proxy.counters();
    let (up, extra) = proxy.serving();
    LaneOut {
        arrivals: counters.arrivals,
        tries: counters.attempts,
        answered: counters.answered,
        failed: counters.errors,
        waited: counters.hung_up,
        refused: counters.refused,
        wasted: counters.wasted,
        inside: proxy.inflight(),
        up,
        extra,
        starting: Vec::new(),
        policy: proxy.policy(),
    }
}

fn site_out(site: &Site) -> SiteOut {
    SiteOut {
        at: site.at.clone(),
        listen: site.listen.clone(),
        ready: site.proxy.ready(),
    }
}
