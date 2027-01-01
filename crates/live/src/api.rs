//! The page and its data. Answers only to this computer.

use crate::demo::{Change, Controls, Demo, LANES, lock};
use crate::feed::Source;
use crate::steer::Reason;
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

/// A moment in the life of the demo, sent four times a second.
#[derive(Clone, Serialize)]
struct FrameOut {
    /// Milliseconds since the start.
    t: u64,
    lanes: [LaneOut; LANES.len()],
    edits: usize,
    sites: Vec<(Box<str>, usize)>,
    source: Source,
    controls: Controls,
    /// Seconds left of a timed slowdown.
    outage: Option<f64>,
    mode: Mode,
    reason: Option<Reason>,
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

struct App {
    demo: Arc<Demo>,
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

pub fn router(demo: Arc<Demo>, port: u16) -> Router {
    let app = Arc::new(App {
        demo,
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
        .route("/api/state", get(latest))
        .route("/api/controls", post(change))
        .route("/api/slowdown", post(slowdown))
        .route("/api/reset", post(reset));
    for (path, kind, bytes) in files {
        let headers = [
            (header::CONTENT_TYPE, kind),
            (header::CACHE_CONTROL, "no-cache"),
        ];
        router = router.route(path, get(move || async move { (headers, bytes) }));
    }
    router
        .layer(DefaultBodyLimit::max(4096))
        .layer(middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app)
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
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Controls>, (StatusCode, String)> {
    let change: Change = parse(&headers, &body)?;
    app.demo
        .change(change)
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
    State(app): State<Arc<App>>,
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
    app.demo.slow_down_for(s.seconds, s.slowness);
    Ok(Json(app.demo.controls()))
}

async fn reset(State(app): State<Arc<App>>) -> Result<Json<Controls>, (StatusCode, String)> {
    app.demo
        .reset()
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let t = app.time();
    app.note(&Note::Reset { t });
    Ok(Json(app.demo.controls()))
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
        let demo = &self.demo;
        let (edits, sites) = demo.edits();
        let (mode, reason) = demo.steering.mode();
        FrameOut {
            t: self.time(),
            lanes: std::array::from_fn(|i| {
                let lane = &demo.lanes[i];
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
            }),
            edits,
            sites,
            source: demo.feed.actual(),
            controls: demo.controls(),
            outage: demo.outage_left(),
            mode,
            reason,
        }
    }

    async fn publish(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(TICK);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last: Option<FrameOut> = None;
        // The controls as last written in the log. A slider on the move is noted once,
        // when it comes to rest.
        let mut noted = self.demo.controls();
        let mut planned = 0;
        loop {
            ticker.tick().await;
            let frame = self.frame();
            if let Some(before) = &last {
                self.compare(before, &frame);
                if before.controls == frame.controls && noted != frame.controls {
                    let (t, from, to) = (frame.t, noted, frame.controls);
                    self.note(&Note::Controls { t, from, to });
                    noted = to;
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
            if let Some(plan) = self.demo.steering.plan().filter(|p| p.number != planned) {
                planned = plan.number;
                let age = self.demo.lanes[2].proxy.now().saturating_sub(plan.at) / 1000;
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
        if before.source != after.source {
            self.note(&Note::Source {
                t,
                source: after.source,
            });
        }
        if (before.mode, before.reason) != (after.mode, after.reason) {
            self.note(&Note::Mode {
                t,
                mode: after.mode,
                reason: after.reason,
            });
        }
        let (from, to) = (before.lanes[2].policy, after.lanes[2].policy);
        if from != to {
            self.note(&Note::Policy { t, from, to });
        }
    }
}
