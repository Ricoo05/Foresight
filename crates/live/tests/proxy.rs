//! The proxy against real sockets, rude clients and broken backends.

use foresight::proxy::{Counters, Proxy};
use foresight::steer::{Fault, Reason, Steering};
use foresight_engine::draw::{Purpose, uniform};
use foresight_engine::{Controller, MILLI, Mode, Policy, SECOND, Settings, Spread, World};
use foresight_wire::{Door, Site, Visit};
use http_body_util::{BodyExt, Empty};
use hyper::Response;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::time::{sleep, timeout};

fn world() -> World {
    World {
        arrival_rate: 50.0,
        service_mean: 20 * MILLI,
        spread: Spread::LogNormal(0.5),
        replicas: 1,
        slots_per_replica: 4,
        queue_per_replica: 100,
        client_timeout: SECOND,
        max_retries: 3,
        retry_chance: 1.0,
        backoff: 100 * MILLI,
        boot_time: SECOND,
        drops_abandoned: false,
    }
}

/// A backend in a few lines: waits as long as the path says, then echoes the request.
async fn backend(hits: Arc<AtomicU32>) -> (String, tokio::task::AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        let mut open = tokio::task::JoinSet::new();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let hits = hits.clone();
            open.spawn(async move {
                let mut seen = Vec::new();
                loop {
                    let end = loop {
                        if let Some(i) = seen.windows(4).position(|w| w == b"\r\n\r\n") { break i + 4 }
                        if stream.read_buf(&mut seen).await.unwrap_or(0) == 0 { return }
                    };
                    hits.fetch_add(1, Relaxed);
                    let head = String::from_utf8_lossy(&seen[..end]).to_string();
                    seen.drain(..end);
                    let path = head.split(' ').nth(1).unwrap_or("/").to_string();
                    let ms = path.trim_start_matches("/wait/").parse().unwrap_or(0);
                    sleep(Duration::from_millis(ms)).await;
                    if path == "/events" || path == "/download" {
                        let kind = if path == "/events" { "text/event-stream" } else { "video/mp4" };
                        let start = format!("HTTP/1.1 200 OK\r\ncontent-type: {kind}\r\ncontent-length: 40\r\n\r\n");
                        if stream.write_all(start.as_bytes()).await.is_err() { return }
                        // Four bytes at a time, two seconds in all.
                        for _ in 0..10 {
                            if stream.write_all(b"data").await.is_err() { return }
                            sleep(Duration::from_millis(200)).await;
                        }
                        continue;
                    }
                    let (status, body) = match path.as_str() {
                        "/fail" => ("500 Broken", head),
                        "/big" => ("200 OK", "x".repeat(3_000_000)),
                        _ => ("200 OK", head),
                    };
                    let reply = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: keep-alive\r\nkeep-alive: timeout=9\r\n\r\n{body}", body.len());
                    if stream.write_all(reply.as_bytes()).await.is_err() { return }
                }
            });
        }
    });
    (address, task.abort_handle())
}

fn origin(address: &str) -> Site {
    format!("http://{address}").parse().unwrap()
}

struct Setup {
    proxy: Arc<Proxy>,
    address: String,
    hits: Arc<AtomicU32>,
    backend: tokio::task::AbortHandle,
    stop: watch::Sender<bool>,
}

async fn setup(policy: Policy) -> Setup {
    setup_for(world(), policy).await
}

async fn setup_for(world: World, policy: Policy) -> Setup {
    let hits = Arc::new(AtomicU32::new(0));
    let (upstream, backend) = backend(hits.clone()).await;
    let proxy = Proxy::new(world, policy);
    proxy.add_replica(origin(&upstream), false);
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let address = door.local_addr().to_string();
    let (stop, stopping) = watch::channel(false);
    tokio::spawn(proxy.clone().serve(door, stopping));
    Setup {
        proxy,
        address,
        hits,
        backend,
        stop,
    }
}

/// Send raw bytes and read until the other side closes or goes quiet.
async fn raw(address: &str, bytes: &[u8]) -> String {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let _ = stream.write_all(bytes).await;
    let mut out = Vec::new();
    let _ = timeout(Duration::from_secs(4), async {
        while stream.read_buf(&mut out).await.unwrap_or(0) > 0 {}
    })
    .await;
    String::from_utf8_lossy(&out).to_string()
}

fn get(path: &str, extra: &str) -> Vec<u8> {
    format!("GET {path} HTTP/1.1\r\nhost: example.test\r\nconnection: close\r\n{extra}\r\n")
        .into_bytes()
}

/// Wait for something to happen. A busy computer may need far longer than usual, so
/// tests wait for events and not for a time in which they ought to have happened.
async fn until(what: &str, happened: impl Fn() -> bool) {
    let wait = async {
        while !happened() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    if timeout(Duration::from_secs(60), wait).await.is_err() {
        panic!("never happened: {what}");
    }
}

async fn settle(proxy: &Proxy) -> Counters {
    until("nothing is left inside", || proxy.inflight() == 0).await;
    let c = proxy.counters();
    assert_eq!(
        c.attempts,
        c.answered + c.refused + c.hung_up + c.errors,
        "{c:?}"
    );
    assert!(c.wasted <= c.hung_up, "{c:?}");
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_pass_through_without_connection_headers() {
    let s = setup(Policy::default()).await;
    let reply = raw(
        &s.address,
        &get(
            "/hello?a=1",
            "x-mine: yes\r\nte: gzip, trailers\r\nkeep-alive: 5\r\nproxy-authorization: secret\r\n",
        ),
    )
    .await;
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert!(
        reply.contains("GET /hello?a=1")
            && reply.contains("x-mine: yes")
            && reply.contains("host: example.test")
            && reply.contains("te: trailers"),
        "{reply}"
    );
    assert!(
        !reply.contains("secret") && !reply.contains("gzip") && !reply.contains("timeout=9"),
        "{reply}"
    );
    assert_eq!(settle(&s.proxy).await.answered, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_leaves_still_counts_for_as_long_as_the_work_usually_takes() {
    let slow = World {
        service_mean: 2 * SECOND,
        ..world()
    };
    let s = setup_for(slow, Policy::default()).await;
    let mut stream = TcpStream::connect(&s.address).await.unwrap();
    stream
        .write_all(&get("/wait/2000", "x-request-id: a\r\n"))
        .await
        .unwrap();
    until("the request is at work", || s.hits.load(Relaxed) == 1).await;
    drop(stream);
    until("the visitor is gone", || s.proxy.counters().hung_up == 1).await;
    assert_eq!(s.proxy.inflight(), 1, "the backend is still busy");
    let seen = s.proxy.look().seen;
    assert!(!seen.inflight[0].client_waiting);
    assert_eq!((seen.failures.len(), seen.failures[0].attempt), (1, 0));
    // The same client returns. That is a retry, not a new request.
    assert!(
        raw(&s.address, &get("/", "x-request-id: a\r\n"))
            .await
            .starts_with("HTTP/1.1 200")
    );
    let c = settle(&s.proxy).await;
    assert_eq!((c.arrivals, c.attempts, c.answered, c.wasted), (1, 2, 1, 1));
}

/// A website with a few places and a queue. It either drops a request whose visitor
/// has left, or carries on.
async fn queueing_site(places: usize, drops: &Arc<AtomicBool>) -> String {
    let drops = drops.clone();
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let address = door.local_addr().to_string();
    let places = Arc::new(Semaphore::new(places));
    let handle = move |_: Visit| {
        let (places, drops) = (places.clone(), drops.load(Relaxed));
        async move {
            let work = async move {
                let _place = places.acquire().await.unwrap();
                sleep(Duration::from_millis(40)).await;
            };
            if drops {
                work.await;
            } else {
                tokio::spawn(work).await.unwrap();
            }
            Response::new(Empty::new().map_err(Into::into).boxed_unsync())
        }
    };
    tokio::spawn(door.serve(handle, watch::channel(false).1));
    address
}

/// So many seconds of twice what the site can do, from visitors who wait for
/// between 200 ms and a second.
/// Returns how many were answered.
async fn crowd(address: &str, places: usize, seconds: usize) -> usize {
    let mut visitors = tokio::task::JoinSet::new();
    for i in 0..places * 50 * seconds {
        let address = address.to_string();
        visitors.spawn(async move {
            let patience = 200.0 + 800.0 * uniform(5, Purpose::Residual, i as u64, 0);
            let visit = async {
                let mut stream = TcpStream::connect(address).await.ok()?;
                // Thousands of polite closes would use up this computer's ports.
                stream.set_zero_linger().ok()?;
                stream.write_all(&get("/", "")).await.ok()?;
                let mut reply = [0; 12];
                stream.read_exact(&mut reply).await.ok()?;
                (&reply == b"HTTP/1.1 200").then_some(())
            };
            let patience = Duration::from_millis(patience as u64);
            matches!(timeout(patience, visit).await, Ok(Some(())))
        });
        if i % places == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    }
    let answers = visitors.join_all().await;
    answers.into_iter().filter(|ok| *ok).count()
}

/// Do what the planner does twice a second, without its limits.
fn keep_looking(proxy: &Arc<Proxy>) -> tokio::task::JoinHandle<()> {
    let proxy = proxy.clone();
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(500)).await;
            proxy.look();
        }
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn it_finds_out_whether_a_website_drops_abandoned_requests() {
    let check = async |places: usize, drops: bool| {
        let kind = Arc::new(AtomicBool::new(drops));
        let alone = queueing_site(places, &kind).await;
        let site = queueing_site(places, &kind).await;
        let s = setup(Policy::default()).await;
        s.proxy.remove_replica(0);
        s.proxy.add_replica(origin(&site), false);
        // No limits, so that only the departures matter.
        let look = keep_looking(&s.proxy);
        let (alone, through) = tokio::join!(crowd(&alone, places, 6), crowd(&s.address, places, 6));
        look.abort();
        let case = format!("{places} places, drops {drops}: {alone} alone, {through} through");
        println!("{case}");
        assert_eq!(s.proxy.notices_departures(), drops, "{case}");
        assert!(s.proxy.counters().hung_up > 50, "{case}");
        assert!(through as f64 > 0.7 * alone as f64, "{case}");
    };
    tokio::join!(
        check(2, false),
        check(2, true),
        check(5, false),
        check(5, true)
    );
}

/// A request to a removed replica ends after another has taken its place. The new one
/// is still at work, so it must not be taken for idle.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_answer_does_not_make_a_new_replica_look_idle() {
    let s = setup(Policy::default()).await;
    let ask = |path: &'static str| {
        let address = s.address.clone();
        tokio::spawn(async move { raw(&address, &get(path, "")).await })
    };
    let inside = async |count| until("so many inside", || s.proxy.inflight() == count).await;
    let old = ask("/wait/400");
    inside(1).await;
    s.proxy.remove_replica(0);
    let (upstream, _) = backend(Arc::default()).await;
    let second = s.proxy.add_replica(origin(&upstream), false);
    let new = ask("/wait/1200");
    inside(2).await;
    assert!(old.await.unwrap().starts_with("HTTP/1.1 200"));
    inside(1).await;
    assert!(!s.proxy.drain_replica(second), "it is still working");
    assert!(new.await.unwrap().starts_with("HTTP/1.1 200"));
    inside(0).await;
    assert!(s.proxy.drain_replica(second));
}

/// An old replica turns out to be dead after another has taken its place, first by a
/// request that fails and then by a check that gets no answer.
#[tokio::test(flavor = "multi_thread")]
async fn late_bad_news_does_not_take_a_new_replica_down() {
    // Its queue of connections is full, so that nobody gets through.
    let full = tokio::net::TcpSocket::new_v4().unwrap();
    full.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let full = full.listen(1).unwrap();
    let old = full.local_addr().unwrap();
    let mut waiting = Vec::new();
    while let Ok(stream) = timeout(Duration::from_millis(200), TcpStream::connect(old)).await {
        waiting.push(stream.unwrap());
    }
    for probed in [false, true] {
        let s = setup(Policy::default()).await;
        let (upstream, _) = backend(Arc::default()).await;
        s.proxy.remove_replica(0);
        let first = s.proxy.add_replica(origin(&old.to_string()), false);
        if probed {
            let (every, patience) = (Duration::from_millis(50), Duration::from_millis(600));
            tokio::spawn(s.proxy.clone().probe(every, patience));
            sleep(Duration::from_millis(200)).await;
        } else {
            let address = s.address.clone();
            tokio::spawn(async move { raw(&address, &get("/", "")).await });
            until("it is inside", || s.proxy.inflight() == 1).await;
        }
        s.proxy.remove_replica(first);
        s.proxy.add_replica(origin(&upstream), false);
        let end = std::time::Instant::now() + Duration::from_secs(if probed { 1 } else { 12 });
        while std::time::Instant::now() < end && (probed || s.proxy.inflight() > 0) {
            assert_eq!(s.proxy.serving(), (1, 0), "probed: {probed}");
            sleep(Duration::from_millis(2)).await;
        }
        assert!(probed || s.proxy.counters().errors == 1, "it never failed");
        assert_eq!(s.proxy.serving(), (1, 0), "probed: {probed}");
    }
}

/// A copy of the site may go away at any moment, also while this is being found out.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_stays_inside_after_a_replica_is_removed() {
    let check = async |after: u64| {
        let site = queueing_site(2, &Arc::default()).await;
        let s = setup(Policy::default()).await;
        s.proxy.remove_replica(0);
        let id = s.proxy.add_replica(origin(&site), false);
        let remove = async {
            sleep(Duration::from_millis(after)).await;
            assert!(s.proxy.inflight() > 0);
            s.proxy.remove_replica(id);
        };
        tokio::join!(crowd(&s.address, 2, 2), remove);
        let case = format!("nothing is inside, removed after {after} ms");
        until(&case, || s.proxy.inflight() == 0).await;
    };
    tokio::join!(check(900), check(1200), check(1500), check(1800));
}

/// However often the answer was no, it stays within reach of a small site.
#[tokio::test(flavor = "multi_thread")]
async fn it_keeps_asking_whether_a_website_drops_abandoned_requests() {
    let drops = Arc::new(AtomicBool::new(false));
    let site = queueing_site(2, &drops).await;
    let s = setup(Policy::default()).await;
    s.proxy.remove_replica(0);
    s.proxy.add_replica(origin(&site), false);
    let look = keep_looking(&s.proxy);
    crowd(&s.address, 2, 7).await;
    assert!(!s.proxy.notices_departures());
    // What came before the change is still worked on to the end.
    settle(&s.proxy).await;
    drops.store(true, Relaxed);
    crowd(&s.address, 2, 15).await;
    look.abort();
    assert!(s.proxy.notices_departures());
}

#[tokio::test(flavor = "multi_thread")]
async fn leaving_in_the_middle_of_a_large_answer_is_noticed() {
    let s = setup(Policy::default()).await;
    let mut stream = TcpStream::connect(&s.address).await.unwrap();
    stream.write_all(&get("/big", "")).await.unwrap();
    let mut some = [0u8; 1000];
    stream.read_exact(&mut some).await.unwrap();
    drop(stream);
    let c = settle(&s.proxy).await;
    assert_eq!((c.answered, c.hung_up), (0, 1), "{c:?}");
    assert_eq!(
        raw(&s.address, &get("/big", "")).await.matches('x').count(),
        3_000_000
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_refuse_politely_and_exactly() {
    let s = setup(Policy {
        retry_percent: Some(0),
        inflight_limit: Some(2),
        ..Policy::default()
    })
    .await;
    let slow: Vec<_> = (0..2)
        .map(|_| {
            let address = s.address.clone();
            tokio::spawn(async move { raw(&address, &get("/wait/1000", "")).await })
        })
        .collect();
    until("both are inside", || s.proxy.inflight() == 2).await;
    let reply = raw(&s.address, &get("/", "x-request-id: b\r\n")).await;
    assert!(
        reply.starts_with("HTTP/1.1 503") && reply.contains("too busy"),
        "{reply}"
    );
    for task in slow {
        assert!(task.await.unwrap().starts_with("HTTP/1.1 200"))
    }
    let reply = raw(&s.address, &get("/", "x-request-id: b\r\n")).await;
    assert!(
        reply.starts_with("HTTP/1.1 503") && reply.contains("too many retries"),
        "{reply}"
    );
    assert_eq!(settle(&s.proxy).await.refused, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_backend_gives_an_error_not_a_hang() {
    let s = setup(Policy::default()).await;
    let address = s.address.clone();
    let caught = tokio::spawn(async move { raw(&address, &get("/wait/5000", "")).await });
    until("the request is at work", || s.hits.load(Relaxed) == 1).await;
    s.backend.abort();
    let reply = timeout(Duration::from_secs(1), caught)
        .await
        .expect("must not hang")
        .unwrap();
    assert!(reply.starts_with("HTTP/1.1 502"), "{reply}");
    assert!(
        raw(&s.address, &get("/", ""))
            .await
            .starts_with("HTTP/1.1 502")
    );
    assert!(
        raw(&s.address, &get("/", ""))
            .await
            .contains("no backend is up")
    );
    assert_eq!(settle(&s.proxy).await.errors, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn ambiguous_or_broken_requests_never_reach_the_backend() {
    let s = setup(Policy::default()).await;
    let bad: [&[u8]; 9] = [
        b"POST / HTTP/1.1\r\nhost: a\r\ncontent-length: 5\r\ncontent-length: 6\r\n\r\nhello!",
        b"POST / HTTP/1.1\r\nhost: a\r\ncontent-length: -1\r\n\r\n",
        b"POST / HTTP/1.1\r\nhost: a\r\ntransfer-encoding: chunked, identity\r\n\r\n0\r\n\r\n",
        b"GET / HTTP/9.9\r\n\r\n",
        b"GET /\x00 HTTP/1.1\r\nhost: a\r\n\r\n",
        b"GET / HTTP/1.1\r\nbad header: x\r\n\r\n",
        b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03",
        b"\r\n\r\n\r\n\r\n",
        b"NOT HTTP AT ALL\r\n\r\n",
    ];
    for bytes in bad {
        let reply = raw(&s.address, bytes).await;
        assert!(
            reply.is_empty() || reply.starts_with("HTTP/1.1 4"),
            "{:?} got {reply}",
            String::from_utf8_lossy(bytes)
        );
    }
    let huge = get("/", &format!("x-big: {}\r\n", "a".repeat(2_000_000)));
    let reply = raw(&s.address, &huge).await;
    assert!(
        reply.is_empty() || reply.starts_with("HTTP/1.1 4"),
        "{reply}"
    );
    assert_eq!(s.hits.load(Relaxed), 0);
    assert!(
        raw(&s.address, &get("/", ""))
            .await
            .starts_with("HTTP/1.1 200"),
        "still working afterwards"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_bytes_do_no_harm() {
    let s = setup(Policy::default()).await;
    let template = b"POST /wait/1 HTTP/1.1\r\nhost: a\r\nx-request-id: q\r\ncontent-length: 4\r\nconnection: close\r\n\r\nbody".to_vec();
    let tasks: Vec<_> = (0..1500u64)
        .map(|i| {
            let (address, mut bytes) = (s.address.clone(), template.clone());
            tokio::spawn(async move {
                sleep(Duration::from_millis(i / 2)).await;
                for k in 0..1 + i % 4 {
                    let r = |p| uniform(i, p, k, 0);
                    let at = (r(Purpose::Service) * bytes.len() as f64) as usize;
                    match i % 3 {
                        0 => bytes[at] = (r(Purpose::Retry) * 256.0) as u8,
                        1 => {
                            bytes.remove(at);
                        }
                        _ => bytes.insert(at, (r(Purpose::Retry) * 256.0) as u8),
                    }
                }
                let Ok(mut stream) = TcpStream::connect(&address).await else {
                    return;
                };
                let _ = stream.write_all(&bytes).await;
                let _ = stream.shutdown().await;
                let mut out = Vec::new();
                let _ = timeout(Duration::from_millis(500), stream.read_to_end(&mut out)).await;
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap()
    }
    settle(&s.proxy).await;
    assert!(
        raw(&s.address, &get("/", ""))
            .await
            .starts_with("HTTP/1.1 200")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_request_is_accounted_for_under_chaos() {
    let s = setup(Policy {
        inflight_limit: Some(60),
        retry_percent: Some(20),
        ..Policy::default()
    })
    .await;
    let (second, _b) = backend(Arc::default()).await;
    let second = s.proxy.add_replica(origin(&second), true);
    tokio::spawn(
        s.proxy
            .clone()
            .probe(Duration::from_millis(250), Duration::from_millis(500)),
    );
    let tasks: Vec<_> = (0..1500u64)
        .map(|i| {
            let address = s.address.clone();
            tokio::spawn(async move {
                let r = |p| uniform(7, p, i, 0);
                sleep(Duration::from_millis((r(Purpose::Arrival) * 2000.0) as u64)).await;
                let path = if i % 11 == 0 {
                    "/fail".into()
                } else {
                    format!("/wait/{}", (r(Purpose::Service) * 120.0) as u64)
                };
                for _ in 0..3 {
                    let Ok(mut stream) = TcpStream::connect(&address).await else {
                        return;
                    };
                    let _ = stream
                        .write_all(&get(&path, &format!("x-request-id: {i}\r\n")))
                        .await;
                    let mut out = Vec::new();
                    let patience = Duration::from_millis((r(Purpose::Backoff) * 150.0) as u64);
                    if timeout(patience, stream.read_to_end(&mut out))
                        .await
                        .is_ok()
                        && out.starts_with(b"HTTP/1.1 200")
                    {
                        return;
                    }
                }
            })
        })
        .collect();
    sleep(Duration::from_millis(900)).await;
    for step in 0..40u32 {
        s.proxy.set_policy(Policy {
            inflight_limit: Some(5 + step * 3),
            retry_percent: Some(20),
            ..Policy::default()
        });
        s.proxy.look();
        if step == 20 {
            s.backend.abort()
        }
        sleep(Duration::from_millis(20)).await;
    }
    for t in tasks {
        t.await.unwrap()
    }
    let c = settle(&s.proxy).await;
    assert!(
        c.answered > 100 && c.hung_up > 100 && c.refused > 10 && c.errors > 10,
        "{c:?}"
    );
    // A client can give up at the very moment its answer is sent. The proxy saw a
    // success, so when that client returns it looks new. Rare, and unavoidable.
    assert!((1500..=1515).contains(&c.arrivals), "{c:?}");
    assert!(s.proxy.drain_replica(second));
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_finishes_what_was_started() {
    let s = setup(Policy::default()).await;
    let address = s.address.clone();
    let last = tokio::spawn(async move { raw(&address, &get("/wait/1200", "")).await });
    until("the request is at work", || s.hits.load(Relaxed) == 1).await;
    s.stop.send(true).unwrap();
    let closed = async {
        while TcpStream::connect(&s.address).await.is_ok() {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(10), closed)
        .await
        .expect("no new connections");
    assert!(last.await.unwrap().starts_with("HTTP/1.1 200"));
}

#[tokio::test(flavor = "multi_thread")]
async fn losing_the_stop_signal_is_not_a_signal_to_stop() {
    let s = setup(Policy::default()).await;
    drop(s.stop);
    sleep(Duration::from_millis(200)).await;
    let answer = raw(&s.address, &get("/", "")).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_frozen_planner_never_stops_the_traffic() {
    break_the_planner(Fault::Freeze, Reason::PlannerStopped).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crashing_planner_never_stops_the_traffic() {
    break_the_planner(Fault::Crash, Reason::PlannerCrashed).await;
}

async fn break_the_planner(fault: Fault, reason: Reason) {
    let s = setup(Policy::default()).await;
    let settings = Settings {
        horizon: 3 * SECOND,
        worlds: 1,
        threads: 1,
        max_extra: 0,
        ..Settings::default()
    };
    let steering = Steering::start(&s.proxy, settings, Some(&world()), 1);
    sleep(Duration::from_millis(1300)).await;
    assert_eq!(steering.mode(), (Mode::Steering, None));
    assert_eq!(s.proxy.policy(), Policy::default());
    steering.set_fault(fault);
    sleep(Duration::from_millis(3000)).await;
    assert_eq!(steering.mode(), (Mode::Fallback, Some(reason)));
    assert_eq!(s.proxy.policy(), Controller::fixed_limits(&world()));
    assert!(
        raw(&s.address, &get("/", ""))
            .await
            .starts_with("HTTP/1.1 200")
    );
    steering.set_fault(Fault::None);
    let back = timeout(Duration::from_secs(20), async {
        while steering.mode().0 != Mode::Steering {
            sleep(Duration::from_millis(100)).await;
        }
    });
    back.await.expect("steers again once it works");
    assert_eq!(steering.mode().1, None);
}

/// Send a request and hang up as soon as it is inside.
async fn give_up(s: &Setup, bytes: &[u8]) {
    let before = s.proxy.counters();
    let mut stream = TcpStream::connect(&s.address).await.unwrap();
    stream.write_all(bytes).await.unwrap();
    until("it is inside", || {
        s.proxy.counters().attempts > before.attempts
    })
    .await;
    drop(stream);
    until("it is gone", || s.proxy.counters().hung_up > before.hung_up).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pressing_refresh_is_a_second_try_but_two_visitors_are_not() {
    let s = setup(Policy::default()).await;
    let one = get("/wait/300", "user-agent: one\r\n");
    let two = get("/wait/300", "user-agent: two\r\n");
    // The same page again after a good answer is a new visit.
    raw(&s.address, &one).await;
    raw(&s.address, &one).await;
    assert_eq!(settle(&s.proxy).await.arrivals, 2);
    // Leaving and asking again is a second try, unless it is another browser,
    // or another page.
    give_up(&s, &one).await;
    raw(&s.address, &two).await;
    raw(&s.address, &get("/", "user-agent: one\r\n")).await;
    assert_eq!(settle(&s.proxy).await.arrivals, 5);
    raw(&s.address, &one).await;
    let c = settle(&s.proxy).await;
    assert_eq!((c.arrivals, c.attempts), (5, 6), "{c:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn colleagues_behind_one_address_are_not_one_person_pressing_refresh() {
    let s = setup(Policy::default()).await;
    let page = get("/wait/300", "");
    tokio::join!(raw(&s.address, &page), raw(&s.address, &page));
    for _ in 0..3 {
        give_up(&s, &page).await;
    }
    assert_eq!(settle(&s.proxy).await.arrivals, 5);
    // A program that names its requests is still believed.
    let named = get("/wait/300", "x-request-id: a\r\n");
    give_up(&s, &named).await;
    raw(&s.address, &named).await;
    let c = settle(&s.proxy).await;
    assert_eq!((c.arrivals, c.attempts), (6, 7), "{c:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_and_downloads_do_not_fill_the_service() {
    let s = setup(Policy {
        inflight_limit: Some(1),
        ..Policy::default()
    })
    .await;
    for (path, after) in [("/events", 200), ("/download", 800)] {
        let before = s.hits.load(Relaxed);
        let address = s.address.clone();
        let open = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(&get(path, "")).await.unwrap();
            let mut all = String::new();
            stream.read_to_string(&mut all).await.unwrap();
            all
        });
        until("it has begun", || s.hits.load(Relaxed) == before + 1).await;
        sleep(Duration::from_millis(after)).await;
        s.proxy.look();
        assert_eq!(s.proxy.inflight(), 0, "{path} still counts");
        let other = raw(&s.address, &get("/", "")).await;
        assert!(other.starts_with("HTTP/1.1 200"), "{path}: {other}");
        let all = open.await.unwrap();
        assert!(all.ends_with(&"data".repeat(10)), "{path} was cut: {all}");
    }
    let c = settle(&s.proxy).await;
    assert_eq!((c.answered, c.hung_up), (4, 0), "{c:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn people_see_a_page_and_programs_see_a_line() {
    let s = setup(Policy {
        inflight_limit: Some(0),
        ..Policy::default()
    })
    .await;
    let person = raw(&s.address, &get("/", "accept: text/html,*/*\r\n")).await;
    let program = raw(&s.address, &get("/", "accept: */*\r\n")).await;
    for reply in [&person, &program] {
        assert!(reply.starts_with("HTTP/1.1 503"), "{reply}");
        assert!(reply.contains("retry-after: 5") && reply.contains("no-store"));
    }
    assert!(person.contains("text/html") && person.contains("<h1>Busy right now</h1>"));
    assert!(program.contains("text/plain") && !program.contains('<'));
    assert_eq!(s.hits.load(Relaxed), 0);
}

/// Without a planning pass, fixed limits should still ignore long downloads
/// and forget old failures. Exercise the same server as the existing tests.
#[tokio::test(flavor = "multi_thread")]
async fn frozen_planner_does_not_fill_the_gate_with_downloads() {
    let w = World {
        slots_per_replica: 1,
        service_mean: SECOND,
        ..world()
    };
    let s = setup_for(w, Policy::default()).await;
    let steering = Steering::start(&s.proxy, Settings::default(), Some(&w), 23);
    steering.set_fault(Fault::Freeze);
    until("fallback", || steering.mode().0 == Mode::Fallback).await;
    assert_eq!(s.proxy.policy().inflight_limit, Some(1));
    let mut codes = Vec::new();
    for _ in 0..5 {
        let mut stream = TcpStream::connect(&s.address).await.unwrap();
        stream.write_all(&get("/download", "")).await.unwrap();
        let mut body = Vec::new();
        while !body.windows(4).any(|w| w == b"data") {
            assert!(stream.read_buf(&mut body).await.unwrap() > 0);
        }
        sleep(Duration::from_millis(950)).await;
        let reply = raw(&s.address, &get("/", "")).await;
        codes.push(reply.split_whitespace().nth(1).unwrap().to_string());
        stream.read_to_end(&mut body).await.unwrap();
        assert!(body.ends_with(&"data".repeat(10).into_bytes()));
        settle(&s.proxy).await;
    }
    assert_eq!(codes, vec!["200"; 5]);
}

#[tokio::test(flavor = "multi_thread")]
async fn fixed_lane_expires_guessed_retries_even_without_look() {
    let s = setup(Policy {
        retry_percent: Some(0),
        ..Policy::default()
    })
    .await;
    for i in 0..5 {
        let agent = format!("user-agent: test-browser-{i}\r\n");
        assert!(
            raw(&s.address, &get("/fail", &agent))
                .await
                .starts_with("HTTP/1.1 500")
        );
    }
    sleep(Duration::from_millis(3300)).await;
    let mut codes = Vec::new();
    for i in 0..5 {
        let agent = format!("user-agent: test-browser-{i}\r\n");
        let r = raw(&s.address, &get("/fail", &agent)).await;
        codes.push(r.split_whitespace().nth(1).unwrap().to_string());
    }
    assert_eq!(codes, vec!["500"; 5]);
    let c = settle(&s.proxy).await;
    assert_eq!((c.arrivals, c.errors, c.refused), (10, 10, 0));
}

/// An event stream goes on for as long as somebody listens.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_stream_for_a_visitor_who_left_is_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let site = origin(&listener.local_addr().unwrap().to_string());
    let s = setup(Policy::default()).await;
    s.proxy.remove_replica(0);
    s.proxy.add_replica(site, false);
    let mut visitor = TcpStream::connect(&s.address).await.unwrap();
    visitor.write_all(&get("/events", "")).await.unwrap();
    let (mut stream, _) = listener.accept().await.unwrap();
    stream.read_exact(&mut [0; 20]).await.unwrap();
    drop(visitor);
    until("the visitor is gone", || s.proxy.counters().hung_up == 1).await;
    let start = b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n";
    stream.write_all(start).await.unwrap();
    let began = std::time::Instant::now();
    while stream.write_all(b"data: tick\n\n").await.is_ok() {
        sleep(Duration::from_millis(50)).await;
        assert!(began.elapsed() < Duration::from_secs(10), "still open");
    }
    let c = settle(&s.proxy).await;
    assert_eq!((c.hung_up, c.wasted), (1, 1), "{c:?}");
}

/// A site that answers `/quick` at once and lets everybody else wait for a permit.
/// Afterwards it may say that it is overloaded.
async fn waiting_room(permits: &Arc<Semaphore>, busy: bool) -> String {
    let permits = permits.clone();
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let address = door.local_addr().to_string();
    let handle = move |visit: Visit| {
        let permits = permits.clone();
        async move {
            let mut answer = Response::new(Empty::new().map_err(Into::into).boxed_unsync());
            if visit.request.uri().path() != "/quick" {
                permits.acquire().await.unwrap().forget();
                if busy {
                    *answer.status_mut() = hyper::StatusCode::SERVICE_UNAVAILABLE;
                }
            }
            answer
        }
    };
    tokio::spawn(door.serve(handle, watch::channel(false).1));
    address
}

/// Fill a waiting room with 16 visitors who will leave, 16 who stay and one more who
/// will leave. Returns the proxy, those who leave and those who stay.
async fn fill(permits: &Arc<Semaphore>, busy: bool) -> (Setup, Vec<TcpStream>, Vec<TcpStream>) {
    let site = waiting_room(permits, busy).await;
    let s = setup(Policy::default()).await;
    s.proxy.remove_replica(0);
    s.proxy.add_replica(origin(&site), false);
    let (mut leave, mut stay) = (Vec::new(), Vec::new());
    for i in 0..33 {
        let mut stream = TcpStream::connect(&s.address).await.unwrap();
        stream.write_all(&get("/", "")).await.unwrap();
        until("it is inside", || s.proxy.inflight() == i + 1).await;
        let list = if (16..32).contains(&i) {
            &mut stay
        } else {
            &mut leave
        };
        list.push(stream);
    }
    (s, leave, stay)
}

async fn leave(s: &Setup, stream: TcpStream) {
    let before = s.proxy.counters().hung_up;
    drop(stream);
    until("it is gone", || s.proxy.counters().hung_up > before).await;
}

async fn quick_answers(s: &Setup) {
    for _ in 0..8 {
        let reply = raw(&s.address, &get("/quick", "")).await;
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    }
}

/// Requests are cancelled to find out what the site does. Then all goes quiet.
#[tokio::test(flavor = "multi_thread")]
async fn cancelled_requests_do_not_wait_for_somebody_to_look() {
    for draining in [false, true] {
        let permits = Arc::new(Semaphore::new(0));
        let (s, mut leaving, staying) = fill(&permits, false).await;
        let last = leaving.remove(0);
        for stream in leaving.into_iter().rev() {
            leave(&s, stream).await;
        }
        quick_answers(&s).await;
        leave(&s, last).await;
        permits.add_permits(100);
        for mut stream in staying {
            let mut reply = String::new();
            stream.read_to_string(&mut reply).await.unwrap();
            assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        }
        until("nothing is left inside", || {
            if draining {
                s.proxy.drain_replica(1)
            } else {
                s.proxy.inflight() == 0
            }
        })
        .await;
        settle(&s.proxy).await;
    }
}

/// Nothing happens for a while, and then everything stands still. The quiet time says
/// nothing about the pace of the site.
#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_time_does_not_make_cancelled_requests_count_for_longer() {
    let permits = Arc::new(Semaphore::new(0));
    let (s, leaving, staying) = fill(&permits, true).await;
    quick_answers(&s).await;
    sleep(Duration::from_secs(4)).await;
    for stream in leaving.into_iter().rev() {
        leave(&s, stream).await;
    }
    permits.add_permits(100);
    for mut stream in staying {
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.unwrap();
        assert!(reply.starts_with("HTTP/1.1 503"), "{reply}");
    }
    sleep(Duration::from_secs(1)).await;
    s.proxy.look();
    assert_eq!(s.proxy.inflight(), 0, "the site is idle");
}

/// Some sites serve only so many at a time and answer everybody else at once with 503.
/// Such a site cannot fill up with waiting visitors, and the planner has to know.
#[tokio::test(flavor = "multi_thread")]
async fn a_site_that_turns_visitors_away_when_full_is_recognised() {
    let busy = Arc::new(AtomicU32::new(0));
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let site = origin(&door.local_addr().to_string());
    let handle = move |_: Visit| {
        let busy = busy.clone();
        async move {
            let mut answer = Response::new(Empty::new().map_err(Into::into).boxed_unsync());
            if busy.fetch_add(1, Relaxed) < 3 {
                sleep(Duration::from_millis(100)).await;
            } else {
                *answer.status_mut() = hyper::StatusCode::SERVICE_UNAVAILABLE;
            }
            busy.fetch_sub(1, Relaxed);
            answer
        }
    };
    tokio::spawn(door.serve(handle, watch::channel(false).1));
    let proxy = Proxy::learning(1, Proxy::patience());
    proxy.add_replica(site, false);
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let address = door.local_addr().to_string();
    let (_stop, stopping) = watch::channel(false);
    tokio::spawn(proxy.clone().serve(door, stopping));
    let mut visitors = tokio::task::JoinSet::new();
    for _ in 0..6 {
        let address = address.clone();
        visitors.spawn(async move {
            loop {
                raw(&address, &get("/", "")).await;
                sleep(Duration::from_millis(20)).await;
            }
        });
    }
    until("it is known what the site holds", || {
        let world = proxy.look().estimate.world;
        world.slots_per_replica + world.queue_per_replica == 3
    })
    .await;
}
