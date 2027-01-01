//! Measure client, proxy and origin together on loopback. See QA.md.
mod support;

use foresight_wire::Body;
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::client::conn::http1::SendRequest;
use std::{
    env,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use support::{client, full, origin, proxy};
use tokio::{sync::Barrier, task::JoinSet, time::timeout};

const PAYLOAD: &[u8] = &[42; 1024];

async fn get(sender: &mut SendRequest<Body>) {
    sender.ready().await.unwrap();
    let request = Request::get("/")
        .header("host", "fixture.test")
        .body(full(""))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        PAYLOAD
    );
}

#[derive(Default)]
struct Measurements {
    elapsed: Duration,
    samples: Vec<Duration>,
}

impl Measurements {
    fn report(&mut self, label: &str, lanes: usize) {
        self.samples.sort_unstable();
        let count = self.samples.len();
        let us = |p: usize| self.samples[(p * count).div_ceil(100) - 1].as_secs_f64() * 1e6;
        println!(
            "{label} clients={lanes} n={count} req/s={:.0} p50={:.1}us p95={:.1}us p99={:.1}us",
            count as f64 / self.elapsed.as_secs_f64(),
            us(50),
            us(95),
            us(99)
        );
    }

    async fn batch(&mut self, addr: SocketAddr, lanes: usize, requests: usize) {
        let mut tasks = JoinSet::new();
        let barrier = Arc::new(Barrier::new(lanes + 1));
        for _ in 0..lanes {
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let mut sender = client(addr).await;
                for _ in 0..32 {
                    get(&mut sender).await;
                }
                let mut times = Vec::with_capacity(requests);
                barrier.wait().await;
                barrier.wait().await;
                for _ in 0..requests {
                    let started = Instant::now();
                    get(&mut sender).await;
                    times.push(started.elapsed());
                }
                times
            });
        }
        barrier.wait().await;
        let started = Instant::now();
        barrier.wait().await;
        while let Some(task) = tasks.join_next().await {
            self.samples.extend(task.unwrap());
        }
        self.elapsed += started.elapsed();
    }
}

async fn benchmark(site: SocketAddr) {
    let via = proxy(site).await;
    for (lanes, each) in [(1, 4000), (16, 1000)] {
        let mut direct = Measurements::default();
        let mut proxied = Measurements::default();
        for turn in 0..4 {
            // Alternate the order so neither path always gets a cold machine.
            if turn % 2 == 0 {
                direct.batch(site, lanes, each).await;
                proxied.batch(via, lanes, each).await;
            } else {
                proxied.batch(via, lanes, each).await;
                direct.batch(site, lanes, each).await;
            }
        }
        direct.report("direct", lanes);
        proxied.report("proxy", lanes);
    }
}

#[cfg(target_os = "linux")]
mod soak {
    use super::*;
    use std::fs;
    use support::start_proxy;
    use tokio::{runtime::Handle, time::sleep};

    #[derive(Debug)]
    struct Resources {
        kib: usize,
        tasks: usize,
        sockets: usize,
    }

    fn snapshot() -> Resources {
        let status = fs::read_to_string("/proc/self/status").unwrap();
        let rss = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .unwrap();
        let sockets = fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| fs::read_link(fd.unwrap().path()).ok())
            .filter(|link| link.to_string_lossy().starts_with("socket:"))
            .count();
        Resources {
            kib: rss.split_whitespace().next().unwrap().parse().unwrap(),
            tasks: Handle::current().metrics().num_alive_tasks(),
            sockets,
        }
    }

    pub(super) async fn run(site: SocketAddr, duration: Duration) {
        // Tokio keeps its own event-loop sockets open for the lifetime of this runtime.
        let idle = snapshot();
        // Exercise the allocator and connection pool before taking the baseline.
        let (via, quit, server) = start_proxy(site).await;
        let batch = || async {
            Measurements::default().batch(via, 16, 32).await;
        };
        for _ in 0..3 {
            batch().await;
        }
        sleep(Duration::from_millis(100)).await;
        let warm = snapshot();
        let start = Instant::now();
        let mut batches = 0;
        loop {
            batch().await;
            batches += 1;
            if batches >= 4 && start.elapsed() >= duration {
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
        let end = snapshot();
        println!(
            "soak elapsed={:.2}s requests={} warm={warm:?} end={end:?}",
            start.elapsed().as_secs_f64(),
            batches * 16 * 64
        );
        quit.send(true).unwrap();
        server.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        let drained = snapshot();
        println!("idle={idle:?} drained={drained:?}");
        // Idle origin connections can remain pooled. Every one should disappear
        // when the proxy is dropped, leaving only the origin accept loop.
        assert!(
            end.kib <= warm.kib + 16 * 1024,
            "RSS grew by more than 16 MiB"
        );
        assert!(end.tasks <= warm.tasks + 4, "task count grew");
        assert!(end.sockets <= warm.sockets + 4, "socket count grew");
        assert_eq!(drained.tasks, idle.tasks);
        assert_eq!(drained.sockets, idle.sockets);
    }
}

// One test in this binary keeps unrelated tests out of the process-wide counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loopback() {
    let site = origin(|_| async { Response::new(full(PAYLOAD)) }).await;
    #[cfg(target_os = "linux")]
    {
        let duration =
            Duration::from_secs(env::var("WIRE_SOAK_SECS").map_or(0, |v| v.parse().unwrap()));
        timeout(
            duration + Duration::from_secs(30),
            soak::run(site, duration),
        )
        .await
        .unwrap();
    }
    if env::var_os("WIRE_BENCH").is_some() {
        if cfg!(debug_assertions) {
            panic!("Use --release for WIRE_BENCH");
        }
        timeout(Duration::from_secs(120), benchmark(site))
            .await
            .unwrap();
    }
}
