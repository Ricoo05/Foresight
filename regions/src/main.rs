mod policy;

use http_body_util::{BodyExt, Empty, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use policy::{RTT, Router};
use std::convert::Infallible;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const PROXY: u16 = 25110;
const SLOTS: usize = 4;
const PAGES: [&str; 3] = [
    "<h1>Local shop</h1><p>Served by A</p>",
    "<h1>Local shop</h1><p>Served by B</p>",
    "<h1>Local shop</h1><p>Served by C</p>",
];

async fn fetch(i: usize, path: &str) -> Option<Bytes> {
    let socket = TcpStream::connect((LOCAL, PROXY + i as u16)).await.ok()?;
    let (mut tx, conn) = hyper::client::conn::http1::Builder::new()
        .max_buf_size(8192)
        .handshake(TokioIo::new(socket))
        .await
        .ok()?;
    let request = Request::get(path)
        .header("host", "127.0.0.1")
        .body(Empty::<Bytes>::new())
        .ok()?;
    // Drive the connection only while this request is alive.
    let response = async move {
        let response = tx.send_request(request).await.ok()?;
        if response.status() != 200 {
            return None;
        }
        let body = Limited::new(response.into_body(), 1024)
            .collect()
            .await
            .ok()?
            .to_bytes();
        Some(body)
    };
    tokio::pin!(response);
    tokio::select! {
        result = &mut response => result,
        _ = conn => response.await,
    }
}

struct Front {
    policy: Mutex<Router>,
    active: [Semaphore; 3],
    gradual: bool,
}

impl Front {
    async fn probe(self: Arc<Self>, site: usize) {
        loop {
            let ok = matches!(timeout(Duration::from_millis(180),fetch(site,"/health")).await,
                Ok(Some(data)) if data == "ready");
            self.policy
                .lock()
                .unwrap()
                .observe(site, ok, Instant::now());
            sleep(Duration::from_millis(250)).await;
        }
    }

    async fn route(&self, origin: usize) -> Result<Bytes, u16> {
        let busy = std::array::from_fn(|i| 96 - self.active[i].available_permits());
        let i = self
            .policy
            .lock()
            .unwrap()
            .pick(origin, self.gradual, busy, Instant::now())
            .ok_or(503u16)?;
        let _active = self.active[i].try_acquire().map_err(|_| 503u16)?;
        let data = fetch(i, "/").await.ok_or(502u16)?;
        if data != PAGES[i] {
            return Err(502);
        }
        drop(_active);
        sleep(Duration::from_millis(RTT[origin][i])).await;
        Ok(data)
    }
}

enum Server {
    Site(usize, Semaphore),
    Router(Arc<Front>),
}

impl Server {
    async fn handle(&self, req: Request<Incoming>) -> Result<Bytes, u16> {
        if req.method() != Method::GET {
            return Err(400);
        }
        let path = req.uri().path();
        match self {
            Self::Site(_, _) if path == "/health" => Ok(Bytes::from_static(b"ready")),
            Self::Site(i, slots) if path == "/" => {
                let _permit = slots.acquire().await.unwrap();
                sleep(Duration::from_millis(110)).await;
                Ok(Bytes::from_static(PAGES[*i].as_bytes()))
            }
            Self::Router(front) if path == "/health" => {
                if front.policy.lock().unwrap().ready() {
                    Ok(Bytes::from_static(b"ready"))
                } else {
                    Err(503)
                }
            }
            Self::Router(front) => {
                let i = ["/a", "/b", "/c"]
                    .iter()
                    .position(|&p| p == path)
                    .ok_or(404u16)?;
                front.route(i).await
            }
            _ => Err(404),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args().nth(1).unwrap_or_default();
    let (port, server) = match mode.as_str() {
        "0" | "1" | "2" => {
            let index = mode.parse::<usize>()?;
            (
                25100 + index as u16,
                Server::Site(index, Semaphore::new(SLOTS)),
            )
        }
        "gradual" | "instant" => {
            let front = Arc::new(Front {
                policy: Mutex::new(Router::default()),
                active: std::array::from_fn(|_| Semaphore::new(96)),
                gradual: mode == "gradual",
            });
            for i in 0..3 {
                tokio::spawn(front.clone().probe(i));
            }
            (25130, Server::Router(front))
        }
        _ => return Err("usage: region-router 0|1|2|gradual|instant".into()),
    };
    let server = Arc::new(server);
    let listener = TcpListener::bind((LOCAL, port)).await?;
    let permits = Arc::new(Semaphore::new(96));
    loop {
        let permit = permits.clone().acquire_owned().await?;
        let (client, _) = listener.accept().await?;
        let server = server.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let service = service_fn(|req| async {
                let (status, body) = match server.handle(req).await {
                    Ok(data) => (200, data),
                    Err(status) => (status, Bytes::new()),
                };
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(status)
                        .header("content-type", "text/html")
                        .body(Full::new(body))
                        .unwrap(),
                )
            });
            let mut builder = hyper::server::conn::http1::Builder::new();
            builder.max_buf_size(8192).max_headers(48).keep_alive(false);
            let _ = timeout(
                Duration::from_secs(2),
                builder.serve_connection(TokioIo::new(client), service),
            )
            .await;
        });
    }
}
