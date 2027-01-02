mod policy;

use http_body_util::{BodyExt, Empty, Full, Limited};
use hyper::body::Bytes;
use hyper::header::HeaderValue;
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

async fn fetch(port: u16, path: &str, request_id: Option<&HeaderValue>) -> Result<Bytes, u16> {
    let socket = TcpStream::connect((LOCAL, port))
        .await
        .map_err(|_| 502u16)?;
    let (mut tx, conn) = hyper::client::conn::http1::Builder::new()
        .max_buf_size(8192)
        .handshake(TokioIo::new(socket))
        .await
        .map_err(|_| 502u16)?;
    let mut request = Request::get(path)
        .header("host", "127.0.0.1")
        .body(Empty::<Bytes>::new())
        .map_err(|_| 502u16)?;
    if let Some(id) = request_id {
        request.headers_mut().insert("x-request-id", id.clone());
    }
    // Drive the connection only while this request is alive.
    let response = async move {
        let response = tx.send_request(request).await.map_err(|_| 502u16)?;
        match response.status().as_u16() {
            200 => {}
            status @ (429 | 500..=599) => return Err(status),
            _ => return Err(502),
        }
        let body = Limited::new(response.into_body(), 1024)
            .collect()
            .await
            .map_err(|_| 502u16)?
            .to_bytes();
        Ok(body)
    };
    tokio::pin!(response);
    tokio::select! {
        result = &mut response => result,
        _ = conn => response.await,
    }
}

struct Front {
    proxy: u16,
    policy: Mutex<Router>,
    active: [Semaphore; 3],
    gradual: bool,
}

impl Front {
    async fn probe(self: Arc<Self>, site: usize) {
        loop {
            let probe = fetch(self.proxy + site as u16, "/health", None);
            let ok = matches!(
                timeout(Duration::from_millis(180), probe).await,
                Ok(Ok(data)) if data == "ready"
            );
            self.policy
                .lock()
                .unwrap()
                .observe(site, ok, Instant::now());
            sleep(Duration::from_millis(250)).await;
        }
    }

    async fn route(&self, origin: usize, request_id: Option<&HeaderValue>) -> Result<Bytes, u16> {
        let busy = std::array::from_fn(|i| 96 - self.active[i].available_permits());
        let i = self
            .policy
            .lock()
            .unwrap()
            .pick(origin, self.gradual, busy, Instant::now())
            .ok_or(503u16)?;
        let _active = self.active[i].try_acquire().map_err(|_| 503u16)?;
        let data = fetch(self.proxy + i as u16, "/", request_id).await?;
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
    async fn handle<B>(&self, req: Request<B>) -> Result<Bytes, u16> {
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
                front.route(i, req.headers().get("x-request-id")).await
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
                proxy: PROXY,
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn visitor_id_reaches_the_selected_proxy() {
        let listener = TcpListener::bind((LOCAL, 0)).await.unwrap();
        let mut router = Router::default();
        router.observe(0, true, Instant::now());
        let server = Server::Router(Arc::new(Front {
            proxy: listener.local_addr().unwrap().port(),
            policy: Mutex::new(router),
            active: std::array::from_fn(|_| Semaphore::new(96)),
            gradual: true,
        }));
        let request = Request::get("/b")
            .header("x-request-id", "v12")
            .body(())
            .unwrap();
        let proxy = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new((&mut stream).take(8192)).lines();
            let mut found = false;
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
                found |= line.eq_ignore_ascii_case("x-request-id: v12");
            }
            stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            found
        };
        let (found, reply) = tokio::join!(proxy, server.handle(request));
        assert_eq!(reply, Err(503));
        assert!(found);
    }

    #[tokio::test]
    async fn proxy_refusals_are_not_transport_errors() {
        let listener = TcpListener::bind((LOCAL, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new((&mut stream).take(8192)).lines();
            while lines
                .next_line()
                .await
                .unwrap()
                .is_some_and(|line| !line.is_empty())
            {}
            stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        };
        let ((), reply) = tokio::join!(upstream, fetch(port, "/", None));
        assert_eq!(reply, Err(503));
    }
}
