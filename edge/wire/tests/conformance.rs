//! Compare HTTP semantics against a second connection straight to the origin.
mod support;

use bytes::Bytes;
use foresight_wire::{Body, BoxError};
use http::{HeaderMap, Request, Response, StatusCode};
use http_body_util::BodyExt;
use hyper::{
    body::{Frame, Incoming},
    client::conn::http1::SendRequest,
};
use std::{
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use support::{client, full, origin, proxy};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};

const GZIP: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 3, 75, 203, 47, 74, 45, 206, 76, 207, 40, 1, 0, 197, 170, 253,
    172, 9, 0, 0, 0,
];

async fn fixture(request: Request<Incoming>) -> Response<Body> {
    let (parts, body) = request.into_parts();
    let mut response = Response::builder()
        // A fixed Date makes the complete end-to-end header set comparable.
        .header("date", "Tue, 03 Dec 2024 17:30:00 GMT")
        .header("x-method", parts.method.as_str())
        .header("x-uri", parts.uri.path_and_query().unwrap().as_str())
        .header("connection", "x-private")
        .header("x-private", "only for the immediate peer");
    if parts.uri.path() == "/large" {
        verify_stream(body).await;
        return response.body(Blocks(0).boxed_unsync()).unwrap();
    }
    let body = body.collect().await.unwrap();
    if parts.uri.path() == "/upload" {
        response = response.header("x-received", &body.trailers().unwrap()["x-note"]);
    }
    let bytes = body.to_bytes();
    let data = match parts.uri.path() {
        "/empty" => full(""),
        "/none" => {
            response = response.status(204);
            full("")
        }
        "/cached" => {
            response = response.status(304).header("etag", "\"v2\"");
            full("")
        }
        "/asset" if parts.headers["range"] == "bytes=2-5" => {
            response = response.status(206).header("content-range", "bytes 2-5/8");
            full("2345")
        }
        "/gzip" if parts.headers["accept-encoding"] == "gzip" => {
            response = response
                .header("content-encoding", "gzip")
                .header("vary", "Accept-Encoding");
            full(GZIP)
        }
        "/redirect" => {
            response = response
                .status(307)
                .header("location", "/target?src=first")
                .header("set-cookie", "user=one; HttpOnly")
                .header("set-cookie", "theme=dark; Path=/");
            full("moved")
        }
        "/trailers" => {
            response = response
                .header("transfer-encoding", "chunked")
                .header("trailer", "X-Result");
            let mut fields = HeaderMap::new();
            fields.insert("x-result", "complete".parse().unwrap());
            full("first chunk")
                .with_trailers(std::future::ready(Some(Ok(fields))))
                .boxed_unsync()
        }
        "/echo" | "/upload" => full(bytes),
        _ => full("This is the full document."),
    };
    response.body(data).unwrap()
}

fn end_to_end(mut headers: HeaderMap) -> HeaderMap {
    for key in [
        "connection",
        "keep-alive",
        "transfer-encoding",
        "trailer",
        "x-private",
    ] {
        headers.remove(key);
    }
    headers
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    status: StatusCode,
    headers: HeaderMap,
    bytes: Bytes,
    trailers: Option<HeaderMap>,
}

async fn exchange(
    sender: &mut SendRequest<Body>,
    method: &str,
    path: &str,
    proxied: bool,
) -> Snapshot {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "fixture.test");
    req = match path {
        "/asset" => req.header("range", "bytes=2-5"),
        "/gzip" => req.header("accept-encoding", "gzip"),
        "/trailers" => req.header("connection", "TE").header("te", "trailers"),
        "/upload" => req
            .header("transfer-encoding", "chunked")
            .header("trailer", "X-Note"),
        _ => req,
    };
    let payload = if path == "/upload" {
        let mut fields = HeaderMap::new();
        fields.insert("x-note", "last".parse().unwrap());
        full("upload")
            .with_trailers(std::future::ready(Some(Ok(fields))))
            .boxed_unsync()
    } else if path.starts_with("/echo") {
        full(&b"\x00\xff\r\n"[..])
    } else {
        full("")
    };
    sender.ready().await.unwrap();
    let response = sender
        .send_request(req.body(payload).unwrap())
        .await
        .unwrap();
    let (head, body) = response.into_parts();
    if proxied {
        assert!(!head.headers.contains_key("x-private"));
    }
    let data = body.collect().await.unwrap();
    Snapshot {
        status: head.status,
        headers: end_to_end(head.headers),
        trailers: data.trailers().cloned(),
        bytes: data.to_bytes(),
    }
}

#[tokio::test]
async fn preserves_status_headers_and_body_on_keep_alive() {
    let site = origin(fixture).await;
    let mut direct = client(site).await;
    let mut via = client(proxy(site).await).await;
    for (method, path, expected) in [
        ("HEAD", "/document", 200),
        ("GET", "/document", 200),
        ("GET", "/none", 204),
        ("GET", "/cached", 304),
        ("GET", "/asset", 206),
        ("GET", "/gzip", 200),
        ("GET", "/redirect", 307),
        ("POST", "/echo?q=%2f&tag=1&tag=2", 200),
        ("PUT", "/echo", 200),
        ("PATCH", "/echo", 200),
        ("DELETE", "/echo", 200),
        ("OPTIONS", "/empty", 200),
        ("POST", "/empty", 200),
        ("GET", "/trailers", 200),
        ("PUT", "/upload", 200),
    ] {
        timeout(Duration::from_secs(5), async {
            let reference = exchange(&mut direct, method, path, false).await;
            assert_eq!(reference.status, expected);
            if path == "/trailers" {
                assert_eq!(reference.trailers.as_ref().unwrap()["x-result"], "complete");
            }
            if path == "/redirect" {
                assert_eq!(reference.headers.get_all("set-cookie").iter().count(), 2);
            }
            assert_eq!(
                exchange(&mut via, method, path, true).await,
                reference,
                "{method} {path}"
            );
        })
        .await
        .unwrap_or_else(|_| panic!("stalled during {method} {path}"));
    }
}

// Wait for the interim response before sending any body bytes. A client which
// eagerly writes the request body can hide a deadlock in Expect handling.
async fn expect_continue(addr: SocketAddr) -> Snapshot {
    let mut stream = BufReader::new(TcpStream::connect(addr).await.unwrap());
    stream.get_mut().write_all(b"POST /echo HTTP/1.1\r\nHost: fixture.test\r\nExpect: 100-continue\r\nConnection: close\r\nContent-Length: 5\r\n\r\n").await.unwrap();
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    assert_eq!(line, "HTTP/1.1 100 Continue\r\n");
    line.clear();
    stream.read_line(&mut line).await.unwrap();
    assert_eq!(line, "\r\n");
    stream.get_mut().write_all(b"hello").await.unwrap();
    line.clear();
    stream.read_line(&mut line).await.unwrap();
    assert_eq!(line, "HTTP/1.1 200 OK\r\n");
    let mut headers = HeaderMap::new();
    loop {
        line.clear();
        stream.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        headers.append(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.trim().parse().unwrap(),
        );
    }
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"hello");
    Snapshot {
        status: StatusCode::OK,
        headers: end_to_end(headers),
        bytes: bytes.into(),
        trailers: None,
    }
}

#[tokio::test]
async fn continues_before_first_upload_byte() {
    let site = origin(fixture).await;
    timeout(Duration::from_secs(5), async {
        let direct = expect_continue(site).await;
        assert_eq!(expect_continue(proxy(site).await).await, direct);
    })
    .await
    .expect("client and server waited for each other");
}

// Generate and verify one 64 KiB block at a time, even for the 2 GiB run.
const BLOCK: usize = 64 * 1024;
fn block_count() -> usize {
    if std::env::var_os("WIRE_LARGE").is_some() {
        32_768
    } else {
        128
    }
}

struct Blocks(usize);
impl hyper::body::Body for Blocks {
    type Data = Bytes;
    type Error = BoxError;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        if self.0 == block_count() {
            return Poll::Ready(None);
        }
        let chunk = Bytes::from(vec![self.0 as u8; BLOCK]);
        self.0 += 1;
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }
}

async fn verify_stream(mut body: Incoming) {
    let mut offset = 0;
    while let Some(frame) = body.frame().await {
        let mut chunk = frame.unwrap().into_data().unwrap();
        while !chunk.is_empty() {
            let count = (BLOCK - offset % BLOCK).min(chunk.len());
            assert!(
                chunk
                    .split_to(count)
                    .iter()
                    .all(|b| *b == (offset / BLOCK) as u8)
            );
            offset += count;
        }
    }
    assert_eq!(offset, BLOCK * block_count());
}

#[tokio::test]
async fn uploads_and_downloads_exact_bytes() {
    let site = origin(fixture).await;
    let mut reference = None;
    for addr in [site, proxy(site).await] {
        let request = Request::post("/large")
            .header("host", "fixture.test")
            .body(Blocks(0).boxed_unsync())
            .unwrap();
        timeout(Duration::from_secs(180), async {
            let response = client(addr).await.send_request(request).await.unwrap();
            assert_eq!(response.status(), 200);
            let (head, body) = response.into_parts();
            verify_stream(body).await;
            let headers = end_to_end(head.headers);
            assert_eq!(reference.get_or_insert_with(|| headers.clone()), &headers);
        })
        .await
        .expect("large transfer stalled");
        #[cfg(target_os = "linux")]
        if std::env::var_os("WIRE_LARGE").is_some() {
            let status = std::fs::read_to_string("/proc/self/status").unwrap();
            let peak = status
                .lines()
                .find(|line| line.starts_with("VmHWM:"))
                .unwrap();
            println!("{addr} peak resident memory for this process, {peak}");
        }
    }
}

// Each peer can produce 64 MiB immediately. Socket buffers can absorb a few
// MiB, but a stalled consumer must prevent the producer from finishing.
#[tokio::test]
async fn slow_consumers_apply_backpressure_in_both_directions() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    };
    use tokio::sync::Notify;

    const LIMIT: usize = 1024;
    #[derive(Clone, Default)]
    struct Producer(Arc<AtomicUsize>);
    impl hyper::body::Body for Producer {
        type Data = Bytes;
        type Error = BoxError;
        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
            if self.0.load(Relaxed) >= LIMIT {
                return Poll::Ready(None);
            }
            self.0.fetch_add(1, Relaxed);
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(&[7; BLOCK])))))
        }
    }
    impl Producer {
        async fn assert_stalled(&self) {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let blocks = self.0.load(Relaxed);
            assert!((1..LIMIT).contains(&blocks), "produced {blocks} blocks");
        }
    }
    let upload = Producer::default();
    let download = Producer::default();
    let response = download.clone();
    let blocked = Arc::new(Notify::new());
    let started = blocked.clone();
    let site = origin(move |req| {
        let (started, response) = (started.clone(), response.clone());
        async move {
            if req.method() == "POST" {
                started.notify_one();
                // Retain the unread upload while the visitor is sending.
                std::future::pending::<()>().await;
                drop(req);
            }
            Response::new(response.boxed_unsync())
        }
    })
    .await;
    let addr = proxy(site).await;
    timeout(Duration::from_secs(5), async {
        let mut visitor = client(addr).await;
        let req = Request::get("/")
            .header("host", "fixture.test")
            .body(full(""))
            .unwrap();
        let reply = visitor.send_request(req).await.unwrap();
        assert_eq!(reply.status(), 200);
        download.assert_stalled().await;
        drop(reply);
        let mut visitor = client(addr).await;
        let req = Request::post("/")
            .header("host", "fixture.test")
            .body(upload.clone().boxed_unsync())
            .unwrap();
        tokio::select! {
            _ = visitor.send_request(req) => panic!("unexpected end of upload"),
            _ = async {
                blocked.notified().await;
                upload.assert_stalled().await;
            } => {}
        }
    })
    .await
    .expect("stream failed to start before the body was complete");
}
