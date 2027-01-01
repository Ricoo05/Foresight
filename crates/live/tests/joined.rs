//! The whole way from a visitor to a website and back, encrypted on both sides.

use bytes::Bytes;
use foresight::proxy::Proxy;
use foresight_wire::{Body, BoxError, Door, Site, TlsFiles, Upstream, UpstreamOptions, Visit};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::{HeaderMap, Request, Response, StatusCode, Version, upgrade};
use hyper_util::rt::TokioIo;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::timeout;

/// A certificate for this computer that is its own authority.
struct Papers {
    _folder: tempfile::TempDir,
    cert: PathBuf,
    key: PathBuf,
}

impl Papers {
    fn new() -> Self {
        let made = rcgen::generate_simple_self_signed(["127.0.0.1".into()]).unwrap();
        let folder = tempfile::tempdir().unwrap();
        let (cert, key) = (
            folder.path().join("cert.pem"),
            folder.path().join("key.pem"),
        );
        std::fs::write(&cert, made.cert.pem()).unwrap();
        std::fs::write(&key, made.signing_key.serialize_pem()).unwrap();
        Self {
            _folder: folder,
            cert,
            key,
        }
    }

    fn files(&self) -> TlsFiles {
        TlsFiles {
            cert: self.cert.clone(),
            key: self.key.clone(),
        }
    }

    fn trust(&self) -> UpstreamOptions {
        UpstreamOptions {
            extra_ca: Some(self.cert.clone()),
            ..Proxy::patience()
        }
    }
}

fn body(text: impl Into<Bytes>) -> Body {
    Full::new(text.into()).map_err(Into::into).boxed_unsync()
}

/// Echoes what it was asked, ends one answer with trailers, and repeats what it
/// hears after an upgrade.
async fn website(visit: Visit) -> Response<Body> {
    let mut request = visit.request;
    if request.uri().path() == "/chat" {
        let socket = upgrade::on(&mut request);
        tokio::spawn(async move {
            let (mut from, mut to) = tokio::io::split(TokioIo::new(socket.await.unwrap()));
            let _ = tokio::io::copy(&mut from, &mut to).await;
        });
        return Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .body(body(""))
            .unwrap();
    }
    let (parts, sent) = request.into_parts();
    let seen = |name: &str| {
        let value = parts.headers.get(name);
        value.map_or("-", |v| v.to_str().unwrap()).to_string()
    };
    let about = format!(
        "{} {} {:?} te={} proto={} host={}",
        parts.method,
        parts.uri.path(),
        parts.version,
        seen("te"),
        seen("x-forwarded-proto"),
        seen("host"),
    );
    let sent = sent.collect().await.unwrap().to_bytes();
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    let frames: Vec<Result<Frame<Bytes>, BoxError>> = vec![
        Ok(Frame::data(format!("{about} sent={}", sent.len()).into())),
        Ok(Frame::trailers(trailers)),
    ];
    Response::new(StreamBody::new(futures_util::stream::iter(frames)).boxed_unsync())
}

struct Way {
    proxy: Arc<Proxy>,
    front: Site,
    stop: watch::Sender<bool>,
    _site: watch::Sender<bool>,
}

/// Visitor, proxy and website. `outside` and `inside` say where there is TLS.
async fn way(papers: &Papers, outside: bool, inside: bool, trusted: bool) -> Way {
    let open = |tls: bool| Door::open("127.0.0.1:0", tls.then(|| papers.files()));
    let site = |tls: bool, door: &Door| -> Site {
        let scheme = if tls { "https" } else { "http" };
        format!("{scheme}://{}", door.local_addr()).parse().unwrap()
    };
    let back = open(inside).await.unwrap();
    let origin = site(inside, &back);
    let (site_stop, stopping) = watch::channel(false);
    tokio::spawn(back.serve(website, stopping));
    let options = if trusted {
        papers.trust()
    } else {
        Proxy::patience()
    };
    let proxy = Proxy::learning(1, options);
    proxy.add_replica(origin, false);
    let door = open(outside).await.unwrap();
    let front = site(outside, &door);
    let (stop, stopping) = watch::channel(false);
    tokio::spawn(proxy.clone().serve(door, stopping));
    Way {
        proxy,
        front,
        stop,
        _site: site_stop,
    }
}

async fn inside(proxy: &Proxy, want: u32) {
    for _ in 0..100 {
        if proxy.inflight() == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} inside, not {want}", proxy.inflight());
}

#[tokio::test]
async fn requests_bodies_and_trailers_cross_every_mix_of_encryption() {
    let papers = Papers::new();
    for (outside, inner) in [(false, false), (false, true), (true, false), (true, true)] {
        let way = way(&papers, outside, inner, true).await;
        let visitor = Upstream::new(papers.trust());
        let request = Request::post("/shop")
            .header("te", "trailers")
            .header("host", "shop.test")
            .header("connection", "te")
            .body(body(vec![7; 300_000]))
            .unwrap();
        let request = if outside {
            // Without a name of its own the request goes over HTTP/2.
            let (mut parts, body) = request.into_parts();
            parts.headers.remove("host");
            Request::from_parts(parts, body)
        } else {
            request
        };
        let reply = visitor.send(&way.front, request).await.unwrap();
        assert_eq!(reply.status(), 200);
        assert_eq!(reply.version() == Version::HTTP_2, outside);
        let reply = reply.into_body().collect().await.unwrap();
        let trailers = reply.trailers().cloned();
        let text = String::from_utf8(reply.to_bytes().to_vec()).unwrap();
        let proto = if outside { "https" } else { "http" };
        let case = format!("outside {outside}, inside {inner}: {text}");
        assert!(text.starts_with("POST /shop"), "{case}");
        assert!(text.contains("te=trailers"), "{case}");
        assert!(text.contains(&format!("proto={proto}")), "{case}");
        assert!(text.ends_with("sent=300000"), "{case}");
        assert_eq!(text.contains("HTTP/2"), inner, "{case}");
        if !outside {
            assert_eq!(text.contains("host=shop.test"), !inner, "{case}");
        }
        // The website declares no trailers, and HTTP/1 only carries declared ones.
        if outside && inner {
            assert_eq!(trailers.unwrap()["grpc-status"], "0", "{case}");
        }
        inside(&way.proxy, 0).await;
        assert_eq!(way.proxy.counters().answered, 1);
    }
}

#[tokio::test]
async fn a_conversation_passes_through_and_is_not_counted_as_work() {
    let papers = Papers::new();
    let conversation = async |inner| {
        let way = way(&papers, false, inner, true).await;
        let mut visitor = TcpStream::connect(way.front.authority()).await.unwrap();
        visitor
            .write_all(
                b"GET /chat HTTP/1.1\r\nhost: a\r\nconnection: upgrade\r\nupgrade: websocket\r\n\r\n",
            )
            .await
            .unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(
                timeout(Duration::from_secs(5), visitor.read_u8())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert!(
            head.starts_with(b"HTTP/1.1 101"),
            "{}",
            String::from_utf8_lossy(&head)
        );
        for word in [&b"hello"[..], b"again"] {
            visitor.write_all(word).await.unwrap();
            let mut heard = [0; 5];
            timeout(Duration::from_secs(5), visitor.read_exact(&mut heard))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(heard, word);
        }
        inside(&way.proxy, 0).await;
        assert_eq!(way.proxy.counters().answered, 1);
        // Told to stop, it gives the conversation a few seconds and then ends it.
        way.stop.send(true).unwrap();
        let mut rest = [0; 1];
        let end = timeout(Duration::from_secs(8), visitor.read(&mut rest)).await;
        assert!(matches!(end, Ok(Ok(0) | Err(_))), "{end:?}");
    };
    tokio::join!(conversation(false), conversation(true));
}

#[tokio::test]
async fn a_website_with_papers_nobody_trusts_is_not_talked_to() {
    let papers = Papers::new();
    let way = way(&papers, false, true, false).await;
    let visitor = Upstream::new(Proxy::patience());
    let request = Request::get("/secret").body(body("")).unwrap();
    let reply = visitor.send(&way.front, request).await.unwrap();
    assert_eq!(reply.status(), 502);
    inside(&way.proxy, 0).await;
}

fn protect(args: &[&str]) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_foresight"));
    command.arg("protect").args(args);
    command
}

#[test]
fn bad_certificates_are_refused_before_anything_starts() {
    let site = "https://127.0.0.1:9";
    for (args, why) in [
        (vec![site, "--ca", "/nowhere.pem"], "--ca"),
        (vec![site, "--ca", "/dev/null"], "--ca"),
        (vec![site, "--cert", "/nowhere.pem"], "go together"),
        (
            vec![
                site,
                "--listen",
                "127.0.0.1:0",
                "--cert",
                "/nowhere.pem",
                "--key",
                "/nowhere.pem",
            ],
            "No such file",
        ),
    ] {
        let out = protect(&args).output().unwrap();
        let text = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {text}");
        assert!(text.contains(why), "{args:?}: {text}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn the_polite_stop_signal_finishes_what_is_in_progress() {
    use std::io::{BufRead, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let site = format!("http://{}", listener.local_addr().unwrap());
    let mut child = protect(&[&site, "--listen", "127.0.0.1:0", "--port", "0"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let address = lines
        .find_map(|l| {
            l.unwrap()
                .strip_prefix("Listening on http://")
                .map(str::to_string)
        })
        .unwrap();
    let mut visitor = TcpStream::connect(address).await.unwrap();
    visitor
        .write_all(b"GET / HTTP/1.1\r\nhost: a\r\n\r\n")
        .await
        .unwrap();
    // The connection checks say nothing, so the first to speak is the visitor.
    let mut work = loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut first = [0; 1];
        if matches!(stream.read(&mut first).await, Ok(1)) {
            break stream;
        }
    };
    let told = std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(told.success());
    tokio::time::sleep(Duration::from_millis(300)).await;
    work.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\ndone")
        .await
        .unwrap();
    let mut reply = String::new();
    timeout(Duration::from_secs(5), visitor.read_to_string(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert!(reply.ends_with("done"), "{reply}");
    let end = tokio::task::spawn_blocking(move || child.wait())
        .await
        .unwrap();
    assert!(end.unwrap().success());
}
