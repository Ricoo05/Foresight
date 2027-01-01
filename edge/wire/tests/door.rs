use std::{fs, future::pending, net::SocketAddr, path::Path, sync::Arc, time::Duration};

use bytes::Bytes;
use foresight_wire::{Body, Door, TlsFiles, Visit};
use http::{Request, Response, Version};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::{ClientConfig, RootCertStore};
use tokio_rustls::{TlsConnector, client::TlsStream};

use http_body_util::{BodyExt, Full};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::{Notify, mpsc, watch},
    time::timeout,
};

const LOOPBACK: &str = "127.0.0.1:0";
const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: example.org\r\n\r\n";

fn response() -> Response<Body> {
    Response::new(
        Full::new(Bytes::from_static(b"OK"))
            .map_err(Into::into)
            .boxed_unsync(),
    )
}

struct Active(mpsc::UnboundedSender<()>);

impl Drop for Active {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

type Identity = rcgen::CertifiedKey<rcgen::KeyPair>;

fn certificate() -> Identity {
    rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap()
}

struct Keys(TlsFiles);

impl Keys {
    fn new(name: &str, identity: &Identity) -> Self {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../target");
        let stem = format!("door-{name}-{}", std::process::id());
        let files = TlsFiles {
            cert: dir.join(format!("{stem}.pem")),
            key: dir.join(format!("{stem}.key")),
        };
        fs::create_dir_all(dir).unwrap();
        fs::write(&files.cert, identity.cert.pem()).unwrap();
        fs::write(&files.key, identity.signing_key.serialize_pem()).unwrap();
        Self(files)
    }
}

impl Drop for Keys {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0.cert);
        let _ = fs::remove_file(&self.0.key);
    }
}

async fn secure(
    client: TcpStream,
    identity: &Identity,
    protocol: &[u8],
) -> std::io::Result<TlsStream<TcpStream>> {
    let mut roots = RootCertStore::empty();
    roots.add(identity.cert.der().clone()).unwrap();
    let mut config =
        ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
    config.alpn_protocols = vec![protocol.to_vec()];
    let stream = TlsConnector::from(Arc::new(config))
        .connect("localhost".try_into().unwrap(), client)
        .await?;
    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(protocol));
    Ok(stream)
}

type Peer = (SocketAddr, bool, Version);

async fn check_h2(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    socket: std::net::TcpStream,
    peer: Peer,
    started: &mut mpsc::UnboundedReceiver<Peer>,
    cancelled: &mut mpsc::UnboundedReceiver<()>,
) {
    let (mut sender, driver) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(driver);
    // A reset must cancel only that stream. Start a second request over the same
    // connection and then close the transport to exercise both paths.
    for close_socket in [false, true] {
        let request = Request::get("https://localhost/")
            .version(Version::HTTP_2)
            .body(Full::new(Bytes::new()))
            .unwrap();
        let mut response = Box::pin(sender.send_request(request));
        let visit = tokio::select! {
            result = &mut response => panic!("request ended early: {result:?}"),
            visit = timeout(Duration::from_secs(2), started.recv()) => visit.unwrap().unwrap(),
        };
        assert_eq!(visit, peer);
        assert!(cancelled.is_empty());
        if close_socket {
            // Hyper's HTTP/2 transport runs separately from the request dispatcher.
            socket.shutdown(std::net::Shutdown::Both).unwrap();
        } else {
            drop(response);
        }
        timeout(Duration::from_millis(100), cancelled.recv())
            .await
            .expect("HTTP/2 handler survived a stream reset or disconnect")
            .unwrap();
    }
}

#[tokio::test]
async fn cancels_handler_on_disconnect() {
    let identity = certificate();
    let keys = Keys::new("disconnect", &identity);
    for tls in [false, true] {
        let door = Door::open(LOOPBACK, tls.then(|| keys.0.clone()))
            .await
            .unwrap();
        let addr = door.local_addr();
        let (stop, rx) = watch::channel(false);
        let (entered, mut started) = mpsc::unbounded_channel();
        let (dropped, mut cancelled) = mpsc::unbounded_channel();
        let task = tokio::spawn(door.serve(
            move |visit: Visit| {
                let entered = entered.clone();
                let dropped = dropped.clone();
                async move {
                    let _guard = Active(dropped);
                    entered
                        .send((visit.from, visit.secure, visit.request.version()))
                        .unwrap();
                    let _keep_body = visit.request;
                    pending().await
                }
            },
            rx,
        ));
        for request in [
            GET.to_vec(),
            [GET, GET].concat(),
            b"POST / HTTP/1.1\r\nHost: example.org\r\nContent-Length: 1000000\r\n\r\npartial"
                .to_vec(),
        ] {
            let client = TcpStream::connect(addr).await.unwrap();
            let peer = (client.local_addr().unwrap(), tls, Version::HTTP_11);
            let mut client: Box<dyn AsyncWrite + Unpin> = if tls {
                Box::new(secure(client, &identity, b"http/1.1").await.unwrap())
            } else {
                Box::new(client)
            };
            client.write_all(&request).await.unwrap();
            client.flush().await.unwrap();
            let visit = timeout(Duration::from_secs(2), started.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(visit, peer);
            assert!(cancelled.is_empty());
            drop(client);
            timeout(Duration::from_millis(100), cancelled.recv())
                .await
                .expect("the handler outlived its client by 100 ms")
                .unwrap();
        }
        let client = TcpStream::connect(addr).await.unwrap();
        let peer = (client.local_addr().unwrap(), tls, Version::HTTP_2);
        let socket = client.into_std().unwrap();
        let client = TcpStream::from_std(socket.try_clone().unwrap()).unwrap();
        if tls {
            let stream = secure(client, &identity, b"h2").await.unwrap();
            check_h2(stream, socket, peer, &mut started, &mut cancelled).await;
        } else {
            check_h2(client, socket, peer, &mut started, &mut cancelled).await;
        }
        stop.send(true).unwrap();
        task.await.unwrap();
    }
}

#[tokio::test]
async fn reload_keeps_existing_connections_and_rejects_mismatched_keys() {
    let old = certificate();
    let keys = Keys::new("reload", &old);
    let door = Door::open(LOOPBACK, Some(keys.0.clone())).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(door.serve(|_| async { response() }, rx));
    let mut client = secure(TcpStream::connect(addr).await.unwrap(), &old, b"http/1.1")
        .await
        .unwrap();
    let new = certificate();
    fs::write(&keys.0.cert, new.cert.pem()).unwrap();
    assert!(Door::open(LOOPBACK, Some(keys.0.clone())).await.is_err());
    tokio::time::sleep(Duration::from_millis(1200)).await;
    secure(TcpStream::connect(addr).await.unwrap(), &old, b"http/1.1")
        .await
        .unwrap();
    fs::write(&keys.0.key, new.signing_key.serialize_pem()).unwrap();
    timeout(Duration::from_secs(4), async {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let client = TcpStream::connect(addr).await.unwrap();
            if secure(client, &new, b"http/1.1").await.is_ok() {
                break;
            }
        }
    })
    .await
    .expect("new identity was never served");
    client.write_all(GET).await.unwrap();
    client.flush().await.unwrap();
    let mut status = [0; 12];
    timeout(Duration::from_secs(1), client.read_exact(&mut status))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&status, b"HTTP/1.1 200");
    drop(client);
    stop.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn losing_sender_keeps_accepting() {
    let door = Door::open(LOOPBACK, None).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    drop(stop);
    let task = tokio::spawn(door.serve(|_| async { response() }, rx));
    for _ in 0..2 {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.org\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut bytes = Vec::new();
        timeout(Duration::from_secs(2), client.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert!(bytes.ends_with(b"\r\n\r\nOK"));
    }
    task.abort();
}

#[tokio::test]
async fn stopping_drains_an_active_request() {
    let door = Door::open(LOOPBACK, None).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let task = tokio::spawn(door.serve(
        {
            let started = started.clone();
            let release = release.clone();
            move |_| {
                let release = release.clone();
                started.notify_one();
                async move {
                    release.notified().await;
                    response()
                }
            }
        },
        rx,
    ));
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(GET).await.unwrap();
    timeout(Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    stop.send(true).unwrap();
    tokio::task::yield_now().await;
    release.notify_one();
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(2), client.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert!(bytes.ends_with(b"\r\n\r\nOK"));
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn framing_and_header_limits() {
    let door = Door::open(LOOPBACK, None).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(door.serve(
        |visit| async move {
            visit.request.into_body().collect().await.unwrap();
            response()
        },
        rx,
    ));
    for (fields, expected) in [
        ("Host: other".into(), 400),
        ("Content-Length: 1\r\nContent-Length: 2".into(), 400),
        ("Transfer-Encoding: gzip, chunked".into(), 400),
        (format!("X-Large: {}", "x".repeat(32768)), 431),
        ((0..101).map(|i| format!("X-{i}: x\r\n")).collect(), 431),
    ] {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                format!("POST / HTTP/1.1\r\nHost: example.org\r\n{fields}\r\n\r\n").as_bytes(),
            )
            .await
            .unwrap();
        let mut status = [0; 12];
        timeout(Duration::from_secs(2), client.read_exact(&mut status))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&status[..], format!("HTTP/1.1 {expected}").as_bytes());
    }
    // RFC 9112 §6.1 allows accepting chunked framing only if the connection closes.
    for fields in [
        "Content-Length: 0\r\nTransfer-Encoding: chunked",
        "Transfer-Encoding: chunked\r\nContent-Length: 0",
    ] {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                &[
                    format!("POST / HTTP/1.1\r\nHost: example.org\r\n{fields}\r\n\r\n0\r\n\r\n")
                        .as_bytes(),
                    GET,
                ]
                .concat(),
            )
            .await
            .unwrap();
        let mut bytes = Vec::new();
        timeout(Duration::from_secs(2), client.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        let response = String::from_utf8(bytes).unwrap();
        assert_eq!(response.matches("HTTP/1.1 ").count(), 1);
        assert!(response.starts_with("HTTP/1.1 200") || response.starts_with("HTTP/1.1 400"));
    }
    stop.send(true).unwrap();
    task.await.unwrap();
}

struct OpenStream;

impl hyper::body::Body for OpenStream {
    type Data = Bytes;
    type Error = foresight_wire::BoxError;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        std::task::Poll::Pending
    }
}

#[tokio::test]
async fn open_streams_and_upgrades_get_five_seconds_to_drain() {
    let door = Door::open(LOOPBACK, None).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let (held, mut upgraded) = mpsc::unbounded_channel();
    let task = tokio::spawn(door.serve(
        move |mut visit| {
            let held = held.clone();
            async move {
                if visit.request.uri().path() == "/tunnel" {
                    let upgrade = hyper::upgrade::on(&mut visit.request);
                    tokio::spawn(async move {
                        held.send(upgrade.await.unwrap()).unwrap();
                    });
                    Response::builder()
                        .status(101)
                        .header("Connection", "upgrade")
                        .header("Upgrade", "echo")
                        .body(
                            http_body_util::Empty::new()
                                .map_err(Into::into)
                                .boxed_unsync(),
                        )
                        .unwrap()
                } else {
                    Response::new(OpenStream.boxed_unsync())
                }
            }
        },
        rx,
    ));
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(GET).await.unwrap();
    let mut tunnel = TcpStream::connect(addr).await.unwrap();
    tunnel.write_all(b"GET /tunnel HTTP/1.1\r\nHost: localhost\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n").await.unwrap();
    let _held = timeout(Duration::from_secs(2), upgraded.recv())
        .await
        .unwrap()
        .unwrap();
    for (client, status) in [(&mut stream, "HTTP/1.1 200"), (&mut tunnel, "HTTP/1.1 101")] {
        let mut bytes = [0; 12];
        timeout(Duration::from_secs(2), client.read_exact(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes, status.as_bytes());
    }
    tokio::time::pause();
    stop.send(true).unwrap();
    tokio::task::yield_now().await;
    let started = tokio::time::Instant::now();
    let check_close = async |mut client: TcpStream| {
        let mut bytes = Vec::new();
        timeout(Duration::from_secs(6), client.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert!(started.elapsed() >= Duration::from_secs(5));
    };
    tokio::join!(check_close(stream), check_close(tunnel));
    timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn idle_and_partial_prefaces_expire() {
    let door = Door::open(LOOPBACK, None).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(door.serve(
        |_| async { panic!("incomplete request reached the handler") },
        rx,
    ));
    for prefix in [
        "",
        "PRI * HTTP/2.0\r\n",
        "PRI * HTTP/2.0\r\n\r\nSM\r\n",
        "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
    ] {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(prefix.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        timeout(Duration::from_secs(12), client.read_to_end(&mut bytes))
            .await
            .unwrap_or_else(|_| panic!("unbounded wait after {prefix:?}"))
            .unwrap();
    }
    stop.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn slow_headers_have_an_absolute_deadline() {
    let door = Door::open(LOOPBACK, None).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(door.serve(
        |_| async { panic!("incomplete request reached the handler") },
        rx,
    ));
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(b"GET / HTTP/1.1\r\nHost: ").await.unwrap();
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        client.write_all(b"x").await.unwrap();
    }
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(4), client.read_to_end(&mut bytes))
        .await
        .expect("a slow drip kept a partial request alive")
        .unwrap();
    assert!(bytes.is_empty() || bytes.starts_with(b"HTTP/1.1 408"));
    stop.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn probe_and_request_both_verify_the_origin_and_negotiate_h2() {
    use foresight_wire::{SendError, Site, Upstream, UpstreamOptions};
    let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let keys = Keys::new("origin", &identity);
    let origin = Door::open(LOOPBACK, Some(keys.0.clone())).await.unwrap();
    let port = origin.local_addr().port();
    let good: Site = format!("https://127.0.0.1:{port}").parse().unwrap();
    let wrong_name: Site = format!("https://localhost:{port}").parse().unwrap();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(origin.serve(
        |v| async move {
            assert!(v.secure);
            assert_eq!(v.request.version(), Version::HTTP_2);
            response()
        },
        rx,
    ));
    let client = |extra_ca| {
        Upstream::new(UpstreamOptions {
            extra_ca,
            ..Default::default()
        })
    };
    let request = || Request::new(response().into_body());
    let trusted = client(Some(keys.0.cert.clone()));
    for (c, site) in [
        (client(None), &good),
        (trusted.clone(), &wrong_name),
        (client(Some(keys.0.key.clone())), &good),
    ] {
        assert!(!c.reachable(site).await);
        assert!(matches!(
            c.send(site, request()).await,
            Err(SendError::Connect(_))
        ));
    }
    assert!(trusted.reachable(&good).await);
    let res = trusted.send(&good, request()).await.unwrap();
    assert_eq!(res.version(), Version::HTTP_2);
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), "OK");
    drop(trusted);
    stop.send(true).unwrap();
    task.await.unwrap();
}
