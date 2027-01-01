use bytes::Bytes;
use foresight_wire::{
    Body, Door, SendError, Site, Upstream, UpstreamOptions, passthrough, prepare_request,
    prepare_response, wants_upgrade,
};
use http::{Request, Response};
use http_body_util::{BodyExt, Empty};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
    time::{Duration, sleep, timeout},
};

fn empty() -> Body {
    Empty::<Bytes>::new().map_err(Into::into).boxed_unsync()
}

#[test]
fn forwarding_and_hop_headers() {
    let site: Site = "http://[::1]:9000".parse().unwrap();
    for keep in [false, true] {
        let mut req = Request::builder()
            .header("host", "front.test")
            .header("connection", " X-Debug, keep-alive")
            .header("connection", "X-Token, UpGrade")
            .header("upgrade", "websocket")
            .header("x-forwarded-for", "192.0.2.4")
            .header("x-forwarded-for", "192.0.2.5")
            .header("x-forwarded-host", "untrusted")
            .header("x-debug", "private")
            .header("x-token", "private")
            .header("proxy-connection", "keep-alive")
            .header("proxy-authorization", "private")
            .body(empty())
            .unwrap();
        assert!(wants_upgrade(&req));
        prepare_request(&mut req, "[::1]:1234".parse().unwrap(), true, &site, keep);
        let h = req.headers();
        for name in [
            "x-debug",
            "x-token",
            "proxy-connection",
            "proxy-authorization",
        ] {
            assert!(!h.contains_key(name));
        }
        assert_eq!(h["host"], if keep { "front.test" } else { "[::1]:9000" });
        assert_eq!(h["x-forwarded-for"], "192.0.2.4, 192.0.2.5, ::1");
        assert_eq!(h["x-forwarded-proto"], "https");
        assert_eq!(h["x-forwarded-host"], "front.test");
        assert_eq!(h["connection"], "upgrade");
        assert_eq!(h["upgrade"], "websocket");
    }
    let mut res = Response::builder()
        .header("connection", "x-token,upgrade")
        .header("x-token", "private")
        .header("upgrade", "h2c")
        .header("transfer-encoding", "chunked")
        .header("keep-alive", "timeout=60")
        .body(empty())
        .unwrap();
    prepare_response(&mut res);
    assert!(res.headers().is_empty());
}

#[tokio::test]
async fn passes_path_and_headers_before_body_and_reuses_connection() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = origin.local_addr().unwrap();
    let site: Site = format!("http://{addr}").parse().unwrap();
    let upstream = Upstream::new(UpstreamOptions::default());
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let listener = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let proxy =
        tokio::spawn(door.serve(move |v| passthrough(v, upstream.clone(), site.clone()), rx));
    let mut visitor = TcpStream::connect(listener).await.unwrap();
    let request=b"GET /a%2fb?x=1&x=2 HTTP/1.1\r\nHost: front.test\r\nConnection: X-Secret\r\nX-Secret: abc\r\n\r\n";
    visitor.write_all(request).await.unwrap();
    timeout(Duration::from_secs(2),async{
        let (mut server,_)=origin.accept().await.unwrap();
        for iteration in 0..2 {
            if iteration==1{visitor.write_all(request).await.unwrap();}
            let req=head(&mut server).await;
            assert!(req.starts_with("GET /a%2fb?x=1&x=2 HTTP/1.1"));
            assert!(req.contains(&format!("host: {addr}\r\n")));
            assert!(req.contains("x-forwarded-host: front.test"));
            assert!(!req.contains("x-secret"));
            server.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: X-Secret\r\nX-Secret: abc\r\n\r\n").await.unwrap();
            let response=head(&mut visitor).await;
            assert!(response.starts_with("HTTP/1.1 200 OK"));
            assert!(!response.contains("x-secret"));
            server.write_all(b"abc").await.unwrap();
            let mut data=[0;3];
            visitor.read_exact(&mut data).await.unwrap();
            assert_eq!(&data,b"abc");
        }
    }).await.unwrap();
    drop(visitor);
    stop.send(true).unwrap();
    proxy.await.unwrap();
}

async fn head(socket: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        bytes.push(socket.read_u8().await.unwrap());
    }
    String::from_utf8(bytes).unwrap()
}

#[tokio::test]
async fn never_retries_after_send_and_reports_timeouts() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let site = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let client = Upstream::new(UpstreamOptions {
        header_timeout: Duration::from_millis(250),
        ..Default::default()
    });
    let send = || client.send(&site, Request::post("/").body(empty()).unwrap());
    let (result, ()) = tokio::join!(send(), async {
        let (mut conn, _) = listener.accept().await.unwrap();
        assert!(head(&mut conn).await.starts_with("POST "));
        drop(conn);
    });
    assert!(matches!(result, Err(SendError::Broken(_))));
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    assert!(matches!(send().await, Err(SendError::Timeout)));
    drop(listener);
    assert!(!client.reachable(&site).await);
    assert!(matches!(send().await, Err(SendError::Connect(_))));
}

#[tokio::test]
async fn connect_deadline_includes_a_stalled_tls_handshake() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let site = format!("https://{}", origin.local_addr().unwrap())
        .parse()
        .unwrap();
    let client = Upstream::new(UpstreamOptions {
        connect_timeout: Duration::from_millis(75),
        ..Default::default()
    });
    timeout(Duration::from_secs(1), async {
        assert!(!client.reachable(&site).await);
        assert!(matches!(
            client.send(&site, Request::new(empty())).await,
            Err(SendError::Timeout)
        ));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn websocket_frames_and_first_close_cross_the_tunnel() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let site: Site = format!("http://{}", origin.local_addr().unwrap())
        .parse()
        .unwrap();
    let upstream = Upstream::new(UpstreamOptions::default());
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let addr = door.local_addr();
    let (stop, rx) = watch::channel(false);
    let proxy =
        tokio::spawn(door.serve(move |v| passthrough(v, upstream.clone(), site.clone()), rx));
    timeout(Duration::from_secs(3),async{
        for visitor_closes in [true,false] {
            let mut visitor=TcpStream::connect(addr).await.unwrap();
            visitor.write_all(b"GET /chat HTTP/1.1\r\nHost: front.test\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").await.unwrap();
            let (mut socket,_)=origin.accept().await.unwrap();
            let req=head(&mut socket).await;
            assert!(req.contains("upgrade: websocket"));
            assert!(req.contains("connection: upgrade"));
            socket.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n\x81\x02hi").await.unwrap();
            let res=head(&mut visitor).await;
            assert!(res.starts_with("HTTP/1.1 101"));
            assert!(res.contains("sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));
            let mut data=[0;4];
            visitor.read_exact(&mut data).await.unwrap();
            assert_eq!(&data,b"\x81\x02hi");
            let masked=b"\x81\x82\x01\x02\x03\x04ik";
            visitor.write_all(masked).await.unwrap();
            let mut received=[0;8];
            socket.read_exact(&mut received).await.unwrap();
            assert_eq!(&received,masked);
            let (closed,mut other)=if visitor_closes{(visitor,socket)}else{(socket,visitor)};
            drop(closed);
            assert_eq!(other.read(&mut data).await.unwrap(),0);
        }
    }).await.unwrap();
    stop.send(true).unwrap();
    proxy.await.unwrap();
}

#[tokio::test]
async fn a_connection_the_site_is_about_to_close_is_not_used() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let site: Site = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    // Gives up on connections idle for two seconds, and loses whatever comes just then.
    let origin = tokio::spawn(async move {
        for number in 0u8.. {
            let (mut conn, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                while let Ok(Ok(_)) = timeout(Duration::from_secs(2), conn.peek(&mut [0])).await {
                    head(&mut conn).await;
                    let answer = format!("HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n{number}");
                    conn.write_all(answer.as_bytes()).await.unwrap();
                }
                head(&mut conn).await;
            });
        }
    });
    let client = Upstream::new(UpstreamOptions::default());
    let mut connections = vec![];
    for wait in [0, 100, 2100] {
        sleep(Duration::from_millis(wait)).await;
        let request = Request::get("/").body(empty()).unwrap();
        let answer = client.send(&site, request).await.expect("an answer");
        connections.push(answer.into_body().collect().await.unwrap().to_bytes());
    }
    assert_eq!(connections, ["0", "0", "1"]);
    origin.abort();
}
