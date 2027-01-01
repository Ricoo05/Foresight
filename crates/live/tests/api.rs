//! The control server must obey its own page and nobody else.

use foresight::demo::{Change, Demo, USUAL_LOAD};
use foresight::{api, feed::Source, proxy::Proxy, steer::Steering};
use foresight_engine::Settings;
use foresight_engine::draw::{Purpose, uniform};
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn start() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let demo = Demo::start(Source::Generated, 1).await.unwrap();
    tokio::spawn(async move { axum::serve(listener, api::router(demo, port)).await });
    port
}

async fn send(port: u16, text: &[u8], patience: u64) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let _ = stream.write_all(text).await;
    let mut out = Vec::new();
    let _ = timeout(
        Duration::from_millis(patience),
        stream.read_to_end(&mut out),
    )
    .await;
    String::from_utf8_lossy(&out).to_string()
}

async fn post(port: u16, path: &str, headers: &str, body: &str) -> u16 {
    let text = format!(
        "POST {path} HTTP/1.1\r\nconnection: close\r\ncontent-length: {}\r\n{headers}\r\n{body}",
        body.len()
    );
    let reply = send(port, text.as_bytes(), 3000).await;
    reply
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn only_this_page_may_work_the_controls() {
    let port = start().await;
    let host = format!("host: 127.0.0.1:{port}\r\n");
    let json = "content-type: application/json\r\n";
    let token = "x-foresight-control: 1\r\n";
    let body = r#"{"traffic":2}"#;
    let try_it = async |headers: String| post(port, "/api/controls", &headers, body).await;
    assert_eq!(try_it(format!("{host}{json}{token}")).await, 200);
    assert_eq!(
        try_it(format!(
            "{host}{json}{token}origin: http://127.0.0.1:{port}\r\n"
        ))
        .await,
        200
    );
    assert_eq!(
        try_it(format!(
            "{host}{json}{token}origin: https://evil.example\r\n"
        ))
        .await,
        403
    );
    assert_eq!(
        try_it(format!("{host}{json}{token}origin: null\r\n")).await,
        403
    );
    assert_eq!(
        try_it(format!(
            "{host}{json}{token}origin: http://127.0.0.1:{port}.evil.example\r\n"
        ))
        .await,
        403
    );
    assert_eq!(try_it(format!("{host}{json}")).await, 403);
    assert_eq!(
        try_it(format!("host: evil.example\r\n{json}{token}")).await,
        403
    );
    assert_eq!(
        try_it(format!("host: evil.example:{port}\r\n{json}{token}")).await,
        403
    );
    assert_eq!(
        try_it(format!("{host}content-type: text/plain\r\n{token}")).await,
        415
    );
    assert_eq!(
        post(port, "/api/reset", &format!("{host}{json}"), "").await,
        403
    );
    let read = send(
        port,
        b"GET /api/state HTTP/1.1\r\nhost: evil.example\r\nconnection: close\r\n\r\n",
        2000,
    )
    .await;
    assert!(read.starts_with("HTTP/1.1 403"), "{read}");
}

#[tokio::test(flavor = "multi_thread")]
async fn nonsense_is_refused_and_changes_nothing() {
    let port = start().await;
    let headers = format!(
        "host: localhost:{port}\r\ncontent-type: application/json\r\nx-foresight-control: 1\r\n"
    );
    for body in [
        "",
        "{",
        "[]",
        "null",
        "7",
        r#"{"traffic":-1}"#,
        r#"{"traffic":1e999}"#,
        r#"{"traffic":NaN}"#,
        r#"{"traffic":4.1}"#,
        r#"{"slowness":0}"#,
        r#"{"replicas":0}"#,
        r#"{"replicas":4}"#,
        r#"{"replicas":-1}"#,
        r#"{"retries":7}"#,
        r#"{"retries":1.5}"#,
        r#"{"source":"x"}"#,
        r#"{"planner":"x"}"#,
        r#"{"other":1}"#,
        r#"{"traffic":"2"}"#,
        r#"{"traffic":2,"replicas":9}"#,
    ] {
        assert_eq!(
            post(port, "/api/controls", &headers, body).await,
            400,
            "{body}"
        );
    }
    for body in [
        r#"{"seconds":0,"slowness":4}"#,
        r#"{"seconds":8}"#,
        r#"{"seconds":99,"slowness":4}"#,
        r#"{"seconds":8,"slowness":1e9}"#,
    ] {
        assert_eq!(
            post(port, "/api/slowdown", &headers, body).await,
            400,
            "{body}"
        );
    }
    assert_eq!(
        post(
            port,
            "/api/controls",
            &headers,
            &format!("{{\"traffic\":1{}}}", " ".repeat(9000))
        )
        .await,
        413
    );
    // Damaged versions of a good request.
    for i in 0..400u64 {
        let mut bytes = br#"{"traffic":1,"slowness":1,"replicas":3,"retries":3}"#.to_vec();
        for k in 0..1 + i % 3 {
            let at = (uniform(i, Purpose::Service, k, 0) * bytes.len() as f64) as usize;
            bytes[at] = 32 + (uniform(i, Purpose::Retry, k, 0) * 94.0) as u8;
        }
        let status = post(
            port,
            "/api/controls",
            &headers,
            &String::from_utf8(bytes).unwrap(),
        )
        .await;
        assert!(status == 400 || status == 200, "{status}");
    }
    let state = send(
        port,
        format!("GET /api/state HTTP/1.1\r\nhost: localhost:{port}\r\nconnection: close\r\n\r\n")
            .as_bytes(),
        3000,
    )
    .await;
    assert!(
        state.contains("\"frame\":{") && state.contains("content-security-policy"),
        "{state}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_start_with_the_past_and_slow_readers_do_no_harm() {
    let port = start().await;
    let ask = format!("GET /api/stream HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\n\r\n");
    // Fifty pages that never read, then close without a word.
    let mut idle = Vec::new();
    for _ in 0..50 {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(ask.as_bytes()).await.unwrap();
        idle.push(stream);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let text = send(port, ask.as_bytes(), 2500).await;
    let past = text.find("event: past").expect("the past");
    let frame = text.find("event: frame").expect("a frame");
    assert!(past < frame && text.contains("event: plan"));
    drop(idle);
    assert!(
        send(port, ask.as_bytes(), 800)
            .await
            .contains("event: frame")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_page_of_a_real_website_cannot_change_anything() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let proxy = Proxy::learning(1, Proxy::patience());
    let steering = Steering::start(&proxy, Settings::default(), None, 1);
    let site = api::Site {
        proxy,
        steering,
        at: vec!["http://localhost:3000".into()],
        listen: "127.0.0.1:8080".into(),
    };
    tokio::spawn(async move { axum::serve(listener, api::site_router(site, port)).await });
    let own = format!(
        "host: 127.0.0.1:{port}\r\ncontent-type: application/json\r\nx-foresight-control: 1\r\n"
    );
    for path in ["/api/controls", "/api/slowdown", "/api/reset"] {
        assert_eq!(post(port, path, &own, "{}").await, 404, "{path}");
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let get = |host: &str| {
        format!("GET /api/state HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\n\r\n")
    };
    let state = send(port, get(&format!("127.0.0.1:{port}")).as_bytes(), 3000).await;
    assert!(state.contains("\"ready\":false") && !state.contains("controls"));
    let other = send(port, get("evil.example").as_bytes(), 3000).await;
    assert!(other.starts_with("HTTP/1.1 403"), "{other}");
}

/// Readers who were on their way when everything was put back must not arrive as the
/// crowd they were, and must not leave a gap either.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_brings_back_ordinary_traffic_at_once() {
    let demo = Demo::start(Source::Generated, 1).await.unwrap();
    let busy = Change {
        traffic: Some(4.0),
        ..Change::default()
    };
    demo.change(busy).await.unwrap();
    tokio::time::sleep(Duration::from_secs(6)).await;
    let before = demo.lanes[0].tally();
    demo.reset().await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let crowd = before.arrivals.load(Relaxed) as f64 / 6.0;
    let after = demo.lanes[0].tally().arrivals.load(Relaxed) as f64 / 3.0;
    assert!(crowd > 1.5 * USUAL_LOAD, "no crowd to begin with: {crowd}");
    let usual = 0.6 * USUAL_LOAD..1.5 * USUAL_LOAD;
    assert!(usual.contains(&after), "{after} readers a second");
}
