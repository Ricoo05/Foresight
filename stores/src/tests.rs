use super::*;

#[test]
fn paths_are_exact_utf8_bytes() {
    assert_eq!(route("/2/order%2F1842", 2).unwrap(), "order/1842");
    assert_eq!(route("/2/order/1842", 2).unwrap(), "order/1842");
    for bad in ["/2/order/1842%", "/2/%ff", "/2/%00", "/1/order/1842", "/2/"] {
        assert!(route(bad, 2).is_none());
    }
    assert!(route("/2/order/1842", 1).is_none());
}

#[test]
fn writes_need_one_id_and_an_optional_number() {
    let request = || Request::put("/2/order/1842");
    for builder in [
        request(),
        request()
            .header("x-request-id", "1")
            .header("x-request-id", "2"),
        request()
            .header("x-request-id", "1")
            .header("x-expected-version", "null"),
    ] {
        assert!(command(&builder.body(()).unwrap().into_parts().0, b"x", 2).is_none());
    }
    let parts = request()
        .header("x-request-id", "1")
        .header("x-expected-version", "0")
        .body(())
        .unwrap()
        .into_parts()
        .0;
    let (data, _) = command(&parts, b"x", 2).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&data).unwrap(),
        json!({"op":"put","key":"order/1842","id":"1","value":"x","expected":0})
    );
    for body in [vec![0], vec![1; 2048], vec![65; 2049]] {
        assert!(command(&parts, &body, 2).is_none());
    }
}

#[test]
fn only_complete_replies_succeed() {
    for (s, n) in [
        ("busy", 503),
        ("unavailable", 503),
        ("invalid", 400),
        ("id_reuse", 400),
        ("conflict", 409),
        ("missing", 404),
        ("ok", 502),
        ("other", 502),
    ] {
        assert_eq!(code(json!({"status":s}).to_string().as_bytes(), None, 0), n);
    }
    let ok = br#"{"status":"ok","version":1,"value":"x"}"#;
    assert_eq!(code(ok, Some(b"x"), 0), 200);
    assert_eq!(code(ok, Some(b"y"), 0), 502);
    assert_eq!(
        code(
            br#"{"status":"ok","status":"ok","version":1,"value":"x"}"#,
            None,
            0
        ),
        502
    );
}

async fn request_gateway(request: &[u8]) -> (TcpStream, TcpListener) {
    let db = TcpListener::bind((LOCAL, 0)).await.unwrap();
    let http = TcpListener::bind((LOCAL, 0)).await.unwrap();
    let addr = http.local_addr().unwrap();
    let gw = Gateway {
        lane: 2,
        port: db.local_addr().unwrap().port(),
        slots: Semaphore::new(1),
        delay: Duration::ZERO,
    };
    tokio::spawn(gw.serve(http));
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(request).await.unwrap();
    (client, db)
}

async fn request_pair(request: &[u8]) -> (TcpStream, TcpStream) {
    let (client, db) = request_gateway(request).await;
    let (mut store, _) = timeout(Duration::from_secs(2), db.accept())
        .await
        .unwrap()
        .unwrap();
    let mut buf = [0; 128];
    assert!(store.read(&mut buf).await.unwrap() > 0);
    (client, store)
}

async fn pair() -> (TcpStream, TcpStream) {
    request_pair(b"GET /2/order/1842 HTTP/1.1\r\nHost: localhost\r\n\r\n").await
}

#[tokio::test]
async fn conditional_success_must_advance_the_version() {
    let (client, mut store) = request_pair(
        b"PUT /2/order/1842 HTTP/1.1\r\nHost: localhost\r\nX-Request-Id: test\r\n\
        X-Expected-Version: 2\r\nContent-Length: 1\r\n\r\nx",
    )
    .await;
    store
        .write_all(b"{\"status\":\"ok\",\"version\":2,\"value\":\"x\"}\n")
        .await
        .unwrap();
    let mut data = String::new();
    client.take(8192).read_to_string(&mut data).await.unwrap();
    assert!(data.starts_with("HTTP/1.1 502"));
}

#[tokio::test]
async fn disconnect_cancels_the_database_read() {
    let (client, mut store) = pair().await;
    drop(client);
    let mut b = [0];
    assert_eq!(
        timeout(Duration::from_secs(1), store.read(&mut b))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn oversized_unframed_and_slow_replies_fail() {
    for (reply, status) in [
        (vec![32; 16384], 502),
        (br#"{"status":"ok","version":1,"value":"x"}"#.to_vec(), 502),
        (vec![], 504),
    ] {
        let (client, mut store) = pair().await;
        if !reply.is_empty() {
            store.write_all(&reply).await.unwrap();
            store.shutdown().await.unwrap();
        }
        let mut data = String::new();
        client.take(8192).read_to_string(&mut data).await.unwrap();
        assert!(data.starts_with(&format!("HTTP/1.1 {status}")));
    }
}

#[tokio::test]
async fn excess_clients_wait_outside_the_gateway() {
    let db = TcpListener::bind((LOCAL, 0)).await.unwrap();
    let http = TcpListener::bind((LOCAL, 0)).await.unwrap();
    let addr = http.local_addr().unwrap();
    let gw = Gateway {
        lane: 2,
        port: db.local_addr().unwrap().port(),
        slots: Semaphore::new(CONNECTIONS + 1),
        delay: Duration::ZERO,
    };
    tokio::spawn(gw.serve(http));
    let mut clients = Vec::new();
    let mut sockets = Vec::new();
    for _ in 0..=CONNECTIONS {
        let mut visitor = TcpStream::connect(addr).await.unwrap();
        visitor
            .write_all(b"GET /2/order/1842 HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        clients.push(visitor);
    }
    for _ in 0..CONNECTIONS {
        sockets.push(
            timeout(Duration::from_secs(1), db.accept())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert!(
        timeout(Duration::from_millis(50), db.accept())
            .await
            .is_err()
    );
    clients.remove(0);
    timeout(Duration::from_secs(1), db.accept())
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn a_json_array_cannot_confirm_a_write() {
    assert_eq!(code(br#"["ok",1,"x"]"#, Some(b"x"), 0), 502);
}

#[tokio::test]
async fn never_drop_a_write_precondition_in_trailers() {
    let (client, db) = request_gateway(
        b"PUT /2/order/1842 HTTP/1.1\r\nHost: localhost\r\nX-Request-Id: test\r\n\
        Transfer-Encoding: chunked\r\nTrailer: X-Expected-Version\r\n\r\n\
        1\r\nx\r\n0\r\nX-Expected-Version: 0\r\n\r\n",
    )
    .await;
    let mut reply = String::new();
    let mut reader = client.take(8192);
    tokio::select! {
        _ = db.accept() => panic!("unexpected database call"),
        result = reader.read_to_string(&mut reply) => { result.unwrap(); }
    }
    assert!(reply.starts_with("HTTP/1.1 400"));
}
