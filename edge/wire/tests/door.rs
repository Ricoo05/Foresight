use std::{future::pending, sync::Arc, time::Duration};

use bytes::Bytes;
use foresight_wire::{Body, Door, Visit};
use http::Response;
use http_body_util::{BodyExt, Full};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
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

#[tokio::test]
async fn cancels_handler_on_disconnect() {
    let door = Door::open(LOOPBACK, None).await.unwrap();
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
                entered.send((visit.from, visit.secure)).unwrap();
                let _keep_body = visit.request;
                pending().await
            }
        },
        rx,
    ));
    for request in [
        GET.to_vec(),
        [GET, GET].concat(),
        b"POST / HTTP/1.1\r\nHost: example.org\r\nContent-Length: 1000000\r\n\r\npartial".to_vec(),
    ] {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&request).await.unwrap();
        let visit = timeout(Duration::from_secs(2), started.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(visit, (client.local_addr().unwrap(), false));
        assert!(cancelled.is_empty());
        drop(client);
        timeout(Duration::from_millis(100), cancelled.recv())
            .await
            .expect("the handler outlived its client by 100 ms")
            .unwrap();
    }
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
