//! Faults affect only sockets and subprocesses created by this test.
mod support;

use http::{Request, Response};
use http_body_util::BodyExt;
use std::{net::SocketAddr, time::Duration};
use support::{client, full, origin, proxy};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

async fn accept(listener: &TcpListener, expected: &str) -> TcpStream {
    let mut reader = BufReader::new(listener.accept().await.unwrap().0);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert_eq!(line, format!("{expected} HTTP/1.1\r\n"));
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            return reader.into_inner();
        }
    }
}

async fn probe(addr: SocketAddr) {
    let request = Request::get("/after")
        .header("host", "fixture.test")
        .body(full(""))
        .unwrap();
    let response = client(addr).await.send_request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "ok"
    );
}

#[tokio::test]
async fn reset_does_not_replay_a_post_and_half_close_preserves_complete_response() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = proxy(listener.local_addr().unwrap()).await;
    let site = tokio::spawn(async move {
        // Acknowledge the request on the wire, then reset before sending any status.
        let first = accept(&listener, "POST /once").await;
        first.set_zero_linger().unwrap();
        drop(first);

        // A hidden retry would arrive here in place of the health check.
        let mut next = accept(&listener, "GET /after").await;
        next.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
        next.shutdown().await.unwrap();
        next
    });
    timeout(Duration::from_secs(5), async {
        let request = Request::post("/once")
            .header("host", "fixture.test")
            .body(full("debit"))
            .unwrap();
        let response = client(addr).await.send_request(request).await.unwrap();
        assert!(response.status().is_server_error());
        probe(addr).await;
        site.await.unwrap();
    })
    .await
    .expect("failed to recover from a reset");
}

#[tokio::test]
async fn visitor_half_close_does_not_stall_the_next_connection() {
    let site = origin(|_| async { Response::new(full("ok")) }).await;
    let addr = proxy(site).await;
    let mut first = TcpStream::connect(addr).await.unwrap();
    first
        .write_all(b"POST / HTTP/1.1\r\nHost: fixture.test\r\nContent-Length: 4096\r\n\r\npartial")
        .await
        .unwrap();
    first.shutdown().await.unwrap();
    timeout(Duration::from_secs(3), probe(addr)).await.unwrap();
}

#[cfg(target_os = "linux")]
mod processes {
    use super::*;
    use std::{env, fs::File, process::Stdio};
    use tokio::{net::TcpSocket, process::Command, time::sleep};

    #[tokio::test]
    async fn paused_then_killed() {
        // The child deliberately leaves its response incomplete.
        if env::var_os("WIRE_CHILD_ORIGIN").is_some() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            println!("\nREADY {}", listener.local_addr().unwrap());
            let mut socket = accept(&listener, "GET /stream").await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\nprefix")
                .await
                .unwrap();
            std::future::pending::<()>().await;
            return;
        }
        let mut child = Command::new(env::current_exe().unwrap())
            .args(["--exact", "processes::paused_then_killed", "--nocapture"])
            .env("WIRE_CHILD_ORIGIN", "1")
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        timeout(Duration::from_secs(8), async {
            let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
            let site = loop {
                let line = stdout.next_line().await.unwrap().expect("child exited");
                if let Some(addr) = line.strip_prefix("READY ") {
                    break addr.parse().unwrap();
                }
            };
            let addr = proxy(site).await;
            let pid = child.id().unwrap().to_string();
            let signal = |name: &'static str| {
                let mut cmd = Command::new("kill");
                cmd.args([name, &pid]);
                async move {
                    assert!(cmd.status().await.unwrap().success());
                }
            };
            signal("-STOP").await;
            // kill(2) queues the signal. The test harness runs the listener on
            // another thread which may still accept a request until it stops.
            let stopped = || {
                std::fs::read_dir(format!("/proc/{pid}/task"))
                    .unwrap()
                    .all(|task| {
                        let path = task.unwrap().path().join("status");
                        std::fs::read_to_string(path).unwrap().lines().any(|line| {
                            line.strip_prefix("State:")
                                .is_some_and(|state| state.trim_start().starts_with('T'))
                        })
                    })
            };
            while !stopped() {
                sleep(Duration::from_millis(2)).await;
            }
            let mut sender = client(addr).await;
            let req = Request::get("/stream")
                .header("host", "fixture.test")
                .body(full(""))
                .unwrap();
            let mut reply = std::pin::pin!(sender.send_request(req));
            if let Ok(result) = timeout(Duration::from_millis(100), &mut reply).await {
                panic!(
                    "request completed before SIGCONT, stopped={}, result={result:?}",
                    stopped()
                );
            }
            assert!(stopped(), "child resumed unexpectedly");
            signal("-CONT").await;
            let response = reply.await.unwrap();
            assert_eq!(response.status(), 200);
            let mut body = response.into_body();
            let mut prefix = Vec::new();
            while prefix.len() < 6 {
                prefix
                    .extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
            }
            assert_eq!(prefix, b"prefix");
            child.kill().await.unwrap();
            // EOF must not be mistaken for successful delivery of the promised bytes.
            assert!(body.collect().await.is_err());
        })
        .await
        .expect("stalled after pausing or killing the origin");
    }

    #[tokio::test]
    async fn file_descriptor_exhaustion() {
        // Constrain only a fresh test process. The parent enforces the deadline
        // even if the child's accept loop spins on EMFILE without yielding.
        if env::var_os("WIRE_LOW_FD_CHILD").is_none() {
            let status = timeout(
                Duration::from_secs(8),
                Command::new("sh")
                    .args(["-c", "ulimit -n 96 && exec \"$@\"", "wire-limit"])
                    .arg(env::current_exe().unwrap())
                    .args(["--exact", "processes::file_descriptor_exhaustion"])
                    .env("WIRE_LOW_FD_CHILD", "1")
                    .kill_on_drop(true)
                    .status(),
            )
            .await
            .expect("accept loop stopped yielding")
            .unwrap();
            assert!(status.success());
            return;
        }

        let site = origin(|_| async { Response::new(full("ok")) }).await;
        let addr = proxy(site).await;
        let socket = TcpSocket::new_v4().unwrap();
        let mut files = Vec::new();
        let error = loop {
            match File::open("/dev/null") {
                Ok(file) => files.push(file),
                Err(error) => break error,
            }
        };
        assert_eq!(error.raw_os_error(), Some(24));
        let pending = socket.connect(addr).await.unwrap();
        sleep(Duration::from_millis(150)).await;
        drop(files);
        drop(pending);
        probe(addr).await;
    }
}
