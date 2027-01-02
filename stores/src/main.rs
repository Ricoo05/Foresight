use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::{Method, Request, Response, service::service_fn};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::json;
use std::{convert::Infallible, io, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const FRAME: usize = 8192;
const CONNECTIONS: usize = 32;

fn shard(key: &str) -> u32 {
    key.bytes().fold(2166136261_u32, |h, b| {
        (h ^ u32::from(b)).wrapping_mul(16777619)
    }) % 5
}

fn route(path: &str, lane: u32) -> Option<String> {
    let (number, raw) = path.strip_prefix('/')?.split_once('/')?;
    if number != lane.to_string() || raw.len() > 384 {
        return None;
    }
    let mut bytes = raw.bytes();
    let mut key = Vec::new();
    while let Some(b) = bytes.next() {
        let digit = |v: u8| char::from(v).to_digit(16).map(|n| n as u8);
        key.push(if b == b'%' {
            digit(bytes.next()?)? * 16 + digit(bytes.next()?)?
        } else {
            b
        });
    }
    let key = String::from_utf8(key).ok()?;
    (valid_id(&key) && shard(&key) == lane).then_some(key)
}

fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len()) && !id.contains('\0')
}

fn command(req: &hyper::http::request::Parts, body: &[u8], lane: u32) -> Option<(Vec<u8>, u64)> {
    if req.uri.query().is_some() {
        return None;
    }
    let key = route(req.uri.path(), lane)?;
    let mut msg = match req.method {
        Method::GET if body.is_empty() => json!({"op":"get","key":key}),
        Method::PUT => {
            let id = req.headers.get("x-request-id")?.to_str().ok()?;
            let value = std::str::from_utf8(body).ok()?;
            if req.headers.get_all("x-request-id").iter().count() != 1
                || !valid_id(id)
                || value.len() > 2048
                || value.contains('\0')
            {
                return None;
            }
            json!({"op":"put","key":key,"id":id,"value":value})
        }
        _ => return None,
    };
    let mut versions = req.headers.get_all("x-expected-version").iter();
    let expected = if let Some(header) = versions.next() {
        let n = header.to_str().ok()?.parse::<u64>().ok()?;
        if req.method != Method::PUT || versions.next().is_some() || n > i64::MAX as u64 {
            return None;
        }
        msg["expected"] = n.into();
        n
    } else {
        0
    };
    let mut data = serde_json::to_vec(&msg).ok()?;
    data.push(b'\n');
    (data.len() <= FRAME).then_some((data, expected))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    status: String,
    version: Option<u64>,
    value: Option<String>,
}

fn code(line: &[u8], put: Option<&[u8]>, expected: u64) -> u16 {
    // Struct deserialization also accepts positional arrays. Only an object is valid.
    if !line.trim_ascii_start().starts_with(b"{") {
        return 502;
    }
    let Ok(reply) = serde_json::from_slice::<Reply>(line) else {
        return 502;
    };
    match reply.status.as_str() {
        "ok" if reply
            .version
            .is_some_and(|n| n > expected && n <= i64::MAX as u64)
            && reply.value.is_some_and(|v| {
                v.len() <= 2048 && !v.contains('\0') && put.is_none_or(|body| body == v.as_bytes())
            }) =>
        {
            200
        }
        "missing" if put.is_none() => 404,
        "conflict" => 409,
        "invalid" | "id_reuse" => 400,
        "busy" | "unavailable" => 503,
        _ => 502,
    }
}

async fn exchange(port: u16, data: &[u8]) -> Result<Vec<u8>, u16> {
    let mut db = TcpStream::connect((LOCAL, port))
        .await
        .map_err(|_| 503u16)?;
    db.write_all(data).await.map_err(|_| 503u16)?;
    let mut line = Vec::new();
    BufReader::new(db.take(16384))
        .read_until(b'\n', &mut line)
        .await
        .map_err(|_| 502u16)?;
    if line.last() != Some(&b'\n') {
        return Err(502);
    }
    Ok(line)
}

struct Gateway {
    lane: u32,
    port: u16,
    delay: Duration,
    slots: Semaphore,
}

impl Gateway {
    async fn handle(&self, req: Request<Incoming>) -> Result<(u16, Vec<u8>), u16> {
        let (parts, body) = req.into_parts();
        let body = Limited::new(body, 2048)
            .collect()
            .await
            .map_err(|_| 400u16)?;
        if body
            .trailers()
            .is_some_and(|h| h.contains_key("x-expected-version") || h.contains_key("x-request-id"))
        {
            return Err(400);
        }
        let body = body.to_bytes();
        let (data, expected) = command(&parts, &body, self.lane).ok_or(400u16)?;
        let _permit = self.slots.acquire().await.unwrap();
        if !self.delay.is_zero() {
            sleep(self.delay).await;
        }
        // The socket belongs to this future. Hyper drops it on disconnect.
        let line = exchange(self.port, &data).await?;
        let status = code(
            &line,
            (parts.method == Method::PUT).then_some(&body),
            expected,
        );
        if status == 502 {
            return Err(502);
        }
        Ok((status, line))
    }

    async fn serve(self, listener: TcpListener) -> io::Result<()> {
        let gateway = Arc::new(self);
        let limit = Arc::new(Semaphore::new(CONNECTIONS));
        loop {
            let permit = limit.clone().acquire_owned().await.unwrap();
            let (client, _) = listener.accept().await?;
            let gateway = gateway.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let service = service_fn(|req| async {
                    let (status, body) = timeout(Duration::from_millis(1500), gateway.handle(req))
                        .await
                        .unwrap_or(Err(504))
                        .unwrap_or_else(|n| (n, Vec::new()));
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(status)
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(body)))
                            .unwrap(),
                    )
                });
                let mut builder = http1::Builder::new();
                builder.max_buf_size(8192).max_headers(48).keep_alive(false);
                let conn = builder.serve_connection(TokioIo::new(client), service);
                let _ = timeout(Duration::from_secs(4), conn).await;
            });
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if !(4..=5).contains(&args.len()) {
        return Err("usage: shard-gateway SHARD HTTP_PORT NODE_PORT [SINGLE_SLOT_MS]".into());
    }
    let lane: u32 = args[1].parse()?;
    if lane >= 5 {
        return Err("shard must be 0 through 4".into());
    }
    let delay = Duration::from_millis(args.get(4).map_or("0", String::as_str).parse()?);
    let slots = Semaphore::new(if delay.is_zero() { CONNECTIONS } else { 1 });
    let listener = TcpListener::bind((LOCAL, args[2].parse::<u16>()?)).await?;
    Gateway {
        lane,
        port: args[3].parse()?,
        delay,
        slots,
    }
    .serve(listener)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
