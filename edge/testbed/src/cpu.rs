// Real CPU work runs outside the reactor so the control endpoint remains
// responsive, even with every core busy.
use bytes::Bytes;
use foresight_wire::{Body, Door, Visit};
use http::{Response, StatusCode};
use http_body_util::{BodyExt, Full};
use std::{
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{sync::watch, task::JoinHandle};

use crate::sites::{Capacity, Kind};

struct Pool {
    state: Capacity,
    busy: u32,
}

fn setting(query: &str) -> Option<Capacity> {
    let fields = query
        .split('&')
        .filter_map(|item| item.split_once('='))
        .collect::<std::collections::HashMap<_, _>>();
    let limit = fields.get("limit")?.parse().ok()?;
    let ms = fields.get("ms")?.parse().ok()?;
    let mode = match *fields.get("mode")? {
        "hung" => "hung",
        "fail" => "fail",
        "ok" => "ok",
        _ => return None,
    };
    if !(1..=2).contains(&limit) || !(1..=10_000).contains(&ms) {
        return None;
    }
    Some(Capacity { limit, ms, mode })
}

fn reply(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(
        Full::new(Bytes::from_static(b"cpu\n"))
            .map_err(Into::into)
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    response
}

async fn serve(pool: watch::Sender<Pool>, visit: Visit) -> Response<Body> {
    let uri = visit.request.uri();
    if uri.path() == "/__control" {
        let Some(updated) = uri.query().and_then(setting) else {
            return reply(StatusCode::BAD_REQUEST);
        };
        pool.send_modify(|p| p.state = updated);
        return reply(StatusCode::OK);
    }
    let mut availability = pool.subscribe();
    let mut task = None;
    loop {
        availability.borrow_and_update();
        if pool.send_if_modified(|p| {
            if p.busy >= p.state.limit || p.state.mode == "hung" {
                return false;
            }
            p.busy += 1;
            task = Some(p.state);
            true
        }) {
            break;
        }
        if availability.changed().await.is_err() {
            return reply(StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    let task = task.expect("reserved CPU slot");
    tokio::task::spawn_blocking(move || {
        let until = Instant::now() + Duration::from_millis(task.ms.into());
        let mut values = [0_u64; 512];
        while Instant::now() < until {
            for (i, value) in values.iter_mut().enumerate() {
                *value = value
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(i as u64);
            }
            std::hint::black_box(&mut values).sort_unstable();
        }
        // The work outlives the visitor if they abandon an active request.
        pool.send_modify(|p| p.busy -= 1);
    })
    .await
    .expect("CPU worker");
    reply(if task.mode == "fail" {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::OK
    })
}

pub async fn start(port: u16) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let door = Door::open(&format!("127.0.0.1:{port}"), None).await?;
    let pool = watch::channel(Pool {
        state: Capacity::normal(Kind::Cpu),
        busy: 0,
    })
    .0;
    let door_addr = door.local_addr();
    let task = door.serve(
        move |visit| serve(pool.clone(), visit),
        watch::channel(false).1,
    );
    Ok((door_addr, tokio::spawn(task)))
}
