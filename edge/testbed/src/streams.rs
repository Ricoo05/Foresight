use bytes::Bytes;
use foresight_wire::{Body, BoxError, Upstream};
use futures_util::{SinkExt, StreamExt, stream};
use http::{Request, Response};
use http_body_util::{BodyExt, Empty, StreamBody};
use hyper::body::Frame;
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::{client::generate_key, derive_accept_key},
        protocol::Role,
    },
};

use crate::{load::Outcome, sites::Target};

pub async fn upload(target: &Target, client: &Upstream) -> Result<Response<Body>, BoxError> {
    let chunks = stream::unfold(8, |remaining| async move {
        if remaining == 0 {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(35)).await;
        let chunk = Bytes::from_static(&[0x55; 32768]);
        Some((Ok::<_, BoxError>(Frame::data(chunk)), remaining - 1))
    });
    let req = Request::post("/upload").body(StreamBody::new(chunks).boxed_unsync())?;
    target.send(client, req).await
}

pub async fn chat(target: &Target, client: &Upstream) -> Result<Outcome, BoxError> {
    let key = generate_key();
    let req = Request::get("/chat")
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", &key)
        .body(Empty::<Bytes>::new().map_err(Into::into).boxed_unsync())?;
    let mut response = target.send(client, req).await?;
    if matches!(response.status().as_u16(), 429 | 503) {
        return Ok(Outcome::Refusal);
    }
    let expected = derive_accept_key(key.as_bytes());
    if response.status() != 101
        || response
            .headers()
            .get("sec-websocket-accept")
            .and_then(|v| v.to_str().ok())
            != Some(&expected)
    {
        return Ok(Outcome::Error);
    }
    let upgraded = hyper::upgrade::on(&mut response).await?;
    let mut socket =
        WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Client, None).await;
    for i in 0..2 {
        let text = Message::text(format!("{key}-{i}"));
        socket.send(text.clone()).await?;
        // Other conversations can interleave on the same chat server.
        loop {
            let incoming = socket.next().await.ok_or("chat ended before echo")??;
            if incoming == text {
                break;
            }
        }
    }
    socket.close(None).await?;
    Ok(Outcome::Answer)
}
