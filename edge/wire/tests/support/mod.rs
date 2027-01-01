//! Real HTTP/1 peers. All addresses are allocated by the local kernel.
use bytes::Bytes;
use foresight_wire::{Body, Door, Upstream, passthrough};
use http::{Request, Response};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, client::conn::http1::SendRequest, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, net::SocketAddr};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
};

pub fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into()).map_err(Into::into).boxed_unsync()
}

pub async fn proxy(address: SocketAddr) -> SocketAddr {
    start_proxy(address).await.0
}

pub async fn start_proxy(
    address: SocketAddr,
) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    assert!(address.ip().is_loopback());
    let site = format!("http://{address}")
        .parse::<foresight_wire::Site>()
        .unwrap();
    let upstream = Upstream::new(Default::default());
    let door = Door::open("127.0.0.1:0", None).await.unwrap();
    let addr = door.local_addr();
    let (quit, stop) = watch::channel(false);
    let task = tokio::spawn(door.serve(
        move |visit| passthrough(visit, upstream.clone(), site.clone()),
        stop,
    ));
    (addr, quit, task)
}

// An independent server keeps defects in Door from affecting the reference response.
pub async fn origin<H, F>(handle: H) -> SocketAddr
where
    H: Fn(Request<Incoming>) -> F + Clone + Send + 'static,
    F: Future<Output = Response<Body>> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            socket.set_nodelay(true).unwrap();
            let handle = handle.clone();
            let service = service_fn(move |request| {
                let response = handle(request);
                async move { Ok::<_, Infallible>(response.await) }
            });
            tokio::spawn(async move {
                // Connection resets are intentional in some tests.
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    });
    addr
}

pub async fn client(address: SocketAddr) -> SendRequest<Body> {
    assert!(address.ip().is_loopback());
    let socket = TcpStream::connect(address).await.unwrap();
    socket.set_nodelay(true).unwrap();
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    tokio::spawn(connection);
    sender
}
