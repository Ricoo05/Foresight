use crate::{Body, TlsFiles};
use bytes::Bytes;
use http::{Request, Response, StatusCode, Version, header};
use http_body_util::{BodyExt, Empty};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{
    convert::Infallible,
    future::pending,
    io,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, Interest, ReadBuf, join},
    net::{TcpListener, TcpStream, tcp::OwnedReadHalf},
    sync::watch,
    task::JoinSet,
    time::{sleep, timeout},
};

const MAX_CONNECTIONS: usize = 4096;
const MAX_HEADER_BYTES: usize = 32 * 1024;
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// A bound visitor listener.
pub struct Door {
    listener: TcpListener,
    address: SocketAddr,
}

/// One request with the address and transport of its direct peer.
pub struct Visit {
    /// The request body streams from the visitor.
    pub request: Request<Body>,
    /// The TCP peer, independent of any forwarded headers.
    pub from: SocketAddr,
    /// True if this connection negotiated TLS.
    pub secure: bool,
}

impl Door {
    /// Bind a listener. Port zero selects an available port.
    pub async fn open(listen: &str, tls: Option<TlsFiles>) -> io::Result<Self> {
        if tls.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "TLS is unavailable",
            ));
        }
        let listener = TcpListener::bind(listen).await?;
        let address = listener.local_addr()?;
        Ok(Self { listener, address })
    }

    /// The bound address, including the selected port.
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Run the handler for each visitor. On an explicit stop, drain for up to 30 seconds.
    /// Losing the watch sender leaves the listener running.
    pub async fn serve<H, F>(self, handle: H, stop: watch::Receiver<bool>)
    where
        H: Fn(Visit) -> F + Clone + Send + Sync + 'static,
        F: Future<Output = Response<Body>> + Send + 'static,
    {
        let mut tasks = JoinSet::new();
        let mut shutdown = pin!(stopped(stop.clone()));
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => break,
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
                incoming = self.listener.accept(), if tasks.len() < MAX_CONNECTIONS => {
                    match incoming {
                        Ok((stream, from)) => {
                            let _ = stream.set_nodelay(true);
                            tasks.spawn(serve_connection(stream, from, handle.clone(), stop.clone()));
                        }
                        // Back off on resource exhaustion, including process fd limits.
                        Err(_) => sleep(Duration::from_millis(50)).await,
                    }
                }
            }
        }
        drop(self.listener);
        let _ = timeout(DRAIN_TIMEOUT, async {
            while tasks.join_next().await.is_some() {}
        })
        .await;
    }
}

async fn stopped(mut stop: watch::Receiver<bool>) {
    while !*stop.borrow_and_update() {
        if stop.changed().await.is_err() {
            pending::<()>().await;
        }
    }
}

async fn serve_connection<H, F>(
    stream: TcpStream,
    from: SocketAddr,
    handle: H,
    stop: watch::Receiver<bool>,
) where
    H: Fn(Visit) -> F + Clone + Send + Sync + 'static,
    F: Future<Output = Response<Body>> + Send + 'static,
{
    let (reader, writer) = stream.into_split();
    let reader = Arc::new(reader);
    let stream = join(ReadHalf(reader.clone()), writer);
    let service = service_fn(move |request: Request<Incoming>| {
        let handle = handle.clone();
        async move {
            if let Err(status) = validate(&request) {
                let mut response =
                    Response::new(Empty::<Bytes>::new().map_err(Into::into).boxed_unsync());
                *response.status_mut() = status;
                response.headers_mut().insert(
                    header::CONNECTION,
                    header::HeaderValue::from_static("close"),
                );
                return Ok::<_, Infallible>(response);
            }
            let request = request.map(|body| body.map_err(Into::into).boxed_unsync());
            // Keeping the handler inside Hyper makes dropping the connection cancel its work.
            Ok(handle(Visit {
                request,
                from,
                secure: false,
            })
            .await)
        }
    });
    let mut connection = pin!(
        http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(HEADER_TIMEOUT)
            .max_buf_size(MAX_HEADER_BYTES)
            .max_headers(100)
            .half_close(false)
            .serve_connection(TokioIo::new(stream), service)
            .with_upgrades()
    );
    tokio::select! {
        _ = &mut connection => return,
        _ = disconnected(&reader) => return,
        _ = stopped(stop) => connection.as_mut().graceful_shutdown(),
    }
    tokio::select! {
        _ = connection => {}
        _ = disconnected(&reader) => {}
    }
}

fn validate(request: &Request<Incoming>) -> Result<(), StatusCode> {
    let fields = request.headers();
    // Hyper limits the buffer for incomplete messages. One final read can
    // still contain a complete header block larger than that threshold.
    let field_bytes: usize = fields
        .iter()
        .map(|(name, value)| name.as_str().len() + value.as_bytes().len() + 4)
        .sum();
    if field_bytes
        + request
            .uri()
            .path_and_query()
            .map_or(0, |path| path.as_str().len())
        > MAX_HEADER_BYTES
    {
        return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
    }
    let mut hosts = fields.get_all(header::HOST).iter();
    if let Some(host) = hosts.next() {
        if hosts.next().is_some()
            || host.as_bytes().contains(&b'@')
            || http::uri::Authority::try_from(host.as_bytes()).is_err()
        {
            return Err(StatusCode::BAD_REQUEST);
        }
    } else if request.version() == Version::HTTP_11 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut codings = fields.get_all(header::TRANSFER_ENCODING).iter();
    if let Some(coding) = codings.next()
        && (fields.contains_key(header::CONTENT_LENGTH)
            || codings.next().is_some()
            || !coding.as_bytes().eq_ignore_ascii_case(b"chunked"))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(())
}

// Hyper stops polling reads when an upload is backpressured or the next request
// is already buffered. Watch the socket for FIN without consuming any body bytes.
async fn disconnected(reader: &OwnedReadHalf) {
    while let Ok(state) = reader.as_ref().ready(Interest::READABLE).await {
        if state.is_read_closed() || state.is_error() {
            break;
        }
        // Data may stay readable indefinitely if the handler isn't reading.
        sleep(Duration::from_millis(20)).await;
    }
}

struct ReadHalf(Arc<OwnedReadHalf>);

impl AsyncRead for ReadHalf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            ready!(self.0.as_ref().as_ref().poll_read_ready(cx))?;
            match self.0.try_read_buf(buf) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                result => return Poll::Ready(result.map(|_| ())),
            }
        }
    }
}
