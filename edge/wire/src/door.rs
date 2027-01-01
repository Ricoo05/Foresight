use crate::{Body, TlsFiles};
use bytes::Bytes;
use http::{Request, Response, StatusCode, Version, header};
use http_body_util::{BodyExt, Empty};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto,
};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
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
    io::{AsyncRead, AsyncWrite, Interest, ReadBuf, join},
    net::{TcpListener, TcpStream, tcp::OwnedReadHalf},
    sync::{Notify, oneshot, watch},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_rustls::TlsAcceptor;

const MAX_CONNECTIONS: usize = 4096;
const MAX_HEADER_BYTES: usize = 32 * 1024;
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// A bound visitor listener.
pub struct Door {
    listener: TcpListener,
    address: SocketAddr,
    tls: Option<Credentials>,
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
        let tls = match tls {
            Some(files) => Some(Credentials::load(files).await?),
            None => None,
        };
        let listener = TcpListener::bind(listen).await?;
        let address = listener.local_addr()?;
        Ok(Self {
            listener,
            address,
            tls,
        })
    }

    /// The bound address, including the selected port.
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Run the handler for each visitor. On an explicit stop, drain responses
    /// and upgrades for up to five seconds.
    /// Losing the watch sender leaves the listener running.
    pub async fn serve<H, F>(self, handle: H, stop: watch::Receiver<bool>)
    where
        H: Fn(Visit) -> F + Clone + Send + Sync + 'static,
        F: Future<Output = Response<Body>> + Send + 'static,
    {
        let mut tasks = JoinSet::new();
        let acceptor = self.tls.map(|credentials| {
            let (tx, rx) = watch::channel(credentials.acceptor);
            let stop = stop.clone();
            tasks.spawn(async move {
                tokio::select! {
                    _ = stopped(stop) => {}
                    _ = reload(credentials.files, credentials.pem, tx) => {}
                }
            });
            rx
        });
        let task_limit = MAX_CONNECTIONS + usize::from(acceptor.is_some());
        let mut shutdown = pin!(stopped(stop.clone()));
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => break,
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
                incoming = self.listener.accept(), if tasks.len() < task_limit => {
                    match incoming {
                        Ok((stream, from)) => {
                            let _ = stream.set_nodelay(true);
                            let tls = acceptor.as_ref().map(|rx| rx.borrow().clone());
                            tasks.spawn(serve_connection(stream, from, tls, handle.clone(), stop.clone()));
                        }
                        // Back off on resource exhaustion, including process fd limits.
                        Err(_) => sleep(Duration::from_millis(50)).await,
                    }
                }
            }
        }
        drop(self.listener);
        if timeout(DRAIN_TIMEOUT, async {
            while tasks.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            tasks.shutdown().await;
        }
    }
}

struct Credentials {
    files: TlsFiles,
    pem: Vec<u8>,
    acceptor: TlsAcceptor,
}

impl Credentials {
    async fn load(files: TlsFiles) -> io::Result<Self> {
        let pem = tokio::fs::read(&files.cert).await?;
        let acceptor = load_acceptor(&files, &pem).await?;
        Ok(Self {
            files,
            pem,
            acceptor,
        })
    }
}

async fn load_acceptor(files: &TlsFiles, pem: &[u8]) -> io::Result<TlsAcceptor> {
    let chain = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    let key = PrivateKeyDer::from_pem_slice(&tokio::fs::read(&files.key).await?)
        .map_err(io::Error::other)?;
    let mut config =
        ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(io::Error::other)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

async fn reload(files: TlsFiles, mut pem: Vec<u8>, tx: watch::Sender<TlsAcceptor>) {
    loop {
        sleep(Duration::from_secs(1)).await;
        // Read through symlinks on every check. Don't publish a partial or mismatched
        // pair if the files are being replaced one at a time.
        if let Ok(next) = tokio::fs::read(&files.cert).await
            && next != pem
            && let Ok(acceptor) = load_acceptor(&files, &next).await
        {
            pem = next;
            tx.send_replace(acceptor);
        }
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
    tls: Option<TlsAcceptor>,
    handle: H,
    stop: watch::Receiver<bool>,
) where
    H: Fn(Visit) -> F + Clone + Send + Sync + 'static,
    F: Future<Output = Response<Body>> + Send + 'static,
{
    let (reader, writer) = stream.into_split();
    let reader = Arc::new(reader);
    let (held, released) = oneshot::channel();
    let stream = join(
        ReadHalf {
            socket: reader.clone(),
            _held: held,
        },
        writer,
    );
    let exchange = async {
        if let Some(acceptor) = tls {
            let tls = tokio::select! {
                _ = stopped(stop.clone()) => return,
                result = timeout(HEADER_TIMEOUT, acceptor.accept(stream)) => result,
            };
            if let Ok(Ok(stream)) = tls {
                let h2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
                serve_http(stream, from, Some(h2), handle, stop).await;
            }
        } else {
            serve_http(stream, from, None, handle, stop).await;
        }
    };
    tokio::select! {
        _ = disconnected(&reader) => return,
        _ = exchange => {}
    }
    // Hyper hands an upgraded socket to another task. Count it until that
    // task releases the transport, even if it never polls the socket again.
    if Arc::strong_count(&reader) > 1 {
        let _guard = CloseOnDrop(reader.as_ref().as_ref());
        let _ = released.await;
    }
}

struct CloseOnDrop<'a>(&'a TcpStream);

impl Drop for CloseOnDrop<'_> {
    fn drop(&mut self) {
        let _ = socket2::SockRef::from(self.0).shutdown(std::net::Shutdown::Both);
    }
}

async fn serve_http<I, H, F>(
    stream: I,
    from: SocketAddr,
    tls_h2: Option<bool>,
    handle: H,
    stop: watch::Receiver<bool>,
) where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Fn(Visit) -> F + Clone + Send + Sync + 'static,
    F: Future<Output = Response<Body>> + Send + 'static,
{
    // HTTP/1's header timer no longer applies once Hyper detects the HTTP/2
    // preface. Include the first request in the deadline for both protocols.
    let first_request = Arc::new(Notify::new());
    let deadline = timeout(HEADER_TIMEOUT, first_request.clone().notified_owned());
    let service = service_fn(move |request: Request<Incoming>| {
        first_request.notify_one();
        let handle = handle.clone();
        async move {
            if let Err(status) = validate(&request, tls_h2) {
                let mut response =
                    Response::new(Empty::<Bytes>::new().map_err(Into::into).boxed_unsync());
                *response.status_mut() = status;
                if request.version() != Version::HTTP_2 {
                    response.headers_mut().insert(
                        header::CONNECTION,
                        header::HeaderValue::from_static("close"),
                    );
                }
                return Ok::<_, Infallible>(response);
            }
            let request = request.map(|body| body.map_err(Into::into).boxed_unsync());
            // Keeping the handler inside Hyper makes dropping the connection cancel its work.
            Ok(handle(Visit {
                request,
                from,
                secure: tls_h2.is_some(),
            })
            .await)
        }
    });
    let mut builder = auto::Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(MAX_HEADER_BYTES)
        .max_headers(100)
        .half_close(false);
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(64)
        .max_header_list_size(MAX_HEADER_BYTES as u32)
        .initial_stream_window_size(64 * 1024)
        .initial_connection_window_size(256 * 1024)
        .max_send_buf_size(64 * 1024)
        .keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(HEADER_TIMEOUT);
    let mut connection =
        pin!(builder.serve_connection_with_upgrades(TokioIo::new(stream), service));
    tokio::select! {
        _ = &mut connection => {}
        Err(_) = deadline => {}
        _ = stopped(stop) => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

fn validate(request: &Request<Incoming>, tls_h2: Option<bool>) -> Result<(), StatusCode> {
    if tls_h2.is_some_and(|h2| h2 != (request.version() == Version::HTTP_2)) {
        return Err(StatusCode::BAD_REQUEST);
    }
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

struct ReadHalf {
    socket: Arc<OwnedReadHalf>,
    // Upgrades outlive the HTTP driver but still occupy a connection slot.
    _held: oneshot::Sender<()>,
}

impl AsyncRead for ReadHalf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            ready!(self.socket.as_ref().as_ref().poll_read_ready(cx))?;
            match self.socket.try_read_buf(buf) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                result => return Poll::Ready(result.map(|_| ())),
            }
        }
    }
}
