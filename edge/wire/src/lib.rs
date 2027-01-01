#![forbid(unsafe_code)]
//! Streaming HTTP transport for the Foresight reverse proxy.

mod site;
pub use site::{Site, SiteError};

use http::{Request, Response};
use std::{fmt, net::SocketAddr, path::PathBuf, time::Duration};

/// Errors from either side of a streaming body.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
/// Request and response bodies, including trailer frames.
pub type Body = http_body_util::combinators::UnsyncBoxBody<bytes::Bytes, BoxError>;

/// Origin policy. Timeouts never limit a streaming response body.
#[derive(Clone, Debug)]
pub struct UpstreamOptions {
    /// Time allowed for DNS, TCP and TLS.
    pub connect_timeout: Duration,
    /// Time allowed to receive response headers.
    pub header_timeout: Duration,
    /// Optional PEM certificate bundle to trust alongside public roots.
    pub extra_ca: Option<PathBuf>,
}
impl Default for UpstreamOptions {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            header_timeout: Duration::from_secs(60),
            extra_ca: None,
        }
    }
}

/// Failure before the response headers arrived.
#[derive(Debug)]
pub enum SendError {
    /// DNS, TCP or TLS failed.
    Connect(String),
    /// A configured deadline elapsed.
    Timeout,
    /// An established connection or the HTTP exchange failed.
    Broken(String),
}
impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect(e) => write!(f, "origin connection failed: {e}"),
            Self::Timeout => f.write_str("origin timed out"),
            Self::Broken(e) => write!(f, "origin exchange failed: {e}"),
        }
    }
}
impl std::error::Error for SendError {}

/// Origin connection pool shared by all clones.
#[derive(Clone)]
pub struct Upstream;
impl Upstream {
    /// Create a reusable client.
    pub fn new(_options: UpstreamOptions) -> Self {
        Self
    }
    /// Stream a single request and return as soon as the response headers arrive.
    pub async fn send(
        &self,
        _site: &Site,
        _req: Request<Body>,
    ) -> Result<Response<Body>, SendError> {
        Err(SendError::Connect("transport not available yet".into()))
    }
    /// Probe the origin without submitting an application request.
    pub async fn reachable(&self, _site: &Site) -> bool {
        false
    }
}

/// PEM files for the visitor certificate chain and private key.
#[derive(Clone, Debug)]
pub struct TlsFiles {
    /// Leaf certificate followed by intermediates.
    pub cert: PathBuf,
    /// Matching private key.
    pub key: PathBuf,
}

/// A visitor request and the actual peer of the accepted connection.
pub struct Visit {
    /// Streaming request.
    pub request: Request<Body>,
    /// Remote socket address.
    pub from: SocketAddr,
    /// Whether this connection uses TLS.
    pub secure: bool,
}

/// Bound visitor listener.
pub struct Door(tokio::net::TcpListener);
impl Door {
    /// Bind the listener and load optional visitor TLS credentials.
    pub async fn open(listen: &str, tls: Option<TlsFiles>) -> std::io::Result<Self> {
        if tls.is_some() {
            return Err(std::io::ErrorKind::Unsupported.into());
        }
        Ok(Self(tokio::net::TcpListener::bind(listen).await?))
    }
    /// Return the bound address, including any automatically assigned port.
    pub fn local_addr(&self) -> SocketAddr {
        self.0.local_addr().expect("bound listener")
    }
    /// Serve until the watched value is true, then drain in-flight requests.
    pub async fn serve<H, F>(self, _handle: H, _stop: tokio::sync::watch::Receiver<bool>)
    where
        H: Fn(Visit) -> F + Clone + Send + Sync + 'static,
        F: Future<Output = Response<Body>> + Send + 'static,
    {
    }
}

/// Remove hop headers and set forwarding metadata from this visitor.
pub fn prepare_request(
    _req: &mut Request<Body>,
    _from: SocketAddr,
    _secure: bool,
    _site: &Site,
    _keep_host: bool,
) {
}
/// Strip connection-specific response headers.
pub fn prepare_response(_res: &mut Response<Body>) {}
/// Check for an HTTP/1.1 protocol upgrade.
pub fn wants_upgrade(_req: &Request<Body>) -> bool {
    false
}
/// Relay upgraded streams until either peer closes.
pub async fn join_upgraded(_visitor: hyper::upgrade::OnUpgrade, _site: hyper::upgrade::OnUpgrade) {}
