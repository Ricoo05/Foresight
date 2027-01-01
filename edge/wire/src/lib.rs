#![forbid(unsafe_code)]
//! Streaming HTTP transport for the Foresight reverse proxy.

mod site;
pub use site::{Site, SiteError};

use std::{fmt, path::PathBuf, time::Duration};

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

/// PEM files for the visitor certificate chain and private key.
#[derive(Clone, Debug)]
pub struct TlsFiles {
    /// Leaf certificate followed by intermediates.
    pub cert: PathBuf,
    /// Matching private key.
    pub key: PathBuf,
}

mod connect;
mod door;
pub use door::{Door, Visit};
mod headers;
mod proxy;
mod upstream;
pub use headers::{prepare_request, prepare_response, wants_upgrade};
pub use proxy::{exchange, join_upgraded, passthrough};
pub use upstream::Upstream;
