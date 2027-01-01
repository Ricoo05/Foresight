use crate::{Body, SendError, Site, UpstreamOptions, connect::Connector, wants_upgrade};
use http::uri::PathAndQuery;
use http::{
    Method, Request, Response, Uri, Version,
    header::{CONTENT_LENGTH, HOST, HeaderValue, TRANSFER_ENCODING},
};
use http_body_util::BodyExt;
use hyper::body::Body as _;
use hyper_util::{
    client::legacy::Client,
    rt::{TokioExecutor, TokioTimer},
};
use std::sync::Arc;
use std::{error::Error, time::Duration};
use tokio::time::timeout;
use tower_service::Service;

/// Origin connection pool shared by all clones.
#[derive(Clone)]
pub struct Upstream(Arc<Result<Pools, String>>);

struct Pools {
    normal: Client<Connector, Body>,
    http1: Client<Connector, Body>,
    probe: Connector,
    header_timeout: Duration,
}

/// Servers close connections that have been idle for a while: Gunicorn after two seconds,
/// Apache and Node after five. A request sent at that very moment is lost, so idle
/// connections are dropped here first.
const IDLE: Duration = Duration::from_millis(1500);

fn pool(connector: Connector) -> Client<Connector, Body> {
    Client::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .pool_idle_timeout(IDLE)
        .pool_max_idle_per_host(32)
        .http1_max_buf_size(64 * 1024)
        // Only those of which nothing was sent, so that none can arrive twice.
        .retry_canceled_requests(true)
        .build(connector)
}

fn destination(site: &Site, path: PathAndQuery) -> Result<Uri, SendError> {
    Uri::builder()
        .scheme(if site.is_https() { "https" } else { "http" })
        .authority(site.authority())
        .path_and_query(path)
        .build()
        .map_err(|e| SendError::Broken(e.to_string()))
}

impl Upstream {
    /// Create a reusable client. A request is sent again only if its connection closed
    /// before any of it was written.
    /// Invalid CA configuration fails closed and is reported by send.
    pub fn new(options: UpstreamOptions) -> Self {
        let pools = Connector::pair(&options)
            .map(|(auto, h1)| Pools {
                normal: pool(auto.clone()),
                http1: pool(h1),
                probe: auto,
                header_timeout: options.header_timeout,
            })
            .map_err(|e| format!("origin TLS configuration: {e}"));
        Self(Arc::new(pools))
    }

    /// What is wrong with the options, if anything. Every send would fail with it.
    pub fn fault(&self) -> Option<&str> {
        self.0.as_ref().as_ref().err().map(String::as_str)
    }

    /// Stream one request to the configured origin, returning on response headers.
    /// The visitor can control the path and query, never the connection target.
    pub async fn send(
        &self,
        site: &Site,
        mut req: Request<Body>,
    ) -> Result<Response<Body>, SendError> {
        if req.method() == Method::CONNECT {
            return Err(SendError::Broken("CONNECT is not supported".into()));
        }
        let path = req
            .uri()
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| http::uri::PathAndQuery::from_static("/"));
        *req.uri_mut() = destination(site, path)?;
        let pools = self
            .0
            .as_ref()
            .as_ref()
            .map_err(|e| SendError::Connect(e.clone()))?;
        // HTTP/2 derives :authority from the connection URI. A preserved
        // virtual host must never change where we dial or which name we verify.
        let virtual_host = site.is_https()
            && req
                .headers()
                .get(HOST)
                .is_some_and(|host| host.as_bytes() != site.host_header().as_bytes());
        let client = if wants_upgrade(&req) || virtual_host {
            &pools.http1
        } else {
            &pools.normal
        };
        *req.version_mut() = Version::HTTP_11;
        // Hyper assumes an unknown-length GET or HEAD has no body without explicit framing.
        if !req.body().is_end_stream()
            && req.body().size_hint().exact().is_none()
            && !req.headers().contains_key(CONTENT_LENGTH)
        {
            req.headers_mut()
                .insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
        }
        let response = timeout(pools.header_timeout, client.request(req))
            .await
            .map_err(|_| SendError::Timeout)?
            .map_err(send_error)?;
        Ok(response.map(|body| body.map_err(Into::into).boxed_unsync()))
    }

    /// Connect without submitting an application request.
    pub async fn reachable(&self, site: &Site) -> bool {
        let Ok(pools) = self.0.as_ref() else {
            return false;
        };
        let Ok(uri) = destination(site, PathAndQuery::from_static("/")) else {
            return false;
        };
        pools.probe.clone().call(uri).await.is_ok()
    }
}

fn send_error(e: hyper_util::client::legacy::Error) -> SendError {
    let mut cause: &dyn Error = &e;
    let mut description = e.to_string();
    while let Some(next) = cause.source() {
        if next
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::TimedOut)
        {
            return SendError::Timeout;
        }
        description.push_str(": ");
        description.push_str(&next.to_string());
        cause = next;
    }
    if e.is_connect() {
        SendError::Connect(description)
    } else {
        SendError::Broken(description)
    }
}

#[cfg(test)]
mod properties;
