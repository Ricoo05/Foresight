use crate::{Body, SendError, Site, UpstreamOptions};
use http::{
    Method, Request, Response, Uri, Version,
    header::{CONTENT_LENGTH, HeaderValue, TRANSFER_ENCODING},
};
use http_body_util::BodyExt;
use hyper::body::Body as _;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};
use std::{error::Error, time::Duration};
use tokio::time::timeout;

/// Origin connection pool shared by all clones.
#[derive(Clone)]
pub struct Upstream {
    pool: Client<HttpConnector, Body>,
    options: UpstreamOptions,
}

impl Upstream {
    /// Create a reusable client. An exchange is never retried.
    pub fn new(options: UpstreamOptions) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(options.connect_timeout));
        connector.set_nodelay(true);
        let pool = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(32)
            .http1_max_buf_size(64 * 1024)
            .retry_canceled_requests(false)
            .build(connector);
        Self { pool, options }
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
        *req.uri_mut() = Uri::builder()
            .scheme(if site.is_https() { "https" } else { "http" })
            .authority(site.authority())
            .path_and_query(path)
            .build()
            .map_err(|e| SendError::Broken(e.to_string()))?;
        *req.version_mut() = Version::HTTP_11;
        // Hyper assumes an unknown-length GET or HEAD has no body without explicit framing.
        if !req.body().is_end_stream()
            && req.body().size_hint().exact().is_none()
            && !req.headers().contains_key(CONTENT_LENGTH)
        {
            req.headers_mut()
                .insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
        }
        let response = timeout(self.options.header_timeout, self.pool.request(req))
            .await
            .map_err(|_| SendError::Timeout)?
            .map_err(send_error)?;
        Ok(response.map(|body| body.map_err(Into::into).boxed_unsync()))
    }

    /// Connect without submitting an application request.
    pub async fn reachable(&self, site: &Site) -> bool {
        !site.is_https()
            && matches!(
                timeout(
                    self.options.connect_timeout,
                    tokio::net::TcpStream::connect(site.authority())
                )
                .await,
                Ok(Ok(_))
            )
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
