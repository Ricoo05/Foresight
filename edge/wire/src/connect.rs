use crate::{BoxError, UpstreamOptions};
use http::Uri;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::HttpConnector;
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use std::{
    io,
    path::Path,
    task::{Context, Poll},
    time::Duration,
};
use tower_service::Service;

type Transport = HttpsConnector<HttpConnector>;

/// The TCP connector's timeout alone misses DNS and the TLS handshake.
#[derive(Clone)]
pub(super) struct Connector {
    inner: Transport,
    deadline: Duration,
}

fn roots(extra_ca: Option<&Path>) -> Result<RootCertStore, BoxError> {
    let mut roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = extra_ca {
        let mut certs = CertificateDer::pem_file_iter(path)?.peekable();
        if certs.peek().is_none() {
            return Err("empty extra CA bundle".into());
        }
        for cert in certs {
            roots.add(cert?)?;
        }
    }
    Ok(roots)
}

impl Connector {
    pub(super) fn pair(options: &UpstreamOptions) -> Result<(Self, Self), BoxError> {
        let config = ClientConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots(options.extra_ca.as_deref())?)
        .with_no_client_auth();
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        let builder = |config| {
            HttpsConnectorBuilder::new()
                .with_tls_config(config)
                .https_or_http()
                .enable_http1()
        };
        let deadline = options.connect_timeout;
        // A 101 handshake must use HTTP/1.1 even on a site that prefers h2.
        let auto = builder(config.clone())
            .enable_http2()
            .wrap_connector(http.clone());
        let h1 = builder(config).wrap_connector(http);
        Ok((
            Self {
                inner: auto,
                deadline,
            },
            Self {
                inner: h1,
                deadline,
            },
        ))
    }
}

impl Service<Uri> for Connector {
    type Response = <Transport as Service<Uri>>::Response;
    type Error = BoxError;
    type Future = <Transport as Service<Uri>>::Future;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }
    fn call(&mut self, uri: Uri) -> Self::Future {
        let connecting = self.inner.call(uri);
        let deadline = self.deadline;
        Box::pin(async move {
            tokio::time::timeout(deadline, connecting)
                .await
                .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
        })
    }
}
