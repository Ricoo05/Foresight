use crate::{Body, Site};
use http::{Request, Response, StatusCode, Version, header::*};
use std::net::SocketAddr;

fn tokens<'a>(headers: &'a HeaderMap, name: &HeaderName) -> impl Iterator<Item = &'a [u8]> {
    headers
        .get_all(name)
        .iter()
        .flat_map(|v| v.as_bytes().split(|b| *b == b','))
        .map(<[u8]>::trim_ascii)
}

fn is_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get(UPGRADE)
        .is_some_and(|v| !v.as_bytes().trim_ascii().is_empty())
        && tokens(headers, &CONNECTION).any(|v| v.eq_ignore_ascii_case(b"upgrade"))
}

/// Check for a complete HTTP/1.1 upgrade handshake request.
pub fn wants_upgrade(req: &Request<Body>) -> bool {
    req.version() == Version::HTTP_11 && is_upgrade(req.headers())
}

fn strip(headers: &mut HeaderMap, upgrading: bool) {
    let protocol = upgrading.then(|| headers[UPGRADE].clone());
    let named: Vec<_> = tokens(headers, &CONNECTION)
        .filter_map(|v| HeaderName::from_bytes(v).ok())
        .collect();
    for name in named {
        headers.remove(name);
    }
    for name in [
        CONNECTION,
        PROXY_AUTHENTICATE,
        PROXY_AUTHORIZATION,
        TE,
        TRAILER,
        TRANSFER_ENCODING,
        UPGRADE,
    ] {
        headers.remove(name);
    }
    headers.remove("keep-alive");
    headers.remove("proxy-connection");
    if let Some(protocol) = protocol {
        headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
        headers.insert(UPGRADE, protocol);
    }
}

/// Remove hop headers, set forwarding metadata, and optionally preserve the visitor Host.
/// A negotiated upgrade gets fresh hop headers for the new connection.
pub fn prepare_request(
    req: &mut Request<Body>,
    from: SocketAddr,
    secure: bool,
    site: &Site,
    keep_host: bool,
) {
    let upgrading = wants_upgrade(req);
    let original = req
        .uri()
        .authority()
        .and_then(|a| HeaderValue::from_str(a.as_str()).ok())
        .or_else(|| req.headers().get(HOST).cloned());
    let h = req.headers_mut();
    strip(h, upgrading);
    let host = HeaderValue::from_str(&site.host_header()).expect("validated origin");
    h.insert(
        HOST,
        if keep_host {
            original.clone().unwrap_or(host)
        } else {
            host
        },
    );
    h.remove("x-forwarded-host");
    if let Some(value) = original {
        h.insert("x-forwarded-host", value);
    }
    h.insert(
        "x-forwarded-proto",
        HeaderValue::from_static(if secure { "https" } else { "http" }),
    );
    let mut chain = String::new();
    for value in h
        .get_all("x-forwarded-for")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .filter(|v| !v.is_empty())
    {
        chain.push_str(value);
        chain.push_str(", ");
    }
    chain.push_str(&from.ip().to_string());
    h.insert(
        "x-forwarded-for",
        HeaderValue::from_str(&chain).expect("valid header and peer IP"),
    );
}

/// Remove hop headers. Only a valid 101 response retains an upgrade handshake.
pub fn prepare_response(res: &mut Response<Body>) {
    let upgrading = res.status() == StatusCode::SWITCHING_PROTOCOLS && is_upgrade(res.headers());
    strip(res.headers_mut(), upgrading);
}

pub(crate) fn accepts_trailers(req: &Request<Body>) -> bool {
    req.version() == Version::HTTP_2
        || tokens(req.headers(), &TE).any(|v| v.eq_ignore_ascii_case(b"trailers"))
}

// Hyper uses this declaration as an allowlist when encoding chunked trailers.
pub(crate) fn trailer_names(h: &HeaderMap) -> Option<HeaderValue> {
    let names = tokens(h, &TRAILER)
        .filter_map(|v| HeaderName::from_bytes(v).ok())
        .filter(|n| {
            !matches!(
                n.as_str(),
                "host"
                    | "content-length"
                    | "transfer-encoding"
                    | "connection"
                    | "trailer"
                    | "te"
                    | "upgrade"
                    | "authorization"
                    | "proxy-authorization"
                    | "cookie"
                    | "set-cookie"
                    | "keep-alive"
                    | "proxy-connection"
                    | "proxy-authenticate"
            ) && !tokens(h, &CONNECTION).any(|t| t.eq_ignore_ascii_case(n.as_str().as_bytes()))
        })
        .map(|n| n.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    if names.is_empty() {
        None
    } else {
        HeaderValue::from_str(&names).ok()
    }
}
