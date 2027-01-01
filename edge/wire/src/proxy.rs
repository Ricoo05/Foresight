use crate::{
    Body, SendError, Site, Upstream, Visit,
    headers::{accepts_trailers, trailer_names},
    prepare_request, prepare_response, wants_upgrade,
};
use http::{Response, StatusCode, header::*};
use http_body_util::{BodyExt, Empty};
use hyper::upgrade::{self, OnUpgrade};
use hyper_util::rt::TokioIo;
use tokio::io::{copy, split};

/// Pass one visit to a fixed site without load control, buffering or retries.
pub async fn passthrough(visit: Visit, upstream: Upstream, site: Site) -> Response<Body> {
    match exchange(visit, &upstream, &site, false).await {
        Ok(response) => response,
        Err(SendError::Timeout) => failure(StatusCode::GATEWAY_TIMEOUT),
        Err(_) => failure(StatusCode::BAD_GATEWAY),
    }
}

/// Carry one visit to the site and return the response once its headers arrive.
/// Trailers pass both ways, and an accepted upgrade is relayed in the background.
pub async fn exchange(
    visit: Visit,
    upstream: &Upstream,
    site: &Site,
    keep_host: bool,
) -> Result<Response<Body>, SendError> {
    let Visit {
        mut request,
        from,
        secure,
    } = visit;
    let visitor = wants_upgrade(&request).then(|| upgrade::on(&mut request));
    let trailers = accepts_trailers(&request);
    let declaration = trailer_names(request.headers());
    prepare_request(&mut request, from, secure, site, keep_host);
    if let Some(names) = declaration {
        request.headers_mut().insert(TRAILER, names);
    }
    if trailers {
        // An https site may pick HTTP/2, where Hyper drops every field that
        // Connection names, and gRPC needs this one.
        if !site.is_https() {
            request
                .headers_mut()
                .append(CONNECTION, HeaderValue::from_static("TE"));
        }
        request
            .headers_mut()
            .insert(TE, HeaderValue::from_static("trailers"));
    }
    let requested = request.headers().get(UPGRADE).cloned();
    let mut response = upstream.send(site, request).await?;
    let names = trailer_names(response.headers());
    prepare_response(&mut response);
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        let agreed = visitor.zip(requested).filter(|(_, protocol)| {
            response.headers().get(UPGRADE).is_some_and(|selected| {
                protocol
                    .as_bytes()
                    .split(|b| *b == b',')
                    .any(|v| v.trim_ascii().eq_ignore_ascii_case(selected.as_bytes()))
            })
        });
        let Some((visitor, _)) = agreed else {
            return Err(SendError::Broken("an upgrade nobody asked for".into()));
        };
        tokio::spawn(join_upgraded(visitor, upgrade::on(&mut response)));
    }
    if trailers && let Some(names) = names {
        response.headers_mut().insert(TRAILER, names);
    }
    Ok(response)
}

fn failure(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Empty::new().map_err(Into::into).boxed_unsync());
    *response.status_mut() = status;
    response
}

/// Relay upgraded streams until either peer closes.
pub async fn join_upgraded(visitor: OnUpgrade, site: OnUpgrade) {
    let Ok((visitor, site)) = tokio::try_join!(visitor, site) else {
        return;
    };
    let (mut from_visitor, mut to_visitor) = split(TokioIo::new(visitor));
    let (mut from_site, mut to_site) = split(TokioIo::new(site));
    // End both directions on the first EOF. Waiting for a second close can
    // leak a tunnel when an idle peer never writes again.
    tokio::select! {
        _=copy(&mut from_visitor, &mut to_site)=>{},
        _=copy(&mut from_site, &mut to_visitor)=>{},
    }
}
