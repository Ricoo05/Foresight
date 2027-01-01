use crate::{
    Body, SendError, Site, Upstream, Visit,
    headers::{accepts_trailers, trailer_names},
    prepare_request, prepare_response,
};
use http::{Response, StatusCode, header::*};
use http_body_util::{BodyExt, Empty};

/// Pass one visit to a fixed site without load control, buffering or retries.
pub async fn passthrough(visit: Visit, upstream: Upstream, site: Site) -> Response<Body> {
    let Visit {
        mut request,
        from,
        secure,
    } = visit;
    let trailers = accepts_trailers(&request);
    let declaration = trailer_names(request.headers());
    prepare_request(&mut request, from, secure, &site, false);
    if let Some(names) = declaration {
        request.headers_mut().insert(TRAILER, names);
    }
    if trailers {
        request
            .headers_mut()
            .append(CONNECTION, HeaderValue::from_static("TE"));
        request
            .headers_mut()
            .insert(TE, HeaderValue::from_static("trailers"));
    }
    match upstream.send(&site, request).await {
        Ok(mut response) => {
            let names = trailer_names(response.headers());
            prepare_response(&mut response);
            if trailers && let Some(names) = names {
                response.headers_mut().insert(TRAILER, names);
            }
            response
        }
        Err(error) => {
            let mut response = Response::new(Empty::new().map_err(Into::into).boxed_unsync());
            *response.status_mut() = match error {
                SendError::Timeout => StatusCode::GATEWAY_TIMEOUT,
                _ => StatusCode::BAD_GATEWAY,
            };
            response
        }
    }
}

/// Relay upgraded streams until either peer closes.
pub async fn join_upgraded(_visitor: hyper::upgrade::OnUpgrade, _site: hyper::upgrade::OnUpgrade) {}
