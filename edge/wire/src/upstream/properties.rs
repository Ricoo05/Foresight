//! Deterministic mutation fuzzing. Set WIRE_FUZZ_CASES to extend the corpus.
use super::destination;
use crate::{Body, Site, prepare_request, prepare_response};
use bytes::Bytes;
use http::{
    HeaderValue, Request, Response,
    header::{CONNECTION, HOST},
    uri::PathAndQuery,
};
use http_body_util::{BodyExt, Empty};

fn empty() -> Body {
    Empty::<Bytes>::new().map_err(Into::into).boxed_unsync()
}

fn fuzz(corpus: &[&[u8]], mut check: impl FnMut(&[u8])) {
    let count = std::env::var("WIRE_FUZZ_CASES")
        .map(|n| n.parse().expect("integer case count"))
        .unwrap_or(4096usize);
    let mut state = 0x4b477f9b_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as usize
    };
    let tokens = b"T0a.\t?#@:/,[]%";
    for seed in corpus {
        check(seed);
    }
    for _ in 0..count {
        let mut sample = corpus[next() % corpus.len()].to_vec();
        for _ in 0..=next() % 7 {
            let at = next() % (sample.len() + 1);
            let byte = next() as u8;
            match next() % 4 {
                0 if at < sample.len() => {
                    sample.remove(at);
                }
                1 if at < sample.len() => {
                    sample[at] = byte;
                }
                2 => sample.insert(at, tokens[next() % tokens.len()]),
                _ => sample.insert(at, byte),
            }
        }
        check(&sample);
    }
}

#[test]
fn accepted_origins_round_trip() {
    fuzz(
        &[
            b"http://site.test",
            b"https://[::1]:443",
            b"HTTP://a:1234/",
            b"http://127.0.0.1:80",
            b"http://user@x",
            b"://",
            b"",
        ],
        |input| {
            let text = String::from_utf8_lossy(input);
            if let Ok(site) = text.parse::<Site>() {
                let prefix = if site.is_https() { "https" } else { "http" };
                for value in [site.authority(), site.host_header()] {
                    let roundtrip = format!("{prefix}://{value}").parse::<Site>().unwrap();
                    assert_eq!(site, roundtrip, "{text:?}");
                    assert!(HeaderValue::from_str(&value).is_ok());
                }
            }
        },
    );
}

#[test]
fn connection_fields_never_cross_either_direction() {
    let site: Site = "https://origin.test".parse().unwrap();
    fuzz(
        &[
            b"keep-alive",
            b"x-one, HOST",
            b"",
            b"X-two,connection",
            b"\xff,ignored",
            b"TE, proxy-connection",
        ],
        |input| {
            let Ok(value) = HeaderValue::from_bytes(input) else {
                return;
            };
            let mut req = Request::new(empty());
            let h = req.headers_mut();
            h.insert(HOST, "front.test".parse().unwrap());
            h.append(CONNECTION, value);
            h.append(CONNECTION, " X-one , X-TWO ".parse().unwrap());
            h.insert("x-one", "123".parse().unwrap());
            h.insert("x-two", "456".parse().unwrap());
            let mut res = Response::new(empty());
            *res.headers_mut() = h.clone();
            prepare_request(
                &mut req,
                "127.0.0.1:80".parse().unwrap(),
                true,
                &site,
                false,
            );
            prepare_response(&mut res);
            for out in [req.headers(), res.headers()] {
                for name in ["x-one", "x-two", "connection"] {
                    assert!(!out.contains_key(name), "{input:?}");
                }
            }
            assert_eq!(req.headers()[HOST], "origin.test");
            assert_eq!(req.headers()["x-forwarded-proto"], "https");
        },
    );
}

#[test]
fn paths_cannot_change_the_origin_or_lose_query_bytes() {
    let site: Site = "https://[::1]:8080".parse().unwrap();
    fuzz(
        &[
            b"/",
            b"/a/b?x=1&x=2",
            b"//other.test/",
            b"/a%2fb//../?=x",
            b"/?path=http://x",
            b"/%FF#part",
        ],
        |input| {
            if !input.starts_with(b"/") {
                return;
            }
            if let Ok(path) = PathAndQuery::try_from(input) {
                let result = destination(&site, path.clone()).unwrap();
                assert_eq!(result.authority().unwrap().as_str(), site.authority());
                assert_eq!(result.scheme_str(), Some("https"));
                assert_eq!(result.path_and_query(), Some(&path));
            }
        },
    );
}
