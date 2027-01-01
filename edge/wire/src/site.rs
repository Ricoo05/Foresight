use std::{fmt, net::Ipv6Addr, str::FromStr};

/// An HTTP or HTTPS origin, without credentials, query or path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Site {
    host: String,
    port: u16,
    https: bool,
}

impl Site {
    /// Host and port, including the default port.
    pub fn authority(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    /// Whether the origin requires TLS.
    pub fn is_https(&self) -> bool {
        self.https
    }

    /// Value for Host, omitting the default port.
    pub fn host_header(&self) -> String {
        if self.port == default_port(self.https) {
            self.host.clone()
        } else {
            self.authority()
        }
    }
}

fn default_port(https: bool) -> u16 {
    if https { 443 } else { 80 }
}

/// Reason that a URL is not a usable origin.
#[derive(Debug, Clone)]
pub struct SiteError(&'static str);

impl fmt::Display for SiteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for SiteError {}

impl FromStr for Site {
    type Err = SiteError;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let scheme_error = SiteError("expected an origin starting with http:// or https://");
        let (scheme, raw) = input
            .split_once("://")
            .ok_or_else(|| scheme_error.clone())?;
        let https = scheme.eq_ignore_ascii_case("https");
        if !https && !scheme.eq_ignore_ascii_case("http") {
            return Err(scheme_error);
        }
        let raw = raw.strip_suffix('/').unwrap_or(raw);
        if raw.contains(['/', '?', '#', '@']) {
            return Err(SiteError(
                "site must have no credentials, path, query or fragment",
            ));
        }
        let authority = raw
            .parse::<http::uri::Authority>()
            .map_err(|_| SiteError("invalid site host or port"))?;
        let host = authority.host().to_ascii_lowercase();
        let dns = host.strip_suffix('.').unwrap_or(&host);
        if host.starts_with('[') {
            host.strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .and_then(|s| s.parse::<Ipv6Addr>().ok())
                .ok_or(SiteError("invalid IPv6 address"))?;
        } else if dns.len() > 253
            || dns.split('.').any(|label| {
                label.is_empty()
                    || label.len() > 63
                    || label.starts_with('-')
                    || label.ends_with('-')
                    || !label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Err(SiteError("invalid site hostname"));
        }
        let port = if raw.len() == host.len() {
            default_port(https)
        } else {
            authority
                .port_u16()
                .filter(|p| *p != 0)
                .ok_or(SiteError("port must be between 1 and 65535"))?
        };
        Ok(Self { host, port, https })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins() {
        for (input, authority, header) in [
            ("HTTPS://EXAMPLE.com/", "example.com:443", "example.com"),
            ("http://[::1]:80", "[::1]:80", "[::1]"),
            ("http://127.0.0.1:3000", "127.0.0.1:3000", "127.0.0.1:3000"),
        ] {
            let site: Site = input.parse().unwrap();
            assert_eq!(site.authority(), authority);
            assert_eq!(site.host_header(), header);
        }
        for input in [
            "host",
            "ftp://host",
            "http://",
            "http://:80",
            "http://x:",
            "https://x:70000",
            "http://[bad]",
            "http://host:0",
            "https://a@b",
            "http://a/path",
            "https://x?q",
            "http://a#b",
        ] {
            assert!(input.parse::<Site>().is_err(), "{input}");
        }
    }
}
