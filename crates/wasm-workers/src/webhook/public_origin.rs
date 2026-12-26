use hyper::http::uri::{Authority, Scheme};
use hyper::{HeaderMap, Uri};
use url::Url;

/// Origin of an HTTP server's `public_url`.
#[derive(Debug, Clone)]
pub struct PublicOrigin(Url);

impl PublicOrigin {
    /// `public_url` must be an absolute HTTP(S) URL. Its path is ignored.
    pub fn parse(public_url: &str) -> Result<Self, url::ParseError> {
        Url::parse(public_url).map(Self)
    }

    /// Absolute URI with the public scheme, if the request is addressed to this origin.
    pub(super) fn absolute_uri(&self, uri: &Uri, headers: &HeaderMap) -> Option<Uri> {
        let authority = request_authority(uri, headers)?;
        // Parsing with the public scheme makes a missing port mean that scheme's default.
        let requested = Url::parse(&format!("{}://{authority}", self.0.scheme())).ok()?;
        if requested.origin() != self.0.origin() {
            return None;
        }
        let scheme = Scheme::try_from(self.0.scheme()).ok()?;
        with_origin(uri, scheme, authority)
    }
}

/// Absolute URI of a request, `http` unless the URI has a scheme. `None` without a valid authority.
pub(super) fn absolute_uri(uri: &Uri, headers: &HeaderMap) -> Option<Uri> {
    let scheme = uri.scheme().cloned().unwrap_or(Scheme::HTTP);
    with_origin(uri, scheme, request_authority(uri, headers)?)
}

fn request_authority(uri: &Uri, headers: &HeaderMap) -> Option<Authority> {
    let authority = match uri.authority() {
        Some(authority) => authority.clone(),
        None => Authority::try_from(headers.get(hyper::header::HOST)?.as_bytes()).ok()?,
    };
    (!authority.as_str().contains('@')).then_some(authority)
}

fn with_origin(uri: &Uri, scheme: Scheme, authority: Authority) -> Option<Uri> {
    let mut parts = uri.clone().into_parts();
    parts.scheme = Some(scheme);
    parts.authority = Some(authority);
    Uri::from_parts(parts).ok()
}

#[cfg(test)]
mod tests {
    use super::PublicOrigin;
    use hyper::{HeaderMap, Uri, header::HOST};

    #[rstest::rstest]
    #[case::default_port(
        "https://app.example",
        "/a?b=c",
        "app.example",
        Some("https://app.example/a?b=c")
    )]
    #[case::explicit_default_port(
        "https://app.example",
        "/",
        "app.example:443",
        Some("https://app.example:443/")
    )]
    #[case::case_insensitive(
        "https://app.example",
        "/",
        "APP.example",
        Some("https://APP.example/")
    )]
    #[case::public_path_is_ignored(
        "https://app.example/base",
        "/a",
        "app.example",
        Some("https://app.example/a")
    )]
    #[case::custom_port(
        "https://app.example:8443",
        "/",
        "app.example:8443",
        Some("https://app.example:8443/")
    )]
    #[case::ipv6("https://[::1]:8443", "/", "[::1]:8443", Some("https://[::1]:8443/"))]
    #[case::uri_authority_wins(
        "https://app.example",
        "http://app.example/a",
        "other.example",
        Some("https://app.example/a")
    )]
    #[case::public_http(
        "http://app.example",
        "https://app.example/",
        "app.example",
        Some("http://app.example/")
    )]
    #[case::other_uri_authority(
        "https://app.example",
        "http://other.example/",
        "app.example",
        None
    )]
    #[case::other_host("https://app.example", "/", "other.example", None)]
    #[case::other_port("https://app.example", "/", "app.example:9091", None)]
    #[case::http_port("https://app.example", "/", "app.example:80", None)]
    #[case::missing_custom_port("https://app.example:8443", "/", "app.example", None)]
    #[case::invalid_port("https://app.example", "/", "app.example:99999", None)]
    #[case::userinfo("https://app.example", "/", "user@app.example", None)]
    #[case::path_in_host("https://app.example", "/", "app.example/evil", None)]
    #[case::empty_host("https://app.example", "/", "", None)]
    fn absolute_uri(
        #[case] public_url: &str,
        #[case] uri: Uri,
        #[case] host: &str,
        #[case] expected: Option<&str>,
    ) {
        let headers = HeaderMap::from_iter([(HOST, host.parse().unwrap())]);
        let actual = PublicOrigin::parse(public_url)
            .unwrap()
            .absolute_uri(&uri, &headers)
            .map(|uri| uri.to_string());
        assert_eq!(actual.as_deref(), expected);
    }
}
