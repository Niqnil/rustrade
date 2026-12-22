//! Small HTTP helpers shared by the REST-based exchange integrations.

/// Truncate `s` to at most `max_bytes` bytes, rounding down to a UTF-8 char boundary.
///
/// A byte budget can land mid-character, which `String::truncate` and a naive `&s[..n]` both
/// reject (panicking on a non-boundary index). [`str::floor_char_boundary`] rounds down to the
/// nearest boundary — one always exists at or below any index — so the result is always a valid
/// `str`, at the cost of dropping the straddling character.
///
/// The cap is a parameter rather than a constant because callers budget differently for different
/// contexts: a full error message, a short inline snippet, and a proxy/CDN error page are not the
/// same size problem. Sharing the *function* keeps the boundary-safety logic in one place; sharing
/// one *constant* across those contexts would be false consistency.
pub(crate) fn truncate_str(s: &str, max_bytes: usize) -> String {
    s[..s.floor_char_boundary(max_bytes)].to_owned()
}

/// `error`'s message followed by each of its causes' messages, joined by `": "`, for an error
/// flattened into a message. A `reqwest::Error`'s own message leaves out its cause (a timeout, a
/// refused connection, a TLS failure), so its message alone does not say why a request failed.
pub(crate) fn message_with_causes(error: &(dyn std::error::Error + 'static)) -> String {
    use std::fmt::Write;

    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        // Writing to a `String` cannot fail.
        let _ = write!(message, ": {error}");
        cause = error.source();
    }
    message
}

/// A configured base URL, checked to be `http` or `https`, without a trailing `/`. The error is a
/// message for the caller's own error type.
#[cfg(feature = "_paced-rest")]
pub(crate) fn http_base_url(text: &str) -> Result<String, String> {
    let parsed = url::Url::parse(text).map_err(|e| format!("base URL {text:?}: {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("base URL {text:?} is not http or https"));
    }
    Ok(text.trim_end_matches('/').to_owned())
}

/// How long the request-paced REST clients wait to connect.
#[cfg(feature = "_paced-rest")]
pub(crate) const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long those clients wait between two reads of a response. It restarts with every chunk
/// received, so it bounds a stalled transfer, not a slow one.
#[cfg(feature = "_paced-rest")]
pub(crate) const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// A `reqwest` client builder with [`CONNECT_TIMEOUT`] and [`READ_TIMEOUT`], then `network`
/// applied (so its connect timeout replaces [`CONNECT_TIMEOUT`]), for each client to add its own
/// User-Agent, redirect policy and any total timeout.
#[cfg(feature = "_paced-rest")]
pub(crate) fn client_builder(
    network: &rustrade_integration::protocol::network::NetworkOptions,
) -> reqwest::ClientBuilder {
    network.apply_to_reqwest(
        reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT),
    )
}

/// Where the HTTP client of a client that also takes one from the caller (`with_client`) came
/// from: built by the client with these network options, or supplied by the caller, who set up its
/// connections. The two do not combine, in either order: options cannot reach a supplied client,
/// and building a client for them would drop the supplied one.
#[derive(Debug, Clone)]
pub(crate) enum HttpClientSource {
    /// Built by the client, with these options.
    Built(rustrade_integration::protocol::network::NetworkOptions),
    /// Supplied by the caller.
    Supplied,
}

/// How [`HttpClientSource`] names a supplied client in an `UnsupportedNetworkOption`.
const SUPPLIED_CLIENT: &str = "an HTTP client supplied with `with_client`";

impl HttpClientSource {
    /// Record that the caller supplied the client.
    ///
    /// # Errors
    /// The first option set on the client built before, which the supplied client would drop.
    pub(crate) fn supply(
        &mut self,
    ) -> Result<(), rustrade_integration::protocol::network::UnsupportedNetworkOption> {
        if let Self::Built(network) = self {
            network.ensure_supported(&[], SUPPLIED_CLIENT)?;
        }
        *self = Self::Supplied;
        Ok(())
    }

    /// Whether to build a client for `network`: not when the caller supplied the client and
    /// `network` sets nothing, so the supplied client stays.
    ///
    /// # Errors
    /// The first option `network` sets when the caller supplied the client: it cannot reach it.
    pub(crate) fn builds_for(
        &self,
        network: &rustrade_integration::protocol::network::NetworkOptions,
    ) -> Result<bool, rustrade_integration::protocol::network::UnsupportedNetworkOption> {
        match self {
            Self::Built(_) => Ok(true),
            Self::Supplied => network
                .ensure_supported(&[], SUPPLIED_CLIENT)
                .map(|()| false),
        }
    }
}

/// The time between requests at `rate` requests per `period`, for a
/// [`Pacer`](super::pacer::Pacer).
#[cfg(feature = "_paced-rest")]
pub(crate) fn interval(
    period: std::time::Duration,
    rate: std::num::NonZeroU32,
) -> std::time::Duration {
    period / rate.get()
}

/// Cap for error-path body reads (see [`read_body_capped`]).
///
/// Generous relative to any real diagnostic envelope — so it never truncates a legitimate error or
/// status response the caller still needs to parse — while bounding a pathological proxy/CDN error
/// page that would otherwise be buffered without limit.
pub(crate) const MAX_ERROR_BODY_DOWNLOAD_BYTES: usize = 64 * 1024;

/// Read a response body, stopping after at most `cap` bytes and discarding the rest of the stream.
///
/// Intended for **error paths only**. A non-success response body is a human-facing diagnostic that
/// callers truncate further for storage anyway, so a pathological proxy/CDN error page must not be
/// buffered in full just to extract a short message. Success bodies are real payload and should
/// still be read in full via [`reqwest::Response::text`].
///
/// `cap` should be chosen well above any legitimate error/status envelope the caller may still need
/// to parse, yet far below an unbounded page — its purpose is to bound the pathological case, not to
/// trim normal responses (see [`MAX_ERROR_BODY_DOWNLOAD_BYTES`]). A byte cap can land mid-character,
/// so an invalid trailing sequence is decoded lossily (`U+FFFD`), which is acceptable for a
/// diagnostic string. Reaching the cap drops the response, aborting the remainder of the download.
///
/// Any `reqwest::Error` from the underlying stream is propagated unchanged, so a caller whose
/// `From<reqwest::Error>` conversion strips the URL (e.g. to avoid leaking a token in the query
/// string) keeps that protection.
pub(crate) async fn read_body_capped(
    mut response: reqwest::Response,
    cap: usize,
) -> Result<String, reqwest::Error> {
    let mut buf: Vec<u8> = Vec::new();
    while buf.len() < cap {
        let Some(chunk) = response.chunk().await? else {
            break;
        };
        let remaining = cap - buf.len();
        if chunk.len() <= remaining {
            buf.extend_from_slice(&chunk);
        } else {
            buf.extend_from_slice(&chunk[..remaining]);
            break;
        }
    }
    // `from_utf8` consumes `buf` without copying on the valid-UTF-8 path (the overwhelmingly common
    // case for a JSON/XML diagnostic); the lossy re-decode only pays for a second buffer when the cap
    // actually split a multi-byte character.
    Ok(String::from_utf8(buf)
        .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned()))
}

/// Fetching a whole file (CSV or JSON) or web page for the clients that read them, and
/// classifying every other answer.
#[cfg(any(feature = "us-treasury", feature = "cboe", feature = "federal-reserve"))]
pub(crate) mod file;

#[cfg(test)]
mod truncate_str_tests {
    use super::*;

    #[test]
    fn shorter_than_the_cap_is_returned_whole() {
        assert_eq!(truncate_str("abc", 512), "abc");
    }

    #[test]
    fn longer_than_the_cap_is_cut_at_the_exact_byte() {
        assert_eq!(truncate_str("0123456789", 4), "0123");
    }

    #[test]
    fn a_cap_splitting_a_multi_byte_char_rounds_down_instead_of_panicking() {
        // `€` is 3 bytes, so a cap of 2 lands inside it. Rounding down drops the whole character
        // rather than slicing it into an invalid `str` (which would panic).
        assert_eq!(truncate_str("€", 2), "");
        assert_eq!(truncate_str("a€", 3), "a");
        assert_eq!(truncate_str("a€", 4), "a€");
    }

    #[test]
    fn a_cap_beyond_the_string_is_not_out_of_bounds() {
        // `floor_char_boundary` saturates at `len`, so an over-large cap is a no-op rather than a
        // panicking slice.
        assert_eq!(truncate_str("abc", usize::MAX), "abc");
    }
}

#[cfg(test)]
mod message_with_causes_tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("{message}")]
    struct Chained {
        message: &'static str,
        #[source]
        cause: Option<Box<Chained>>,
    }

    fn chained(message: &'static str, cause: Option<Chained>) -> Chained {
        Chained {
            message,
            cause: cause.map(Box::new),
        }
    }

    #[test]
    fn an_error_without_a_cause_is_its_own_message() {
        assert_eq!(message_with_causes(&chained("refused", None)), "refused");
    }

    #[test]
    fn each_cause_follows_in_order() {
        let error = chained(
            "error sending request",
            Some(chained(
                "connect",
                Some(chained("connection refused", None)),
            )),
        );

        assert_eq!(
            message_with_causes(&error),
            "error sending request: connect: connection refused"
        );
    }
}

/// Test support for the clients that flatten a request's error into a message.
#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test support: a panic is the failure report
pub(crate) mod refused_test {
    use std::net::{Ipv4Addr, TcpListener, TcpStream};

    /// A base URL whose port refuses connections, and the system's own words for the refusal: the
    /// innermost cause of a request there, which a `reqwest::Error`'s own message leaves out.
    pub(crate) fn refusing_server() -> (String, String) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let refusal = TcpStream::connect(address).unwrap_err().to_string();
        (format!("http://{address}"), refusal)
    }
}

/// Test support for the clients' network options: where a client's request comes from. Linux
/// only, as its callers: other systems do not route all of 127.0.0.0/8 to the loopback. The Binance
/// historical client, always built, is one of them.
#[cfg(all(test, target_os = "linux"))]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test support: a panic is the failure report
pub(crate) mod network_test {
    use rustrade_integration::protocol::network::NetworkOptions;
    use std::{
        future::Future,
        net::{IpAddr, Ipv4Addr},
        time::Duration,
    };
    use tokio::net::TcpListener;

    /// 127.0.0.2: Linux routes all of 127.0.0.0/8 to the loopback, so a client can connect from
    /// it to a listener on 127.0.0.1.
    pub(crate) const LOOPBACK_2: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));

    /// Options connecting from [`LOOPBACK_2`].
    pub(crate) fn from_loopback_2() -> NetworkOptions {
        NetworkOptions::default().with_local_address(LOOPBACK_2)
    }

    /// The address the request `send` makes comes from. `send` is given the base URL
    /// (`http://127.0.0.1:<port>`) of a listener that accepts one connection and closes it
    /// unanswered, so the request fails at once; its result is not looked at.
    ///
    /// The clients follow the proxy environment variables, so on a host that sets one without
    /// listing `127.0.0.1` in `NO_PROXY`, the listener sees the proxy, or nothing.
    pub(crate) async fn peer_of<Send, Sent>(send: Send) -> IpAddr
    where
        Send: FnOnce(String) -> Sent,
        Sent: Future,
    {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let accepted = tokio::spawn(async move { listener.accept().await.unwrap().1 });

        let _ = tokio::time::timeout(Duration::from_secs(10), send(url)).await;

        tokio::time::timeout(Duration::from_secs(5), accepted)
            .await
            .expect("nothing connected")
            .unwrap()
            .ip()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Tests should panic on unexpected values.
mod tests {
    use super::*;

    /// The options' connect timeout replaces [`CONNECT_TIMEOUT`], here on a connection whose TLS
    /// handshake never completes (the listener accepts and says nothing).
    #[cfg(feature = "_paced-rest")]
    #[tokio::test]
    async fn the_network_options_connect_timeout_replaces_the_default() {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let _held = tokio::spawn(async move { listener.accept().await.unwrap() });
        let network = rustrade_integration::protocol::network::NetworkOptions::default()
            .with_connect_timeout(std::time::Duration::from_millis(200));
        let client = client_builder(&network).no_proxy().build().unwrap();
        let started = std::time::Instant::now();

        let error = client
            .get(format!("https://127.0.0.1:{port}/"))
            .send()
            .await
            .unwrap_err();

        assert!(error.is_connect() && error.is_timeout(), "{error:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(3),
            "took {:?}",
            started.elapsed()
        );
    }
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Serve `body` under a non-success status and read it back through [`read_body_capped`] at `cap`,
    /// exercising the real `reqwest` chunk stream rather than an in-memory buffer.
    async fn read_capped(body: impl Into<String>, cap: usize) -> String {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(500).set_body_string(body.into()))
            .mount(&server)
            .await;
        let response = reqwest::Client::new()
            .get(server.uri())
            .send()
            .await
            .unwrap();
        read_body_capped(response, cap).await.unwrap()
    }

    #[tokio::test]
    async fn body_under_cap_is_returned_whole() {
        // The common case: a real diagnostic envelope is far below the cap and must survive intact.
        assert_eq!(
            read_capped("{\"error\":\"not found\"}", 1024).await,
            "{\"error\":\"not found\"}"
        );
    }

    #[tokio::test]
    async fn body_over_cap_is_truncated_at_the_exact_byte() {
        assert_eq!(read_capped("0123456789", 4).await, "0123");
    }

    #[tokio::test]
    async fn cap_landing_mid_character_decodes_lossily_instead_of_panicking() {
        // `é` is 0xC3 0xA9, so a cap of 1 splits it. A byte cap has no obligation to respect char
        // boundaries — the contract is a valid `String` out, with the partial sequence as U+FFFD.
        assert_eq!(read_capped("é", 1).await, "\u{FFFD}");
    }

    #[tokio::test]
    async fn empty_body_is_read_as_empty_rather_than_erroring() {
        assert_eq!(read_capped("", 1024).await, "");
    }

    #[tokio::test]
    async fn pathological_body_is_bounded_to_the_shared_download_cap() {
        // The case the helper exists for: a body far larger than the cap, delivered over multiple
        // chunks, is bounded to exactly `MAX_ERROR_BODY_DOWNLOAD_BYTES` instead of being buffered whole.
        let oversized = "a".repeat(MAX_ERROR_BODY_DOWNLOAD_BYTES * 4);
        let read = read_capped(oversized, MAX_ERROR_BODY_DOWNLOAD_BYTES).await;
        assert_eq!(read.len(), MAX_ERROR_BODY_DOWNLOAD_BYTES);
    }
}
