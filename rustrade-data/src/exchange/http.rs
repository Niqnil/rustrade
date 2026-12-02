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

/// How long the request-paced REST clients (SEC EDGAR, Alpha Vantage, US Treasury) wait to
/// connect.
#[cfg(feature = "_paced-rest")]
pub(crate) const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long those clients wait between two reads of a response. It restarts with every chunk
/// received, so it bounds a stalled transfer, not a slow one.
#[cfg(feature = "_paced-rest")]
pub(crate) const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// A `reqwest` client builder with [`CONNECT_TIMEOUT`] and [`READ_TIMEOUT`], for each client to
/// add its own User-Agent, redirect policy and any total timeout.
#[cfg(feature = "_paced-rest")]
pub(crate) fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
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

/// Why [`read_body_limited`] returned no body.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
#[derive(Debug)]
pub(crate) enum LimitedBodyError {
    /// The body is longer than the limit.
    TooLarge,
    /// The transfer failed.
    Transport(reqwest::Error),
}

/// Read a whole success body, failing once it passes `limit` bytes instead of cutting it short.
///
/// For payloads, unlike [`read_body_capped`]: a CSV cut at a byte budget can still parse, as a
/// shorter file than the one served, so a body over the limit is an error and never truncated. A
/// declared `Content-Length` over the limit fails before any byte is read.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
pub(crate) async fn read_body_limited(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, LimitedBodyError> {
    let declared = response.content_length();
    if declared.is_some_and(|length| length > limit as u64) {
        return Err(LimitedBodyError::TooLarge);
    }
    // A declared length is at most `limit` here, so it sizes the buffer without trusting the
    // server beyond the limit; an answer shorter than declared fails in transport.
    let capacity = declared.and_then(|length| usize::try_from(length).ok());
    let mut body = Vec::with_capacity(capacity.unwrap_or_default());
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(LimitedBodyError::Transport)?
    {
        if body.len() + chunk.len() > limit {
            return Err(LimitedBodyError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// The User-Agent the file-reading clients send: this crate and its version.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
pub(crate) const USER_AGENT: &str = concat!("rustrade-data/", env!("CARGO_PKG_VERSION"));

/// Why [`get_file`] returned no file.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
#[derive(Debug)]
pub(crate) enum FileError {
    /// The request failed in transport, or the body was cut off midway.
    Transport(reqwest::Error),
    /// A redirect, which is not followed: a moved file is a change to how it is published.
    Redirect {
        status: u16,
        /// Where it pointed, if it said.
        location: Option<String>,
    },
    /// Any other status that is not a success, with the answer's content type and its body read
    /// up to [`MAX_ERROR_BODY_DOWNLOAD_BYTES`].
    Status {
        status: reqwest::StatusCode,
        content_type: String,
        body: String,
    },
    /// A success whose answer is a page (an error or verification page), not the file: its
    /// content type is HTML, or its body opens like markup (`content_type` is then `text/html`).
    Page { content_type: String },
    /// A success body longer than the limit.
    TooLarge,
}

/// The whole body of a successful `GET` of `url`: a CSV or JSON file, read up to `limit` bytes.
///
/// Classifies every other answer as a [`FileError`] for the caller to map onto its own error type:
/// what a status means (a missing file, a refusal) differs by provider.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
pub(crate) async fn get_file(
    http: &reqwest::Client,
    url: &str,
    limit: usize,
) -> Result<Vec<u8>, FileError> {
    use reqwest::header;
    let response = http.get(url).send().await.map_err(FileError::Transport)?;
    let status = response.status();
    if status.is_redirection() {
        let location = response
            .headers()
            .get(header::LOCATION)
            .and_then(|location| location.to_str().ok())
            .map(str::to_owned);
        return Err(FileError::Redirect {
            status: status.as_u16(),
            location,
        });
    }
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    if !status.is_success() {
        let body = read_body_capped(response, MAX_ERROR_BODY_DOWNLOAD_BYTES)
            .await
            .unwrap_or_default();
        return Err(FileError::Status {
            status,
            content_type,
            body,
        });
    }
    if is_html(&content_type) {
        return Err(FileError::Page { content_type });
    }
    let body = read_body_limited(response, limit)
        .await
        .map_err(|e| match e {
            LimitedBodyError::TooLarge => FileError::TooLarge,
            LimitedBodyError::Transport(e) => FileError::Transport(e),
        })?;
    if starts_like_markup(&body) {
        return Err(FileError::Page {
            content_type: "text/html".to_owned(),
        });
    }
    Ok(body)
}

/// Whether a content type is an HTML page.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
pub(crate) fn is_html(content_type: &str) -> bool {
    let media_type = content_type.split(';').next().unwrap_or_default().trim();
    media_type.eq_ignore_ascii_case("text/html")
        || media_type.eq_ignore_ascii_case("application/xhtml+xml")
}

/// Whether `body` opens with `<` after any byte-order mark and white space: a page, not CSV or
/// JSON.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
pub(crate) fn starts_like_markup(body: &[u8]) -> bool {
    let body = body.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(body);
    body.iter()
        .find(|byte| !byte.is_ascii_whitespace())
        .is_some_and(|byte| *byte == b'<')
}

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
#[allow(clippy::unwrap_used, clippy::expect_used)] // Tests should panic on unexpected values.
mod tests {
    use super::*;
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

    #[cfg(any(feature = "us-treasury", feature = "cboe"))]
    #[test]
    fn pages_are_told_apart_by_type_or_by_their_first_byte() {
        assert!(is_html("text/html; charset=utf-8"));
        assert!(is_html("TEXT/HTML"));
        assert!(is_html("application/xhtml+xml"));
        assert!(!is_html("text/csv"));
        assert!(!is_html("application/json"));
        assert!(!is_html(""));
        assert!(starts_like_markup(b"\xEF\xBB\xBF \n<!doctype html>"));
        assert!(starts_like_markup(b"<html>"));
        assert!(!starts_like_markup(b"Date,1 Mo\n"));
        assert!(!starts_like_markup(b"\xEF\xBB\xBFDate"));
        assert!(!starts_like_markup(b"  {\"a\":1}"));
        assert!(!starts_like_markup(b""));
    }

    #[cfg(any(feature = "us-treasury", feature = "cboe"))]
    async fn read_limited(body: &'static str, limit: usize) -> Result<Vec<u8>, LimitedBodyError> {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&server)
            .await;
        let response = reqwest::Client::new()
            .get(server.uri())
            .send()
            .await
            .unwrap();
        read_body_limited(response, limit).await
    }

    #[cfg(any(feature = "us-treasury", feature = "cboe"))]
    #[tokio::test]
    async fn a_payload_at_the_limit_is_read_whole_and_one_byte_over_is_refused() {
        assert_eq!(read_limited("0123456789", 10).await.unwrap(), b"0123456789");
        assert!(matches!(
            read_limited("0123456789", 9).await,
            Err(LimitedBodyError::TooLarge)
        ));
        assert_eq!(read_limited("", 0).await.unwrap(), b"");
    }

    /// Serve `body` as one chunk of a chunked response, which declares no length, so the limit
    /// is checked while reading rather than up front. `wiremock` always sends a length.
    #[cfg(any(feature = "us-treasury", feature = "cboe"))]
    async fn read_limited_undeclared(
        body: &'static str,
        limit: usize,
    ) -> Result<Vec<u8>, LimitedBodyError> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0_u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = socket.read(&mut buf).await.unwrap();
                assert_ne!(read, 0, "the client closed before sending its request");
                request.extend_from_slice(&buf[..read]);
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let response = reqwest::get(format!("http://{address}/")).await.unwrap();
        assert_eq!(response.content_length(), None);
        let result = read_body_limited(response, limit).await;
        server.await.unwrap();
        result
    }

    #[cfg(any(feature = "us-treasury", feature = "cboe"))]
    #[tokio::test]
    async fn an_undeclared_length_is_limited_while_reading() {
        assert_eq!(
            read_limited_undeclared("0123456789", 10).await.unwrap(),
            b"0123456789"
        );
        assert!(matches!(
            read_limited_undeclared("0123456789", 9).await,
            Err(LimitedBodyError::TooLarge)
        ));
    }
}
