//! Fetching a whole file (CSV or JSON) or web page for the clients that read them: the body read up
//! to a limit, and every other answer classified for the caller to map onto its own error type.

use super::{MAX_ERROR_BODY_DOWNLOAD_BYTES, read_body_capped};

/// Why [`read_body_limited`] returned no body.
#[derive(Debug)]
enum LimitedBodyError {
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
async fn read_body_limited(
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

/// The User-Agent the file- and page-reading clients send: this crate and its version.
pub(crate) const USER_AGENT: &str = concat!("rustrade-data/", env!("CARGO_PKG_VERSION"));

/// Why a file or page was not returned.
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
        #[cfg_attr(
            not(feature = "cboe"),
            expect(
                dead_code,
                reason = "only the Cboe client reads it, to tell a refusal page from a missing file"
            )
        )]
        content_type: String,
        body: String,
    },
    /// A success whose answer is a page (an error or verification page), not the file: its
    /// content type is HTML, or its body opens like markup (`content_type` is then `text/html`).
    /// Only [`get_file`] answers it.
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
    get(http, url, limit, Expect::File).await
}

/// The whole body of a successful `GET` of `url`: a web page, read up to `limit` bytes.
///
/// As `get_file`, except that an HTML answer is what is asked for, so it is never a
/// [`FileError::Page`].
#[cfg(feature = "federal-reserve")]
pub(crate) async fn get_page(
    http: &reqwest::Client,
    url: &str,
    limit: usize,
) -> Result<Vec<u8>, FileError> {
    get(http, url, limit, Expect::Page).await
}

/// What a request asks for, which decides whether an HTML answer is the one wanted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// A file: an HTML answer is a [`FileError::Page`].
    File,
    /// A web page.
    #[cfg_attr(
        not(feature = "federal-reserve"),
        expect(dead_code, reason = "only the Federal Reserve client asks for a page")
    )]
    Page,
}

/// The body of a successful `GET` of `url`, read up to `limit` bytes, as `expect` asks.
async fn get(
    http: &reqwest::Client,
    url: &str,
    limit: usize,
    expect: Expect,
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
    if expect == Expect::File && is_html(&content_type) {
        return Err(FileError::Page { content_type });
    }
    let body = read_body_limited(response, limit)
        .await
        .map_err(|e| match e {
            LimitedBodyError::TooLarge => FileError::TooLarge,
            LimitedBodyError::Transport(e) => FileError::Transport(e),
        })?;
    if expect == Expect::File && starts_like_markup(&body) {
        return Err(FileError::Page {
            content_type: "text/html".to_owned(),
        });
    }
    Ok(body)
}

/// Whether a content type is an HTML page.
pub(crate) fn is_html(content_type: &str) -> bool {
    let media_type = content_type.split(';').next().unwrap_or_default().trim();
    media_type.eq_ignore_ascii_case("text/html")
        || media_type.eq_ignore_ascii_case("application/xhtml+xml")
}

/// Whether `body` opens with `<` after any byte-order mark and white space: a page, not CSV or
/// JSON.
pub(crate) fn starts_like_markup(body: &[u8]) -> bool {
    let body = body.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(body);
    body.iter()
        .find(|byte| !byte.is_ascii_whitespace())
        .is_some_and(|byte| *byte == b'<')
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Tests should panic on unexpected values.
mod tests {
    use super::*;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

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
