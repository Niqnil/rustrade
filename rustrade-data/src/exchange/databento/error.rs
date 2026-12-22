//! Error types and conversions for Databento integration.

use crate::error::DataError;
use databento::dbn::{self, ErrorCode, ErrorMsg, ErrorRec};
use serde::{Deserialize, Serialize};
use std::error::Error as StdError;
use std::fmt;

/// Categorized Databento error for programmatic handling.
///
/// Enables callers to implement proper retry logic:
/// - [`Authentication`](DatabentoErrorKind::Authentication): Don't retry, fix credentials
/// - [`RateLimit`](DatabentoErrorKind::RateLimit): Retry with exponential backoff
/// - [`Network`](DatabentoErrorKind::Network): Retry with backoff
/// - [`Decode`](DatabentoErrorKind::Decode): Don't retry the same data. A stream or iterator whose
///   decoder could not read a record ends after the error. Two others go on after it: a record that
///   was read but could not be converted to a candle, and one of another type in a local DBN file
/// - [`Api`](DatabentoErrorKind::Api): Check message for details
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DatabentoErrorKind {
    /// API key missing, malformed, invalid, or expired.
    Authentication,
    /// Request throttled due to rate limits, or too many live connections open at once.
    RateLimit,
    /// Connection or network-level failure, including a historical download cut off part way, and
    /// a live gateway that did not finish authenticating in time or closed the connection without
    /// answering, which says nothing about the API key. Also a live gateway that closed the
    /// connection while streaming, or reported an internal error of its own, and a failure on the
    /// historical API's side (a 5xx status), such as an overload or an outage.
    Network,
    /// Failed to decode DBN record or response, or a local DBN file whose contents are damaged or
    /// cut short.
    Decode,
    /// Other API error (check message for details), including a valid API key without permission for
    /// the request (a 403 status). Also covers a request refused before it is
    /// sent because a parameter cannot be expressed in the API's format (the error's context names
    /// the parameter), a local DBN file the operating system could not open or read, and a live
    /// gateway's report that it refused a subscription, could not resolve a symbol or skipped
    /// records.
    Api,
}

impl fmt::Display for DatabentoErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Authentication => write!(f, "authentication"),
            Self::RateLimit => write!(f, "rate limit"),
            Self::Network => write!(f, "network"),
            Self::Decode => write!(f, "decode"),
            Self::Api => write!(f, "API"),
        }
    }
}

/// Internal error wrapper that preserves the source error chain.
#[derive(Debug)]
pub(crate) struct DatabentoError {
    pub(crate) kind: DatabentoErrorKind,
    context: &'static str,
    source: Box<dyn StdError + Send + Sync + 'static>,
}

impl DatabentoError {
    pub(crate) fn new(
        context: &'static str,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        let kind = classify_error(&source);
        Self {
            kind,
            context,
            source: Box::new(source),
        }
    }
}

impl fmt::Display for DatabentoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Databento {}: {}", self.context, self.source)
    }
}

impl StdError for DatabentoError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.source.as_ref())
    }
}

impl From<DatabentoError> for DataError {
    fn from(err: DatabentoError) -> Self {
        DataError::Databento {
            kind: err.kind,
            context: err.context.to_string(),
            message: err.source.to_string(),
        }
    }
}

/// Classify an error from a Databento connection into a [`DatabentoErrorKind`]: by its type where
/// that settles the kind, else by words in its message.
///
/// Every I/O error counts as [`Network`](DatabentoErrorKind::Network), so an error from a local file
/// goes through [`file_error`] instead.
fn classify_error(err: &(dyn StdError + 'static)) -> DatabentoErrorKind {
    match err.downcast_ref::<databento::Error>() {
        Some(
            databento::Error::Io(_)
            | databento::Error::ConnectTimeout(_)
            // Its message says "authentication", which below means a rejected key.
            | databento::Error::AuthTimeout(_)
            | databento::Error::HeartbeatTimeout(_),
        ) => return DatabentoErrorKind::Network,
        // The gateway closed the connection instead of answering: it never judged the key.
        Some(databento::Error::Auth(reason)) if reason.is_empty() => {
            return DatabentoErrorKind::Network;
        }
        Some(databento::Error::BadArgument { param_name, .. }) => {
            return match *param_name {
                "key" => DatabentoErrorKind::Authentication,
                _ => DatabentoErrorKind::Api,
            };
        }
        // An HTTP client that could not be built sent nothing. Any other is a request, or the
        // reading of its response, that failed.
        Some(databento::Error::Http(error)) if !error.is_builder() => {
            return DatabentoErrorKind::Network;
        }
        Some(databento::Error::Http(_)) => return DatabentoErrorKind::Api,
        Some(databento::Error::Api(error)) => return api_error_kind(error),
        Some(
            databento::Error::Dbn(_) | databento::Error::Json(_) | databento::Error::Utf8(_),
        ) => return DatabentoErrorKind::Decode,
        _ => {}
    }
    // The historical client's decoder reads straight from the HTTP response.
    match err.downcast_ref::<dbn::Error>() {
        Some(dbn::Error::Io { .. }) => return DatabentoErrorKind::Network,
        Some(_) => return DatabentoErrorKind::Decode,
        None => {}
    }

    classify_message(err.to_string())
}

/// Classify the historical API's answer by its status, not by its message, which quotes the request
/// and links to the docs.
fn api_error_kind(error: &databento::error::ApiError) -> DatabentoErrorKind {
    match error.status_code.as_u16() {
        401 => DatabentoErrorKind::Authentication,
        // The key is valid but has no permission for the request.
        403 => DatabentoErrorKind::Api,
        408 | 500..=599 => DatabentoErrorKind::Network,
        429 => DatabentoErrorKind::RateLimit,
        // A key the API cannot read is a 400 whose case says so, e.g.
        // `auth_invalid_username_in_basic_auth`.
        _ if error
            .case
            .as_deref()
            .is_some_and(|case| case.starts_with("auth_")) =>
        {
            DatabentoErrorKind::Authentication
        }
        _ => DatabentoErrorKind::Api,
    }
}

/// Classify an error that has no type to settle its kind, by words in its message.
fn classify_message(mut msg: String) -> DatabentoErrorKind {
    msg.make_ascii_lowercase();

    if msg.contains("api key")
        || msg.contains("apikey")
        || msg.contains("unauthorized")
        || msg.contains("authentication")
        || msg.contains("invalid key")
        || msg.contains("expired")
    {
        return DatabentoErrorKind::Authentication;
    }

    if msg.contains("rate limit") || msg.contains("too many requests") || msg.contains("throttl") {
        return DatabentoErrorKind::RateLimit;
    }

    if msg.contains("connect")
        || msg.contains("timeout")
        || msg.contains("network")
        || msg.contains("dns")
        || msg.contains("socket")
        || msg.contains("unexpected end of file")
        // The gateway closed the connection before the login began.
        || msg.contains("no cram challenge")
    {
        return DatabentoErrorKind::Network;
    }

    if msg.contains("decode") || msg.contains("parse") || msg.contains("invalid record") {
        return DatabentoErrorKind::Decode;
    }

    DatabentoErrorKind::Api
}

/// Extension trait for adding context to databento errors. Crate-internal
/// to avoid shadowing similarly-named methods on traits like `anyhow::Context`.
pub(crate) trait DatabentoResultExt<T> {
    fn with_context(self, ctx: &'static str) -> Result<T, DatabentoError>;
}

impl<T, E: StdError + Send + Sync + 'static> DatabentoResultExt<T> for Result<T, E> {
    fn with_context(self, ctx: &'static str) -> Result<T, DatabentoError> {
        self.map_err(|e| DatabentoError::new(ctx, e))
    }
}

/// The error for a local DBN file that could not be opened or decoded.
///
/// An error the operating system reported (no such file, permission denied) is
/// [`Api`](DatabentoErrorKind::Api), the kind for "check the message". Any other means the file's
/// contents are damaged or its header is cut short, the decompressor's own I/O errors included, and
/// is [`Decode`](DatabentoErrorKind::Decode).
pub(crate) fn file_error(context: &'static str, err: dbn::Error) -> DataError {
    let kind = match &err {
        dbn::Error::Io { source, .. } if source.raw_os_error().is_some() => DatabentoErrorKind::Api,
        _ => DatabentoErrorKind::Decode,
    };
    DataError::Databento {
        kind,
        context: context.to_owned(),
        message: err.to_string(),
    }
}

/// The error for a local DBN file that ends part way through `part`.
pub(crate) fn cut_short_error(context: &'static str, part: &str) -> DataError {
    DataError::Databento {
        kind: DatabentoErrorKind::Decode,
        context: context.to_owned(),
        message: format!("the file is cut short: it ends part way through {part}"),
    }
}

/// The error for a record in which the live gateway reports one.
pub(crate) fn gateway_error(error: &ErrorMsg) -> DataError {
    let text = error
        .err()
        .unwrap_or("the gateway's message is not valid UTF-8");
    // A code this version of `dbn` does not know reads as none.
    let code = error.code().unwrap_or(ErrorCode::Unset);
    let kind = match code {
        ErrorCode::AuthFailed | ErrorCode::ApiKeyDeactivated => DatabentoErrorKind::Authentication,
        ErrorCode::ConnectionLimitExceeded => DatabentoErrorKind::RateLimit,
        ErrorCode::InternalError => DatabentoErrorKind::Network,
        ErrorCode::Unset => classify_message(text.to_owned()),
        // The subscription was refused, or records were skipped or are no longer kept.
        _ => DatabentoErrorKind::Api,
    };
    DataError::Databento {
        kind,
        context: format!("gateway error {}", error.raw_code()),
        message: text.to_owned(),
    }
}

/// The error for a live gateway that closed the connection while streaming.
pub(crate) fn connection_closed_error() -> DataError {
    DataError::Databento {
        kind: DatabentoErrorKind::Network,
        context: "receiving record".to_owned(),
        message: "the gateway closed the connection".to_owned(),
    }
}

/// Create a decode error from a message (for use in iterator/stream contexts).
pub(crate) fn decode_error(message: impl Into<String>) -> DataError {
    DataError::Databento {
        kind: DatabentoErrorKind::Decode,
        context: "decoding DBN record".to_string(),
        message: message.into(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
mod tests {
    use super::*;
    use std::io;
    use time::Duration;

    /// The kind a caller sees, through the conversions the clients use.
    fn reported_kind(err: impl StdError + Send + Sync + 'static) -> DatabentoErrorKind {
        let err = Err::<(), _>(err).with_context("building live client");
        match DataError::from(err.unwrap_err()) {
            DataError::Databento { kind, .. } => kind,
            other => panic!("expected DataError::Databento, got {other:?}"),
        }
    }

    #[test]
    fn a_gateway_error_gets_the_kind_of_its_code() {
        use DatabentoErrorKind::{Api, Authentication, Network, RateLimit};
        // Words that would make it another kind, were the message read.
        let message = "connection throttled: expired api key";
        for (code, expected) in [
            (ErrorCode::AuthFailed, Authentication),
            (ErrorCode::ApiKeyDeactivated, Authentication),
            (ErrorCode::ConnectionLimitExceeded, RateLimit),
            (ErrorCode::InternalError, Network),
            (ErrorCode::SymbolResolutionFailed, Api),
            (ErrorCode::InvalidSubscription, Api),
            (ErrorCode::SkippedRecordsAfterSlowReading, Api),
            (ErrorCode::ReplayDataAgedOut, Api),
        ] {
            let error = gateway_error(&ErrorMsg::new(0, Some(code), message, true));
            assert_eq!(
                error,
                DataError::Databento {
                    kind: expected,
                    context: format!("gateway error {}", code as u8),
                    message: message.to_owned(),
                }
            );
        }
    }

    #[test]
    fn a_gateway_error_with_no_code_gets_its_kind_from_its_message() {
        let error = gateway_error(&ErrorMsg::new(0, None, "Too many requests", true));
        assert!(
            matches!(
                &error,
                DataError::Databento {
                    kind: DatabentoErrorKind::RateLimit,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_timed_out_authentication_is_a_network_error() {
        let err = databento::Error::AuthTimeout(Duration::seconds(30));
        assert_eq!(reported_kind(err), DatabentoErrorKind::Network);
    }

    #[test]
    fn a_timed_out_connect_is_a_network_error() {
        let err = databento::Error::ConnectTimeout(Duration::seconds(10));
        assert_eq!(reported_kind(err), DatabentoErrorKind::Network);
    }

    #[test]
    fn an_io_error_is_a_network_error_whatever_its_message() {
        for kind in [
            io::ErrorKind::BrokenPipe,
            io::ErrorKind::HostUnreachable,
            io::ErrorKind::ConnectionReset,
        ] {
            let err = databento::Error::Io(kind.into());
            assert_eq!(reported_kind(err), DatabentoErrorKind::Network, "{kind:?}");
        }
        let lookup = io::Error::other("failed to lookup address information");
        assert_eq!(
            reported_kind(databento::Error::Io(lookup)),
            DatabentoErrorKind::Network
        );
    }

    #[test]
    fn a_missed_heartbeat_is_a_network_error() {
        let err = databento::Error::HeartbeatTimeout(Duration::seconds(40));
        assert_eq!(reported_kind(err), DatabentoErrorKind::Network);
    }

    #[test]
    fn a_record_that_does_not_decode_is_a_decode_error() {
        // Words that would otherwise make it a network or authentication error.
        let message = "connection to expired authentication record";
        assert_eq!(
            reported_kind(databento::Error::Dbn(dbn::Error::decode(message))),
            DatabentoErrorKind::Decode
        );
        assert_eq!(
            reported_kind(dbn::Error::decode(message)),
            DatabentoErrorKind::Decode
        );
    }

    #[test]
    fn a_download_cut_off_is_a_network_error() {
        let cut_off = io::Error::other("error decoding response body");
        let err = dbn::Error::io(cut_off, "decoding record reference");
        assert_eq!(reported_kind(err), DatabentoErrorKind::Network);
    }

    #[test]
    fn a_rejected_key_stays_an_authentication_error() {
        let err = databento::Error::Auth("User authentication failed".to_owned());
        assert_eq!(reported_kind(err), DatabentoErrorKind::Authentication);
    }

    /// An answer with `status` and `case`, whose message would make it another kind, were it read.
    fn api_error(status: u16, case: Option<&str>) -> databento::Error {
        databento::Error::Api(databento::error::ApiError {
            request_id: None,
            status_code: reqwest::StatusCode::from_u16(status).unwrap(),
            case: case.map(str::to_owned),
            message: "could not decode".to_owned(),
            docs_url: None,
            payload: None,
        })
    }

    #[test]
    fn an_api_error_gets_the_kind_of_its_status() {
        use DatabentoErrorKind::{Api, Authentication, Network, RateLimit};
        for (status, case, expected) in [
            (400, None, Api),
            (400, Some("validation_failed"), Api),
            (
                400,
                Some("auth_invalid_username_in_basic_auth"),
                Authentication,
            ),
            (401, None, Authentication),
            (403, None, Api),
            (403, Some("auth_insufficient_permissions"), Api),
            (408, None, Network),
            (422, Some("dataset_not_found"), Api),
            (429, None, RateLimit),
            (500, None, Network),
            (503, None, Network),
            (599, None, Network),
        ] {
            let kind = reported_kind(api_error(status, case));
            assert_eq!(kind, expected, "{status} {case:?}");
        }
    }

    #[test]
    fn a_malformed_key_is_an_authentication_error_and_another_bad_argument_is_not() {
        let key = databento::HistoricalClient::builder()
            .key("too-short")
            .err()
            .unwrap();
        assert_eq!(reported_kind(key), DatabentoErrorKind::Authentication);

        let other = databento::Error::BadArgument {
            param_name: "symbols",
            desc: "expired connection".to_owned(),
        };
        assert_eq!(reported_kind(other), DatabentoErrorKind::Api);
    }

    /// A server that reads the request and closes the connection without answering.
    #[tokio::test]
    async fn a_connection_closed_before_the_response_is_a_network_error() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0; 1024]).await.unwrap();
        });

        let error = reqwest::Client::new().get(url).send().await.unwrap_err();
        server.await.unwrap();

        assert_eq!(
            reported_kind(databento::Error::Http(error)),
            DatabentoErrorKind::Network
        );
    }

    #[test]
    fn an_http_client_that_cannot_be_built_is_not_a_network_error() {
        let error = reqwest::Client::builder()
            .user_agent("line\nbreak")
            .build()
            .unwrap_err();
        assert!(error.is_builder());
        assert_eq!(
            reported_kind(databento::Error::Http(error)),
            DatabentoErrorKind::Api
        );
    }

    #[test]
    fn a_response_that_is_not_the_json_expected_is_a_decode_error() {
        let error = serde_json::from_str::<u8>("connection").unwrap_err();
        assert_eq!(
            reported_kind(databento::Error::Json(error)),
            DatabentoErrorKind::Decode
        );
    }
}
