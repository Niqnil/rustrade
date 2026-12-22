//! Error types and conversions for Databento integration.

use crate::error::DataError;
use databento::dbn;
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
///   decoder could not read a record does not move past it: drop it. A record that was read but could
///   not be converted to a candle is also this kind, and the stream goes on after it
/// - [`Api`](DatabentoErrorKind::Api): Check message for details
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DatabentoErrorKind {
    /// API key missing, invalid, or expired.
    Authentication,
    /// Request throttled due to rate limits.
    RateLimit,
    /// Connection or network-level failure, including a historical download cut off part way, and
    /// a live gateway that did not finish authenticating in time or closed the connection without
    /// answering, which says nothing about the API key.
    Network,
    /// Failed to decode DBN record or response, or a local DBN file whose contents are damaged or
    /// whose header is cut short. A file cut short after its header gives no error: see
    /// [`load_trades_from_dbn`](super::historical::load_trades_from_dbn).
    Decode,
    /// Other API error (check message for details). Also covers a request refused before it is
    /// sent because a parameter cannot be expressed in the API's format (the error's context names
    /// the parameter), and a local DBN file the operating system could not open or read.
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
        Some(databento::Error::Dbn(_)) => return DatabentoErrorKind::Decode,
        _ => {}
    }
    // The historical client's decoder reads straight from the HTTP response.
    match err.downcast_ref::<dbn::Error>() {
        Some(dbn::Error::Io { .. }) => return DatabentoErrorKind::Network,
        Some(_) => return DatabentoErrorKind::Decode,
        None => {}
    }

    let mut msg = err.to_string();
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
}
