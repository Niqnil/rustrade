//! Errors from the Cboe integration.

use crate::exchange::http::truncate_str;

/// Byte cap on text carried in an error (a message, a column header), so a long page or cell
/// cannot flood a log line.
pub(crate) const MESSAGE_BYTES: usize = 512;

/// A failed Cboe request.
///
/// The client does not retry. [`Self::is_transient`] marks the errors a retry may cure, and the
/// caller decides whether and when to retry.
///
/// `#[non_exhaustive]`: variants may be added without a major-version bump.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CboeError {
    /// No file at that address: Cboe's file server answered 404, or 403 with its XML
    /// `AccessDenied` body, which it gives for a file it does not have. For
    /// [`vx_daily`](super::CboeClient::vx_daily), no contract expiring that day has a file (or
    /// not yet); for [`index_history`](super::CboeClient::index_history), Cboe publishes no
    /// history for that symbol. Not transient: the file does not appear on a retry, though it
    /// may later.
    #[error("Cboe has no file at {url}")]
    NotFound {
        /// The URL asked for.
        url: String,
    },

    /// Cboe answered 403 with an HTML page: a refusal by its website's bot screen, not a
    /// missing file. Not transient: retrying at once is refused the same way.
    #[error("Cboe refused {url} with a 403 page")]
    Blocked {
        /// The URL asked for.
        url: String,
    },

    /// A file's header lacks a column the client reads (`column` names it). Cboe changed the
    /// file's format; not transient.
    #[error("Cboe's {url} has no {column:?} column")]
    HeaderChanged {
        /// The file's URL.
        url: String,
        /// The column missing.
        column: String,
    },

    /// A file could not be read: a row with the wrong number of cells, a date, price or count
    /// that does not read, an unknown contract kind, or one contract listed twice with
    /// different values. Not transient.
    #[error("Cboe's {url} could not be read{}: {message}", line.map(|line| format!(" at line {line}")).unwrap_or_default())]
    Decode {
        /// The file's URL.
        url: String,
        /// The line in the file, where one applies.
        line: Option<u64>,
        /// What could not be read.
        message: String,
    },

    /// An answer that is not the file asked for: an HTML page where CSV was expected. Not
    /// transient.
    #[error("{url} answered {content_type}, not the file")]
    UnexpectedContent {
        /// The URL asked for.
        url: String,
        /// The answer's content type, or `"text/html"` for an HTML body under another type.
        content_type: String,
    },

    /// An answer longer than the client reads. Not transient.
    #[error("{url} is larger than {limit} bytes")]
    TooLarge {
        /// The URL asked for.
        url: String,
        /// The limit in bytes.
        limit: usize,
    },

    /// Any other error status, or a redirect (the client does not follow them; the message
    /// names where it pointed). The server errors 500, 502, 503 and 504, and 429, are transient.
    #[error("Cboe API error (HTTP {status}): {message}")]
    Api {
        /// The HTTP status.
        status: u16,
        /// The answer's body, capped, or the redirect's target.
        message: String,
    },

    /// The request failed in transport (connection, timeout, or a response cut off midway).
    /// Transient.
    #[error("Cboe HTTP error: {message}")]
    Http {
        /// The transport error.
        message: String,
    },

    /// The caller's arguments were rejected before any request was sent, or the HTTP client
    /// could not be built (its TLS backend failed to start). Not transient.
    #[error("invalid Cboe request: {message}")]
    InvalidInput {
        /// What was wrong with them.
        message: String,
    },
}

impl CboeError {
    /// Whether retrying the same request later may succeed: a transport failure, or an error
    /// status of 429, 500, 502, 503 or 504.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Http { .. } => true,
            Self::Api { status, .. } => matches!(status, 429 | 500 | 502..=504),
            Self::NotFound { .. }
            | Self::Blocked { .. }
            | Self::HeaderChanged { .. }
            | Self::Decode { .. }
            | Self::UnexpectedContent { .. }
            | Self::TooLarge { .. }
            | Self::InvalidInput { .. } => false,
        }
    }

    /// A [`Self::HeaderChanged`], its column capped at [`MESSAGE_BYTES`].
    pub(crate) fn header_changed(url: &str, column: &str) -> Self {
        Self::HeaderChanged {
            url: url.to_owned(),
            column: truncate_str(column, MESSAGE_BYTES),
        }
    }

    /// A [`Self::Decode`], its message capped at [`MESSAGE_BYTES`]: it can quote a cell, and a
    /// cell can be as long as the file.
    pub(crate) fn decode(url: &str, line: Option<u64>, message: impl AsRef<str>) -> Self {
        Self::Decode {
            url: url.to_owned(),
            line,
            message: truncate_str(message.as_ref(), MESSAGE_BYTES),
        }
    }

    pub(crate) fn invalid_input(message: impl Into<String>) -> Self {
        Self::InvalidInput {
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_transport_failures_and_server_or_rate_statuses_are_transient() {
        assert!(
            CboeError::Http {
                message: String::new()
            }
            .is_transient()
        );
        for status in [429, 500, 502, 503, 504] {
            let error = CboeError::Api {
                status,
                message: String::new(),
            };
            assert!(error.is_transient(), "{status}");
        }
        for status in [301, 403, 404, 501] {
            let error = CboeError::Api {
                status,
                message: String::new(),
            };
            assert!(!error.is_transient(), "{status}");
        }
        let lasting = [
            CboeError::NotFound { url: String::new() },
            CboeError::Blocked { url: String::new() },
            CboeError::header_changed("u", "Settle"),
            CboeError::decode("u", None, "x"),
            CboeError::UnexpectedContent {
                url: String::new(),
                content_type: String::new(),
            },
            CboeError::TooLarge {
                url: String::new(),
                limit: 1,
            },
            CboeError::invalid_input("x"),
        ];
        for error in lasting {
            assert!(!error.is_transient(), "{error:?}");
        }
    }

    #[test]
    fn a_decode_error_names_its_line_when_it_has_one() {
        let error = CboeError::decode("u.csv", Some(7), "bad settle");
        assert_eq!(
            error.to_string(),
            "Cboe's u.csv could not be read at line 7: bad settle"
        );
        let error = CboeError::decode("u.csv", None, "not CSV");
        assert_eq!(error.to_string(), "Cboe's u.csv could not be read: not CSV");
    }

    #[test]
    fn text_from_a_file_is_capped_in_an_error() {
        let long = "9".repeat(MESSAGE_BYTES * 4);
        let CboeError::Decode { message, .. } = CboeError::decode("u", None, &long) else {
            unreachable!()
        };
        assert_eq!(message.len(), MESSAGE_BYTES);
        let CboeError::HeaderChanged { column, .. } = CboeError::header_changed("u", &long) else {
            unreachable!()
        };
        assert_eq!(column.len(), MESSAGE_BYTES);
    }
}
