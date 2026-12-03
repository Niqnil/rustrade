//! Errors from the US Treasury integration.

use crate::exchange::http::truncate_str;

/// Byte cap on text carried in an error (a message, a column header), so a long page or cell
/// cannot flood a log line.
pub(crate) const MESSAGE_BYTES: usize = 512;

/// A failed US Treasury request.
///
/// The client does not retry. [`Self::is_transient`] marks the errors a retry may cure, and the
/// caller decides whether and when to retry.
///
/// `#[non_exhaustive]`: variants may be added without a major-version bump.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum UsTreasuryError {
    /// Treasury's list of published files could not be used: it was not found or failed to
    /// decode, it lists no par yield curve archive, or no archive covers a year from 1990 to its
    /// latest published date. Treasury changed how it publishes the series; not transient.
    #[error("Treasury's list of published files changed: {message}")]
    ManifestChanged {
        /// What was wrong with it.
        message: String,
    },

    /// A file Treasury's list names answered 404: the list and the files disagree. Not
    /// transient.
    #[error("Treasury lists {url} but it is not found")]
    NotFound {
        /// The file's URL.
        url: String,
    },

    /// A file's header holds a column that is neither the date nor a tenor, a second column for
    /// one tenor, or no date column (`column` is then `"Date"`). Treasury changed the file's
    /// format; not transient.
    #[error("Treasury's {file} has an unexpected column {column:?}")]
    HeaderChanged {
        /// The file's name.
        file: String,
        /// The column's header.
        column: String,
    },

    /// A file could not be read: a row with the wrong number of cells, a date or yield that does
    /// not read, a date outside the file's years, or one date twice with different yields. Not
    /// transient.
    #[error("Treasury's {file} could not be read{}: {message}", line.map(|line| format!(" at line {line}")).unwrap_or_default())]
    Decode {
        /// The file's name.
        file: String,
        /// The line in the file, where one applies.
        line: Option<u64>,
        /// What could not be read.
        message: String,
    },

    /// An answer that is not the file asked for: an HTML page (an error or verification page)
    /// where CSV or JSON was expected. Not transient.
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

    /// An error status, or a redirect (the client does not follow them; the message names where
    /// it pointed). The server errors 500, 502, 503 and 504, and 429, are transient.
    #[error("Treasury API error (HTTP {status}): {message}")]
    Api {
        /// The HTTP status.
        status: u16,
        /// The answer's body, capped, or the redirect's target.
        message: String,
    },

    /// The request failed in transport (connection, timeout, or a response cut off midway).
    /// Transient.
    #[error("Treasury HTTP error: {message}")]
    Http {
        /// The transport error.
        message: String,
    },

    /// The caller's arguments were rejected before any request was sent, or the HTTP client
    /// could not be built (its TLS backend failed to start). Not transient.
    #[error("invalid Treasury request: {message}")]
    InvalidInput {
        /// What was wrong with them.
        message: String,
    },
}

impl UsTreasuryError {
    /// Whether retrying the same request later may succeed: a transport failure, or an error
    /// status of 429, 500, 502, 503 or 504.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Http { .. } => true,
            Self::Api { status, .. } => matches!(status, 429 | 500 | 502..=504),
            Self::ManifestChanged { .. }
            | Self::NotFound { .. }
            | Self::HeaderChanged { .. }
            | Self::Decode { .. }
            | Self::UnexpectedContent { .. }
            | Self::TooLarge { .. }
            | Self::InvalidInput { .. } => false,
        }
    }

    /// A [`Self::ManifestChanged`], its message capped at [`MESSAGE_BYTES`].
    pub(crate) fn manifest(message: impl AsRef<str>) -> Self {
        Self::ManifestChanged {
            message: truncate_str(message.as_ref(), MESSAGE_BYTES),
        }
    }

    /// A [`Self::HeaderChanged`], its column capped at [`MESSAGE_BYTES`].
    pub(crate) fn header_changed(file: &str, column: &str) -> Self {
        Self::HeaderChanged {
            file: file.to_owned(),
            column: truncate_str(column, MESSAGE_BYTES),
        }
    }

    /// A [`Self::Decode`], its message capped at [`MESSAGE_BYTES`]: it can quote a cell, and a
    /// cell can be as long as the file.
    pub(crate) fn decode(file: &str, line: Option<u64>, message: impl AsRef<str>) -> Self {
        Self::Decode {
            file: file.to_owned(),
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
            UsTreasuryError::Http {
                message: String::new()
            }
            .is_transient()
        );
        for status in [429, 500, 502, 503, 504] {
            let error = UsTreasuryError::Api {
                status,
                message: String::new(),
            };
            assert!(error.is_transient(), "{status}");
        }
        for status in [301, 403, 404, 501] {
            let error = UsTreasuryError::Api {
                status,
                message: String::new(),
            };
            assert!(!error.is_transient(), "{status}");
        }
        let lasting = [
            UsTreasuryError::manifest("x"),
            UsTreasuryError::NotFound { url: String::new() },
            UsTreasuryError::HeaderChanged {
                file: String::new(),
                column: String::new(),
            },
            UsTreasuryError::decode("f", None, "x"),
            UsTreasuryError::UnexpectedContent {
                url: String::new(),
                content_type: String::new(),
            },
            UsTreasuryError::TooLarge {
                url: String::new(),
                limit: 1,
            },
            UsTreasuryError::invalid_input("x"),
        ];
        for error in lasting {
            assert!(!error.is_transient(), "{error:?}");
        }
    }

    #[test]
    fn a_decode_error_names_its_line_when_it_has_one() {
        let error = UsTreasuryError::decode("f.csv", Some(7), "bad yield");
        assert_eq!(
            error.to_string(),
            "Treasury's f.csv could not be read at line 7: bad yield"
        );
        let error = UsTreasuryError::decode("f.csv", None, "not CSV");
        assert_eq!(
            error.to_string(),
            "Treasury's f.csv could not be read: not CSV"
        );
    }

    #[test]
    fn text_from_a_file_is_capped_in_an_error() {
        let long = "9".repeat(MESSAGE_BYTES * 4);
        let UsTreasuryError::Decode { message, .. } = UsTreasuryError::decode("f.csv", None, &long)
        else {
            unreachable!()
        };
        assert_eq!(message.len(), MESSAGE_BYTES);
        let UsTreasuryError::ManifestChanged { message } = UsTreasuryError::manifest(&long) else {
            unreachable!()
        };
        assert_eq!(message.len(), MESSAGE_BYTES);
        let UsTreasuryError::HeaderChanged { column, .. } =
            UsTreasuryError::header_changed("f.csv", &long)
        else {
            unreachable!()
        };
        assert_eq!(column.len(), MESSAGE_BYTES);
    }
}
