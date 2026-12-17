//! Errors from the Federal Reserve integration.

use crate::exchange::http::truncate_str;

/// Byte cap on text carried in an error (a message, a page's text), so a long page cannot flood a
/// log line.
pub(crate) const MESSAGE_BYTES: usize = 512;

/// A failed Federal Reserve request.
///
/// The client does not retry. [`Self::is_transient`] marks the errors a retry may cure, and the
/// caller decides whether and when to retry.
///
/// `#[non_exhaustive]`: variants may be added without a major-version bump.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum FederalReserveError {
    /// A page does not read as the reader expects: a marker of its template is missing, or a
    /// meeting's dates, kind, statement link or release time is written in a way the reader does
    /// not know. The Board changed the page; not transient. An answer that is not the page at all,
    /// such as an interstitial served with status 200, reads this way too.
    #[error("the Federal Reserve's page {url} changed: {message}")]
    PageChanged {
        /// The page's URL.
        url: String,
        /// What did not read, quoting the page's text.
        message: String,
    },

    /// A page answered 404: a year with no page of past meetings, or a statement link that no
    /// longer leads anywhere. Not transient.
    #[error("{url} is not found")]
    NotFound {
        /// The URL asked for.
        url: String,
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
    #[error("Federal Reserve website error (HTTP {status}): {message}")]
    Api {
        /// The HTTP status.
        status: u16,
        /// The answer's body, capped, or the redirect's target.
        message: String,
    },

    /// The request failed in transport (connection, timeout, or a response cut off midway).
    /// Transient.
    #[error("Federal Reserve HTTP error: {message}")]
    Http {
        /// The transport error.
        message: String,
    },

    /// The caller's arguments were rejected before any request was sent, or the HTTP client
    /// could not be built (its TLS backend failed to start). Not transient.
    #[error("invalid Federal Reserve request: {message}")]
    InvalidInput {
        /// What was wrong with them.
        message: String,
    },
}

impl FederalReserveError {
    /// Whether retrying the same request later may succeed: a transport failure, or an error
    /// status of 429, 500, 502, 503 or 504.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Http { .. } => true,
            Self::Api { status, .. } => matches!(status, 429 | 500 | 502..=504),
            Self::PageChanged { .. }
            | Self::NotFound { .. }
            | Self::TooLarge { .. }
            | Self::InvalidInput { .. } => false,
        }
    }

    /// A [`Self::PageChanged`], its message capped at [`MESSAGE_BYTES`]: it can quote the page.
    pub(crate) fn page_changed(url: &str, message: impl AsRef<str>) -> Self {
        Self::PageChanged {
            url: url.to_owned(),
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
            FederalReserveError::Http {
                message: String::new()
            }
            .is_transient()
        );
        for status in [429, 500, 502, 503, 504] {
            let error = FederalReserveError::Api {
                status,
                message: String::new(),
            };
            assert!(error.is_transient(), "{status}");
        }
        for status in [301, 403, 404, 501] {
            let error = FederalReserveError::Api {
                status,
                message: String::new(),
            };
            assert!(!error.is_transient(), "{status}");
        }
        let lasting = [
            FederalReserveError::page_changed("u", "x"),
            FederalReserveError::NotFound { url: String::new() },
            FederalReserveError::TooLarge {
                url: String::new(),
                limit: 1,
            },
            FederalReserveError::invalid_input("x"),
        ];
        for error in lasting {
            assert!(!error.is_transient(), "{error:?}");
        }
    }

    #[test]
    fn a_page_changed_message_is_capped() {
        let FederalReserveError::PageChanged { message, .. } =
            FederalReserveError::page_changed("u", "x".repeat(4 * MESSAGE_BYTES))
        else {
            unreachable!("page_changed builds PageChanged");
        };
        assert!(message.len() <= MESSAGE_BYTES + 4, "{}", message.len());
    }
}
