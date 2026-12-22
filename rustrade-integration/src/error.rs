use crate::subscription::{SubscriptionId, display_subscription_ids};
use prost::DecodeError;
use reqwest::Error;
use std::time::Duration;
use thiserror::Error;

/// All socket IO related errors generated in `rustrade-integration`.
///
/// A variant that holds another error returns it from [`source()`](std::error::Error::source) and
/// leaves it out of its own message. To print the error with its causes in one message, use
/// [`message_with_causes`](Self::message_with_causes): some errors held here, such as a WebSocket
/// error, print their own cause as well as returning it, and it shows such a cause once.
///
/// `#[non_exhaustive]`: new failure kinds are added as variants, so a `match` needs a wildcard arm.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum SocketError {
    #[error("Sink error")]
    Sink,

    #[error("Deserialising JSON error for payload: {payload}")]
    Deserialise {
        #[source]
        error: serde_json::Error,
        payload: String,
    },

    #[error("Deserialising JSON error for binary payload: {payload:?}")]
    DeserialiseBinary {
        #[source]
        error: serde_json::Error,
        payload: Vec<u8>,
    },

    #[error("Deserialising protobuf error for binary payload: {payload:?}")]
    DeserialiseProtobuf {
        #[source]
        error: DecodeError,
        payload: Vec<u8>,
    },

    #[error("Serialising JSON error")]
    Serialise(#[source] serde_json::Error),

    #[error("SerDe Query String serialisation error")]
    QueryParams(#[from] serde_qs::Error),

    #[error("SerDe url encoding serialisation error")]
    UrlEncoded(#[from] serde_urlencoded::ser::Error),

    #[error("error parsing Url")]
    UrlParse(#[from] url::ParseError),

    #[error("error subscribing to resources over the socket: {0}")]
    Subscribe(String),

    /// Subscription validation ended before every subscription in a batch was acknowledged.
    ///
    /// `unacknowledged` holds the subscriptions that received no acknowledgement, sorted. They are
    /// candidates, not proof of rejection: a venue that closes the connection on one bad
    /// subscription also leaves those sent after it unanswered. When the venue's acknowledgements
    /// cannot be matched to subscriptions, it holds the whole batch.
    #[error(
        "subscriptions not acknowledged ({reason}): {}",
        display_subscription_ids(unacknowledged)
    )]
    Unacknowledged {
        reason: String,
        unacknowledged: Vec<SubscriptionId>,
    },

    #[error("ExchangeStream terminated with closing frame: {0}")]
    Terminated(String),

    #[error("{entity} does not support: {item}")]
    Unsupported { entity: String, item: String },

    /// Its `source()` is the box: downcast it to `Box<tungstenite::Error>`.
    #[error("WebSocket error")]
    WebSocket(#[source] Box<tokio_tungstenite::tungstenite::Error>),

    /// Establishing a WebSocket connection (the TCP connect, the TLS handshake and the HTTP
    /// upgrade together) did not complete within `timeout`, so the attempt was abandoned.
    #[error("WebSocket connection not established within {timeout:?}")]
    ConnectTimeout { timeout: Duration },

    /// The venue refused the connection because the credentials, account or address already hold
    /// as many connections as it allows.
    ///
    /// `message` is the venue's own words, with what usually causes it added. A retry succeeds
    /// only once the other connection closes, so this is not a transient failure.
    #[error("connection limit reached: {0}")]
    ConnectionLimit(String),

    #[error("HTTP error")]
    Http(#[source] reqwest::Error),

    #[error("HTTP request timed out")]
    HttpTimeout(#[source] reqwest::Error),

    /// REST http response error
    #[error("HTTP response (status={0}) error: {1}")]
    HttpResponse(reqwest::StatusCode, String),

    #[error("consumed unidentifiable message: {0}")]
    Unidentifiable(SubscriptionId),

    #[error("consumed error message from execution: {0}")]
    Exchange(String),
}

impl SocketError {
    /// This error's message with its causes, for a log line or an error type that keeps only text.
    ///
    /// As the free function [`message_with_causes`], except that a payload that could not be
    /// deserialised comes last, after the reason, since it can be long. A failed request's causes
    /// include its URL, query string and all.
    pub fn message_with_causes(&self) -> String {
        match self {
            Self::Deserialise { error, payload } => format!(
                "Deserialising JSON error: {} for payload: {payload}",
                message_with_causes(error)
            ),
            Self::DeserialiseBinary { error, payload } => format!(
                "Deserialising JSON error: {} for binary payload: {payload:?}",
                message_with_causes(error)
            ),
            Self::DeserialiseProtobuf { error, payload } => format!(
                "Deserialising protobuf error: {} for binary payload: {payload:?}",
                message_with_causes(error)
            ),
            other => message_with_causes(other),
        }
    }
}

/// `error`'s message followed by each of its causes' messages, joined by `": "`, for an error
/// flattened into a message.
///
/// Some errors, such as a `reqwest::Error`, leave their cause (a timeout, a refused connection, a
/// TLS failure) out of their own message, so that message alone does not say why a request failed.
/// Others end with it, and a cause the message already ends with is not repeated.
///
/// A `reqwest::Error`'s message includes the request's URL. If the URL carries a credential, remove
/// it first ([`reqwest::Error::without_url`]).
pub fn message_with_causes(error: &(dyn std::error::Error + 'static)) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let text = error.to_string();
        if !message.ends_with(&text) {
            message.push_str(": ");
            message.push_str(&text);
        }
        cause = error.source();
    }
    message
}

impl From<reqwest::Error> for SocketError {
    fn from(error: Error) -> Self {
        match error {
            error if error.is_timeout() => SocketError::HttpTimeout(error),
            error => SocketError::Http(error),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: a panic is the failure report
mod tests {
    use super::*;
    use std::{error::Error as StdError, io, net::Ipv4Addr};
    use tokio_tungstenite::tungstenite;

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

    #[test]
    fn a_cause_the_message_already_ends_with_is_not_repeated_and_the_next_still_follows() {
        let error = chained(
            "IO error: broken",
            Some(chained("broken", Some(chained("why", None)))),
        );

        assert_eq!(message_with_causes(&error), "IO error: broken: why");
    }

    fn json_error() -> serde_json::Error {
        serde_json::from_str::<u64>("x").unwrap_err()
    }

    fn protobuf_error() -> DecodeError {
        // A length-delimited field that ends before its length.
        <String as prost::Message>::decode([0x0a, 0x05].as_slice()).unwrap_err()
    }

    /// Assert that `error`'s source is a `T` whose text its own message leaves out, and return that
    /// text.
    #[track_caller]
    fn source_text<T: StdError + 'static>(error: &SocketError) -> String {
        let source = error.source().unwrap();
        assert!(source.is::<T>(), "{source:?}");
        let text = source.to_string();
        assert!(!error.to_string().contains(&text), "{error} repeats {text}");
        text
    }

    #[test]
    fn a_payload_that_does_not_deserialise_has_its_error_as_source_and_comes_last_in_one_message() {
        let error = SocketError::Deserialise {
            error: json_error(),
            payload: "x".to_owned(),
        };
        let cause = source_text::<serde_json::Error>(&error);
        assert_eq!(
            error.message_with_causes(),
            format!("Deserialising JSON error: {cause} for payload: x")
        );

        let error = SocketError::DeserialiseBinary {
            error: json_error(),
            payload: vec![120],
        };
        let cause = source_text::<serde_json::Error>(&error);
        assert_eq!(
            error.message_with_causes(),
            format!("Deserialising JSON error: {cause} for binary payload: [120]")
        );

        let error = SocketError::DeserialiseProtobuf {
            error: protobuf_error(),
            payload: vec![10, 5],
        };
        let cause = source_text::<DecodeError>(&error);
        assert_eq!(
            error.message_with_causes(),
            format!("Deserialising protobuf error: {cause} for binary payload: [10, 5]")
        );
    }

    #[test]
    fn a_wrapped_error_is_the_source_and_follows_the_message() {
        let error = SocketError::Serialise(json_error());
        let cause = source_text::<serde_json::Error>(&error);
        assert_eq!(
            error.message_with_causes(),
            format!("Serialising JSON error: {cause}")
        );

        let error = SocketError::from(url::Url::parse("no scheme").unwrap_err());
        let cause = source_text::<url::ParseError>(&error);
        assert_eq!(
            error.message_with_causes(),
            format!("error parsing Url: {cause}")
        );

        let error = SocketError::from(serde_urlencoded::to_string(1).unwrap_err());
        let cause = source_text::<serde_urlencoded::ser::Error>(&error);
        assert_eq!(
            error.message_with_causes(),
            format!("SerDe url encoding serialisation error: {cause}")
        );

        let error = SocketError::from(serde_qs::from_str::<u64>("a=1").unwrap_err());
        let cause = source_text::<serde_qs::Error>(&error);
        assert_eq!(
            error.message_with_causes(),
            format!("SerDe Query String serialisation error: {cause}")
        );
    }

    #[test]
    fn a_websocket_error_is_the_source_and_its_own_cause_is_not_repeated() {
        let error = SocketError::WebSocket(Box::new(tungstenite::Error::Io(io::Error::other(
            "tcp connect error: refused",
        ))));

        source_text::<Box<tungstenite::Error>>(&error);
        assert_eq!(
            error.message_with_causes(),
            "WebSocket error: IO error: tcp connect error: refused"
        );
    }

    #[tokio::test]
    async fn a_failed_request_is_the_source_and_its_causes_follow() {
        let refused = {
            let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            listener.local_addr().unwrap()
        };
        let refusal = std::net::TcpStream::connect(refused).unwrap_err();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = client.get(format!("http://{refused}/"));
        let error = SocketError::from(request.send().await.unwrap_err());

        assert!(matches!(error, SocketError::Http(_)), "{error:?}");
        source_text::<reqwest::Error>(&error);
        let message = error.message_with_causes();
        assert!(message.starts_with("HTTP error: "), "{message}");
        assert!(message.ends_with(&refusal.to_string()), "{message}");

        // Connections are made, by the listener's backlog, and never answered.
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let request = client
            .get(format!("http://{}/", listener.local_addr().unwrap()))
            .timeout(Duration::from_millis(50));
        let error = SocketError::from(request.send().await.unwrap_err());

        assert!(matches!(error, SocketError::HttpTimeout(_)), "{error:?}");
        source_text::<reqwest::Error>(&error);
        let message = error.message_with_causes();
        assert!(message.starts_with("HTTP request timed out: "), "{message}");
    }
}
