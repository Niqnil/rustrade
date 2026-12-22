//! Error type for the Binance historical klines REST client.
//!
//! The library surfaces these errors **without** automatic retry or reconnection. Before each page
//! the client waits on its request-weight pool (see
//! [`BinanceHistoricalClient`](crate::exchange::binance::historical::BinanceHistoricalClient#rate-limits)),
//! and a refusal ends the stream: the consumer decides when to resume (see
//! [`BinanceDataError::RateLimited`] for the resume contract).
//!
//! It is deliberately a **dedicated** type rather than a new variant on the
//! shared [`DataError`](crate::error::DataError) — that shared enum derives
//! `Eq`/`Ord`/`Hash`/`Serialize`,
//! and a `retry_after: Duration` payload would not fit cleanly. Keeping the
//! Binance REST error local mirrors the Massive client exactly.

use rustrade_integration::protocol::network::UnsupportedNetworkOption;
use std::time::Duration;

/// Errors returned by the Binance historical klines REST client.
///
/// The kline endpoints are public and unauthenticated, so there is no auth or
/// environment-variable variant (contrast the `massive` feature's `MassiveError`,
/// which carries both). WebSocket disconnects are handled by the live path's
/// `Connector`, not here.
#[derive(Debug, Clone, PartialEq)]
pub enum BinanceDataError {
    /// Rate limited: Binance refused a page with HTTP `429`, or with `403` (its web application
    /// firewall limit, or a CDN blocking the client), or the client's request-weight pool holds a
    /// cooldown longer than it sleeps through, so the page was not sent. `retry_after` is the time
    /// left on the pool's cooldown, which covers the wait Binance sent (10 s when a `429` or
    /// `403` sent none).
    ///
    /// A `403` that comes back on every resume, after waiting `retry_after` in full, is most
    /// likely a block (a CDN refusing the client's network or region) rather than a limit: the
    /// caller should stop resuming then, and read the response body the client logs at `warn`.
    ///
    /// # Contract
    ///
    /// The historical `Stream` **yields this error and ends**; it does not retry. Wait
    /// `retry_after`, then **resume** losslessly by re-invoking `fetch_candles` with `start`
    /// advanced to `last_close_time + 1ms` (the next candle's open). The `[start, end]` range is
    /// `close_time`-inclusive, so resuming exactly at the last `close_time` would re-yield that
    /// final candle; the `+1ms` step skips it without leaving a gap (pagination keys off
    /// `open_time`, and `open ≡ close − interval`).
    RateLimited { retry_after: Duration },

    /// IP-banned: Binance refused a page with HTTP `418`, which it sends to an IP that kept
    /// sending after a `429`. A ban lasts from 2 minutes to 3 days, and grows with each repeat.
    /// `retry_after` is the time left on the pool's cooldown, which covers the wait Binance sent
    /// (2 minutes when it sent none).
    ///
    /// The stream yields this error and ends, as for
    /// [`RateLimited`](Self::RateLimited), and resumes the same way. Every request sent from the
    /// IP before the ban ends lengthens it, so wait out `retry_after` in full.
    IpBanned { retry_after: Duration },

    /// API returned a non-success, non-rate-limit response (e.g. `400 Invalid
    /// symbol`, `400 Invalid interval`).
    Api { status: u16, message: String },

    /// Network or HTTP client error (DNS, TLS, timeout, connection reset).
    Http { message: String },

    /// Response body could not be deserialised into the expected kline shape.
    Deserialize { message: String, payload: String },

    /// Client-side input validation failed before any request was made
    /// (e.g. empty symbol, or a candle whose `close_time` overflows the
    /// representable `Timestamp` range).
    InvalidInput { message: String },

    /// The network options and an HTTP client supplied with
    /// [`with_client`](crate::exchange::binance::historical::BinanceHistoricalClient::with_client)
    /// were both set: the options cannot reach the supplied client, and a client built for them
    /// would drop it. Refused when the client is set up, before any request.
    Network(UnsupportedNetworkOption),
}

impl std::fmt::Display for BinanceDataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BinanceDataError::RateLimited { retry_after } => {
                write!(f, "Binance rate limited (retry after {retry_after:?})")
            }
            BinanceDataError::IpBanned { retry_after } => {
                write!(f, "Binance IP banned (retry after {retry_after:?})")
            }
            BinanceDataError::Api { status, message } => {
                write!(f, "Binance API error ({}): {}", status, message)
            }
            BinanceDataError::Http { message } => {
                write!(f, "Binance HTTP error: {}", message)
            }
            BinanceDataError::Deserialize { message, payload } => {
                let boundary = payload.floor_char_boundary(100);
                let truncated = &payload[..boundary];
                let ellipsis = if boundary < payload.len() { "..." } else { "" };
                write!(
                    f,
                    "Binance deserialize error: {} (payload: {truncated}{ellipsis})",
                    message
                )
            }
            BinanceDataError::InvalidInput { message } => {
                write!(f, "Binance invalid input: {}", message)
            }
            BinanceDataError::Network(refused) => write!(f, "Binance network options: {refused}"),
        }
    }
}

impl std::error::Error for BinanceDataError {}

impl From<UnsupportedNetworkOption> for BinanceDataError {
    fn from(refused: UnsupportedNetworkOption) -> Self {
        BinanceDataError::Network(refused)
    }
}

impl From<reqwest::Error> for BinanceDataError {
    fn from(err: reqwest::Error) -> Self {
        BinanceDataError::Http {
            message: rustrade_integration::error::message_with_causes(&err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_displays_its_kind_and_wait() {
        let wait = Duration::from_secs(120);
        assert_eq!(
            BinanceDataError::IpBanned { retry_after: wait }.to_string(),
            "Binance IP banned (retry after 120s)"
        );
        assert_eq!(
            BinanceDataError::RateLimited { retry_after: wait }.to_string(),
            "Binance rate limited (retry after 120s)"
        );
    }
}
