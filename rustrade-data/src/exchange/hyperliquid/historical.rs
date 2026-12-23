//! Historical data fetcher for Hyperliquid.
//!
//! Provides one-shot historical candle data via `HyperliquidHistoricalData::fetch_candles()`.
//! This is a separate utility API, not part of the WebSocket streaming connector.
//!
//! # Example
//!
//! ```ignore
//! use rustrade_data::exchange::hyperliquid::{
//!     Network,
//!     historical::{HyperliquidHistoricalData, HistoricalRequest},
//! };
//! use rustrade_data::subscription::candle::CandleInterval;
//! use jiff::{SignedDuration, Timestamp};
//!
//! let client = HyperliquidHistoricalData::new(Network::Mainnet)?;
//!
//! let request = HistoricalRequest {
//!     coin: "BTC".to_string(),
//!     interval: CandleInterval::Hour1,
//!     start_time: Timestamp::now() - SignedDuration::from_hours(168),
//!     end_time: Timestamp::now(),
//! };
//!
//! let candles = client.fetch_candles(request).await?;
//! ```

use super::{Network, info};
use crate::{
    error::DataError,
    subscription::candle::{
        Candle, CandleInterval, IntervalStep, close_time_from_open, open_time_from_close,
    },
};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::error::message_with_causes;
use rustrade_integration::protocol::network::NetworkOptions;
use serde::Deserialize;
use serde_json::json;
use std::time::Duration;
use tracing::debug;

/// How long one candle request may take before it is abandoned. A response holds at most 5,000
/// candles, a few hundred kilobytes.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How many candles Hyperliquid serves at once of a coin and interval: the newest, counted in
/// candles rather than time. A minute with no trade has a candle too, so there are no gaps, and a
/// delisted coin's stay as old as they are. It may hold a few more for a while (up to about 250 of
/// `Min1`), but promises none. Seen on testnet, 2026-12-22.
const KEPT_CANDLES: u16 = 5_000;

/// An end after any candle, in milliseconds since the epoch (the year 2286), to ask for the newest
/// ones. The local clock would not do: one that is slow leaves the newest out, and fewer than
/// [`KEPT_CANDLES`] then come back for a coin that has them all.
const AFTER_EVERY_CANDLE_MS: u64 = 9_999_999_999_999;

/// Historical data fetcher for Hyperliquid, reading OHLCV candles from its info endpoint.
///
/// Not every [`CandleInterval`] variant is supported — Hyperliquid's
/// `candleSnapshot` API rejects some resolutions; see [`fetch_candles`] for the
/// per-interval availability contract.
///
/// [`fetch_candles`]: Self::fetch_candles
#[derive(Debug, Clone)]
pub struct HyperliquidHistoricalData {
    client: reqwest::Client,
    url: String,
}

impl HyperliquidHistoricalData {
    /// Create a new historical data client for `network`. Each request is abandoned after
    /// 30 seconds.
    ///
    /// # Errors
    ///
    /// [`DataError::Socket`] if the HTTP client cannot be built.
    pub fn new(network: Network) -> Result<Self, DataError> {
        Ok(Self {
            client: Self::build_http(&NetworkOptions::default())?,
            url: info::url(network).to_owned(),
        })
    }

    /// The same client making its connections as `options` says: from its local address, with
    /// its TLS configuration in place of the default, and bounded by its connect timeout. Every
    /// request goes through the one HTTP client this replaces, so the options hold on all of
    /// them. It follows the environment's proxy variables, so with one set Hyperliquid sees the
    /// proxy's address (see [`NetworkOptions`] § Proxies). The options replace any set before.
    /// Clones made before this call keep their own connections.
    ///
    /// # Errors
    ///
    /// [`DataError::Socket`] if the HTTP client cannot be built with them.
    pub fn with_network(self, options: NetworkOptions) -> Result<Self, DataError> {
        Ok(Self {
            client: Self::build_http(&options)?,
            ..self
        })
    }

    /// The HTTP client every request goes through, making its connections as `options` says.
    fn build_http(options: &NetworkOptions) -> Result<reqwest::Client, DataError> {
        info::client(REQUEST_TIMEOUT, options).map_err(|e| {
            DataError::Socket(format!(
                "Hyperliquid HTTP client: {}",
                message_with_causes(&e)
            ))
        })
    }

    /// Fetch historical candles for the given request.
    ///
    /// # Range contract
    ///
    /// Returns exactly the candles whose exclusive `close_time` falls within
    /// `[request.start_time, request.end_time]` (both inclusive) — matched on
    /// `close_time`, the field consumers receive (see
    /// [`Candle::close_time`](crate::subscription::candle::Candle)). Hyperliquid's
    /// API natively filters by the candle's open-time bucket, so this method
    /// widens the request by one interval and trims the result by `close_time` to
    /// honour the contract uniformly with the library's other historical fetches.
    ///
    /// # Arguments
    ///
    /// * `request` - Historical data request parameters
    ///
    /// # Returns
    ///
    /// Vector of candles in chronological order (oldest first).
    ///
    /// # Only the newest 5,000 candles can be relied on
    ///
    /// Hyperliquid can be relied on for the newest 5,000 candles of each interval, about 3.5 days
    /// of `Min1` and 208 days of `Hour1`. A range that lacks older ones is refused with
    /// [`DataError::HistoryNotAvailable`], whose `earliest` is a `start_time` that is served. It
    /// moves on by one interval with each new candle, so leave some room when asking again.
    ///
    /// Hyperliquid may still hold a few older candles, and sends them for a range that also ends
    /// early enough. Such a range succeeds when it is complete, but do not count on it: `earliest`
    /// can be one of those candles too, and a range that ends later then needs a later start.
    ///
    /// A coin with fewer than 5,000 candles has lost none, so a range starting before its first one
    /// succeeds with the candles there are. Hyperliquid does not say which of the two it is, so a
    /// range starting more than 2,500 intervals ago whose first candle is missing costs a second
    /// request, for the newest 5,000. A coin with exactly 5,000 candles cannot be told from one
    /// that has lost some, and is refused.
    ///
    /// # Errors
    ///
    /// Returns [`DataError::HistoryNotAvailable`] if the range needs older candles than Hyperliquid
    /// sent (see above).
    ///
    /// Returns [`DataError::UnsupportedInterval`] if the requested interval is not
    /// supported by Hyperliquid (any sub-minute interval, and `Hour6` — the shared [`CandleInterval`] is
    /// a venue-agnostic union, so this guard is required: the typed-path validator
    /// checks instrument kind only, not interval). Returns `DataError::Socket` if
    /// the request fails or takes over 30 seconds (the message carries the cause, such as a
    /// timeout or a refused connection), Hyperliquid refuses it (the message carries the status
    /// and what it sent), the response is not candles, or a candle's `close_time`
    /// cannot be computed (overflow).
    pub async fn fetch_candles(
        &self,
        request: HistoricalRequest,
    ) -> Result<Vec<Candle>, DataError> {
        // Hyperliquid does not offer 1-second or 6-hour candles. The shared
        // `CandleInterval` is the union across all venues, so reject the variants
        // Hyperliquid cannot serve before they reach the API (which would 400).
        ensure_hyperliquid_supports(request.interval)?;

        debug!(
            coin = %request.coin,
            interval = %request.interval.as_str(),
            start = %request.start_time,
            end = %request.end_time,
            "Fetching historical candles"
        );

        let step = request.interval.to_step();

        // Range contract: callers receive candles whose `close_time ∈ [start, end]`.
        // Hyperliquid filters by the candle's native open-time bucket
        // `[open, open + interval)`, NOT by our normalised `close_time`, so the
        // candle whose `close_time == start` (open == start − interval) would be
        // dropped. Widen the request lower bound by one interval to capture it,
        // then trim the result by `close_time` below.
        // `None` (underflow near DateTime::MIN_UTC) is not an error: the boundary
        // candle would have an unrepresentable open and so cannot exist, making the
        // un-widened bound already correct. See `open_time_from_close`.
        let request_start =
            open_time_from_close(request.start_time, step).unwrap_or(request.start_time);

        // No candle opens before 1970, so an earlier bound means the same as 1970.
        let since_1970 = |time: Timestamp| u64::try_from(time.as_millisecond()).unwrap_or(0);
        let start_ms = since_1970(request_start);
        let end_ms = since_1970(request.end_time);

        let response = self
            .candle_snapshot(&request.coin, request.interval, start_ms, end_ms)
            .await?;
        self.ensure_not_cut(&request, &response).await?;

        let mut candles = Vec::with_capacity(response.len());
        for snapshot_candle in response {
            let candle = snapshot_candle_to_candle(&snapshot_candle, request.interval)?;
            // Trim to the close_time range contract (the venue may return one
            // extra candle past either boundary due to open-bucket filtering).
            if candle.close_time >= request.start_time && candle.close_time <= request.end_time {
                candles.push(candle);
            }
        }

        debug!(coin = %request.coin, count = candles.len(), "Received historical candles");

        Ok(candles)
    }

    /// The candles of `coin` opening from `start_ms` to `end_ms`, oldest first, as Hyperliquid
    /// sends them: at most the newest [`KEPT_CANDLES`].
    async fn candle_snapshot(
        &self,
        coin: &str,
        interval: CandleInterval,
        start_ms: u64,
        end_ms: u64,
    ) -> Result<Vec<CandleSnapshot>, DataError> {
        let request = json!({
            "type": "candleSnapshot",
            "req": {
                "coin": coin,
                "interval": interval.as_str(),
                "startTime": start_ms,
                "endTime": end_ms,
            },
        });
        info::post(&self.client, &self.url, &request)
            .await
            .map_err(|e| {
                DataError::Socket(format!("Hyperliquid candles: {}", message_with_causes(&e)))
            })
    }

    /// Refuse a `response` that lacks the start of the range `request` asked for because
    /// Hyperliquid does not serve those candles, rather than because the coin has none that old.
    async fn ensure_not_cut(
        &self,
        request: &HistoricalRequest,
        response: &[CandleSnapshot],
    ) -> Result<(), DataError> {
        if has_start(response, request.start_time)? || is_recent(request, Timestamp::now()) {
            return Ok(());
        }

        let newest;
        let kept = if response.len() >= usize::from(KEPT_CANDLES) {
            response
        } else {
            newest = self
                .candle_snapshot(&request.coin, request.interval, 0, AFTER_EVERY_CANDLE_MS)
                .await?;
            &newest
        };
        let full = kept.len() >= usize::from(KEPT_CANDLES);
        let Some(oldest) = kept.first().filter(|_| full) else {
            return Ok(());
        };
        if has_start(kept, request.start_time)? {
            return Ok(());
        }
        Err(DataError::HistoryNotAvailable {
            exchange: ExchangeId::HyperliquidPerp,
            earliest: snapshot_candle_to_candle(oldest, request.interval)?.close_time,
        })
    }
}

/// Parameters for a historical candle request.
#[derive(Debug, Clone)]
pub struct HistoricalRequest {
    /// Asset symbol (e.g., "BTC", "ETH").
    pub coin: String,

    /// Candle interval/resolution.
    pub interval: CandleInterval,

    /// Start time for the data range (inclusive).
    pub start_time: Timestamp,

    /// End time for the data range (inclusive).
    pub end_time: Timestamp,
}

impl HistoricalRequest {
    /// Create a request for hourly candles over the last N days. Hyperliquid can be relied on for
    /// about 208 (see [`fetch_candles`](HyperliquidHistoricalData::fetch_candles)).
    ///
    /// # Panics
    /// If `days` reaches back past the earliest instant a [`Timestamp`] holds (about 7.3 million
    /// days before now).
    pub fn hourly(coin: impl Into<String>, days: i64) -> Self {
        let end_time = Timestamp::now();
        let start_time = end_time - SignedDuration::from_hours(days) * 24;
        Self {
            coin: coin.into(),
            interval: CandleInterval::Hour1,
            start_time,
            end_time,
        }
    }

    /// Create a request for daily candles over the last N days.
    ///
    /// # Panics
    /// If `days` reaches back past the earliest instant a [`Timestamp`] holds (about 7.3 million
    /// days before now).
    pub fn daily(coin: impl Into<String>, days: i64) -> Self {
        let end_time = Timestamp::now();
        let start_time = end_time - SignedDuration::from_hours(days) * 24;
        Self {
            coin: coin.into(),
            interval: CandleInterval::Day1,
            start_time,
            end_time,
        }
    }
}

/// Whether `candles`, oldest first, reach back to a range of close times starting at `start`: the
/// oldest opens before it, so no earlier candle closes in the range.
fn has_start(candles: &[CandleSnapshot], start: Timestamp) -> Result<bool, DataError> {
    match candles.first() {
        Some(oldest) => Ok(open_time(oldest)? < start),
        None => Ok(false),
    }
}

/// Whether `request` starts so recently that Hyperliquid must still keep all of its range: within
/// half the time that [`KEPT_CANDLES`] span, which leaves the other half for a wrong clock.
fn is_recent(request: &HistoricalRequest, now: Timestamp) -> bool {
    match request.interval.to_step() {
        IntervalStep::Fixed(interval) => {
            now.duration_since(request.start_time) < interval * i32::from(KEPT_CANDLES / 2)
        }
        // Two centuries of months.
        IntervalStep::Months(_) => true,
    }
}

/// Reject [`CandleInterval`] variants that Hyperliquid cannot serve.
///
/// The shared [`CandleInterval`] is the venue-agnostic union across all
/// exchanges, so each venue must guard the intervals it does not support before
/// they reach the API (Hyperliquid 400s on every sub-minute interval and on
/// `Hour6`). The typed-path
/// validator checks instrument kind only, never the interval, so this guard is
/// the sole gate.
///
/// The match is intentionally exhaustive (no `_` arm): adding a variant to
/// [`CandleInterval`] is a compile error here, forcing a conscious decision on
/// whether Hyperliquid supports it rather than silently passing it to the API.
fn ensure_hyperliquid_supports(interval: CandleInterval) -> Result<(), DataError> {
    match interval {
        CandleInterval::Sec1
        | CandleInterval::Sec5
        | CandleInterval::Sec15
        | CandleInterval::Sec30
        | CandleInterval::Hour6 => Err(DataError::UnsupportedInterval {
            // Hyperliquid's candleSnapshot menu starts at 1m — every sub-minute
            // resolution is unsupported, as is 6h — across the whole API (perp and
            // spot alike); this client is coin-keyed, not venue-keyed, so
            // `HyperliquidPerp` is a representative venue label.
            exchange: ExchangeId::HyperliquidPerp,
            interval,
        }),
        CandleInterval::Min1
        | CandleInterval::Min3
        | CandleInterval::Min5
        | CandleInterval::Min15
        | CandleInterval::Min30
        | CandleInterval::Hour1
        | CandleInterval::Hour2
        | CandleInterval::Hour4
        | CandleInterval::Hour8
        | CandleInterval::Hour12
        | CandleInterval::Day1
        | CandleInterval::Day3
        | CandleInterval::Week1
        | CandleInterval::Month1 => Ok(()),
    }
}

/// One candle of a `candleSnapshot` response, with the fields used. Hyperliquid sends prices and
/// volume as decimal strings.
#[derive(Debug, Deserialize)]
struct CandleSnapshot {
    /// Open time, in milliseconds since the epoch.
    #[serde(rename = "t")]
    time_open: i64,
    #[serde(rename = "o", with = "rust_decimal::serde::str")]
    open: Decimal,
    #[serde(rename = "h", with = "rust_decimal::serde::str")]
    high: Decimal,
    #[serde(rename = "l", with = "rust_decimal::serde::str")]
    low: Decimal,
    #[serde(rename = "c", with = "rust_decimal::serde::str")]
    close: Decimal,
    #[serde(rename = "v", with = "rust_decimal::serde::str")]
    volume: Decimal,
    #[serde(rename = "n")]
    num_trades: u64,
}

/// When `raw` opened.
fn open_time(raw: &CandleSnapshot) -> Result<Timestamp, DataError> {
    Timestamp::from_millisecond(raw.time_open).map_err(|_| {
        DataError::Socket(format!(
            "Hyperliquid open timestamp {} out of range",
            raw.time_open
        ))
    })
}

/// Convert one `candleSnapshot` candle to rustrade's `Candle`.
///
/// `close_time` is computed library-side as the exclusive end-of-period boundary
/// (`time_open + interval`) via the shared [`close_time_from_open`] helper — the
/// venue's raw `time_close` is **discarded** because Hyperliquid reports it as
/// `period-end − 1ms` (the inclusive-last-ms convention, verified against the live
/// `candleSnapshot` API), which does not satisfy the [`Candle`] contract.
fn snapshot_candle_to_candle(
    raw: &CandleSnapshot,
    interval: CandleInterval,
) -> Result<Candle, DataError> {
    let open_time = open_time(raw)?;
    let close_time = close_time_from_open(open_time, interval.to_step()).ok_or_else(|| {
        DataError::Socket(format!(
            "Hyperliquid candle close_time overflow: open={open_time}, interval={}",
            interval.as_str()
        ))
    })?;

    Ok(Candle {
        close_time,
        open: raw.open,
        high: raw.high,
        low: raw.low,
        close: raw.close,
        // Hyperliquid candles carry real consolidated volume and trade count.
        volume: Some(raw.volume),
        trade_count: Some(raw.num_trades),
        spread: None,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    /// The client sends Hyperliquid's `candleSnapshot` request, with the start widened by one
    /// interval, reads the response in its wire shape, and keeps the candles closing in range.
    #[tokio::test]
    async fn fetch_candles_sends_a_candle_snapshot_and_trims_by_close_time() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{body_json, method},
        };

        // 2024-01-01 01:00 to 03:00 UTC: candles closing at 01:00, 02:00 and 03:00.
        let start = Timestamp::from_millisecond(1_704_070_800_000).unwrap();
        let end = Timestamp::from_millisecond(1_704_078_000_000).unwrap();
        let candle = |open_ms: u64, close: &str| {
            json!({
                "t": open_ms, "T": open_ms + 3_599_999, "s": "BTC", "i": "1h",
                "o": "1.5", "c": close, "h": "2", "l": "1", "v": "10.25", "n": 7,
            })
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_json(json!({
                "type": "candleSnapshot",
                "req": {
                    "coin": "BTC",
                    "interval": "1h",
                    "startTime": 1_704_067_200_000_u64,
                    "endTime": 1_704_078_000_000_u64,
                },
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                candle(1_704_063_600_000, "1.1"),
                candle(1_704_067_200_000, "1.2"),
                candle(1_704_070_800_000, "1.3"),
                candle(1_704_074_400_000, "1.4"),
                candle(1_704_078_000_000, "1.5"),
            ])))
            .mount(&server)
            .await;
        let client = HyperliquidHistoricalData {
            url: server.uri(),
            ..HyperliquidHistoricalData::new(Network::Mainnet).unwrap()
        };

        let candles = client
            .fetch_candles(HistoricalRequest {
                coin: "BTC".to_owned(),
                interval: CandleInterval::Hour1,
                start_time: start,
                end_time: end,
            })
            .await
            .unwrap();

        let closes: Vec<_> = candles
            .iter()
            .map(|candle| (candle.close_time.as_millisecond(), candle.close.to_string()))
            .collect();
        assert_eq!(
            closes,
            [
                (1_704_070_800_000, "1.2".to_owned()),
                (1_704_074_400_000, "1.3".to_owned()),
                (1_704_078_000_000, "1.4".to_owned()),
            ]
        );
        let first = &candles[0];
        assert_eq!(
            (
                first.open,
                first.high,
                first.low,
                first.volume,
                first.trade_count
            ),
            (
                Decimal::new(15, 1),
                Decimal::from(2),
                Decimal::from(1),
                Some(Decimal::new(1025, 2)),
                Some(7)
            )
        );
    }

    const HOUR_MS: i64 = 3_600_000;
    /// 2024-01-01 00:00 UTC, the open of the oldest candle in the tests below.
    const OLDEST_OPEN_MS: i64 = 1_704_067_200_000;

    /// `count` hourly candles, the oldest opening at `first_open_ms`.
    fn hourly_candles(first_open_ms: i64, count: usize) -> serde_json::Value {
        (first_open_ms..)
            .step_by(3_600_000)
            .take(count)
            .map(
                |open| json!({"t": open, "o": "1", "c": "1", "h": "1", "l": "1", "v": "1", "n": 1}),
            )
            .collect()
    }

    /// The result of asking for the hours from `start_ms`, five of them, where Hyperliquid answers
    /// that range with `range` and, if asked for its newest candles, with `everything`. Fails if it
    /// is asked for those when `everything` is `None`, or not asked when it is `Some`, and if the
    /// request ends at a time a candle could open after.
    async fn fetch_from(
        start_ms: i64,
        range: serde_json::Value,
        everything: Option<serde_json::Value>,
    ) -> Result<Vec<Candle>, DataError> {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::body_partial_json};

        let server = MockServer::start().await;
        Mock::given(body_partial_json(json!({
            "req": {"startTime": 0, "endTime": 9_999_999_999_999_u64},
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(&everything))
        .expect(u64::from(everything.is_some()))
        .mount(&server)
        .await;
        Mock::given(body_partial_json(
            json!({"req": {"startTime": start_ms - HOUR_MS}}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(range))
        .expect(1)
        .mount(&server)
        .await;
        let client = HyperliquidHistoricalData {
            url: server.uri(),
            ..HyperliquidHistoricalData::new(Network::Mainnet).unwrap()
        };
        let result = client
            .fetch_candles(HistoricalRequest {
                coin: "BTC".to_owned(),
                interval: CandleInterval::Hour1,
                start_time: Timestamp::from_millisecond(start_ms).unwrap(),
                end_time: Timestamp::from_millisecond(start_ms + 4 * HOUR_MS).unwrap(),
            })
            .await;
        server.verify().await;
        result
    }

    /// The error for a range older than the oldest candle, which closes an hour after it opens.
    fn no_longer_kept() -> DataError {
        DataError::HistoryNotAvailable {
            exchange: ExchangeId::HyperliquidPerp,
            earliest: Timestamp::from_millisecond(OLDEST_OPEN_MS + HOUR_MS).unwrap(),
        }
    }

    #[tokio::test]
    async fn a_range_starting_before_the_oldest_candle_kept_is_refused() {
        let everything = || Some(hourly_candles(OLDEST_OPEN_MS, 5_000));
        // Reaching back past it by some hours, and by the one candle that closed as it opened.
        for (hours_before, received) in [(3, 1), (0, 4)] {
            let result = fetch_from(
                OLDEST_OPEN_MS - hours_before * HOUR_MS,
                hourly_candles(OLDEST_OPEN_MS, received),
                everything(),
            )
            .await;
            assert_eq!(result, Err(no_longer_kept()), "{hours_before} hours before");
        }

        // Wholly older: Hyperliquid sends nothing for it.
        let result = fetch_from(OLDEST_OPEN_MS - 100 * HOUR_MS, json!([]), everything()).await;
        assert_eq!(result, Err(no_longer_kept()));
    }

    #[tokio::test]
    async fn a_range_starting_at_the_earliest_time_named_succeeds() {
        let result = fetch_from(
            OLDEST_OPEN_MS + HOUR_MS,
            hourly_candles(OLDEST_OPEN_MS, 5),
            None,
        )
        .await;
        assert_eq!(result.unwrap().len(), 5);
    }

    #[tokio::test]
    async fn a_range_starting_before_a_young_coins_first_candle_succeeds() {
        let result = fetch_from(
            OLDEST_OPEN_MS - 2 * HOUR_MS,
            hourly_candles(OLDEST_OPEN_MS, 2),
            Some(hourly_candles(OLDEST_OPEN_MS, 4_999)),
        )
        .await;
        assert_eq!(result.unwrap().len(), 2);
    }

    /// A start before 1970 asks from 1970, rather than wrapping to a time far ahead.
    #[tokio::test]
    async fn a_range_from_before_1970_asks_from_1970() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::body_partial_json};

        let server = MockServer::start().await;
        Mock::given(body_partial_json(
            json!({"req": {"startTime": 0, "endTime": OLDEST_OPEN_MS + 2 * HOUR_MS}}),
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(hourly_candles(OLDEST_OPEN_MS, 5_000)),
        )
        .expect(1)
        .mount(&server)
        .await;
        let client = HyperliquidHistoricalData {
            url: server.uri(),
            ..HyperliquidHistoricalData::new(Network::Mainnet).unwrap()
        };

        let result = client
            .fetch_candles(HistoricalRequest {
                coin: "BTC".to_owned(),
                interval: CandleInterval::Hour1,
                start_time: Timestamp::UNIX_EPOCH,
                end_time: Timestamp::from_millisecond(OLDEST_OPEN_MS + 2 * HOUR_MS).unwrap(),
            })
            .await;

        assert_eq!(result, Err(no_longer_kept()));
    }

    /// A delisted coin's candles stay kept, so a range after its last is empty, not refused.
    #[tokio::test]
    async fn a_range_after_a_coins_last_candle_is_empty() {
        let result = fetch_from(
            OLDEST_OPEN_MS + 5_100 * HOUR_MS,
            json!([]),
            Some(hourly_candles(OLDEST_OPEN_MS, 5_000)),
        )
        .await;
        assert_eq!(result, Ok(Vec::new()));
    }

    #[tokio::test]
    async fn a_response_holding_all_that_is_kept_is_judged_without_a_second_request() {
        let result = fetch_from(
            OLDEST_OPEN_MS - 2 * HOUR_MS,
            hourly_candles(OLDEST_OPEN_MS, 5_000),
            None,
        )
        .await;
        assert_eq!(result, Err(no_longer_kept()));
    }

    /// Such as a poll for a candle that has not closed yet.
    #[tokio::test]
    async fn an_empty_answer_for_a_recent_range_costs_no_second_request() {
        let start = Timestamp::now() - SignedDuration::from_hours(1);
        let result = fetch_from(start.as_millisecond(), json!([]), None).await;
        assert_eq!(result, Ok(Vec::new()));
    }

    #[test]
    fn only_a_start_within_half_of_what_is_kept_is_recent() {
        let now = Timestamp::from_millisecond(OLDEST_OPEN_MS).unwrap();
        let recent = |interval, hours_ago| {
            let start_time = now - SignedDuration::from_hours(hours_ago);
            let request = HistoricalRequest {
                coin: "BTC".to_owned(),
                interval,
                start_time,
                end_time: now,
            };
            is_recent(&request, now)
        };
        assert!(recent(CandleInterval::Hour1, 2_499));
        assert!(!recent(CandleInterval::Hour1, 2_500));
        assert!(recent(CandleInterval::Day1, 2_500));
        assert!(recent(CandleInterval::Month1, 24 * 365 * 50));
    }

    /// A refused request is a `Socket` error carrying the status and what Hyperliquid sent, even
    /// when its body would read as a response.
    #[tokio::test]
    async fn a_refused_request_is_a_socket_error() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500).set_body_json(json!([])))
            .mount(&server)
            .await;
        let client = HyperliquidHistoricalData {
            url: server.uri(),
            ..HyperliquidHistoricalData::new(Network::Testnet).unwrap()
        };

        let error = client
            .fetch_candles(HistoricalRequest::hourly("BTC", 1))
            .await
            .unwrap_err();

        assert!(
            matches!(&error, DataError::Socket(message) if message == "Hyperliquid candles: HTTP 500: []"),
            "{error:?}"
        );
    }

    /// A candle whose price is not a decimal is an error naming the cause, not a candle.
    #[tokio::test]
    async fn a_malformed_candle_is_a_socket_error_naming_the_cause() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "t": 1_704_067_200_000_u64, "o": "not a price", "c": "1", "h": "1", "l": "1",
                "v": "1", "n": 1,
            }])))
            .mount(&server)
            .await;
        let client = HyperliquidHistoricalData {
            url: server.uri(),
            ..HyperliquidHistoricalData::new(Network::Mainnet).unwrap()
        };

        let error = client
            .fetch_candles(HistoricalRequest::hourly("BTC", 1))
            .await
            .unwrap_err();

        assert!(
            matches!(&error, DataError::Socket(message)
                if message.starts_with("Hyperliquid candles: unexpected response: ")),
            "{error:?}"
        );
    }

    /// A request that cannot reach Hyperliquid is an error saying why, which reqwest's own
    /// message leaves out.
    #[tokio::test]
    async fn a_failed_request_is_a_socket_error_naming_the_cause() {
        // A port nothing listens on: the connection is refused.
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let client = HyperliquidHistoricalData {
            url,
            ..HyperliquidHistoricalData::new(Network::Mainnet).unwrap()
        };

        let error = client
            .fetch_candles(HistoricalRequest::hourly("BTC", 1))
            .await
            .unwrap_err();

        assert!(
            matches!(&error, DataError::Socket(message)
                if message.starts_with("Hyperliquid candles: error sending request")
                    && message.to_lowercase().contains("connection refused")),
            "{error:?}"
        );
    }

    /// The options reach the client every request goes through, and setting them keeps the URL.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn requests_connect_from_the_network_options_local_address() {
        use crate::exchange::http::network_test::{LOOPBACK_2, from_loopback_2, peer_of};

        let peer = peer_of(|url| async move {
            let client = HyperliquidHistoricalData {
                url,
                ..HyperliquidHistoricalData::new(Network::Mainnet).unwrap()
            }
            .with_network(from_loopback_2())
            .unwrap();
            let _ = client
                .fetch_candles(HistoricalRequest::hourly("BTC", 1))
                .await;
        })
        .await;

        assert_eq!(peer, LOOPBACK_2);
    }

    #[test]
    fn each_network_reads_its_own_info_endpoint() {
        let url = |network| HyperliquidHistoricalData::new(network).unwrap().url;

        assert_eq!(url(Network::Mainnet), "https://api.hyperliquid.xyz/info");
        assert_eq!(
            url(Network::Testnet),
            "https://api.hyperliquid-testnet.xyz/info"
        );
    }

    #[test]
    fn ensure_hyperliquid_supports_rejects_sub_minute_and_hour6() {
        // Sub-minute resolutions and `Hour6` exist on the shared union but
        // Hyperliquid cannot serve them — the guard must reject them with a typed error.
        for interval in [
            CandleInterval::Sec1,
            CandleInterval::Sec5,
            CandleInterval::Sec15,
            CandleInterval::Sec30,
            CandleInterval::Hour6,
        ] {
            let err = ensure_hyperliquid_supports(interval).unwrap_err();
            assert!(
                matches!(err, DataError::UnsupportedInterval { interval: i, .. } if i == interval),
                "expected UnsupportedInterval for {interval}, got {err:?}"
            );
        }
    }

    #[test]
    fn ensure_hyperliquid_supports_accepts_the_rest() {
        // Every variant except the ones Hyperliquid cannot serve must be accepted.
        for interval in CandleInterval::ALL {
            let supported = !matches!(
                interval,
                CandleInterval::Sec1
                    | CandleInterval::Sec5
                    | CandleInterval::Sec15
                    | CandleInterval::Sec30
                    | CandleInterval::Hour6
            );
            assert_eq!(
                ensure_hyperliquid_supports(interval).is_ok(),
                supported,
                "interval {interval}"
            );
        }
    }

    #[test]
    fn test_historical_request_hourly_builder() {
        let request = HistoricalRequest::hourly("BTC", 7);
        assert_eq!(request.coin, "BTC");
        assert_eq!(request.interval, CandleInterval::Hour1);
        assert!(request.start_time < request.end_time);
    }

    #[test]
    fn test_historical_request_daily_builder() {
        let request = HistoricalRequest::daily("ETH", 30);
        assert_eq!(request.coin, "ETH");
        assert_eq!(request.interval, CandleInterval::Day1);
    }

    #[test]
    fn snapshot_candle_close_time_is_open_plus_the_interval() {
        use rust_decimal_macros::dec;

        // Hyperliquid reports the close (`T`) as `time_open + interval − 1ms` (the
        // inclusive-last-ms convention, verified against the live API). The library
        // does not read it and computes the exclusive boundary `time_open + interval`.
        // Here time_open = 2024-01-01 00:00:00 UTC.
        let snapshot = CandleSnapshot {
            time_open: 1_704_067_200_000, // 2024-01-01 00:00:00.000 UTC
            open: dec!(45000.5),
            high: dec!(45500.0),
            low: dec!(44800.0),
            close: dec!(45250.0),
            volume: dec!(1234.56),
            num_trades: 5000,
        };

        let candle = snapshot_candle_to_candle(&snapshot, CandleInterval::Hour1).unwrap();

        // Normalised boundary: exactly time_open + 1h, NOT the raw −1ms value.
        assert_eq!(candle.close_time.as_millisecond(), 1_704_070_800_000);
        assert_eq!(candle.open, dec!(45000.5));
        assert_eq!(candle.high, dec!(45500.0));
        assert_eq!(candle.low, dec!(44800.0));
        assert_eq!(candle.close, dec!(45250.0));
        assert_eq!(candle.volume, Some(dec!(1234.56)));
        assert_eq!(candle.trade_count, Some(5000));
    }

    #[test]
    fn snapshot_candle_monthly_close_is_a_calendar_boundary() {
        use rust_decimal_macros::dec;

        // A January monthly bar must close at Feb 1 00:00 UTC via calendar
        // arithmetic (Months(1)), not open + 30 days.
        let snapshot = CandleSnapshot {
            time_open: 1_704_067_200_000, // 2024-01-01 00:00:00 UTC
            open: dec!(45000.0),
            high: dec!(45000.0),
            low: dec!(45000.0),
            close: dec!(45000.0),
            volume: dec!(1.0),
            num_trades: 1,
        };

        let candle = snapshot_candle_to_candle(&snapshot, CandleInterval::Month1).unwrap();

        // 2024-02-01 00:00:00 UTC.
        assert_eq!(candle.close_time.as_millisecond(), 1_706_745_600_000);
    }
}
