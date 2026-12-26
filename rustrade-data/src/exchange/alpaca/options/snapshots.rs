//! Option chain snapshots with Greeks.
//!
//! Implements `GET /v1beta1/options/snapshots` (named contracts) and
//! `GET /v1beta1/options/snapshots/{underlying_symbol}` (a whole chain).

use super::super::pagination::PaginationGuard;
use super::{AlpacaOptionsClient, AlpacaOptionsError};
use crate::subscription::greeks::OptionGreeks;
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::debug;

/// Maximum symbols per snapshot request (Alpaca API limit).
const MAX_SYMBOLS_PER_REQUEST: usize = 100;

/// Snapshots per page of a chain (the most Alpaca allows; its default is 100).
const CHAIN_PAGE_SIZE: &str = "1000";

/// Maximum pages a chain fetch or a single batch fetch will follow before failing with a terminal
/// `PaginationLimitExceeded` (a runaway backstop, not a business limit).
const MAX_PAGES: usize = 100;

/// Alpaca options data feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlpacaOptionFeed {
    /// Real-time OPRA feed (requires paid subscription).
    Opra,
    /// 15-minute delayed indicative feed (free).
    #[default]
    Indicative,
}

impl AlpacaOptionFeed {
    /// Wire value sent in `feed=` query strings and emitted by the `Serialize` impl.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Opra => "opra",
            Self::Indicative => "indicative",
        }
    }
}

/// Option quote data (bid/ask).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlpacaOptionQuote {
    /// Quote timestamp.
    #[serde(rename = "t")]
    pub timestamp: Timestamp,
    /// Ask exchange code.
    #[serde(rename = "ax")]
    pub ask_exchange: String,
    /// Ask price.
    #[serde(rename = "ap")]
    pub ask_price: Decimal,
    /// Ask size (number of contracts).
    #[serde(rename = "as")]
    pub ask_size: u32,
    /// Bid exchange code.
    #[serde(rename = "bx")]
    pub bid_exchange: String,
    /// Bid price.
    #[serde(rename = "bp")]
    pub bid_price: Decimal,
    /// Bid size (number of contracts).
    #[serde(rename = "bs")]
    pub bid_size: u32,
}

/// Option trade data.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlpacaOptionTrade {
    /// Trade timestamp.
    #[serde(rename = "t")]
    pub timestamp: Timestamp,
    /// Exchange code.
    #[serde(rename = "x")]
    pub exchange: String,
    /// Trade price.
    #[serde(rename = "p")]
    pub price: Decimal,
    /// Trade size (number of contracts).
    #[serde(rename = "s")]
    pub size: u32,
}

/// Greeks data from Alpaca API.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
struct AlpacaGreeks {
    #[serde(default)]
    delta: Option<f64>,
    #[serde(default)]
    gamma: Option<f64>,
    #[serde(default)]
    theta: Option<f64>,
    #[serde(default)]
    vega: Option<f64>,
    #[serde(default)]
    rho: Option<f64>,
}

impl From<AlpacaGreeks> for OptionGreeks {
    fn from(g: AlpacaGreeks) -> Self {
        Self {
            delta: g.delta,
            gamma: g.gamma,
            theta: g.theta,
            vega: g.vega,
            rho: g.rho,
            implied_volatility: None,
            theoretical_price: None,
            underlying_price: None,
        }
    }
}

/// Option snapshot with quote and Greeks.
///
/// Contains point-in-time market data for an option contract. Deserialises from Alpaca's own field
/// names (`latestQuote`) and from the ones it serialises to (`latest_quote`).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlpacaOptionSnapshot {
    /// OCC symbol (e.g., "AAPL240119C00150000").
    /// Note: This is populated from the HashMap key, not deserialized from JSON.
    #[serde(default)]
    pub symbol: String,
    /// Latest quote (bid/ask).
    #[serde(default, alias = "latestQuote")]
    pub latest_quote: Option<AlpacaOptionQuote>,
    /// Latest trade.
    #[serde(default, alias = "latestTrade")]
    pub latest_trade: Option<AlpacaOptionTrade>,
    /// Option Greeks.
    #[serde(default)]
    greeks: Option<AlpacaGreeks>,
    /// Implied volatility.
    #[serde(default, alias = "impliedVolatility")]
    pub implied_volatility: Option<f64>,
}

impl AlpacaOptionSnapshot {
    /// Get option Greeks in the standard format.
    ///
    /// Returns [`OptionGreeks`] with delta, gamma, theta, vega and rho populated from the
    /// Alpaca response. Implied volatility is stored separately in [`Self::implied_volatility`].
    pub fn greeks(&self) -> OptionGreeks {
        let mut greeks: OptionGreeks = self.greeks.unwrap_or_default().into();
        greeks.implied_volatility = self.implied_volatility;
        greeks
    }

    /// Check if this snapshot has any Greek data.
    pub fn has_greeks(&self) -> bool {
        self.greeks.is_some() || self.implied_volatility.is_some()
    }
}

/// API response wrapper for snapshots.
#[derive(Debug, Deserialize)]
struct SnapshotsResponse {
    snapshots: Option<HashMap<String, AlpacaOptionSnapshot>>,
    #[serde(default)]
    next_page_token: Option<String>,
}

impl AlpacaOptionsClient {
    /// Fetch option snapshots with Greeks for the given symbols.
    ///
    /// Automatically batches requests if more than 100 symbols are provided,
    /// and paginates through all results. Per-batch pagination is bounded: the fetch returns a
    /// terminal [`AlpacaOptionsError::PaginationLimitExceeded`] if a batch exceeds 100 pages,
    /// and [`AlpacaOptionsError::CyclicPagination`] if the server repeats a `page_token` — a
    /// silently truncated result would be indistinguishable from a genuinely small one, so
    /// incomplete pagination fails loudly instead.
    ///
    /// # Arguments
    ///
    /// * `symbols` - OCC symbols to fetch (e.g., ["AAPL240119C00150000"])
    /// * `feed` - Data feed to use (OPRA for real-time, Indicative for delayed)
    ///
    /// # Returns
    ///
    /// Vector of option snapshots with quote and Greeks data.
    ///
    /// # Errors
    ///
    /// Returns error on network failure, API error, invalid response, or out-of-bounds
    /// pagination (see above).
    ///
    /// # Note
    ///
    /// Greeks streaming is NOT available via WebSocket. This method provides
    /// point-in-time snapshot data only.
    pub async fn fetch_snapshots(
        &self,
        symbols: &[String],
        feed: AlpacaOptionFeed,
    ) -> Result<Vec<AlpacaOptionSnapshot>, AlpacaOptionsError> {
        if symbols.is_empty() {
            return Ok(Vec::new());
        }

        let mut all_snapshots = Vec::new();

        // Batch symbols into chunks of MAX_SYMBOLS_PER_REQUEST
        for chunk in symbols.chunks(MAX_SYMBOLS_PER_REQUEST) {
            let chunk_snapshots = self.fetch_snapshots_batch(chunk, feed).await?;
            all_snapshots.extend(chunk_snapshots);
        }

        Ok(all_snapshots)
    }

    /// Fetch snapshots for a single batch of symbols (max 100).
    async fn fetch_snapshots_batch(
        &self,
        symbols: &[String],
        feed: AlpacaOptionFeed,
    ) -> Result<Vec<AlpacaOptionSnapshot>, AlpacaOptionsError> {
        let url = format!("{}/v1beta1/options/snapshots", self.rest.data_base());
        let symbols = symbols.join(",");
        self.fetch_snapshot_pages(&url, &[("symbols", &symbols), ("feed", feed.as_str())])
            .await
    }

    /// Fetch every page of a snapshots endpoint, sending `params` with each request.
    async fn fetch_snapshot_pages(
        &self,
        url: &str,
        params: &[(&str, &str)],
    ) -> Result<Vec<AlpacaOptionSnapshot>, AlpacaOptionsError> {
        let mut all_snapshots = Vec::new();
        let mut page_token: Option<String> = None;
        let mut guard = PaginationGuard::new(MAX_PAGES);

        loop {
            guard.observe(page_token.as_deref())?;

            let mut request = self.rest.get(url).query(params);
            if let Some(token) = &page_token {
                request = request.query(&[("page_token", token)]);
            }

            let response: SnapshotsResponse = self.rest.request_with_retry(request).await?;

            if let Some(snapshots_map) = response.snapshots {
                let count = snapshots_map.len();
                all_snapshots.extend(snapshots_map.into_iter().map(|(symbol, mut snapshot)| {
                    snapshot.symbol = symbol;
                    snapshot
                }));

                debug!(
                    page = guard.pages(),
                    count,
                    total = all_snapshots.len(),
                    "fetched snapshots page"
                );
            }

            match response.next_page_token {
                Some(token) if !token.is_empty() => {
                    page_token = Some(token);
                }
                _ => break,
            }
        }

        Ok(all_snapshots)
    }

    /// Fetch snapshots for the whole option chain of an underlying symbol, every expiration
    /// included.
    ///
    /// Reads Alpaca's option chain endpoint, 1,000 snapshots a page. A large chain takes many
    /// requests (SPY's has over 12,000 contracts), which count against Alpaca's rate limit. For
    /// part of a chain, use [`fetch_contracts`](Self::fetch_contracts) with an expiration range,
    /// then [`fetch_snapshots`](Self::fetch_snapshots).
    ///
    /// # Arguments
    ///
    /// * `underlying` - Underlying symbol (e.g., "AAPL")
    /// * `feed` - Data feed to use
    ///
    /// # Returns
    ///
    /// Vector of the option snapshots Alpaca returns for the underlying, in no particular order.
    /// It can hold fewer contracts than [`fetch_contracts`](Self::fetch_contracts) lists for the
    /// same expirations.
    ///
    /// # Errors
    ///
    /// Returns error on network failure, API error, or invalid response. Alpaca answers an
    /// underlying it does not know with an API error, not an empty chain. Pagination is bounded as
    /// [`fetch_snapshots`](Self::fetch_snapshots) bounds a batch: over 100 pages is
    /// [`AlpacaOptionsError::PaginationLimitExceeded`], and a repeated `page_token` is
    /// [`AlpacaOptionsError::CyclicPagination`].
    pub async fn fetch_chain_snapshots(
        &self,
        underlying: &str,
        feed: AlpacaOptionFeed,
    ) -> Result<Vec<AlpacaOptionSnapshot>, AlpacaOptionsError> {
        let url = format!(
            "{}/v1beta1/options/snapshots/{}",
            self.rest.data_base(),
            urlencoding::encode(underlying)
        );
        self.fetch_snapshot_pages(&url, &[("feed", feed.as_str()), ("limit", CHAIN_PAGE_SIZE)])
            .await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn feed_as_str() {
        assert_eq!(AlpacaOptionFeed::Opra.as_str(), "opra");
        assert_eq!(AlpacaOptionFeed::Indicative.as_str(), "indicative");
    }

    #[test]
    fn quote_deserialize() {
        let json = r#"{
            "t": "2024-01-15T14:27:51.742904322Z",
            "ax": "C",
            "ap": 2.95,
            "as": 50,
            "bx": "N",
            "bp": 2.85,
            "bs": 75
        }"#;

        let quote: AlpacaOptionQuote = serde_json::from_str(json).unwrap();

        assert_eq!(quote.ask_exchange, "C");
        assert_eq!(quote.ask_price, dec!(2.95));
        assert_eq!(quote.ask_size, 50);
        assert_eq!(quote.bid_exchange, "N");
        assert_eq!(quote.bid_price, dec!(2.85));
        assert_eq!(quote.bid_size, 75);
    }

    #[test]
    fn trade_deserialize() {
        let json = r#"{
            "t": "2024-01-15T14:25:48.889796106Z",
            "x": "N",
            "p": 2.84,
            "s": 100
        }"#;

        let trade: AlpacaOptionTrade = serde_json::from_str(json).unwrap();

        assert_eq!(trade.exchange, "N");
        assert_eq!(trade.price, dec!(2.84));
        assert_eq!(trade.size, 100);
    }

    #[test]
    fn snapshot_deserialize_as_alpaca_sends_it() {
        let json = r#"{
            "latestQuote": {
                "t": "2024-01-15T14:27:51.742904322Z",
                "ax": "C",
                "ap": 2.95,
                "as": 50,
                "bx": "N",
                "bp": 2.85,
                "bs": 75
            },
            "latestTrade": {
                "t": "2024-01-15T14:25:48.889796106Z",
                "x": "N",
                "p": 2.84,
                "s": 100
            },
            "greeks": {
                "delta": 0.6234,
                "gamma": 0.0412,
                "theta": -0.0285,
                "vega": 0.3156,
                "rho": 0.1829
            },
            "impliedVolatility": 0.287
        }"#;

        let snapshot: AlpacaOptionSnapshot = serde_json::from_str(json).unwrap();

        assert_eq!(
            snapshot.latest_quote.as_ref().unwrap().bid_price,
            dec!(2.85)
        );
        assert_eq!(snapshot.latest_trade.as_ref().unwrap().price, dec!(2.84));
        assert!(snapshot.has_greeks());

        let greeks = snapshot.greeks();
        assert_eq!(greeks.delta, Some(0.6234));
        assert_eq!(greeks.gamma, Some(0.0412));
        assert_eq!(greeks.theta, Some(-0.0285));
        assert_eq!(greeks.vega, Some(0.3156));
        assert_eq!(greeks.rho, Some(0.1829));
        assert_eq!(greeks.implied_volatility, Some(0.287));
    }

    /// The names a snapshot serialises to are not Alpaca's, and a stored one loads whole.
    #[test]
    fn snapshot_deserialize_as_it_serialises() {
        let json = r#"{
            "latestQuote": {
                "t": "2024-01-15T14:27:51.742904322Z",
                "ax": "C",
                "ap": 2.95,
                "as": 50,
                "bx": "N",
                "bp": 2.85,
                "bs": 75
            },
            "latestTrade": {
                "t": "2024-01-15T14:25:48.889796106Z",
                "x": "N",
                "p": 2.84,
                "s": 100
            },
            "greeks": {
                "delta": 0.6234,
                "gamma": 0.0412,
                "theta": -0.0285,
                "vega": 0.3156,
                "rho": 0.1829
            },
            "impliedVolatility": 0.287
        }"#;
        let snapshot: AlpacaOptionSnapshot = serde_json::from_str(json).unwrap();

        let stored = serde_json::to_value(&snapshot).unwrap();
        for field in [
            "latest_quote",
            "latest_trade",
            "greeks",
            "implied_volatility",
        ] {
            assert!(!stored[field].is_null(), "{field} in {stored}");
        }
        assert_eq!(
            serde_json::from_value::<AlpacaOptionSnapshot>(stored).unwrap(),
            snapshot
        );
    }

    #[test]
    fn snapshot_deserialize_minimal() {
        let json = r#"{
            "symbol": "AAPL240119C00150000"
        }"#;

        let snapshot: AlpacaOptionSnapshot = serde_json::from_str(json).unwrap();

        assert_eq!(snapshot.symbol, "AAPL240119C00150000");
        assert!(snapshot.latest_quote.is_none());
        assert!(snapshot.latest_trade.is_none());
        assert!(!snapshot.has_greeks());
    }

    #[test]
    fn greeks_conversion() {
        let alpaca_greeks = AlpacaGreeks {
            delta: Some(0.55),
            gamma: Some(0.02),
            theta: Some(-0.05),
            vega: Some(0.15),
            rho: Some(0.10),
        };

        let greeks: OptionGreeks = alpaca_greeks.into();

        assert_eq!(greeks.delta, Some(0.55));
        assert_eq!(greeks.gamma, Some(0.02));
        assert_eq!(greeks.theta, Some(-0.05));
        assert_eq!(greeks.vega, Some(0.15));
        assert_eq!(greeks.rho, Some(0.10));
        // implied_volatility comes from snapshot, not greeks struct
        assert!(greeks.implied_volatility.is_none());
    }

    #[test]
    fn snapshots_response_deserialize() {
        let json = r#"{
            "snapshots": {
                "AAPL240119C00150000": {
                    "impliedVolatility": 0.25
                }
            },
            "next_page_token": "abc123"
        }"#;

        let response: SnapshotsResponse = serde_json::from_str(json).unwrap();

        assert!(response.snapshots.is_some());
        assert_eq!(response.snapshots.unwrap().len(), 1);
        assert_eq!(response.next_page_token, Some("abc123".to_string()));
    }

    #[test]
    fn snapshots_response_empty() {
        let json = r#"{}"#;

        let response: SnapshotsResponse = serde_json::from_str(json).unwrap();

        assert!(response.snapshots.is_none());
        assert!(response.next_page_token.is_none());
    }
}
