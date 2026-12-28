//! Historical data fetcher for Interactive Brokers.
//!
//! Provides one-shot historical bar data via `IbkrHistoricalData::fetch_candles()`
//! and tick-level data via `fetch_historical_ticks()` / `fetch_historical_bid_ask()`.
//! This is a separate utility API, not part of the streaming [`IbkrMarketStream`].
//!
//! # Historical Bars Example
//!
//! ```ignore
//! use rustrade_data::exchange::ibkr::historical::{IbkrHistoricalData, HistoricalRequest};
//! use ibapi::market_data::historical::{BarSize, WhatToShow, ToDuration};
//!
//! let client = IbkrHistoricalData::connect("127.0.0.1:4002", 101)?;
//! let contract = ibapi::contracts::Contract::stock("AAPL").build();
//!
//! let request = HistoricalRequest {
//!     contract,
//!     end_date: None, // Current time
//!     duration: 30.days(),
//!     bar_size: BarSize::Day,
//!     what_to_show: WhatToShow::Trades,
//!     regular_trading_hours_only: true,
//! };
//!
//! let candles = client.fetch_candles(request).await?;
//! ```
//!
//! # Historical Ticks Example
//!
//! ```ignore
//! use rustrade_data::exchange::ibkr::historical::{IbkrHistoricalData, HistoricalTickRequest};
//! use jiff::Timestamp;
//!
//! let client = IbkrHistoricalData::connect("127.0.0.1:4002", 102)?;
//! let contract = ibapi::contracts::Contract::stock("AAPL").build();
//!
//! let request = HistoricalTickRequest {
//!     contract,
//!     start: Some("2024-01-15T14:30:00Z".parse::<Timestamp>()?),
//!     end: None,
//!     number_of_ticks: 100,
//!     regular_trading_hours_only: true,
//! };
//!
//! let fetched = client.fetch_historical_ticks(request).await?;
//! let trades = fetched.ticks;
//! ```
//!
//! # Why Vec Instead of Stream
//!
//! The historical tick methods return a `Vec<T>` (wrapped in [`HistoricalTicks`])
//! rather than `Stream<Item = T>` because ibapi's underlying API is batch-oriented:
//! you request up to 1000 ticks and IB sends them all in one response. Wrapping a
//! fully-received batch in a Stream would add complexity without benefit. For large
//! date ranges requiring multiple requests, consider implementing pagination at the
//! caller level.
//!
//! [`IbkrMarketStream`]: super::IbkrMarketStream

use super::{
    connect,
    options::{OptionChainEntry, OptionGreeks},
};
use crate::{
    books::Level,
    error::DataError,
    exchange::offset_date_time::{offset_from_utc, utc_from_offset},
    subscription::{
        book::OrderBookL1,
        candle::{Candle, IntervalStep, candle_period, close_time_from_open},
        trade::PublicTrade,
    },
};
use ibapi::{
    client::blocking::{Client, Subscription},
    contracts::{Contract, OptionChain, SecurityType},
    market_data::{
        IgnoreSize, TradingHours,
        historical::{
            BarSize, Duration, HistoricalTicksBuilder, TickBidAsk, TickLast, WhatToShow,
            tick_anchor::TickAnchor,
        },
    },
    subscriptions::SubscriptionItem,
};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rustrade_integration::protocol::network::{NetworkOptions, UnsupportedNetworkOption};
use smol_str::format_smolstr;
use std::{
    hash::{Hash, Hasher},
    sync::Arc,
    time::{Duration as StdDuration, Instant},
};
use time::OffsetDateTime;
use tracing::{debug, info, warn};

/// Re-export commonly used types from ibapi for caller convenience.
///
/// Note: Importing this trait couples your code to ibapi's API surface.
/// This is intentional — the trait provides `.days()`, `.months()` etc.
/// syntax needed for `HistoricalRequest::duration`.
pub use ibapi::market_data::historical::ToDuration;

/// Historical data fetcher for Interactive Brokers.
///
/// Wraps an IB client connection for fetching historical OHLCV bars and
/// tick-level data (trades, bid/ask quotes). Unlike [`IbkrMarketStream`],
/// this is a one-shot request/response API.
///
/// [`IbkrMarketStream`]: super::IbkrMarketStream
#[derive(Debug)]
pub struct IbkrHistoricalData {
    client: Arc<Client>,
    /// The bound on the requests read from a subscription, which `ibapi`'s `one_shot_timeout`
    /// does not cover. See [`IbkrHistoricalDataConfig::request_timeout`].
    request_timeout: Option<StdDuration>,
}

/// How [`IbkrHistoricalData::connect_with`] sets up its connection.
///
/// Build it with [`default`](Self::default) and the `with_*` setters.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IbkrHistoricalDataConfig {
    /// How long each [`IbkrHistoricalData`] request waits for IB's complete answer before it
    /// fails with [`DataError::RequestTimeout`]. `None` waits without a limit. The requests:
    /// [`fetch_candles`](IbkrHistoricalData::fetch_candles),
    /// [`fetch_historical_ticks`](IbkrHistoricalData::fetch_historical_ticks),
    /// [`fetch_historical_bid_ask`](IbkrHistoricalData::fetch_historical_bid_ask),
    /// [`calculate_theoretical_greeks`](IbkrHistoricalData::calculate_theoretical_greeks),
    /// [`calculate_implied_volatility`](IbkrHistoricalData::calculate_implied_volatility) and
    /// [`fetch_option_chain`](IbkrHistoricalData::fetch_option_chain).
    ///
    /// The bound covers the whole call, from when it is made. For the candle, tick and calculator
    /// requests it also covers a wait for the connection to come back and the request to be
    /// resent after it drops. A request that runs out of time fails whole: the chain entries
    /// received before then are not returned.
    ///
    /// Without a bound, a call IB never answers never returns, and a candle or calculator call
    /// caught by a dropped connection waits through every reconnect attempt. Either way it holds
    /// a thread of tokio's blocking pool.
    ///
    /// Defaults to [`DEFAULT_REQUEST_TIMEOUT`](Self::DEFAULT_REQUEST_TIMEOUT). A long window or a
    /// cold historical data server can make IB slow to answer, so raise it for large fetches.
    pub request_timeout: Option<StdDuration>,
    /// Set through [`Self::with_network`], which refuses what the connection cannot apply.
    network: NetworkOptions,
}

impl IbkrHistoricalDataConfig {
    /// The default [`request_timeout`](Self::request_timeout): two minutes.
    pub const DEFAULT_REQUEST_TIMEOUT: StdDuration = StdDuration::from_secs(120);

    /// This config with `request_timeout`. `None` waits without a limit. A zero timeout makes
    /// [`IbkrHistoricalData::connect_with`] fail.
    #[must_use]
    pub fn with_request_timeout(self, request_timeout: Option<StdDuration>) -> Self {
        Self {
            request_timeout,
            ..self
        }
    }

    /// This config making the connection to TWS/Gateway as `network` says. The options replace
    /// any set before.
    ///
    /// - **Local address**: the connection is made from it, for a Gateway that accepts API clients
    ///   only from listed addresses, a reconnect after a drop included; see
    ///   [`NetworkOptions::with_local_address`] for the address family rule. The host's addresses
    ///   are tried one after another, not raced.
    /// - **Connect timeout**: bounds the TCP connects, in place of the operating system's own
    ///   limit; it is divided between the host's addresses to try (only those of the local
    ///   address's family, when one is set). It does not bound resolving the host or the
    ///   IB API handshake that follows.
    ///
    /// TLS is refused: the connection to TWS/Gateway is plain TCP. With neither option set,
    /// `ibapi` opens the connection itself.
    ///
    /// # Errors
    /// [`UnsupportedNetworkOption`] naming the first option set that this connection cannot
    /// apply: [`Tls`](rustrade_integration::protocol::network::NetworkOption::Tls).
    pub fn with_network(self, network: NetworkOptions) -> Result<Self, UnsupportedNetworkOption> {
        connect::ensure_supported(&network)?;
        Ok(Self { network, ..self })
    }

    /// The network options of the connection to TWS/Gateway ([`with_network`](Self::with_network)).
    pub fn network(&self) -> &NetworkOptions {
        &self.network
    }
}

impl Default for IbkrHistoricalDataConfig {
    fn default() -> Self {
        Self {
            request_timeout: Some(Self::DEFAULT_REQUEST_TIMEOUT),
            network: NetworkOptions::default(),
        }
    }
}

impl IbkrHistoricalData {
    /// Connect to TWS/Gateway for historical data requests, with the default
    /// [`IbkrHistoricalDataConfig`].
    ///
    /// # Arguments
    ///
    /// * `url` - Host and port (e.g., "127.0.0.1:4002" for Gateway paper)
    /// * `client_id` - Unique client ID (must differ from other connections)
    ///
    /// # Errors
    ///
    /// Returns error if connection fails.
    pub fn connect(url: &str, client_id: i32) -> Result<Self, DataError> {
        Self::connect_with(url, client_id, IbkrHistoricalDataConfig::default())
    }

    /// Connect to TWS/Gateway for historical data requests, set up by `config`.
    ///
    /// # Arguments
    ///
    /// * `url` - Host and port (e.g., "127.0.0.1:4002" for Gateway paper)
    /// * `client_id` - Unique client ID (must differ from other connections)
    /// * `config` - The connection's settings, such as its request timeout
    ///
    /// # Errors
    ///
    /// [`DataError::Socket`] if the connection fails, or if `config` has a zero
    /// [`request_timeout`](IbkrHistoricalDataConfig::request_timeout), or if `url` is not
    /// `host:port` while `config` sets a network option.
    pub fn connect_with(
        url: &str,
        client_id: i32,
        config: IbkrHistoricalDataConfig,
    ) -> Result<Self, DataError> {
        info!(
            %url,
            client_id,
            request_timeout = ?config.request_timeout,
            "Connecting to IB for historical data"
        );

        let builder = connect::dial(Client::builder(), url, &config.network)?.client_id(client_id);
        // Without a bound `ibapi` applies its own (30 minutes for a download, 30 seconds for a
        // calculation), so `None` asks it to wait without a limit, as documented.
        let builder = match config.request_timeout {
            Some(timeout) => builder.one_shot_timeout(timeout),
            None => builder.no_one_shot_timeout(),
        };
        let client = builder
            .connect()
            .map_err(|e| DataError::Socket(format!("IB connect: {e}")))?;

        Ok(Self {
            client: Arc::new(client),
            request_timeout: config.request_timeout,
        })
    }

    /// Create from an existing client connection.
    ///
    /// # Request timeout
    ///
    /// The caller sets the timeout of the candle, tick and calculator requests
    /// ([`fetch_candles`](Self::fetch_candles),
    /// [`fetch_historical_ticks`](Self::fetch_historical_ticks),
    /// [`fetch_historical_bid_ask`](Self::fetch_historical_bid_ask),
    /// [`calculate_theoretical_greeks`](Self::calculate_theoretical_greeks),
    /// [`calculate_implied_volatility`](Self::calculate_implied_volatility)): the client's own
    /// `ibapi` `one_shot_timeout` (`Client::builder().one_shot_timeout(..)`) bounds them. A
    /// client built without one, such as one from `Client::connect`, bounds them by `ibapi`'s
    /// defaults: 30 minutes for a download, 30 seconds for a calculation. One built with
    /// `no_one_shot_timeout()` leaves them without a limit: see
    /// [`IbkrHistoricalDataConfig::request_timeout`] for what that risks.
    ///
    /// The option chain request, which `one_shot_timeout` does not cover, is bounded by
    /// [`IbkrHistoricalDataConfig::DEFAULT_REQUEST_TIMEOUT`]. Use
    /// [`connect_with`](Self::connect_with) to set one timeout for every request.
    ///
    /// # Shared Connection Hazards
    ///
    /// IB multiplexes all requests over a single TCP connection per [`Client`].
    /// Sharing this `Arc<Client>` with an active streaming subscription (quotes,
    /// trades, depth via [`IbkrMarketStream`]) will contend on the same wire.
    /// Concurrent historical requests may also trigger IB pacing violations
    /// (error 162: "Historical data request pacing violation").
    ///
    /// For production use, prefer a dedicated [`Client`] connection (separate
    /// `client_id`) for historical data fetching.
    ///
    /// [`IbkrMarketStream`]: super::IbkrMarketStream
    pub fn from_client(client: Arc<Client>) -> Self {
        Self {
            client,
            request_timeout: Some(IbkrHistoricalDataConfig::DEFAULT_REQUEST_TIMEOUT),
        }
    }

    /// Disconnect from IB Gateway.
    ///
    /// Signals the ibapi client to shut down and releases the client ID for reuse.
    /// When constructed via [`Self::connect`], `Drop` already calls this automatically
    /// once this is the sole owner of the `Arc<Client>` — explicit calls are typically
    /// unnecessary.
    ///
    /// When constructed via [`Self::from_client`] with a shared `Arc<Client>`, calling
    /// `disconnect()` **terminates the connection for all owners** (other
    /// [`IbkrHistoricalData`] instances or external holders of the same `Arc`).
    ///
    /// This is idempotent — calling it multiple times is safe.
    pub fn disconnect(&self) {
        debug!("Disconnecting IbkrHistoricalData");
        self.client.disconnect();
    }

    /// Fetch historical candles for the given request.
    ///
    /// # Arguments
    ///
    /// * `request` - Historical data request parameters
    ///
    /// # Returns
    ///
    /// Vector of candles in chronological order (oldest first).
    ///
    /// # Errors
    ///
    /// Returns `DataError::Socket` if:
    /// - IB rejects the request (invalid contract, pacing violation, no data permission)
    /// - Network error during request
    ///
    /// [`DataError::RequestTimeout`] if IB gives no complete answer within the connection's
    /// [`request_timeout`](IbkrHistoricalDataConfig::request_timeout).
    ///
    /// Note: `DataError::Socket` is used for all IB API errors because `ibapi`
    /// errors are unstructured strings. Callers cannot distinguish transient
    /// network errors from permanent API rejections.
    ///
    /// # Notes
    ///
    /// - IB rate-limits historical data requests (pacing violations)
    /// - Some data requires paid market data subscriptions
    /// - Volume and trade count are only available for `WhatToShow::Trades`
    /// - Each candle's `close_time` is the exclusive end-of-period boundary
    ///   `bar_open + interval`, **not** the bar's own start (IB returns the start)
    ///   and **not** the exchange session close (the library has no session
    ///   calendar). For daily/weekly/monthly bars this is the **next** UTC period
    ///   start: a Jan 15 daily bar → `close_time = Jan 16 00:00 UTC`; a January
    ///   monthly bar → `Feb 1 00:00 UTC` (calendar arithmetic). The bar's own date
    ///   is `close_time − interval`, so do **not** compare daily bars by
    ///   `close_time.date()` — it shifts forward by one interval. See
    ///   [`Candle::close_time`](crate::subscription::candle::Candle).
    pub async fn fetch_candles(
        &self,
        request: HistoricalRequest,
    ) -> Result<Vec<Candle>, DataError> {
        let client = self.client.clone();
        let symbol = request.contract.symbol.clone();

        debug!(
            symbol = %symbol,
            bar_size = ?request.bar_size,
            duration = ?request.duration,
            "Fetching historical data"
        );

        let candles = tokio::task::spawn_blocking(move || {
            let trading_hours = if request.regular_trading_hours_only {
                TradingHours::Regular
            } else {
                TradingHours::Extended
            };

            // Without an end date, the window ends now.
            let builder = client
                .historical_data(&request.contract, request.bar_size)
                .what_to_show(request.what_to_show)
                .duration(request.duration)
                .trading_hours(trading_hours);
            let historical_data = match request.end_date {
                Some(end_date) => builder.ending(offset_from_utc(end_date)).fetch(),
                None => builder.fetch(),
            }
            .map_err(|e| request_error("fetch_candles", e))?;

            let mut candles = Vec::with_capacity(historical_data.bars.len());
            for bar in &historical_data.bars {
                candles.push(bar_to_candle(bar, request.bar_size)?);
            }

            Ok::<_, DataError>(candles)
        })
        .await
        .map_err(|e| {
            if e.is_panic() {
                DataError::Socket(format!("fetch_candles task panicked: {e}"))
            } else {
                DataError::Socket(format!("fetch_candles task cancelled: {e}"))
            }
        })??;

        debug!(symbol = %symbol, count = candles.len(), "Received historical bars");

        Ok(candles)
    }

    /// Fetch historical trade ticks for the given request.
    ///
    /// Returns individual trade executions (time & sales data) as [`PublicTrade`]s.
    ///
    /// # Arguments
    ///
    /// * `request` - Historical tick request parameters
    ///
    /// # Returns
    ///
    /// A [`HistoricalTicks`] carrying the trades in chronological order. Invalid
    /// ticks (non-finite prices) are filtered out with a warning.
    ///
    /// # Errors
    ///
    /// Returns `DataError::Socket` if IB rejects the request or network error occurs.
    ///
    /// [`DataError::RequestTimeout`] if IB gives no complete answer within the connection's
    /// [`request_timeout`](IbkrHistoricalDataConfig::request_timeout).
    ///
    /// # Notes
    ///
    /// - Maximum 1000 ticks per request (IB limit)
    /// - Trade side is not available from IB historical data
    /// - For larger ranges, paginate using last tick's timestamp as new `start`
    /// - Tick IDs are unique within a single returned batch. Across separate
    ///   calls (e.g. pagination), IDs are not guaranteed unique — ticks with
    ///   identical `(timestamp, price, size)` may collide across batches.
    ///   IB timestamps have only 1-second resolution and IB provides no
    ///   native unique identifier.
    /// - IB answers with all its ticks at once. An IB error, or a connection
    ///   that drops before the answer is complete, fails the request whole, so
    ///   the ticks returned are never cut short. A `warn!` is
    ///   logged when IB sent fewer ticks than `request.number_of_ticks`: usually
    ///   the end of the available history, so a prompt to paginate rather than
    ///   a sign of an error.
    /// - Anchored at `request.start` if it is set, else at `request.end`. IB
    ///   answers a request given both from its start alone, so the end of such a
    ///   request is not sent.
    /// - A `number_of_ticks` outside 1-1000 fails with `DataError::Socket`,
    ///   nothing sent.
    /// - `ibapi` reads a size TWS did not send as `0.0`, so such a trade has a
    ///   zero amount rather than being dropped. TWS sent a size on every
    ///   historical tick probed.
    pub async fn fetch_historical_ticks(
        &self,
        request: HistoricalTickRequest,
    ) -> Result<HistoricalTicks<PublicTrade>, DataError> {
        if request.start.is_none() && request.end.is_none() {
            return Err(DataError::Socket(
                "HistoricalTickRequest: at least one of `start` or `end` must be set".into(),
            ));
        }

        let client = self.client.clone();
        let symbol = request.contract.symbol.clone();

        debug!(
            symbol = %symbol,
            number_of_ticks = request.number_of_ticks,
            "Fetching historical trade ticks"
        );

        let fetched = tokio::task::spawn_blocking(move || {
            let operation = "fetch_historical_ticks";
            let ticks =
                tick_reply(&client, &request, Trades).map_err(|e| request_error(operation, e))?;
            warn_if_short_tick_fetch(
                &request.contract.symbol.0,
                ticks.len(),
                request.number_of_ticks,
            );
            let trades = ticks
                .iter()
                .enumerate()
                .filter_map(|(seq, tick)| tick_last_to_public_trade(tick, seq))
                .collect();
            Ok::<_, DataError>(HistoricalTicks { ticks: trades })
        })
        .await
        .map_err(|e| {
            if e.is_panic() {
                DataError::Socket(format!("fetch_historical_ticks task panicked: {e}"))
            } else {
                DataError::Socket(format!("fetch_historical_ticks task cancelled: {e}"))
            }
        })??;

        debug!(
            symbol = %symbol,
            count = fetched.ticks.len(),
            "Received historical trade ticks"
        );

        Ok(fetched)
    }

    /// Fetch historical bid/ask ticks for the given request.
    ///
    /// Returns historical best bid/ask quotes as [`OrderBookL1`] snapshots.
    ///
    /// # Arguments
    ///
    /// * `request` - Historical tick request parameters
    /// * `ignore_size` - If true, IB leaves out the updates that change only a size; every
    ///   tick still carries its sizes
    ///
    /// # Returns
    ///
    /// A [`HistoricalTicks`] carrying the L1 quotes in chronological order.
    /// Invalid ticks (non-finite prices) are filtered out with a warning.
    ///
    /// # Errors
    ///
    /// Returns `DataError::Socket` if IB rejects the request or network error occurs.
    ///
    /// [`DataError::RequestTimeout`] if IB gives no complete answer within the connection's
    /// [`request_timeout`](IbkrHistoricalDataConfig::request_timeout).
    ///
    /// # Notes
    ///
    /// - Maximum 1000 ticks per request (IB limit)
    /// - For larger ranges, paginate using last tick's timestamp as new `start`
    /// - IB answers with all its ticks at once. An IB error, or a connection
    ///   that drops before the answer is complete, fails the request whole, so
    ///   the ticks returned are never cut short. A `warn!` is
    ///   logged when IB sent fewer ticks than `request.number_of_ticks`: usually
    ///   the end of the available history, so a prompt to paginate rather than
    ///   a sign of an error.
    /// - Anchored at `request.start` if it is set, else at `request.end`. IB
    ///   answers a request given both from its start alone, so the end of such a
    ///   request is not sent.
    /// - A `number_of_ticks` outside 1-1000 fails with `DataError::Socket`,
    ///   nothing sent.
    /// - `ibapi` reads a size TWS did not send as `0.0`, so such a quote has a
    ///   zero-size level rather than being dropped. TWS sent both sizes on
    ///   every historical bid/ask tick probed, with `ignore_size` or without.
    pub async fn fetch_historical_bid_ask(
        &self,
        request: HistoricalTickRequest,
        ignore_size: bool,
    ) -> Result<HistoricalTicks<OrderBookL1>, DataError> {
        if request.start.is_none() && request.end.is_none() {
            return Err(DataError::Socket(
                "HistoricalTickRequest: at least one of `start` or `end` must be set".into(),
            ));
        }

        let client = self.client.clone();
        let symbol = request.contract.symbol.clone();

        debug!(
            symbol = %symbol,
            number_of_ticks = request.number_of_ticks,
            ignore_size,
            "Fetching historical bid/ask ticks"
        );

        let fetched = tokio::task::spawn_blocking(move || {
            let operation = "fetch_historical_bid_ask";
            let ignore_size = if ignore_size {
                IgnoreSize::Yes
            } else {
                IgnoreSize::No
            };
            let ticks = tick_reply(&client, &request, BidAsk(ignore_size))
                .map_err(|e| request_error(operation, e))?;
            warn_if_short_tick_fetch(
                &request.contract.symbol.0,
                ticks.len(),
                request.number_of_ticks,
            );
            let quotes = ticks
                .iter()
                .filter_map(tick_bid_ask_to_order_book_l1)
                .collect();
            Ok::<_, DataError>(HistoricalTicks { ticks: quotes })
        })
        .await
        .map_err(|e| {
            if e.is_panic() {
                DataError::Socket(format!("fetch_historical_bid_ask task panicked: {e}"))
            } else {
                DataError::Socket(format!("fetch_historical_bid_ask task cancelled: {e}"))
            }
        })??;

        debug!(
            symbol = %symbol,
            count = fetched.ticks.len(),
            "Received historical bid/ask ticks"
        );

        Ok(fetched)
    }

    // ========================================================================
    // Option Greeks Calculators
    // ========================================================================

    /// Calculate theoretical option Greeks given volatility and underlying price.
    ///
    /// This is a **calculator** — you provide the volatility and underlying price,
    /// and IB computes the theoretical Greeks. This does NOT fetch market data.
    ///
    /// For real-time Greeks based on live market prices, use the streaming API
    /// with `TickTypes::OptionComputation`.
    ///
    /// # Arguments
    ///
    /// * `contract` - Option contract (must be SecurityType::Option)
    /// * `volatility` - Implied volatility to use (e.g., 0.25 for 25%)
    /// * `underlying_price` - Underlying price to use for calculation
    ///
    /// # Returns
    ///
    /// [`OptionGreeks`] containing computed delta, gamma, theta, vega, and
    /// theoretical option price.
    ///
    /// # Errors
    ///
    /// Returns `DataError::Socket` if IB rejects the request (invalid contract,
    /// missing subscription, etc.).
    ///
    /// [`DataError::RequestTimeout`] if IB gives no complete answer within the connection's
    /// [`request_timeout`](IbkrHistoricalDataConfig::request_timeout).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let client = IbkrHistoricalData::connect("127.0.0.1:4002", 102)?;
    /// let option = Contract::call("AAPL").strike(150.0).expires_on(2024, 12, 20).build();
    ///
    /// let greeks = client.calculate_theoretical_greeks(&option, 0.25, 148.0).await?;
    /// if let Some(delta) = greeks.delta {
    ///     println!("Delta: {:.3}", delta);
    /// }
    /// ```
    pub async fn calculate_theoretical_greeks(
        &self,
        contract: &Contract,
        volatility: f64,
        underlying_price: f64,
    ) -> Result<OptionGreeks, DataError> {
        let client = self.client.clone();
        let contract = contract.clone();
        let symbol = contract.symbol.to_string();

        debug!(
            symbol = %symbol,
            volatility,
            underlying_price,
            "Calculating theoretical option Greeks"
        );

        let greeks = tokio::task::spawn_blocking(move || {
            let computation = client
                .calculate_option_price(&contract, volatility, underlying_price)
                .map_err(|e| request_error("calculate_theoretical_greeks", e))?;

            Ok::<_, DataError>(OptionGreeks::from_ib(&computation))
        })
        .await
        .map_err(|e| {
            if e.is_panic() {
                DataError::Socket(format!("calculate_theoretical_greeks task panicked: {e}"))
            } else {
                DataError::Socket(format!("calculate_theoretical_greeks task cancelled: {e}"))
            }
        })??;

        debug!(
            symbol = %symbol,
            delta = ?greeks.delta,
            gamma = ?greeks.gamma,
            "Calculated option Greeks"
        );

        Ok(greeks)
    }

    /// Calculate implied volatility from option price and underlying price.
    ///
    /// This is a **calculator** — you provide the option and underlying prices,
    /// and IB computes the implied volatility using its options model.
    ///
    /// # Arguments
    ///
    /// * `contract` - Option contract (must be SecurityType::Option)
    /// * `option_price` - Current or hypothetical option price
    /// * `underlying_price` - Current or hypothetical underlying price
    ///
    /// # Returns
    ///
    /// Implied volatility as a decimal (e.g., 0.25 for 25% IV).
    /// Also returns other Greeks computed at this IV level.
    ///
    /// # Errors
    ///
    /// Returns `DataError::Socket` if IB rejects the request or if IV cannot
    /// be computed (e.g., option price is below intrinsic value).
    ///
    /// [`DataError::RequestTimeout`] if IB gives no complete answer within the connection's
    /// [`request_timeout`](IbkrHistoricalDataConfig::request_timeout).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let client = IbkrHistoricalData::connect("127.0.0.1:4002", 102)?;
    /// let option = Contract::call("AAPL").strike(150.0).expires_on(2024, 12, 20).build();
    ///
    /// let greeks = client.calculate_implied_volatility(&option, 7.50, 155.0).await?;
    /// if let Some(iv) = greeks.implied_volatility {
    ///     println!("Implied Volatility: {:.1}%", iv * 100.0);
    /// }
    /// ```
    pub async fn calculate_implied_volatility(
        &self,
        contract: &Contract,
        option_price: f64,
        underlying_price: f64,
    ) -> Result<OptionGreeks, DataError> {
        let client = self.client.clone();
        let contract = contract.clone();
        let symbol = contract.symbol.to_string();

        debug!(
            symbol = %symbol,
            option_price,
            underlying_price,
            "Calculating implied volatility"
        );

        let greeks = tokio::task::spawn_blocking(move || {
            let computation = client
                .calculate_implied_volatility(&contract, option_price, underlying_price)
                .map_err(|e| request_error("calculate_implied_volatility", e))?;

            Ok::<_, DataError>(OptionGreeks::from_ib(&computation))
        })
        .await
        .map_err(|e| {
            if e.is_panic() {
                DataError::Socket(format!("calculate_implied_volatility task panicked: {e}"))
            } else {
                DataError::Socket(format!("calculate_implied_volatility task cancelled: {e}"))
            }
        })??;

        debug!(
            symbol = %symbol,
            iv = ?greeks.implied_volatility,
            "Calculated implied volatility"
        );

        Ok(greeks)
    }

    /// Fetch option chain metadata for an underlying security.
    ///
    /// Returns available expiration dates and strike prices for options on
    /// the specified underlying. Does NOT return Greeks or prices — use
    /// market data subscriptions for that.
    ///
    /// # Arguments
    ///
    /// * `symbol` - Underlying symbol (e.g., "AAPL")
    /// * `exchange` - A futures underlying's exchange, e.g. `Some("CME")`, which
    ///   TWS requires for a future (it refuses a futures request without one).
    ///   Pass `None` for every underlying that is not a future: TWS then returns
    ///   one entry per listing exchange. An exchange named for any other
    ///   underlying is refused with `DataError::Socket`, nothing sent: TWS
    ///   answered such a request with an empty chain.
    /// * `security_type` - Type of underlying (typically `SecurityType::Stock`)
    /// * `contract_id` - IB contract ID of the underlying. Must be a valid
    ///   conId; IBKR's `reqSecDefOptParams` rejects `0` with
    ///   `[321] Invalid contract id`. Resolve it first via contract details.
    ///
    /// # Returns
    ///
    /// An [`OptionChainResult`] carrying one [`OptionChainEntry`] per
    /// exchange/trading-class combination plus a
    /// [`truncation_error`](OptionChainResult::truncation_error) flag.
    ///
    /// # Errors
    ///
    /// Returns `DataError::Socket` if IB rejects the request up front, and with nothing sent
    /// when `exchange` is set for an underlying other than a future: the exchange names a
    /// futures underlying's exchange, and IB answers any other underlying's request that names
    /// one with an empty chain.
    ///
    /// [`DataError::RequestTimeout`] if IB gives no complete answer within the connection's
    /// [`request_timeout`](IbkrHistoricalDataConfig::request_timeout).
    ///
    /// # Notes
    ///
    /// A mid-stream IB error (pacing/permission error, decode failure,
    /// disconnect) does **not** discard the entries already decoded: each entry
    /// is built from one complete IB message, so every received entry is valid
    /// in isolation. This method logs a `warn!`, ends enumeration, and sets
    /// [`OptionChainResult::truncation_error`] on the returned value. Check `truncation_error.is_none()` before treating the entry list as the
    /// complete chain catalog.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let client = IbkrHistoricalData::connect("127.0.0.1:4002", 102)?;
    ///
    /// // 265598 is AAPL's underlying conId; resolve via contract details for other symbols.
    /// // `None` returns every listing exchange's option parameters.
    /// let chains = client
    ///     .fetch_option_chain("AAPL", None, SecurityType::Stock, 265598)
    ///     .await?;
    /// if let Some(reason) = &chains.truncation_error {
    ///     eprintln!("chain enumeration was cut short: {reason}");
    /// }
    /// for chain in chains {
    ///     println!("Exchange: {}, Expirations: {:?}", chain.exchange, chain.expirations);
    /// }
    /// ```
    pub async fn fetch_option_chain(
        &self,
        symbol: &str,
        exchange: Option<&str>,
        security_type: SecurityType,
        contract_id: i32,
    ) -> Result<OptionChainResult, DataError> {
        check_option_chain_exchange(exchange, &security_type)?;
        let deadline = deadline(self.request_timeout);
        let client = self.client.clone();
        let symbol = symbol.to_string();
        let exchange = exchange.map(str::to_string);

        debug!(
            symbol = %symbol,
            exchange = ?exchange,
            "Fetching option chain"
        );

        let chains = tokio::task::spawn_blocking(move || {
            // `check_option_chain_exchange` let an exchange through for a future only.
            let builder = match exchange.as_deref() {
                Some(exchange) => {
                    client.futures_option_chain(symbol.as_str(), contract_id, exchange)
                }
                None => client.option_chain(symbol.as_str(), security_type, contract_id),
            };
            let subscription = builder
                .subscribe()
                .map_err(|e| DataError::Socket(format!("fetch_option_chain: {e}")))?;

            // `DataUntil` yields `Result<OptionChain, Error>` until the deadline,
            // filtering subscription-level notices, so an `Err` here is a
            // genuine mid-stream failure. Option chains use the same
            // Subscription/StreamDecoder machinery as historical ticks (N
            // complete per-exchange messages + an end sentinel swallowed as
            // `EndOfStream`), so mirror the tick methods: keep the entries
            // already decoded — each is a complete, valid message — record the
            // reason, and stop, instead of discarding them with a fail-fast Err.
            let mut data = DataUntil::new(&subscription, deadline, "fetch_option_chain");
            let (entries, _received, truncation_error) = drain_until_error(
                &mut data,
                16,
                |chain, _seq| Some(OptionChainEntry::from_ib(chain)),
                |e| {
                    warn!(
                        symbol = %symbol,
                        error = %e,
                        "Option chain enumeration ended with an IB error; \
                         entries may be incomplete"
                    );
                },
            );
            data.timed_out()?;

            debug!(
                symbol = %symbol,
                count = entries.len(),
                truncation_error = ?truncation_error,
                "Received option chain entries"
            );

            Ok::<_, DataError>(OptionChainResult {
                entries,
                truncation_error,
            })
        })
        .await
        .map_err(|e| {
            if e.is_panic() {
                DataError::Socket(format!("fetch_option_chain task panicked: {e}"))
            } else {
                DataError::Socket(format!("fetch_option_chain task cancelled: {e}"))
            }
        })??;

        Ok(chains)
    }
}

/// Refuses an option chain request naming an `exchange` for an underlying other than a future.
///
/// The exchange names a futures underlying's exchange. IB answers any other underlying's request
/// that names one with an empty chain, so `ibapi` has no way to send it.
fn check_option_chain_exchange(
    exchange: Option<&str>,
    security_type: &SecurityType,
) -> Result<(), DataError> {
    match exchange {
        Some(exchange) if *security_type != SecurityType::Future => {
            Err(DataError::Socket(format!(
                "fetch_option_chain: the exchange {exchange} applies only to a futures \
                 underlying, not a {security_type:?} one"
            )))
        }
        _ => Ok(()),
    }
}

/// When a request made now must be answered by, if `request_timeout` bounds it.
fn deadline(request_timeout: Option<StdDuration>) -> Option<Instant> {
    request_timeout.map(|timeout| Instant::now() + timeout)
}

/// The error for a failed `ibapi` request named `operation`: [`DataError::RequestTimeout`] when it
/// ran out of time, else [`DataError::Socket`].
fn request_error(operation: &str, error: ibapi::Error) -> DataError {
    match error {
        ibapi::Error::Timeout => DataError::RequestTimeout {
            operation: operation.to_owned(),
        },
        other => DataError::Socket(format!("{operation}: {other}")),
    }
}

impl Drop for IbkrHistoricalData {
    fn drop(&mut self) {
        // Only disconnect when we are the sole owner of the Arc<Client>.
        // `from_client(Arc<Client>)` lets callers share the client; disconnecting
        // here would terminate the connection for other owners too.
        //
        // `Arc::strong_count` is approximate under concurrent clone/drop on other
        // threads. A spurious skip is harmless (ibapi's own `Client::Drop` will
        // eventually run when the last Arc drops); a spurious disconnect is also
        // benign because `disconnect()` is idempotent.
        if Arc::strong_count(&self.client) == 1 {
            debug!("Dropping IbkrHistoricalData (sole owner), disconnecting client");
            self.client.disconnect();
        }
    }
}

/// Parameters for a historical data request.
#[derive(Debug, Clone)]
pub struct HistoricalRequest {
    /// IB contract to fetch data for.
    pub contract: Contract,

    /// End date/time for the data range.
    ///
    /// Pass `None` to use the current time.
    pub end_date: Option<Timestamp>,

    /// Duration of data to fetch (e.g., `30.days()`, `1.years()`).
    ///
    /// Use the [`ToDuration`] trait for convenient construction.
    pub duration: Duration,

    /// Bar size/resolution (e.g., `BarSize::Day`, `BarSize::Hour`).
    pub bar_size: BarSize,

    /// What prices to use for bar construction.
    ///
    /// - `Trades`: Trade prices (includes volume and count)
    /// - `MidPoint`: Bid/ask midpoint
    /// - `Bid`/`Ask`: Bid or ask prices only
    pub what_to_show: WhatToShow,

    /// If true, only include data from regular trading hours.
    ///
    /// When false, includes pre-market and after-hours data.
    pub regular_trading_hours_only: bool,
}

impl HistoricalRequest {
    /// Create a request for daily trade bars.
    ///
    /// Convenience constructor for the most common use case.
    pub fn daily_trades(contract: Contract, days: i32) -> Self {
        Self {
            contract,
            end_date: None,
            duration: days.days(),
            bar_size: BarSize::Day,
            what_to_show: WhatToShow::Trades,
            regular_trading_hours_only: true,
        }
    }
}

/// Parameters for a historical tick data request.
///
/// Unlike [`HistoricalRequest`] which fetches OHLCV bars, this requests
/// individual tick-level data (trades or bid/ask quotes).
///
/// # Time Range
///
/// Either `start` or `end` must be specified (not both `None`).
/// IB returns ticks forward from `start` or backward from `end`.
///
/// # Limits
///
/// IB limits requests to 1000 ticks maximum. For larger ranges,
/// make multiple requests using the last tick's timestamp as the
/// new `start` time.
#[derive(Debug, Clone)]
pub struct HistoricalTickRequest {
    /// IB contract to fetch tick data for.
    pub contract: Contract,

    /// Start time for the tick range (fetch forward from here).
    ///
    /// Either `start` or `end` must be specified.
    pub start: Option<Timestamp>,

    /// End time for the tick range (fetch backward to here).
    ///
    /// Either `start` or `end` must be specified.
    pub end: Option<Timestamp>,

    /// Maximum number of ticks to return (max 1000).
    pub number_of_ticks: i32,

    /// If true, only include ticks from regular trading hours.
    pub regular_trading_hours_only: bool,
}

impl HistoricalTickRequest {
    /// Create a request for recent ticks ending now.
    ///
    /// Fetches the most recent `count` ticks (up to 1000) ending at current time.
    pub fn recent(contract: Contract, count: i32) -> Self {
        Self {
            contract,
            start: None,
            end: Some(Timestamp::now()),
            number_of_ticks: count.min(1000),
            regular_trading_hours_only: true,
        }
    }
}

/// Outcome of a historical tick fetch.
///
/// IB answers a tick request with all its ticks at once, and a request whose
/// answer is cut short fails whole, so the ticks are IB's complete answer.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct HistoricalTicks<T> {
    /// Ticks in chronological order.
    ///
    /// Invalid ticks (non-finite prices) are filtered out, so this may be shorter
    /// than the number of raw ticks IB sent. It can also be shorter than the
    /// count requested when that much history is not available.
    pub ticks: Vec<T>,
}

/// Consumes the wrapper and iterates its [`ticks`](HistoricalTicks::ticks), so
/// that callers can write `for tick in fetched { .. }`.
impl<T> IntoIterator for HistoricalTicks<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.ticks.into_iter()
    }
}

/// Outcome of an option chain fetch.
///
/// Wraps the collected [`OptionChainEntry`]s together with whether enumeration
/// was cut short by a mid-stream IB error. An empty `entries` on its own is
/// ambiguous — a wrong `exchange` filter also legitimately returns zero rows —
/// so [`truncation_error`](Self::truncation_error) disambiguates the
/// *confirmed* error case, letting callers react programmatically (retry,
/// alert) instead of parsing logs.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct OptionChainResult {
    /// Entries received before enumeration ended, one per
    /// (exchange, trading class) combination.
    ///
    /// Each entry is decoded from one complete IB message, so every entry
    /// present is valid in isolation even when the enumeration was truncated.
    pub entries: Vec<OptionChainEntry>,

    /// `Some(reason)` if a mid-stream IB error ended enumeration early —
    /// `reason` is the formatted `ibapi::Error` — meaning
    /// [`entries`](Self::entries) may be incomplete. `None` on a clean
    /// end-of-enumeration; an empty `entries` with `None` means the underlying
    /// genuinely has no listed options for the requested `exchange` filter,
    /// not an error.
    ///
    /// The reason is a formatted string rather than a typed error, matching this
    /// module's `DataError::Socket(String)` convention: `ibapi::Error` is
    /// `#[non_exhaustive]` and not meaningfully sub-classifiable here. Do not
    /// match on the string contents — treat it as human-facing detail and use
    /// `.is_some()` as the programmatic "was this truncated?" check.
    pub truncation_error: Option<String>,
}

/// Consumes the wrapper and iterates its [`entries`](OptionChainResult::entries),
/// discarding [`truncation_error`](OptionChainResult::truncation_error). Lets
/// callers that only need the data write `for chain in chains { .. }`, matching
/// the pre-`OptionChainResult` `Vec<OptionChainEntry>` ergonomics; inspect the
/// flag before iterating when truncation matters.
impl IntoIterator for OptionChainResult {
    type Item = OptionChainEntry;
    type IntoIter = std::vec::IntoIter<OptionChainEntry>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.into_iter()
    }
}

/// What [`DataUntil`] reads: one of the `ibapi` subscription types the historical requests
/// return. Their decoder traits are private to `ibapi`, so each concrete type is listed.
trait TimedItems {
    type Item;
    /// The next item, blocking until one arrives or the subscription ends (`None`).
    fn next_item(&self) -> Option<Result<SubscriptionItem<Self::Item>, ibapi::Error>>;
    /// The next item, blocking up to `timeout`. `None` when the time is up or the subscription
    /// ended; [`ended`](Self::ended) tells which.
    fn next_item_within(
        &self,
        timeout: StdDuration,
    ) -> Option<Result<SubscriptionItem<Self::Item>, ibapi::Error>>;
    /// Whether the subscription ended, with nothing left to read.
    fn ended(&self) -> bool;
}

macro_rules! timed_items {
    ($subscription:ty, $item:ty) => {
        impl TimedItems for $subscription {
            type Item = $item;
            fn next_item(&self) -> Option<Result<SubscriptionItem<$item>, ibapi::Error>> {
                self.next()
            }
            fn next_item_within(
                &self,
                timeout: StdDuration,
            ) -> Option<Result<SubscriptionItem<$item>, ibapi::Error>> {
                self.next_timeout(timeout)
            }
            fn ended(&self) -> bool {
                self.is_terminated()
            }
        }
    };
}

timed_items!(Subscription<OptionChain>, OptionChain);

/// The data items of a subscription, read until it ends or `deadline` passes.
///
/// Notices are logged at `warn!` and skipped, as `ibapi`'s `iter_data()` does. Once `deadline`
/// passes, the next item is `Err(ibapi::Error::Timeout)` and iteration ends; the caller then fails
/// the request through [`timed_out`](Self::timed_out).
///
/// A subscription whose channel closes before IB's end marker (the connection dropped, or the
/// request was cancelled from elsewhere) yields `Err(ibapi::Error::UnexpectedEndOfStream)`, with
/// or without a deadline, so the caller records a truncation instead of a complete result.
/// `iter_data()` ends quietly there.
struct DataUntil<'a, S> {
    subscription: &'a S,
    deadline: Option<Instant>,
    operation: &'static str,
    timed_out: bool,
}

impl<'a, S: TimedItems> DataUntil<'a, S> {
    fn new(subscription: &'a S, deadline: Option<Instant>, operation: &'static str) -> Self {
        Self {
            subscription,
            deadline,
            operation,
            timed_out: false,
        }
    }

    /// [`DataError::RequestTimeout`] naming the request if the deadline passed before the
    /// subscription ended.
    fn timed_out(&self) -> Result<(), DataError> {
        if self.timed_out {
            Err(DataError::RequestTimeout {
                operation: self.operation.to_owned(),
            })
        } else {
            Ok(())
        }
    }
}

impl<S: TimedItems> Iterator for DataUntil<'_, S> {
    type Item = Result<S::Item, ibapi::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.timed_out {
            return None;
        }
        loop {
            let item = match self.deadline {
                None => self.subscription.next_item(),
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        None
                    } else {
                        self.subscription.next_item_within(remaining)
                    }
                }
            };
            // `ibapi` answers `None` for three things: the end marker (the subscription has
            // ended), the time running out, and a closed channel. A closed channel answers at
            // once, so only a `None` at or after the deadline is the time running out.
            let Some(item) = item else {
                if self.subscription.ended() {
                    return None;
                }
                if self
                    .deadline
                    .is_some_and(|deadline| Instant::now() >= deadline)
                {
                    self.timed_out = true;
                    return Some(Err(ibapi::Error::Timeout));
                }
                return Some(Err(ibapi::Error::UnexpectedEndOfStream));
            };
            match item {
                Ok(SubscriptionItem::Data(data)) => return Some(Ok(data)),
                Ok(SubscriptionItem::Notice(notice)) => {
                    warn!(
                        %notice,
                        operation = self.operation,
                        "IB notice during a historical request"
                    );
                }
                // Items were lost, so the answer is incomplete.
                Ok(SubscriptionItem::Gap(gap)) => return Some(Err(ibapi::Error::Gap(gap))),
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

/// Drain a subscription iterator, stopping at the first `Err` yielded by
/// `iter`, for `fetch_option_chain`. The iterator is a [`DataUntil`], which
/// skips non-fatal notices, so its `Err` is a genuine mid-stream failure.
///
/// `map(&raw, seq)` decodes/validates a raw item; `seq` is the zero-based
/// index among *raw* items received so far. Returning `None` from `map`
/// silently drops an invalid item — a data-quality filter that does **not**
/// count as truncation.
///
/// `on_error(&err)` runs exactly once, when `iter` yields `Err`, so callers
/// can log a stream-specific message before this function records the
/// formatted reason and stops.
///
/// Returns `(items, received, truncation_error)`, where `received` counts
/// *raw* items pulled from `iter` before `map`'s filtering — so it reflects
/// wire truncation rather than data-quality drops.
fn drain_until_error<Raw, Out>(
    iter: impl Iterator<Item = Result<Raw, ibapi::Error>>,
    capacity: usize,
    mut map: impl FnMut(&Raw, usize) -> Option<Out>,
    on_error: impl FnOnce(&ibapi::Error),
) -> (Vec<Out>, usize, Option<String>) {
    let mut items = Vec::with_capacity(capacity);
    let mut received = 0usize;
    let mut truncation_error = None;

    for (seq, item) in iter.enumerate() {
        let raw = match item {
            Ok(raw) => raw,
            // A timeout stops the drain without `on_error`'s truncation message. The reason is
            // still recorded, but the caller does not return it: it fails the whole request
            // through `DataUntil::timed_out`.
            Err(ibapi::Error::Timeout) => {
                truncation_error = Some(ibapi::Error::Timeout.to_string());
                break;
            }
            Err(e) => {
                on_error(&e);
                truncation_error = Some(e.to_string());
                break;
            }
        };
        received += 1;
        if let Some(out) = map(&raw, seq) {
            items.push(out);
        }
    }

    (items, received, truncation_error)
}

/// Which ticks a historical tick request asks for: the terminal it ends with.
trait TickTerminal {
    type Tick;
    /// Send the anchored request `builder` and wait for IB's complete answer.
    fn fetch<A: TickAnchor>(
        &self,
        builder: HistoricalTicksBuilder<'_, Client, A>,
    ) -> Result<Vec<Self::Tick>, ibapi::Error>;
}

/// Trades.
struct Trades;

impl TickTerminal for Trades {
    type Tick = TickLast;
    fn fetch<A: TickAnchor>(
        &self,
        builder: HistoricalTicksBuilder<'_, Client, A>,
    ) -> Result<Vec<TickLast>, ibapi::Error> {
        builder.last()
    }
}

/// Bid/ask quotes.
struct BidAsk(IgnoreSize);

impl TickTerminal for BidAsk {
    type Tick = TickBidAsk;
    fn fetch<A: TickAnchor>(
        &self,
        builder: HistoricalTicksBuilder<'_, Client, A>,
    ) -> Result<Vec<TickBidAsk>, ibapi::Error> {
        builder.bid_ask(self.0)
    }
}

/// Where a historical tick request is anchored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TickAnchorAt {
    /// Ticks forward from this time.
    Start(Timestamp),
    /// Ticks back from this time.
    End(Timestamp),
}

/// Where `request` is anchored: at its `start` if it has one, else at its `end`; `None` without
/// either. IB answers a request given both from its start alone, so the end of such a request is
/// not sent.
fn tick_anchor(request: &HistoricalTickRequest) -> Option<TickAnchorAt> {
    match (request.start, request.end) {
        (Some(start), _) => Some(TickAnchorAt::Start(start)),
        (None, Some(end)) => Some(TickAnchorAt::End(end)),
        (None, None) => None,
    }
}

/// IB's complete answer to `request` for the ticks `terminal` names, anchored as [`tick_anchor`]
/// says.
///
/// A count outside 1-1000 fails with `ibapi`'s validation error, with nothing sent; so does a
/// request with neither a start nor an end.
fn tick_reply<T: TickTerminal>(
    client: &Client,
    request: &HistoricalTickRequest,
    terminal: T,
) -> Result<Vec<T::Tick>, ibapi::Error> {
    let trading_hours = if request.regular_trading_hours_only {
        TradingHours::Regular
    } else {
        TradingHours::Extended
    };
    // A negative count reads as 0, which `ibapi` refuses as it refuses any count outside 1-1000.
    let count = usize::try_from(request.number_of_ticks).unwrap_or(0);
    let builder = client
        .historical_ticks(&request.contract)
        .trading_hours(trading_hours);
    match tick_anchor(request) {
        Some(TickAnchorAt::Start(start)) => {
            terminal.fetch(builder.starting(offset_from_utc(start)).count(count))
        }
        Some(TickAnchorAt::End(end)) => {
            terminal.fetch(builder.ending(offset_from_utc(end)).count(count))
        }
        None => Err(ibapi::Error::InvalidArgument(
            "a historical tick request needs a start or an end".to_owned(),
        )),
    }
}

/// Warn when a historical tick fetch returned fewer raw ticks than requested.
///
/// IB answers a tick request whole, and an error fails the request, so a short
/// answer is IB's complete one: usually the end of the available history within
/// the requested range.
///
/// This is a **best-effort, flag-for-investigation** signal, **not** a
/// precise error indicator: it fires on every legitimately short batch (e.g. the
/// available history ends before `requested` ticks) as well as on truncation.
/// Callers needing completeness guarantees should treat it as a prompt to retry
/// or paginate, not as proof of an error.
///
/// `received` is the count of *raw* ticks pulled from the subscription, before
/// non-finite-price filtering — so this reflects wire truncation rather than
/// data-quality drops (which are warned per-tick elsewhere).
fn warn_if_short_tick_fetch(symbol: &str, received: usize, requested: i32) {
    let requested = usize::try_from(requested).unwrap_or(0);
    if received < requested {
        warn!(
            symbol = %symbol,
            received,
            requested,
            "Historical tick fetch returned fewer ticks than requested; this is \
             usually a legitimate end-of-data boundary (any mid-stream IB error is \
             logged separately). Investigate or paginate if completeness is required."
        );
    }
}

/// Convert an ibapi `TickLast` (historical trade) to a rustrade `PublicTrade`.
///
/// # Arguments
///
/// * `tick` - The IB tick data
/// * `seq` - Sequence index within the batch (for unique ID generation)
///
/// # Side Field
///
/// IB historical tick data does not include trade side (buyer/seller initiated).
/// The `side` field is set to `None`.
///
/// # Returns
///
/// Returns `None` if the price or the size is non-finite (invalid data from IB).
///
/// # Sizes
///
/// `ibapi` reads a size TWS did not send as `0.0`, so such a tick has a zero amount. TWS sent a
/// size on every historical tick `ibapi`'s maintainers probed. Fractional sizes (crypto,
/// fractional shares) are kept.
fn tick_last_to_public_trade(tick: &TickLast, seq: usize) -> Option<PublicTrade> {
    if !tick.price.is_finite() {
        warn!(
            price = tick.price,
            "Historical tick has non-finite price, skipping"
        );
        return None;
    }

    if !tick.size.is_finite() {
        warn!(
            size = tick.size,
            "Historical tick has non-finite size, skipping"
        );
        return None;
    }

    let price = Decimal::try_from(tick.price).ok()?;
    let amount = Decimal::try_from(tick.size).ok()?;

    Some(PublicTrade {
        id: generate_tick_id(tick.time, tick.price, tick.size, seq),
        price,
        amount,
        side: None,
    })
}

/// Parse timestamp from a historical tick, preserving sub-second precision.
///
/// Returns `None` if the Unix timestamp is out of `Timestamp` range.
/// Callers should drop the tick rather than substitute a fabricated time
/// (which would corrupt chronological ordering).
fn parse_tick_timestamp(timestamp: OffsetDateTime) -> Option<Timestamp> {
    let dt = utc_from_offset(timestamp);
    if dt.is_none() {
        warn!(
            unix_timestamp = timestamp.unix_timestamp(),
            "Invalid tick timestamp from IB, skipping tick"
        );
    }
    dt
}

/// Generate a unique ID for a historical tick.
///
/// IB doesn't provide tick IDs, so we generate one from a hash of
/// time + price + size + sequence index. The sequence index ensures
/// uniqueness within a batch when multiple trades have identical
/// (timestamp, price, size) — common since IB timestamps have only
/// 1-second resolution.
///
/// `price` and `size` are hashed through [`f64::to_bits`], because `f64` is not
/// [`Hash`]. The id is a function of the `ibapi` wire type: the same logical
/// tick, hashed with its size as an `Option<f64>` under `ibapi` 4 and 5, has
/// another id.
fn generate_tick_id(
    timestamp: OffsetDateTime,
    price: f64,
    size: f64,
    seq: usize,
) -> smol_str::SmolStr {
    let mut hasher = fnv::FnvHasher::default();
    timestamp.unix_timestamp_nanos().hash(&mut hasher);
    price.to_bits().hash(&mut hasher);
    size.to_bits().hash(&mut hasher);
    seq.hash(&mut hasher);
    format_smolstr!("{:016x}", hasher.finish())
}

/// Convert an ibapi `TickBidAsk` to a rustrade `OrderBookL1`.
///
/// # Returns
///
/// Returns `None` if any price or size is non-finite (invalid data from IB). A
/// size TWS did not send reads as `0.0`, as in [`tick_last_to_public_trade`].
fn tick_bid_ask_to_order_book_l1(tick: &TickBidAsk) -> Option<OrderBookL1> {
    if !tick.price_bid.is_finite() || !tick.price_ask.is_finite() {
        warn!(
            bid = tick.price_bid,
            ask = tick.price_ask,
            "Historical tick has non-finite price, skipping"
        );
        return None;
    }

    if !tick.size_bid.is_finite() || !tick.size_ask.is_finite() {
        warn!(
            size_bid = tick.size_bid,
            size_ask = tick.size_ask,
            "Historical tick has non-finite size, skipping"
        );
        return None;
    }

    let bid_price = Decimal::try_from(tick.price_bid).ok()?;
    let ask_price = Decimal::try_from(tick.price_ask).ok()?;
    let bid_amount = Decimal::try_from(tick.size_bid).ok()?;
    let ask_amount = Decimal::try_from(tick.size_ask).ok()?;

    Some(OrderBookL1 {
        last_update_time: parse_tick_timestamp(tick.time)?,
        best_bid: Some(Level::new(bid_price, bid_amount)),
        best_ask: Some(Level::new(ask_price, ask_amount)),
    })
}

/// Map an ibapi [`BarSize`] to the shared [`IntervalStep`] used to compute a
/// candle's exclusive `close_time` boundary.
///
/// Every bar size is a fixed-length step except `Month`, which is a calendar
/// month (variable length) and must use [`IntervalStep::Months`]. A `Day`/`Week`
/// step is fixed but can still cross a month boundary (e.g. a Jan 31 daily bar →
/// `Feb 1 00:00 UTC`).
fn bar_size_to_step(bar_size: BarSize) -> IntervalStep {
    match bar_size {
        BarSize::Sec => IntervalStep::Fixed(SignedDuration::from_secs(1)),
        BarSize::Sec5 => IntervalStep::Fixed(SignedDuration::from_secs(5)),
        BarSize::Sec10 => IntervalStep::Fixed(SignedDuration::from_secs(10)),
        BarSize::Sec15 => IntervalStep::Fixed(SignedDuration::from_secs(15)),
        BarSize::Sec30 => IntervalStep::Fixed(SignedDuration::from_secs(30)),
        BarSize::Min => IntervalStep::Fixed(SignedDuration::from_mins(1)),
        BarSize::Min2 => IntervalStep::Fixed(SignedDuration::from_mins(2)),
        BarSize::Min3 => IntervalStep::Fixed(SignedDuration::from_mins(3)),
        BarSize::Min4 => IntervalStep::Fixed(SignedDuration::from_mins(4)),
        BarSize::Min5 => IntervalStep::Fixed(SignedDuration::from_mins(5)),
        BarSize::Min10 => IntervalStep::Fixed(SignedDuration::from_mins(10)),
        BarSize::Min15 => IntervalStep::Fixed(SignedDuration::from_mins(15)),
        BarSize::Min20 => IntervalStep::Fixed(SignedDuration::from_mins(20)),
        BarSize::Min30 => IntervalStep::Fixed(SignedDuration::from_mins(30)),
        BarSize::Hour => IntervalStep::Fixed(SignedDuration::from_hours(1)),
        BarSize::Hour2 => IntervalStep::Fixed(SignedDuration::from_hours(2)),
        BarSize::Hour3 => IntervalStep::Fixed(SignedDuration::from_hours(3)),
        BarSize::Hour4 => IntervalStep::Fixed(SignedDuration::from_hours(4)),
        BarSize::Hour8 => IntervalStep::Fixed(SignedDuration::from_hours(8)),
        BarSize::Day => IntervalStep::Fixed(SignedDuration::from_hours(24)),
        BarSize::Week => IntervalStep::Fixed(SignedDuration::from_hours(168)),
        BarSize::Month => IntervalStep::Months(1),
    }
}

/// The open of an ibapi `Bar`: `Bar.date`, where a daily, weekly or monthly bar's calendar date
/// is taken as midnight UTC, and an intraday bar carries its full instant.
///
/// # Errors
///
/// `Err(DataError::Socket(...))` if the instant is outside the [`Timestamp`] range.
pub(super) fn bar_open_time(
    bar: &ibapi::market_data::historical::Bar,
) -> Result<Timestamp, DataError> {
    use ibapi::market_data::historical::BarTimestamp;

    let open = match bar.date {
        BarTimestamp::DateTime(dt) => dt,
        BarTimestamp::Date(d) => d.midnight().assume_utc(),
    };
    utc_from_offset(open)
        .ok_or_else(|| DataError::Socket(format!("IB timestamp {open} out of Timestamp range")))
}

/// Convert an ibapi `Bar` to a rustrade [`Candle`].
///
/// `Bar.date` is the bar's **open** instant; the returned [`Candle::close_time`]
/// is the exclusive end-of-period boundary `open + interval`, computed via the
/// shared [`close_time_from_open`] helper from the requested `bar_size`.
///
/// Consequences of the boundary contract for IBKR consumers:
/// - **Daily/weekly/monthly** bars carry a calendar `Date` (anchored to midnight
///   UTC). The boundary is the **next** UTC period start, **not** the exchange
///   session close — e.g. a Jan 15 daily bar → `close_time = Jan 16 00:00 UTC`,
///   and a monthly Jan bar → `Feb 1 00:00 UTC` (calendar arithmetic, not
///   `+ Duration`). The bar's own date is therefore `close_time − interval`;
///   `close_time.date()` no longer equals the bar's date, so any
///   `group_by(close_time.date())` shifts by one interval. Do **not** compare
///   daily bars by `close_time.date()`.
/// - **Intraday** bars carry a full `OffsetDateTime`; the boundary is `open + interval`.
///
/// Note: `Bar::wap` (volume-weighted average price) is not mapped — rustrade's
/// `Candle` has no VWAP field.
///
/// # Errors
///
/// Returns `Err(DataError::Socket(...))` if the open timestamp or the computed
/// `close_time` falls outside the representable [`Timestamp`] range, or if any
/// price/volume value cannot be converted to `Decimal` (e.g. NaN/Infinity).
pub(super) fn bar_to_candle(
    bar: &ibapi::market_data::historical::Bar,
    bar_size: BarSize,
) -> Result<Candle, DataError> {
    let open_time = bar_open_time(bar)?;

    // close_time is the exclusive end-of-period boundary (open + interval).
    let close_time =
        close_time_from_open(open_time, bar_size_to_step(bar_size)).ok_or_else(|| {
            DataError::Socket(format!(
                "IB candle close_time overflow: open={open_time}, bar_size={bar_size:?}"
            ))
        })?;

    let open =
        Decimal::try_from(bar.open).map_err(|e| DataError::Socket(format!("parse open: {e}")))?;
    let high =
        Decimal::try_from(bar.high).map_err(|e| DataError::Socket(format!("parse high: {e}")))?;
    let low =
        Decimal::try_from(bar.low).map_err(|e| DataError::Socket(format!("parse low: {e}")))?;
    let close =
        Decimal::try_from(bar.close).map_err(|e| DataError::Socket(format!("parse close: {e}")))?;
    // `ibapi` reads volume and trade count as `None` on a bar with no trade data (MIDPOINT,
    // BID, ASK), for which IB sends `-1`. A negative value is still read as unknown rather than
    // passed on as a negative volume or count.
    let volume = bar
        .volume
        .filter(|volume| *volume >= 0.0)
        .map(|volume| {
            Decimal::try_from(volume).map_err(|e| DataError::Socket(format!("parse volume: {e}")))
        })
        .transpose()?;
    let trade_count = bar.count.and_then(|count| u64::try_from(count).ok());

    Ok(Candle {
        close_time,
        open,
        high,
        low,
        close,
        volume,
        trade_count,
        spread: None,
        period: candle_period(open_time, close_time),
    })
}

#[cfg(test)]
// Test code may unwrap/expect freely since panics indicate test failure
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    use time::macros::datetime;

    /// The UTC calendar date and time of an instant.
    fn utc(instant: Timestamp) -> jiff::civil::DateTime {
        jiff::tz::Offset::UTC.to_datetime(instant)
    }

    /// Build an ibapi `Bar` at the given `BarTimestamp` with placeholder OHLCV.
    fn bar_at(
        date: ibapi::market_data::historical::BarTimestamp,
    ) -> ibapi::market_data::historical::Bar {
        ibapi::market_data::historical::Bar {
            date,
            open: 150.0,
            high: 155.0,
            low: 149.0,
            close: 153.5,
            volume: Some(1_000_000.0),
            wap: Some(152.0),
            count: Some(50_000),
        }
    }

    /// Requests are bounded by default, and the bound can be changed or removed.
    #[test]
    fn the_default_config_bounds_requests_at_two_minutes() {
        let config = IbkrHistoricalDataConfig::default();
        assert_eq!(config.request_timeout, Some(StdDuration::from_secs(120)));
        assert_eq!(
            config
                .clone()
                .with_request_timeout(Some(StdDuration::from_secs(5)))
                .request_timeout,
            Some(StdDuration::from_secs(5))
        );
        assert_eq!(config.with_request_timeout(None).request_timeout, None);
    }

    /// A zero timeout is refused before any connection is tried.
    #[test]
    fn a_zero_request_timeout_fails_connect() {
        let config =
            IbkrHistoricalDataConfig::default().with_request_timeout(Some(StdDuration::ZERO));
        let error = IbkrHistoricalData::connect_with("127.0.0.1:1", 1, config).unwrap_err();
        assert!(
            matches!(&error, DataError::Socket(message) if message.contains("one_shot_timeout")),
            "{error:?}"
        );
    }

    /// A bounded request's deadline is its timeout from now; an unbounded one has none.
    #[test]
    fn a_requests_deadline_is_its_timeout_from_now() {
        let before = Instant::now();
        let deadline = deadline(Some(StdDuration::from_secs(60))).unwrap();
        assert!(deadline >= before + StdDuration::from_secs(60));
        assert!(deadline <= Instant::now() + StdDuration::from_secs(60));
        assert_eq!(super::deadline(None), None);
    }

    /// A request that ran out of time is a timeout naming it; any other `ibapi` error stays a
    /// socket error.
    #[test]
    fn a_timed_out_request_is_a_request_timeout() {
        assert_eq!(
            request_error("fetch_candles", ibapi::Error::Timeout),
            DataError::RequestTimeout {
                operation: "fetch_candles".to_owned()
            }
        );
        assert_eq!(
            request_error(
                "fetch_candles",
                ibapi::Error::InvalidArgument("no".to_owned())
            ),
            DataError::Socket(format!(
                "fetch_candles: {}",
                ibapi::Error::InvalidArgument("no".to_owned())
            ))
        );
    }

    #[test]
    fn bar_to_candle_converts_all_fields() {
        use rust_decimal_macros::dec;

        // Intraday hourly bar opening at 16:00 → close_time = open + 1h = 17:00.
        let open = datetime!(2024-01-15 16:00 UTC);
        let bar = bar_at(open.into());

        let candle = bar_to_candle(&bar, BarSize::Hour).unwrap();

        assert_eq!(candle.open, dec!(150));
        assert_eq!(candle.high, dec!(155));
        assert_eq!(candle.low, dec!(149));
        assert_eq!(candle.close, dec!(153.5));
        assert_eq!(candle.volume, Some(dec!(1_000_000)));
        assert_eq!(candle.trade_count, Some(50_000));

        // close_time is the exclusive boundary: open + 1 hour.
        assert_eq!(
            candle.close_time,
            Timestamp::new(open.unix_timestamp(), 0).unwrap() + SignedDuration::from_hours(1)
        );
        assert_eq!(utc(candle.close_time).hour(), 17);
        assert_eq!(candle.period, Some(std::time::Duration::from_secs(3600)));
    }

    #[test]
    fn bar_to_candle_maps_unavailable_sentinel_to_none() {
        // `ibapi` reads IB's "not available" as `None`; a negative value that slips through is
        // read as unknown too, never passed on as a negative volume or count.
        for (volume, count) in [(None, None), (Some(-1.0), Some(-1))] {
            let mut bar = bar_at(datetime!(2024-01-15 16:00 UTC).into());
            bar.volume = volume;
            bar.count = count;

            let candle = bar_to_candle(&bar, BarSize::Hour).unwrap();

            assert_eq!(candle.trade_count, None);
            assert_eq!(candle.volume, None);
        }
    }

    #[test]
    fn bar_to_candle_four_minute_boundary() {
        // `BarSize::Min4` arrived in ibapi 3.3.0. Pin its step here so the arm
        // added to `bar_size_to_step` is the 4-minute one and not a copy-paste
        // of a neighbouring arm — a wrong step silently mislabels every
        // `close_time` for this resolution rather than failing loudly.
        let open = datetime!(2024-01-15 16:00 UTC);
        let bar = bar_at(open.into());

        let candle = bar_to_candle(&bar, BarSize::Min4).unwrap();

        assert_eq!(
            candle.close_time,
            Timestamp::new(open.unix_timestamp(), 0).unwrap() + SignedDuration::from_mins(4)
        );
        assert_eq!(utc(candle.close_time).minute(), 4);
    }

    #[test]
    fn bar_to_candle_daily_boundary_is_next_day() {
        use ibapi::market_data::historical::BarTimestamp;
        use time::macros::date;

        // A Jan 15 daily bar (date-only, midnight UTC) → close_time = Jan 16 00:00 UTC.
        let bar = bar_at(BarTimestamp::Date(date!(2024 - 01 - 15)));
        let candle = bar_to_candle(&bar, BarSize::Day).unwrap();

        assert_eq!(utc(candle.close_time).year(), 2024);
        assert_eq!(utc(candle.close_time).month(), 1);
        assert_eq!(utc(candle.close_time).day(), 16);
        assert_eq!(utc(candle.close_time).hour(), 0);
        // close_time.date() no longer equals the bar's own date (it shifted +1 day).
        assert_ne!(utc(candle.close_time).day(), 15);
    }

    #[test]
    fn bar_to_candle_daily_boundary_crosses_month() {
        use ibapi::market_data::historical::BarTimestamp;
        use time::macros::date;

        // A Jan 31 daily bar → Feb 1 00:00 UTC via Fixed(1 day).
        let bar = bar_at(BarTimestamp::Date(date!(2024 - 01 - 31)));
        let candle = bar_to_candle(&bar, BarSize::Day).unwrap();

        assert_eq!(utc(candle.close_time).month(), 2);
        assert_eq!(utc(candle.close_time).day(), 1);
    }

    #[test]
    fn bar_to_candle_monthly_boundary_is_calendar_month() {
        use ibapi::market_data::historical::BarTimestamp;
        use time::macros::date;

        // A January monthly bar → Feb 1 00:00 UTC via Months(1), NOT +30 days.
        let bar = bar_at(BarTimestamp::Date(date!(2024 - 01 - 01)));
        let candle = bar_to_candle(&bar, BarSize::Month).unwrap();

        assert_eq!(utc(candle.close_time).year(), 2024);
        assert_eq!(utc(candle.close_time).month(), 2);
        assert_eq!(utc(candle.close_time).day(), 1);
        // Overflow / out-of-range boundary is surfaced as DataError, never a
        // silent fallback — covered directly by the helper's unit tests
        // (`close_time_from_open` returns None → DataError here).
    }

    #[test]
    fn historical_request_daily_trades_builder() {
        let contract = Contract::stock("AAPL").build();
        let request = HistoricalRequest::daily_trades(contract, 30);

        assert_eq!(request.contract.symbol.as_str(), "AAPL");
        assert!(request.end_date.is_none());
        assert!(matches!(request.bar_size, BarSize::Day));
        assert!(matches!(request.what_to_show, WhatToShow::Trades));
        assert!(request.regular_trading_hours_only);
    }

    #[test]
    fn historical_tick_request_recent_builder() {
        let contract = Contract::stock("AAPL").build();
        let request = HistoricalTickRequest::recent(contract, 500);

        assert_eq!(request.contract.symbol.as_str(), "AAPL");
        assert!(request.start.is_none());
        assert!(request.end.is_some()); // IB requires start or end to be set
        assert_eq!(request.number_of_ticks, 500);
        assert!(request.regular_trading_hours_only);
    }

    #[test]
    fn historical_tick_request_recent_clamps_to_1000() {
        let contract = Contract::stock("AAPL").build();
        let request = HistoricalTickRequest::recent(contract, 5000);

        assert_eq!(request.number_of_ticks, 1000);
    }

    // ========================================================================
    // Historical Tick Conversion Tests
    // ========================================================================

    fn make_tick_last(unix_time: i64, price: f64, size: f64) -> TickLast {
        use ibapi::market_data::historical::TickAttributeLast;

        TickLast {
            time: time::OffsetDateTime::from_unix_timestamp(unix_time)
                .unwrap_or(time::OffsetDateTime::UNIX_EPOCH),
            attributes: TickAttributeLast {
                past_limit: false,
                unreported: false,
            },
            price,
            size,
            exchange: String::new(),
            special_conditions: String::new(),
        }
    }

    fn make_tick_bid_ask(
        unix_time: i64,
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    ) -> TickBidAsk {
        use ibapi::market_data::historical::TickAttributeBidAsk;

        TickBidAsk {
            time: time::OffsetDateTime::from_unix_timestamp(unix_time)
                .unwrap_or(time::OffsetDateTime::UNIX_EPOCH),
            attributes: TickAttributeBidAsk {
                bid_past_low: false,
                ask_past_high: false,
            },
            price_bid: bid_price,
            price_ask: ask_price,
            size_bid: bid_size,
            size_ask: ask_size,
        }
    }

    #[test]
    fn tick_last_converts_to_public_trade() {
        use rust_decimal_macros::dec;

        let tick = make_tick_last(1700000000, 150.25, 100.0);
        let trade = tick_last_to_public_trade(&tick, 0).unwrap();

        assert_eq!(trade.price, dec!(150.25));
        assert_eq!(trade.amount, dec!(100));
        assert!(trade.side.is_none());
        assert!(!trade.id.is_empty());
    }

    #[test]
    fn tick_last_rejects_non_finite_price() {
        let tick = make_tick_last(1700000000, f64::NAN, 100.0);
        assert!(tick_last_to_public_trade(&tick, 0).is_none());

        let tick = make_tick_last(1700000000, f64::INFINITY, 100.0);
        assert!(tick_last_to_public_trade(&tick, 0).is_none());
    }

    /// A fractional size such as `0.5` is kept, as on crypto and fractional-share feeds.
    #[test]
    fn tick_last_preserves_fractional_size() {
        use rust_decimal_macros::dec;

        let tick = make_tick_last(1700000000, 150.25, 0.5);
        let trade = tick_last_to_public_trade(&tick, 0).expect("fractional size is valid");

        assert_eq!(trade.amount, dec!(0.5));
    }

    /// A non-finite size is as unusable as a non-finite price.
    #[test]
    fn tick_last_with_non_finite_size_is_dropped() {
        let nan = make_tick_last(1700000000, 150.25, f64::NAN);
        assert!(tick_last_to_public_trade(&nan, 0).is_none());

        let inf = make_tick_last(1700000000, 150.25, f64::INFINITY);
        assert!(tick_last_to_public_trade(&inf, 0).is_none());
    }

    /// A zero size is kept: `ibapi` reads one TWS did not send as zero too.
    #[test]
    fn tick_last_keeps_a_real_zero_size() {
        use rust_decimal_macros::dec;

        let tick = make_tick_last(1700000000, 150.25, 0.0);
        let trade = tick_last_to_public_trade(&tick, 0).expect("a reported zero is real data");

        assert_eq!(trade.amount, dec!(0));
    }

    /// Fractional book sizes survive the same way trade sizes do.
    #[test]
    fn tick_bid_ask_preserves_fractional_sizes() {
        use rust_decimal_macros::dec;

        let tick = make_tick_bid_ask(1700000000, 150.00, 0.25, 150.05, 0.75);
        let l1 = tick_bid_ask_to_order_book_l1(&tick).expect("fractional sizes are valid");

        assert_eq!(l1.best_bid.expect("bid").amount, dec!(0.25));
        assert_eq!(l1.best_ask.expect("ask").amount, dec!(0.75));
    }

    #[test]
    fn tick_last_generates_unique_ids() {
        let tick1 = make_tick_last(1700000000, 150.25, 100.0);
        let tick2 = make_tick_last(1700000001, 150.25, 100.0);
        let tick3 = make_tick_last(1700000000, 150.26, 100.0);

        let id1 = generate_tick_id(tick1.time, tick1.price, tick1.size, 0);
        let id2 = generate_tick_id(tick2.time, tick2.price, tick2.size, 0);
        let id3 = generate_tick_id(tick3.time, tick3.price, tick3.size, 0);

        assert_ne!(id1, id2);
        assert_ne!(id1, id3);
        assert_ne!(id2, id3);
    }

    #[test]
    fn tick_last_same_data_same_seq_same_id() {
        let tick1 = make_tick_last(1700000000, 150.25, 100.0);
        let tick2 = make_tick_last(1700000000, 150.25, 100.0);

        let id1 = generate_tick_id(tick1.time, tick1.price, tick1.size, 0);
        let id2 = generate_tick_id(tick2.time, tick2.price, tick2.size, 0);

        assert_eq!(id1, id2);
    }

    #[test]
    fn tick_last_same_data_different_seq_different_id() {
        let tick1 = make_tick_last(1700000000, 150.25, 100.0);
        let tick2 = make_tick_last(1700000000, 150.25, 100.0);

        let id1 = generate_tick_id(tick1.time, tick1.price, tick1.size, 0);
        let id2 = generate_tick_id(tick2.time, tick2.price, tick2.size, 1);

        assert_ne!(id1, id2);
    }

    #[test]
    fn tick_bid_ask_converts_to_order_book_l1() {
        use rust_decimal_macros::dec;

        let tick = make_tick_bid_ask(1700000000, 150.00, 500.0, 150.05, 300.0);
        let l1 = tick_bid_ask_to_order_book_l1(&tick).unwrap();

        let bid = l1.best_bid.unwrap();
        let ask = l1.best_ask.unwrap();

        assert_eq!(bid.price, dec!(150.00));
        assert_eq!(bid.amount, dec!(500));
        assert_eq!(ask.price, dec!(150.05));
        assert_eq!(ask.amount, dec!(300));
        assert_eq!(l1.last_update_time.as_second(), 1700000000);
    }

    #[test]
    fn tick_bid_ask_rejects_non_finite_prices() {
        let tick = make_tick_bid_ask(1700000000, f64::NAN, 500.0, 150.05, 300.0);
        assert!(tick_bid_ask_to_order_book_l1(&tick).is_none());

        let tick = make_tick_bid_ask(1700000000, 150.00, 500.0, f64::INFINITY, 300.0);
        assert!(tick_bid_ask_to_order_book_l1(&tick).is_none());
    }

    #[test]
    fn parse_tick_timestamp_converts_correctly() {
        let ts = time::OffsetDateTime::from_unix_timestamp(1700000000).unwrap();
        let dt = parse_tick_timestamp(ts).unwrap();

        assert_eq!(dt.as_second(), 1700000000);
        assert_eq!(dt.subsec_nanosecond(), 0);
    }

    #[test]
    fn parse_tick_timestamp_preserves_subsecond_nanos() {
        let ts =
            time::OffsetDateTime::from_unix_timestamp_nanos(1_700_000_000_123_456_789).unwrap();
        let dt = parse_tick_timestamp(ts).unwrap();

        assert_eq!(dt.as_second(), 1700000000);
        assert_eq!(dt.subsec_nanosecond(), 123_456_789);
    }

    // ========================================================================
    // Short-fetch warning
    // ========================================================================
    //
    // `warn_if_short_tick_fetch` has no return value to assert on — it only
    // emits a `tracing` warning. These tests exercise the threshold/conversion
    // logic for panic-freedom and document the intended boundary (fires on
    // `received < requested`, silent on `>=`, and the negative-`i32` guard).

    #[test]
    fn warn_if_short_tick_fetch_threshold_is_panic_free() {
        // received < requested → would warn
        warn_if_short_tick_fetch("AAPL", 500, 1000);
        // received == requested → silent
        warn_if_short_tick_fetch("AAPL", 1000, 1000);
        // received > requested (defensive; IB caps at requested) → silent
        warn_if_short_tick_fetch("AAPL", 1001, 1000);
        // zero requested → silent (0 < 0 is false)
        warn_if_short_tick_fetch("AAPL", 0, 0);
    }

    #[test]
    fn warn_if_short_tick_fetch_clamps_negative_requested_to_zero() {
        // A negative `number_of_ticks` must not panic on the i32→usize cast;
        // it clamps to 0, so any non-negative `received` is treated as complete.
        warn_if_short_tick_fetch("AAPL", 0, -1);
        warn_if_short_tick_fetch("AAPL", 5, i32::MIN);
    }

    // ========================================================================
    // tick_anchor: where a tick request is anchored
    // ========================================================================

    fn tick_request(start: Option<i64>, end: Option<i64>) -> HistoricalTickRequest {
        let at = |second| Timestamp::from_second(second).unwrap();
        HistoricalTickRequest {
            contract: Contract::default(),
            start: start.map(at),
            end: end.map(at),
            number_of_ticks: 10,
            regular_trading_hours_only: true,
        }
    }

    #[test]
    fn a_tick_request_is_anchored_at_its_start_even_with_an_end() {
        let start = Timestamp::from_second(100).unwrap();
        assert_eq!(
            tick_anchor(&tick_request(Some(100), None)),
            Some(TickAnchorAt::Start(start))
        );
        assert_eq!(
            tick_anchor(&tick_request(Some(100), Some(200))),
            Some(TickAnchorAt::Start(start))
        );
    }

    #[test]
    fn a_tick_request_with_only_an_end_is_anchored_there() {
        assert_eq!(
            tick_anchor(&tick_request(None, Some(200))),
            Some(TickAnchorAt::End(Timestamp::from_second(200).unwrap()))
        );
    }

    #[test]
    fn a_tick_request_with_neither_has_no_anchor() {
        assert_eq!(tick_anchor(&tick_request(None, None)), None);
    }

    /// An exchange names a futures underlying's exchange, so it is refused for any other
    /// underlying, and a request without one is sent for any.
    #[test]
    fn an_option_chain_exchange_is_taken_for_a_future_only() {
        assert!(check_option_chain_exchange(Some("CME"), &SecurityType::Future).is_ok());
        for security_type in [
            SecurityType::Stock,
            SecurityType::Index,
            SecurityType::Future,
        ] {
            assert!(check_option_chain_exchange(None, &security_type).is_ok());
        }
        for security_type in [SecurityType::Stock, SecurityType::Index] {
            assert!(matches!(
                check_option_chain_exchange(Some("CBOE"), &security_type),
                Err(DataError::Socket(reason)) if reason.contains("CBOE")
            ));
        }
    }

    // ========================================================================
    // drain_until_error: the option chain's drain loop
    // ========================================================================
    //
    // These drive it with `OptionChain` items, the `fetch_option_chain` usage,
    // whose truncation branch the live integration tests cannot reach without
    // a real IB Gateway.

    fn make_option_chain(exchange: &str) -> ibapi::contracts::OptionChain {
        ibapi::contracts::OptionChain {
            underlying_contract_id: 265598,
            trading_class: "AAPL".to_string(),
            multiplier: "100".to_string(),
            exchange: exchange.to_string(),
            expirations: vec!["20300118".parse().unwrap()],
            strikes: vec![100.0, 105.0],
        }
    }

    #[test]
    fn drain_until_error_keeps_entries_decoded_before_the_error() {
        // Two good chains, then an IB error, then a chain that must never be
        // reached because iteration stops at the first `Err`.
        let items: Vec<Result<ibapi::contracts::OptionChain, ibapi::Error>> = vec![
            Ok(make_option_chain("SMART")),
            Ok(make_option_chain("CBOE")),
            Err(ibapi::Error::InvalidArgument("pacing violation".into())),
            Ok(make_option_chain("NASDAQOM")),
        ];
        let mut on_error_calls = 0;

        let (entries, received, truncation_error) = drain_until_error(
            items.into_iter(),
            16,
            |chain, _seq| Some(OptionChainEntry::from_ib(chain)),
            |_e| on_error_calls += 1,
        );

        assert_eq!(
            entries
                .iter()
                .map(|e| e.exchange.as_str())
                .collect::<Vec<_>>(),
            vec!["SMART", "CBOE"],
            "entries decoded before the error are preserved; later ones dropped"
        );
        assert_eq!(received, 2, "raw items received before the error");
        // Substring, not exact match: the "error occurred: " prefix is
        // ibapi's thiserror wording, and `truncation_error`'s own contract
        // says not to match on the string contents.
        assert!(
            truncation_error
                .as_deref()
                .is_some_and(|reason| reason.contains("pacing violation")),
            "the formatted ibapi::Error must be recorded, got {truncation_error:?}"
        );
        assert_eq!(on_error_calls, 1, "on_error fires exactly once");
    }

    #[test]
    fn drain_until_error_clean_end_reports_no_truncation() {
        let items: Vec<Result<ibapi::contracts::OptionChain, ibapi::Error>> = vec![
            Ok(make_option_chain("SMART")),
            Ok(make_option_chain("CBOE")),
        ];

        let (entries, received, truncation_error) = drain_until_error(
            items.into_iter(),
            16,
            |chain, _seq| Some(OptionChainEntry::from_ib(chain)),
            |_e| panic!("on_error must not fire when the stream never yields Err"),
        );

        assert_eq!(entries.len(), 2);
        assert_eq!(received, 2);
        assert_eq!(truncation_error, None);
    }

    /// A timeout ends the drain without `on_error`'s truncation message. Its reason is still
    /// recorded; the caller then fails the request instead of returning it.
    #[test]
    fn drain_until_error_stops_at_a_timeout_without_on_error() {
        let items: Vec<Result<ibapi::contracts::OptionChain, ibapi::Error>> =
            vec![Ok(make_option_chain("SMART")), Err(ibapi::Error::Timeout)];

        let (entries, received, truncation_error) = drain_until_error(
            items.into_iter(),
            16,
            |chain, _seq| Some(OptionChainEntry::from_ib(chain)),
            |_e| panic!("on_error must not fire for a timeout"),
        );

        assert_eq!((entries.len(), received), (1, 1));
        assert!(truncation_error.is_some());
    }

    /// One answer of a [`Scripted`] subscription.
    enum Answer {
        Item(Result<SubscriptionItem<u32>, ibapi::Error>),
        /// Nothing arrives: a bounded read waits out its timeout, then answers `None`.
        Silent,
        /// The channel closed before the end marker: `None` at once, not ended.
        Closed,
        /// The end marker: `None`, ended.
        End,
    }

    /// A scripted subscription: each read pops the next answer, and the end once they run out.
    struct Scripted {
        answers: std::cell::RefCell<std::collections::VecDeque<Answer>>,
        ended: std::cell::Cell<bool>,
    }

    impl Scripted {
        fn new(answers: Vec<Answer>) -> Self {
            Self {
                answers: std::cell::RefCell::new(answers.into()),
                ended: std::cell::Cell::new(false),
            }
        }

        fn read(
            &self,
            timeout: Option<StdDuration>,
        ) -> Option<Result<SubscriptionItem<u32>, ibapi::Error>> {
            let answer = self.answers.borrow_mut().pop_front().unwrap_or(Answer::End);
            match answer {
                Answer::Item(item) => Some(item),
                Answer::Silent => {
                    let timeout = timeout.expect("an unbounded read of silence never returns");
                    std::thread::sleep(timeout);
                    None
                }
                Answer::Closed => None,
                Answer::End => {
                    self.ended.set(true);
                    None
                }
            }
        }
    }

    impl TimedItems for Scripted {
        type Item = u32;
        fn next_item(&self) -> Option<Result<SubscriptionItem<u32>, ibapi::Error>> {
            self.read(None)
        }
        fn next_item_within(
            &self,
            timeout: StdDuration,
        ) -> Option<Result<SubscriptionItem<u32>, ibapi::Error>> {
            self.read(Some(timeout))
        }
        fn ended(&self) -> bool {
            self.ended.get()
        }
    }

    fn notice() -> ibapi::notices::Notice {
        ibapi::notices::Notice {
            request_id: None,
            code: 2104,
            message: "farm ok".to_owned(),
            error_time: None,
            advanced_order_reject_json: None,
        }
    }

    fn far_deadline() -> Option<Instant> {
        Some(Instant::now() + StdDuration::from_secs(60))
    }

    /// Data is yielded, notices skipped, and a subscription that ends before the deadline is not
    /// a timeout.
    #[test]
    fn data_until_reads_data_to_the_end() {
        for deadline in [None, far_deadline()] {
            let scripted = Scripted::new(vec![
                Answer::Item(Ok(SubscriptionItem::Data(1))),
                Answer::Item(Ok(SubscriptionItem::Notice(notice()))),
                Answer::Item(Ok(SubscriptionItem::Data(2))),
                Answer::End,
            ]);
            let mut data = DataUntil::new(&scripted, deadline, "test");
            let items: Vec<_> = (&mut data).collect::<Result<_, _>>().unwrap();
            assert_eq!(items, vec![1, 2], "{deadline:?}");
            assert_eq!(data.timed_out(), Ok(()));
        }
    }

    /// Nothing arriving while the subscription is still open is the time running out: one
    /// `Timeout` item, then the end, and the request fails with `RequestTimeout`.
    #[test]
    fn data_until_times_out_when_nothing_arrives_in_time() {
        let scripted = Scripted::new(vec![
            Answer::Item(Ok(SubscriptionItem::Data(1))),
            Answer::Silent,
        ]);
        let deadline = Instant::now() + StdDuration::from_millis(20);
        let mut data = DataUntil::new(&scripted, Some(deadline), "test");
        assert!(matches!(data.next(), Some(Ok(1))));
        assert!(matches!(data.next(), Some(Err(ibapi::Error::Timeout))));
        assert!(data.next().is_none());
        assert_eq!(
            data.timed_out(),
            Err(DataError::RequestTimeout {
                operation: "test".to_owned()
            })
        );
    }

    /// A gap, items the subscription lost, ends the answer with an error, so that it is recorded as
    /// a truncation rather than returned as complete.
    #[test]
    fn data_until_reports_a_gap_as_an_error() {
        let scripted = Scripted::new(vec![
            Answer::Item(Ok(SubscriptionItem::Data(1))),
            Answer::Item(Ok(SubscriptionItem::Gap(
                ibapi::subscriptions::Gap::Reconnected,
            ))),
            Answer::Item(Ok(SubscriptionItem::Data(2))),
        ]);
        let mut data = DataUntil::new(&scripted, far_deadline(), "test");
        assert!(matches!(data.next(), Some(Ok(1))));
        assert!(matches!(
            data.next(),
            Some(Err(ibapi::Error::Gap(
                ibapi::subscriptions::Gap::Reconnected
            )))
        ));
    }

    /// A deadline already past times out without reading.
    #[test]
    fn data_until_times_out_at_a_passed_deadline() {
        let scripted = Scripted::new(vec![Answer::Item(Ok(SubscriptionItem::Data(1)))]);
        let mut data = DataUntil::new(&scripted, Some(Instant::now()), "test");
        assert!(matches!(data.next(), Some(Err(ibapi::Error::Timeout))));
        assert_eq!(scripted.answers.borrow().len(), 1, "nothing was read");
    }

    /// A channel that closes before the end marker, well before any deadline, is an unexpected
    /// end, not a timeout: the caller records a truncation and the request does not fail.
    #[test]
    fn data_until_reports_a_closed_channel_as_an_unexpected_end() {
        for deadline in [None, far_deadline()] {
            let scripted = Scripted::new(vec![
                Answer::Item(Ok(SubscriptionItem::Data(1))),
                Answer::Closed,
            ]);
            let mut data = DataUntil::new(&scripted, deadline, "test");
            assert!(matches!(data.next(), Some(Ok(1))), "{deadline:?}");
            assert!(
                matches!(data.next(), Some(Err(ibapi::Error::UnexpectedEndOfStream))),
                "{deadline:?}"
            );
            assert_eq!(data.timed_out(), Ok(()), "{deadline:?}");
        }
    }

    /// A subscription error passes through, and is not a timeout.
    #[test]
    fn data_until_passes_a_subscription_error_through() {
        let scripted = Scripted::new(vec![Answer::Item(Err(ibapi::Error::InvalidArgument(
            "no".to_owned(),
        )))]);
        let mut data = DataUntil::new(&scripted, far_deadline(), "test");
        assert!(matches!(
            data.next(),
            Some(Err(ibapi::Error::InvalidArgument(_)))
        ));
        assert_eq!(data.timed_out(), Ok(()));
    }
}
