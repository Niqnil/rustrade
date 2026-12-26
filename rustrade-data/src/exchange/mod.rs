use self::subscription::ExchangeSub;
use crate::{
    MarketStream, SnapshotFetcher,
    instrument::InstrumentData,
    subscriber::{Subscriber, validator::SubscriptionValidator},
    subscription::{Map, SubscriptionKind},
};
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    Validator, error::SocketError, protocol::websocket::WsMessage, subscription::SubscriptionId,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{fmt::Debug, time::Duration};
use url::Url;

/// `BinanceSpot` & `BinanceFuturesUsd` [`Connector`] and [`StreamSelector`] implementations.
pub mod binance;

/// `Bitfinex` [`Connector`] and [`StreamSelector`] implementations.
pub mod bitfinex;

/// `Bitmex [`Connector`] and [`StreamSelector`] implementations.
pub mod bitmex;

/// `Bybit` ['Connector'] and ['StreamSelector'] implementation
pub mod bybit;

/// `Coinbase` [`Connector`] and [`StreamSelector`] implementations.
pub mod coinbase;

/// `GateioSpot`, `GateioFuturesUsd` & `GateioFuturesBtc` [`Connector`] and [`StreamSelector`]
/// implementations.
pub mod gateio;

/// `Kraken` [`Connector`] and [`StreamSelector`] implementations.
pub mod kraken;

/// `Okx` [`Connector`] and [`StreamSelector`] implementations.
pub mod okx;

/// `Hyperliquid` and `HyperliquidSpot` `Connector` and `StreamSelector` implementations (behind `hyperliquid` feature).
#[cfg(feature = "hyperliquid")]
pub mod hyperliquid;

/// `Ibkr` market data stream (behind `ibkr` feature).
#[cfg(feature = "ibkr")]
pub mod ibkr;

/// `Alpaca` market data stream (behind `alpaca` feature).
#[cfg(feature = "alpaca")]
pub mod alpaca;

/// `Databento` historical and live market data (behind `databento` feature).
#[cfg(feature = "databento")]
pub mod databento;

/// `Massive` (formerly Polygon.io) market data (behind `massive` feature).
#[cfg(feature = "massive")]
pub mod massive;

// No `///` here, unlike its siblings: that file carries its own `//!` documentation, and supplying
// both makes rustdoc resolve the file's inner links in THIS module's scope rather than the child's,
// so every one of them renders as dead text. Its summary and the redistribution warning open that
// file's first paragraph instead.
#[cfg(feature = "lse")]
pub mod lse;

// No `///` here, for the reason given on `lse` above.
#[cfg(feature = "thetadata")]
pub mod thetadata;

// No `///` here, for the reason given on `lse` above.
#[cfg(feature = "sec-edgar")]
pub mod sec_edgar;

// No `///` here, for the reason given on `lse` above.
#[cfg(feature = "alpha-vantage")]
pub mod alpha_vantage;

// No `///` here, for the reason given on `lse` above.
#[cfg(feature = "us-treasury")]
pub mod us_treasury;

// No `///` here, for the reason given on `lse` above.
#[cfg(feature = "cboe")]
pub mod cboe;

// No `///` here, for the reason given on `lse` above.
#[cfg(feature = "federal-reserve")]
pub mod federal_reserve;

/// New York wall-clock times, shared by the providers that report US market times without an
/// offset.
#[cfg(any(
    feature = "thetadata",
    feature = "sec-edgar",
    feature = "alpha-vantage",
    feature = "us-treasury",
    feature = "cboe"
))]
pub(crate) mod new_york;

// Documented by its own inner docs, whose links resolve in the module: an outer doc here would
// make rustdoc resolve them from this module instead.
pub mod allowance;

/// Strict reading of CSV cells, shared by the providers whose files are read whole.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
pub(crate) mod csv_cell;

/// Even request spacing, shared by the REST providers whose limits are a request rate.
#[cfg(feature = "_paced-rest")]
pub(crate) mod pacer;

/// OSI option contract symbols, shared by the providers that spell contracts that way.
#[cfg(any(feature = "lse", feature = "massive"))]
pub(crate) mod osi;

/// Conversions between the `time` crate's `OffsetDateTime`, which the IBKR and Databento client
/// libraries use, and this crate's timestamps.
#[cfg(any(feature = "ibkr", feature = "databento"))]
pub(crate) mod offset_date_time;

/// Defines the generic [`ExchangeSub`] containing a market and channel combination used by an
/// exchange [`Connector`] to build [`WsMessage`] subscription payloads.
pub mod subscription;

/// Internal HTTP helpers shared by the REST-based exchange integrations: error-path body reads
/// (Massive, IBKR Flex, Binance and others), the request-paced clients' timeouts and builder, and
/// the file fetch of the file-reading clients (US Treasury, Cboe).
///
/// Not feature-gated as a whole: the Binance surface is always compiled and uses the error-path
/// helpers, so every REST client bounds those reads identically. The rest is gated on its users.
pub(crate) mod http;

/// Default [`Duration`] the [`Connector::SubValidator`] will wait to receive all success responses to actioned
/// `Subscription` requests.
pub const DEFAULT_SUBSCRIPTION_TIMEOUT: Duration = Duration::from_secs(10);

/// Defines the [`MarketStream`] kind associated with an exchange
/// `Subscription` [`SubscriptionKind`].
///
/// ### Notes
/// Must be implemented by an exchange [`Connector`] if it supports a specific
/// [`SubscriptionKind`].
pub trait StreamSelector<Instrument, Kind>
where
    Self: Connector,
    Instrument: InstrumentData,
    Kind: SubscriptionKind,
{
    type SnapFetcher: SnapshotFetcher<Self, Kind>;
    type Stream: MarketStream<Self, Instrument, Kind>;
}

/// Primary exchange abstraction. Defines how to translate this crate's types into exchange specific
/// types, as well as connecting, subscribing, and interacting with the exchange server.
///
/// ### Notes
/// This must be implemented for a new exchange integration!
pub trait Connector
where
    Self: Clone + Default + Debug + for<'de> Deserialize<'de> + Serialize + Sized,
{
    /// Unique identifier for the exchange server being connected with.
    const ID: ExchangeId;

    /// Type that defines how to translate a `Subscription` into an exchange specific
    /// channel to be subscribed to.
    ///
    /// ### Examples
    /// - [`BinanceChannel("@depth@100ms")`](binance::channel::BinanceChannel)
    /// - [`KrakenChannel("trade")`](kraken::channel::KrakenChannel)
    type Channel: AsRef<str>;

    /// Type that defines how to translate a
    /// `Subscription` into an exchange specific market that
    /// can be subscribed to.
    ///
    /// ### Examples
    /// - [`BinanceMarket("btcusdt")`](binance::market::BinanceMarket)
    /// - [`KrakenMarket("BTC/USDT")`](kraken::market::KrakenMarket)
    type Market: AsRef<str>;

    /// [`Subscriber`] type that establishes a connection with the exchange server, and actions
    /// `Subscription`s over the socket.
    type Subscriber: Subscriber;

    /// [`SubscriptionValidator`] type that listens to responses from the exchange server and
    /// validates if the actioned `Subscription`s were
    /// successful.
    type SubValidator: SubscriptionValidator;

    /// Deserialisable type that the [`Self::SubValidator`] expects to receive from the exchange server in
    /// response to the `Subscription` [`Self::requests`]
    /// sent over the [`WebSocket`](rustrade_integration::protocol::websocket::WebSocket). Implements
    /// [`Validator`] in order to determine if [`Self`]
    /// communicates a successful `Subscription` outcome.
    type SubResponse: Validator<Error = SocketError> + Debug + DeserializeOwned;

    /// Base [`Url`] of the exchange server being connected with.
    fn url() -> Result<Url, url::ParseError>;

    /// Defines [`PingInterval`] of custom application-level
    /// [`WebSocket`](rustrade_integration::protocol::websocket::WebSocket) pings for the exchange
    /// server being connected with.
    ///
    /// Defaults to `None`, meaning that no custom pings are sent.
    fn ping_interval() -> Option<PingInterval> {
        None
    }

    /// Defines how to translate a collection of [`ExchangeSub`]s into the [`WsMessage`]
    /// subscription payloads sent to the exchange server.
    fn requests(exchange_subs: Vec<ExchangeSub<Self::Channel, Self::Market>>) -> Vec<WsMessage>;

    /// Number of `Subscription` responses expected from the
    /// exchange server in responses to the requests send. Used to validate all
    /// `Subscription`s were accepted.
    fn expected_responses<InstrumentKey>(map: &Map<InstrumentKey>) -> usize {
        map.0.len()
    }

    /// The subscription a successful [`Self::SubResponse`] acknowledges, as the [`SubscriptionId`]
    /// the mapper keyed it under.
    ///
    /// Lets a failed validation name the subscriptions left unacknowledged. Defaults to `None`,
    /// for venues that acknowledge a whole batch at once or do not echo the subscription; the
    /// failure then names the whole batch. An override must build exactly the identifier the
    /// mapper produced: one that never matches makes the failure name the whole batch too.
    fn acknowledged_subscription(_response: &Self::SubResponse) -> Option<SubscriptionId> {
        None
    }

    /// Expected [`Duration`] the [`SubscriptionValidator`] will wait to receive all success
    /// responses to actioned `Subscription` requests.
    fn subscription_timeout() -> Duration {
        DEFAULT_SUBSCRIPTION_TIMEOUT
    }

    /// How long establishing a connection to the venue may take (the TCP connect, the TLS
    /// handshake and the WebSocket upgrade together) before the attempt is abandoned with
    /// [`DataError::ConnectTimeout`](crate::error::DataError::ConnectTimeout).
    ///
    /// A connect timeout set in the subscriber's network options ([`Subscriber::network`])
    /// replaces it.
    ///
    /// Defaults to
    /// [`DEFAULT_CONNECT_TIMEOUT`](rustrade_integration::protocol::websocket::DEFAULT_CONNECT_TIMEOUT).
    fn connect_timeout() -> Duration {
        rustrade_integration::protocol::websocket::DEFAULT_CONNECT_TIMEOUT
    }
}

/// Used when an exchange has servers different
/// [`InstrumentKind`](rustrade_instrument::instrument::kind::InstrumentKind) market data on distinct servers,
/// allowing all the [`Connector`] logic to be identical apart from what this trait provides.
///
/// ### Examples
/// - [`BinanceServerSpot`](binance::spot::BinanceServerSpot)
/// - [`BinanceServerFuturesUsd`](binance::futures::BinanceServerFuturesUsd)
pub trait ExchangeServer: Default + Debug + Clone + Send {
    const ID: ExchangeId;
    fn websocket_url() -> &'static str;
}

/// Defines the frequency and construction function for custom
/// [`WebSocket`](rustrade_integration::protocol::websocket::WebSocket) pings - used for exchanges
/// that require additional application-level pings.
#[derive(Debug)]
pub struct PingInterval {
    pub interval: tokio::time::Interval,
    pub ping: fn() -> WsMessage,
}
