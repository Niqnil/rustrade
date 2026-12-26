//! Alpaca market data connectors for US equities and crypto.
//!
//! Connects to Alpaca's market data WebSocket streams:
//! - IEX: `wss://stream.data.alpaca.markets/v2/iex` (free, US equities)
//! - SIP: `wss://stream.data.alpaca.markets/v2/sip` (paid, consolidated tape)
//! - Crypto: `wss://stream.data.alpaca.markets/v1beta3/crypto/us`
//!
//! # Testing Status
//!
//! **Tested in CI against Alpaca's live streams (free tier):**
//! - Crypto streaming: trades and quotes, on every pull request that changes code, except those
//!   from forks and Dependabot
//! - IEX equity streaming: trades and quotes, weekly, during market hours
//!
//! **NOT tested (requires Algo Trader Plus subscription):**
//! - SIP equity streaming — implemented but unverified against real endpoints
//!
//! # Authentication
//!
//! Alpaca requires authentication via [`AlpacaCredentials`](crate::exchange::alpaca::AlpacaCredentials). Credentials can be:
//! - Loaded from environment variables via [`AlpacaCredentials::from_env()`](crate::exchange::alpaca::AlpacaCredentials::from_env)
//! - Provided explicitly via [`AlpacaCredentials::new()`](crate::exchange::alpaca::AlpacaCredentials::new)
//!
//! Auth message is sent immediately after WebSocket connection, before subscriptions.
//!
//! # One connection per feed
//!
//! Alpaca allows an account one market data connection per feed and refuses a second with
//! `connection limit exceeded`. Every stream an
//! [`AlpacaSubscriber`](crate::exchange::alpaca::AlpacaSubscriber) and its clones open on a feed
//! shares one socket to it, so trades and quotes — any number of symbols, over any number of
//! `subscribe` calls — can stream together. Pass clones of one subscriber to every stream on the
//! account; see [`AlpacaSubscriber`](crate::exchange::alpaca::AlpacaSubscriber) and
//! [`connection`](crate::exchange::alpaca::connection) for the details.
//!
//! # Example
//!
//! ```ignore
//! use rustrade_data::exchange::alpaca::{AlpacaCredentials, AlpacaSubscriber, AlpacaIex};
//! use rustrade_data::streams::Streams;
//! use rustrade_data::subscription::trade::PublicTrades;
//!
//! // Load credentials at construction time (fails fast if env vars missing)
//! let subscriber = AlpacaSubscriber::from_env()?;
//!
//! let streams = Streams::<PublicTrades>::builder()
//!     .subscribe(subscriber, [(AlpacaIex::default(), "AAPL", "USD", PublicTrades)])
//!     .init()
//!     .await?;
//! ```
//!
//! # Connectors
//!
//! - [`AlpacaIex`](crate::exchange::alpaca::AlpacaIex): Free IEX feed for US equities
//! - [`AlpacaSip`](crate::exchange::alpaca::AlpacaSip): Paid consolidated SIP feed (untested — requires subscription)
//! - [`AlpacaCrypto`](crate::exchange::alpaca::AlpacaCrypto): Crypto market data
//!
//! # Supported Streams
//!
//! - [`PublicTrades`](crate::subscription::trade::PublicTrades): Real-time trades
//! - [`Quotes`](crate::subscription::quote::Quotes): Real-time quotes — IEX's own top of book on
//!   the IEX feed, the NBBO on SIP, Alpaca's crypto venue on crypto
//! - [`OrderBooksL1`](crate::subscription::book::OrderBooksL1): the same quotes as a top of book,
//!   read from the same `quotes` channel. This is the kind
//!   [`DynamicStreams`](crate::streams::builder::dynamic::DynamicStreams) serves, since the engine's
//!   market data carries a top of book rather than a quote. A side Alpaca publishes at a zero price
//!   has no quote and is `None`.
//! - [`TradingStatuses`](crate::subscription::trading_status::TradingStatuses): halts, pauses and
//!   resumptions, from the `statuses` channel. Stock feeds only. See
//!   [`status`](crate::exchange::alpaca::status) for how Alpaca's codes map, and which are not
//!   reported.
//! - [`PriceBands`](crate::subscription::price_band::PriceBands): Limit Up-Limit Down bands, from
//!   the `lulds` channel. Stock feeds only. See [`luld`](crate::exchange::alpaca::luld).
//!
//! The crypto feed publishes no trading status or price bands, so a crypto subscription to either
//! does not compile. Alpaca does not say which stock feeds carry them: the IEX feed accepts the
//! subscriptions, but whether it sends status and band messages has not been confirmed. Alpaca
//! refuses a channel a feed or plan lacks with an error, which fails the subscribe.
//!
//! # Subscription confirmation
//!
//! Alpaca answers a subscribe with one frame naming every symbol the connection holds.
//! Initialisation does not return until **every** requested symbol has been named; if any is
//! still outstanding when the subscription timeout expires, the subscribe fails and names what was
//! missing. A partial subscription is therefore an error rather than a quietly reduced stream. The
//! [`AlpacaSubscriber`](crate::exchange::alpaca::AlpacaSubscriber) confirms each subscribe on the
//! connection it shares.
//!
//! **A confirmed symbol is not a promise of prompt data.** Alpaca's crypto feed publishes a quote
//! when top-of-book changes, so the delay before a given symbol first ticks is large and highly
//! variable -- 1s, 15s, 96s and 132s for four symbols confirmed on one connection in a single
//! 300s window. Callers must not infer a failed subscription from silence, and must not use the
//! first event as a readiness signal for any particular instrument.

use self::{
    channel::AlpacaChannel,
    connection::{AlpacaAttachment, AlpacaConnections, AttachRequest, Slot},
    decode::AlpacaDecodeTransformer,
    luld::AlpacaLuldDecoder,
    market::AlpacaMarket,
    quote::AlpacaQuoteTransformer,
    status::AlpacaStatusDecoder,
    stream::AlpacaStream,
    subscription::AlpacaSubResponse,
    trade::AlpacaTradeTransformer,
};
use crate::{
    Identifier, NoInitialSnapshots,
    exchange::{Connector, ExchangeServer, ExchangeSub, StreamSelector},
    instrument::InstrumentData,
    subscriber::shared::elements::excerpt,
    subscriber::{
        Subscribed, Subscriber, mapper::SubscriptionMapper, validator::WebSocketSubValidator,
    },
    subscription::{
        Subscription, SubscriptionKind, SubscriptionMeta, book::OrderBooksL1,
        price_band::PriceBands, quote::Quotes, trade::PublicTrades,
        trading_status::TradingStatuses,
    },
};
use fnv::FnvHashSet;
use futures::{SinkExt, StreamExt};
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    error::SocketError,
    protocol::{
        network::NetworkOptions,
        websocket::{WebSocket, WsMessage},
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use smol_str::SmolStr;
use std::{borrow::Cow, env, fmt, fmt::Debug, marker::PhantomData, sync::Arc, time::Duration};
use tracing::debug;
use url::Url;

pub mod channel;
pub mod connection;
pub mod decode;
pub mod luld;
pub mod market;
pub mod options;
pub mod quote;
pub mod reference;
pub mod rest;
pub mod status;
pub mod stream;
pub mod subscription;
pub mod trade;

// `StockSplitSource` adapter for `AlpacaRestClient` (no public items of its own — just the impl).
mod corporate_action;
// Shared page-cap + `page_token` cycle guard for the paginated REST fetches.
mod pagination;

pub use reference::{AlpacaStockSplit, CorporateActionsQuery};
pub use rest::{AlpacaRestClient, AlpacaRestError};

/// IEX WebSocket URL (free US equities feed).
pub const WEBSOCKET_URL_IEX: &str = "wss://stream.data.alpaca.markets/v2/iex";

/// SIP WebSocket URL (paid consolidated US equities feed).
///
/// **Note**: Requires paid Alpaca market data subscription. This connector is
/// implemented but untested — use at your own risk.
pub const WEBSOCKET_URL_SIP: &str = "wss://stream.data.alpaca.markets/v2/sip";

/// Crypto WebSocket URL.
pub const WEBSOCKET_URL_CRYPTO: &str = "wss://stream.data.alpaca.markets/v1beta3/crypto/us";

/// Alpaca IEX equities connector (free feed).
pub type AlpacaIex = Alpaca<AlpacaServerIex>;

/// Alpaca SIP equities connector (paid feed, untested).
pub type AlpacaSip = Alpaca<AlpacaServerSip>;

/// Alpaca crypto connector.
pub type AlpacaCrypto = Alpaca<AlpacaServerCrypto>;

/// Generic Alpaca market data connector.
///
/// Use type aliases [`AlpacaIex`], [`AlpacaSip`], or [`AlpacaCrypto`] for specific servers.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Default)]
pub struct Alpaca<Server>(PhantomData<Server>);

/// IEX server (free US equities feed).
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Default)]
pub struct AlpacaServerIex;

/// SIP server (paid consolidated US equities feed).
///
/// **Warning**: Requires paid Alpaca market data subscription. Untested.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Default)]
pub struct AlpacaServerSip;

/// Crypto server.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Default)]
pub struct AlpacaServerCrypto;

/// An Alpaca server for a US stock feed: IEX or SIP.
///
/// Only these publish trading status and Limit Up-Limit Down bands, so only they serve
/// [`TradingStatuses`] and [`PriceBands`]:
///
/// ```
/// use rustrade_data::{
///     exchange::{StreamSelector, alpaca::{AlpacaIex, AlpacaSip}},
///     subscription::{price_band::PriceBands, trading_status::TradingStatuses},
/// };
/// use rustrade_instrument::instrument::market_data::MarketDataInstrument;
///
/// fn serves<Exchange, Kind>()
/// where
///     Exchange: StreamSelector<MarketDataInstrument, Kind>,
///     Kind: rustrade_data::subscription::SubscriptionKind,
/// {
/// }
///
/// serves::<AlpacaIex, TradingStatuses>();
/// serves::<AlpacaSip, PriceBands>();
/// ```
///
/// The crypto feed does not:
///
/// ```compile_fail,E0277
/// use rustrade_data::{
///     exchange::{StreamSelector, alpaca::AlpacaCrypto},
///     subscription::trading_status::TradingStatuses,
/// };
/// use rustrade_instrument::instrument::market_data::MarketDataInstrument;
///
/// fn serves<Exchange, Kind>()
/// where
///     Exchange: StreamSelector<MarketDataInstrument, Kind>,
///     Kind: rustrade_data::subscription::SubscriptionKind,
/// {
/// }
///
/// serves::<AlpacaCrypto, TradingStatuses>();
/// ```
///
/// Implementing it for a server of your own, such as a proxy or a test double of a stock feed,
/// asserts that the server serves Alpaca's `statuses` and `lulds` channels.
pub trait AlpacaStockServer: ExchangeServer {}

impl AlpacaStockServer for AlpacaServerIex {}

impl AlpacaStockServer for AlpacaServerSip {}

impl ExchangeServer for AlpacaServerIex {
    const ID: ExchangeId = ExchangeId::AlpacaIex;
    fn websocket_url() -> &'static str {
        WEBSOCKET_URL_IEX
    }
}

impl ExchangeServer for AlpacaServerSip {
    const ID: ExchangeId = ExchangeId::AlpacaSip;
    fn websocket_url() -> &'static str {
        WEBSOCKET_URL_SIP
    }
}

impl ExchangeServer for AlpacaServerCrypto {
    const ID: ExchangeId = ExchangeId::AlpacaCrypto;
    fn websocket_url() -> &'static str {
        WEBSOCKET_URL_CRYPTO
    }
}

impl<Server> Connector for Alpaca<Server>
where
    Server: ExchangeServer,
{
    const ID: ExchangeId = Server::ID;
    type Channel = AlpacaChannel;
    type Market = AlpacaMarket;
    type Subscriber = AlpacaSubscriber;
    // Never called: `AlpacaSubscriber` confirms each subscribe on the connection it shares.
    type SubValidator = WebSocketSubValidator;
    type SubResponse = AlpacaSubResponse;

    fn url() -> Result<Url, url::ParseError> {
        Url::parse(Server::websocket_url())
    }

    /// The payload a socket of its own would be subscribed with.
    ///
    /// [`AlpacaSubscriber`] subscribes through its shared connection instead, which alone knows
    /// what the socket already holds; both build their payloads with the same function, so they
    /// cannot disagree about its shape.
    fn requests(exchange_subs: Vec<ExchangeSub<Self::Channel, Self::Market>>) -> Vec<WsMessage> {
        vec![channel_message(
            "subscribe",
            exchange_subs
                .iter()
                .map(|sub| (sub.channel, sub.market.as_ref())),
        )]
    }

    // `expected_responses` is deliberately left at its default. `AlpacaSubscriber` confirms a
    // subscribe on coverage of the requested subscriptions rather than on a response count, so
    // no count it could return would be consulted.
}

impl<Instrument, Server> StreamSelector<Instrument, PublicTrades> for Alpaca<Server>
where
    Instrument: InstrumentData,
    Server: ExchangeServer + Debug + Send + Sync,
{
    type SnapFetcher = NoInitialSnapshots;
    type Stream = AlpacaStream<AlpacaTradeTransformer<Self, Instrument::Key>>;
}

impl<Instrument, Server> StreamSelector<Instrument, Quotes> for Alpaca<Server>
where
    Instrument: InstrumentData,
    Server: ExchangeServer + Debug + Send + Sync,
{
    type SnapFetcher = NoInitialSnapshots;
    type Stream = AlpacaStream<AlpacaQuoteTransformer<Self, Instrument::Key>>;
}

/// The same quotes as [`Quotes`], as a top of book. See the `OrderBookL1` conversion in
/// [`quote`] for how a quote maps onto one.
impl<Instrument, Server> StreamSelector<Instrument, OrderBooksL1> for Alpaca<Server>
where
    Instrument: InstrumentData,
    Server: ExchangeServer + Debug + Send + Sync,
{
    type SnapFetcher = NoInitialSnapshots;
    type Stream = AlpacaStream<AlpacaQuoteTransformer<Self, Instrument::Key, OrderBooksL1>>;
}

/// Stock feeds only: see [`AlpacaStockServer`].
impl<Instrument, Server> StreamSelector<Instrument, TradingStatuses> for Alpaca<Server>
where
    Instrument: InstrumentData,
    Server: AlpacaStockServer + Debug + Send + Sync,
{
    type SnapFetcher = NoInitialSnapshots;
    type Stream = AlpacaStream<AlpacaDecodeTransformer<Self, Instrument::Key, AlpacaStatusDecoder>>;
}

/// Stock feeds only: see [`AlpacaStockServer`].
impl<Instrument, Server> StreamSelector<Instrument, PriceBands> for Alpaca<Server>
where
    Instrument: InstrumentData,
    Server: AlpacaStockServer + Debug + Send + Sync,
{
    type SnapFetcher = NoInitialSnapshots;
    type Stream = AlpacaStream<AlpacaDecodeTransformer<Self, Instrument::Key, AlpacaLuldDecoder>>;
}

impl<'de, Server> Deserialize<'de> for Alpaca<Server>
where
    Server: ExchangeServer,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        let input = <String as Deserialize>::deserialize(deserializer)?;
        if input.as_str() == Self::ID.as_str() {
            Ok(Self::default())
        } else {
            Err(serde::de::Error::invalid_value(
                serde::de::Unexpected::Str(input.as_str()),
                &Self::ID.as_str(),
            ))
        }
    }
}

impl<Server> Serialize for Alpaca<Server>
where
    Server: ExchangeServer,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::ser::Serializer,
    {
        serializer.serialize_str(Self::ID.as_str())
    }
}

/// Credentials for authenticating to Alpaca market data WebSocket.
///
/// `Debug` is implemented manually to redact `api_secret`, preventing accidental
/// exposure of the secret in tracing or panic output.
#[derive(Clone)]
pub struct AlpacaCredentials {
    api_key: String,
    api_secret: String,
}

impl fmt::Debug for AlpacaCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlpacaCredentials")
            .field("api_key", &self.api_key)
            .field("api_secret", &"[REDACTED]")
            .finish()
    }
}

impl AlpacaCredentials {
    /// Create credentials from explicit values.
    pub fn new(api_key: impl Into<String>, api_secret: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            api_secret: api_secret.into(),
        }
    }

    /// Load credentials from environment variables.
    ///
    /// Reads `ALPACA_API_KEY` and `ALPACA_SECRET_KEY` from environment.
    ///
    /// # Errors
    ///
    /// Returns error if either environment variable is not set.
    pub fn from_env() -> Result<Self, SocketError> {
        let api_key = env::var("ALPACA_API_KEY")
            .map_err(|e| SocketError::Subscribe(format!("ALPACA_API_KEY: {e}")))?;
        let api_secret = env::var("ALPACA_SECRET_KEY")
            .map_err(|e| SocketError::Subscribe(format!("ALPACA_SECRET_KEY: {e}")))?;
        Ok(Self {
            api_key,
            api_secret,
        })
    }
}

/// Alpaca market data subscriber: authenticates, and shares one connection per feed among every
/// stream it and its clones open.
///
/// # One connection per feed, shared by clones
/// Alpaca allows an account one market data connection per feed — crypto, IEX and SIP count
/// separately — and refuses a second on the same feed with `connection limit exceeded`. So every
/// stream this subscriber opens on a feed attaches to one socket to it: trades and quotes, any
/// number of symbols, in as many `subscribe` calls as the caller likes. **Pass clones of one
/// subscriber** to every stream on the account. A subscriber built separately opens a connection
/// of its own, and Alpaca refuses it once another is open on that feed. Streams on different feeds
/// run side by side, one socket each.
///
/// Each `(channel, symbol)` pair is subscribed once however many streams hold it, and unsubscribed
/// when the last stream holding it is dropped; the socket closes once none remains. Alpaca caps the
/// pairs one connection holds — 30 on the free IEX plan, as last measured — and a subscribe that
/// would pass the cap fails naming it. The cap counts what every stream on the feed holds.
///
/// If the connection is lost, every stream on it ends together and reconnects through the usual
/// reconnect wrapper, sharing one new connection. Alpaca replays nothing, so what it published
/// while no socket was open is not recovered.
///
/// See [`connection`] for how frames reach each stream, and [`AlpacaAttachment`] for why a stream
/// must be kept drained.
///
/// # Example
///
/// ```ignore
/// use rustrade_data::exchange::alpaca::{AlpacaCredentials, AlpacaSubscriber};
///
/// // Load credentials at construction time (fails fast if env vars missing)
/// let subscriber = AlpacaSubscriber::from_env()?;
///
/// // Or with explicit credentials
/// let subscriber = AlpacaSubscriber::new(AlpacaCredentials::new("key", "secret"));
/// ```
#[derive(Clone, Debug)]
pub struct AlpacaSubscriber {
    connections: Arc<AlpacaConnections>,
}

impl AlpacaSubscriber {
    /// Create a new subscriber with the provided credentials.
    ///
    /// The subscriber opens no connection until a stream subscribes.
    pub fn new(credentials: AlpacaCredentials) -> Self {
        Self {
            connections: Arc::new(AlpacaConnections::new(
                credentials,
                NetworkOptions::default(),
            )),
        }
    }

    /// The same subscriber making its connections as `network` says: from its local address,
    /// with its TLS configuration in place of the default, and bounded by its connect timeout in
    /// place of the connector's. They hold on every connection it opens, its reconnects
    /// included. The options replace any set before.
    ///
    /// A connect timeout longer than the stream's initialisation timeout
    /// ([`MarketStreamOptions::with_init_timeout`](crate::streams::consumer::MarketStreamOptions::with_init_timeout),
    /// 60 s by default) ends in [`DataError::InitTimeout`](crate::error::DataError::InitTimeout)
    /// unless that is raised with it.
    ///
    /// Call it before cloning the subscriber or subscribing through it: the result opens
    /// connections of its own, so a clone made *before* this call, and any stream already open,
    /// keeps its own connections and the options it had. Streaming the same feed through both is
    /// then a second connection on the account, which Alpaca refuses.
    #[must_use]
    pub fn with_network(self, network: NetworkOptions) -> Self {
        Self {
            connections: Arc::new(AlpacaConnections::new(
                self.connections.credentials().clone(),
                network,
            )),
        }
    }

    /// Create a new subscriber using credentials from environment variables.
    ///
    /// Equivalent to `AlpacaSubscriber::new(AlpacaCredentials::from_env()?)`.
    /// See [`AlpacaCredentials::from_env`](crate::exchange::alpaca::AlpacaCredentials::from_env) for the variables read and error conditions.
    pub fn from_env() -> Result<Self, SocketError> {
        Ok(Self::new(AlpacaCredentials::from_env()?))
    }

    /// How many handles share this subscriber's connections: this subscriber and each clone of it.
    #[cfg(test)]
    pub(crate) fn connection_handles(&self) -> usize {
        Arc::strong_count(&self.connections)
    }
}

impl Subscriber for AlpacaSubscriber {
    type SubMapper = crate::subscriber::mapper::WebSocketSubMapper;
    type Transport = AlpacaAttachment;

    fn network(&self) -> &NetworkOptions {
        self.connections.network()
    }

    /// Attach the batch to its feed's shared connection, subscribing whatever the connection does
    /// not already hold.
    ///
    /// Returns once Alpaca reports holding every requested `(channel, symbol)` pair. A pair
    /// another stream already holds is not sent again, and needs no answer.
    ///
    /// # Errors
    /// Returns [`SocketError::ConnectionLimit`] if another connection holds the feed, and
    /// [`SocketError::Subscribe`] if the batch is empty, the credentials are refused, Alpaca
    /// refuses the subscribe (the connection's pair cap among the reasons), or the subscription
    /// timeout passes before every pair is confirmed.
    async fn subscribe<Exchange, Instrument, Kind>(
        &self,
        subscriptions: &[Subscription<Exchange, Instrument, Kind>],
    ) -> Result<Subscribed<Instrument::Key, Self::Transport>, SocketError>
    where
        Exchange: Connector + Send + Sync,
        Kind: SubscriptionKind + Send + Sync,
        Instrument: InstrumentData,
        Subscription<Exchange, Instrument, Kind>:
            Identifier<Exchange::Channel> + Identifier<Exchange::Market>,
    {
        let exchange = Exchange::ID;
        let url = Exchange::url()?;
        debug!(%exchange, %url, ?subscriptions, "subscribing to Alpaca WebSocket");

        let slots = requested_slots(exchange, subscriptions)?;
        // Every subscription in a batch shares one `Kind`, and a batch has a pair per subscription.
        let Some(kind) = subscriptions
            .first()
            .map(|subscription| subscription.kind.as_str())
        else {
            return Err(SocketError::Subscribe(format!(
                "no subscriptions were given to subscribe to on {exchange}"
            )));
        };

        // Only the instrument map is taken from the mapper. The subscribe payload is built by the
        // connection instead, because it alone knows what the socket already holds.
        let SubscriptionMeta {
            instrument_map,
            ws_subscriptions: _,
        } = Self::SubMapper::map::<Exchange, Instrument, Kind>(subscriptions);

        let transport = self
            .connections
            .attach(AttachRequest {
                exchange,
                url,
                kind,
                slots,
                timeout: Exchange::subscription_timeout(),
                connect_timeout: Exchange::connect_timeout(),
            })
            .await?;

        debug!(%exchange, "attached to the Alpaca connection");
        Ok(Subscribed {
            transport,
            map: instrument_map,
            // The connection routes every frame for the batch into `transport` from the moment it
            // is registered, so nothing is read ahead of it.
            buffered_websocket_events: Vec::new(),
        })
    }
}

/// The distinct `(channel, symbol)` pairs a batch requests, in request order.
fn requested_slots<Exchange, Instrument, Kind>(
    exchange: ExchangeId,
    subscriptions: &[Subscription<Exchange, Instrument, Kind>],
) -> Result<Vec<Slot>, SocketError>
where
    Exchange: Connector,
    Subscription<Exchange, Instrument, Kind>:
        Identifier<Exchange::Channel> + Identifier<Exchange::Market>,
{
    let mut seen = FnvHashSet::default();
    let mut slots = Vec::with_capacity(subscriptions.len());

    for subscription in subscriptions {
        let sub = ExchangeSub::<Exchange::Channel, Exchange::Market>::new(subscription);
        let Some(channel) = AlpacaChannel::from_name(sub.channel.as_ref()) else {
            return Err(SocketError::Subscribe(format!(
                "{exchange} has no Alpaca channel named {}",
                sub.channel.as_ref()
            )));
        };

        let slot = Slot {
            channel,
            symbol: SmolStr::new(sub.market.as_ref()),
        };
        if seen.insert(slot.clone()) {
            slots.push(slot);
        }
    }

    Ok(slots)
}

/// Build a `subscribe` or `unsubscribe` payload for `pairs`, grouped by channel.
fn channel_message<'a>(
    action: &str,
    pairs: impl IntoIterator<Item = (AlpacaChannel, &'a str)>,
) -> WsMessage {
    let mut trades: Vec<&str> = Vec::new();
    let mut quotes: Vec<&str> = Vec::new();
    let mut statuses: Vec<&str> = Vec::new();
    let mut lulds: Vec<&str> = Vec::new();

    for (channel, symbol) in pairs {
        match channel {
            AlpacaChannel::Trades => trades.push(symbol),
            AlpacaChannel::Quotes => quotes.push(symbol),
            AlpacaChannel::Statuses => statuses.push(symbol),
            AlpacaChannel::Lulds => lulds.push(symbol),
        }
    }

    let mut payload = json!({"action": action});
    for (channel, symbols) in [
        (AlpacaChannel::Trades, trades),
        (AlpacaChannel::Quotes, quotes),
        (AlpacaChannel::Statuses, statuses),
        (AlpacaChannel::Lulds, lulds),
    ] {
        if !symbols.is_empty() {
            payload[channel.as_ref()] = json!(symbols);
        }
    }

    WsMessage::text(payload.to_string())
}

/// Authenticate to Alpaca WebSocket using the provided credentials.
async fn alpaca_authenticate(
    ws: &mut WebSocket,
    credentials: &AlpacaCredentials,
) -> Result<(), SocketError> {
    let auth_msg = json!({
        "action": "auth",
        "key": credentials.api_key,
        "secret": credentials.api_secret,
    })
    .to_string();

    ws.send(WsMessage::text(auth_msg))
        .await
        .map_err(|e| SocketError::WebSocket(Box::new(e)))?;

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Text(text))) => {
                    if let Some(result) = check_alpaca_auth_response(text.as_str()) {
                        return result;
                    }
                }
                Some(Ok(WsMessage::Binary(bytes))) => {
                    if let Ok(text) = std::str::from_utf8(&bytes)
                        && let Some(result) = check_alpaca_auth_response(text)
                    {
                        return result;
                    }
                }
                Some(Err(e)) => {
                    return Err(SocketError::WebSocket(Box::new(e)));
                }
                None => {
                    return Err(SocketError::Subscribe(
                        "WebSocket closed before auth response".to_owned(),
                    ));
                }
                Some(Ok(WsMessage::Close(frame))) => {
                    return Err(SocketError::Subscribe(format!(
                        "WebSocket closed during auth: {frame:?}"
                    )));
                }
                _ => {}
            }
        }
    })
    .await
    .map_err(|_| SocketError::Subscribe("Alpaca auth timeout (10s)".to_owned()))?
}

fn check_alpaca_auth_response(text: &str) -> Option<Result<(), SocketError>> {
    // `Cow`, not `&str`: a string holding an escape (an error text quoting something, say) is
    // unescaped into a scratch buffer and cannot be borrowed, so a `&str` field would fail the
    // whole frame and leave the caller waiting out its timeout. `msg` is owned: serde borrows
    // only a bare `Cow`, and this runs once per connect.
    #[derive(Deserialize)]
    struct AuthMsg<'a> {
        #[serde(rename = "T", borrow)]
        msg_type: Cow<'a, str>,
        #[serde(default)]
        msg: Option<String>,
    }

    // Alpaca sends messages as JSON arrays: [{"T":"success",...}]
    // On connect, Alpaca sends [{"T":"success","msg":"connected"}]
    // After auth, Alpaca sends [{"T":"success","msg":"authenticated"}]
    // We must wait for "authenticated", not just any "success"
    let messages: Vec<AuthMsg<'_>> = match serde_json::from_str(text) {
        Ok(messages) => messages,
        Err(error) => {
            // The handshake keeps waiting; this says why it may time out.
            debug!(%error, frame = %excerpt(text), "Alpaca auth answer not readable");
            return None;
        }
    };

    for msg in &messages {
        match (msg.msg_type.as_ref(), msg.msg.as_deref()) {
            ("success", Some("authenticated")) => return Some(Ok(())),
            ("error", _) => {
                return Some(Err(SocketError::Subscribe(format!(
                    "Alpaca auth failed: {}",
                    msg.msg.as_deref().unwrap_or("unknown error")
                ))));
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod auth_response_tests {
    use super::*;

    #[test]
    fn an_error_whose_text_holds_an_escape_fails_the_auth_with_that_text() {
        let frame = r#"[{"T":"error","code":402,"msg":"auth failed: \"key\" rejected"}]"#;
        match check_alpaca_auth_response(frame) {
            Some(Err(SocketError::Subscribe(message))) => {
                assert_eq!(
                    message,
                    r#"Alpaca auth failed: auth failed: "key" rejected"#
                );
            }
            other => panic!("expected an auth failure, got {other:?}"),
        }
    }

    #[test]
    fn an_escaped_authenticated_succeeds() {
        let frame = r#"[{"T":"succ\u0065ss","msg":"authentic\u0061ted"}]"#;
        assert!(matches!(check_alpaca_auth_response(frame), Some(Ok(()))));
    }

    #[test]
    fn a_frame_that_is_not_an_auth_answer_is_skipped() {
        assert!(check_alpaca_auth_response("not json").is_none());
        assert!(check_alpaca_auth_response(r#"{"T":"success"}"#).is_none());
    }

    #[test]
    fn a_connected_success_is_not_the_auth_answer() {
        let frame = r#"[{"T":"success","msg":"connected"}]"#;
        assert!(check_alpaca_auth_response(frame).is_none());
    }
}

#[cfg(test)]
mod connect_timeout_tests {
    use super::*;
    use crate::{
        exchange::alpaca::market::{AlpacaServer, AlpacaSymbolShape},
        subscription::trade::PublicTrades,
        test_support::stalling_websocket_url,
    };
    use rustrade_instrument::instrument::market_data::{
        MarketDataInstrument, kind::MarketDataInstrumentKind,
    };

    /// The IEX feed at an endpoint that never completes a connection.
    #[derive(Debug, Default, Clone)]
    struct StallingIex;

    impl ExchangeServer for StallingIex {
        const ID: ExchangeId = ExchangeId::AlpacaIex;
        fn websocket_url() -> &'static str {
            stalling_websocket_url()
        }
    }

    impl AlpacaServer for StallingIex {
        const SYMBOL_SHAPE: AlpacaSymbolShape = AlpacaSymbolShape::Ticker;
    }

    #[tokio::test(start_paused = true)]
    async fn a_connect_that_never_completes_fails_after_the_connectors_connect_timeout() {
        let subscription: Subscription<Alpaca<StallingIex>, MarketDataInstrument, PublicTrades> =
            Subscription::from((
                Alpaca::<StallingIex>::default(),
                "aapl",
                "usd",
                MarketDataInstrumentKind::Spot,
                PublicTrades,
            ));
        let started = tokio::time::Instant::now();

        let result = AlpacaSubscriber::new(AlpacaCredentials::new("key", "secret"))
            .subscribe(&[subscription])
            .await;

        let timeout = <Alpaca<StallingIex> as Connector>::connect_timeout();
        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout: t }) if t == timeout),
            "{result:?}"
        );
        assert_eq!(started.elapsed(), timeout);
    }

    const THREE_SECONDS: std::time::Duration = std::time::Duration::from_secs(3);

    #[tokio::test(start_paused = true)]
    async fn a_connect_that_never_completes_fails_after_the_network_options_connect_timeout() {
        let subscription: Subscription<Alpaca<StallingIex>, MarketDataInstrument, PublicTrades> =
            Subscription::from((
                Alpaca::<StallingIex>::default(),
                "aapl",
                "usd",
                MarketDataInstrumentKind::Spot,
                PublicTrades,
            ));
        let started = tokio::time::Instant::now();

        let result = AlpacaSubscriber::new(AlpacaCredentials::new("key", "secret"))
            .with_network(NetworkOptions::default().with_connect_timeout(THREE_SECONDS))
            .subscribe(&[subscription])
            .await;

        let timeout = THREE_SECONDS;
        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout: t }) if t == timeout),
            "{result:?}"
        );
        assert_eq!(started.elapsed(), timeout);
    }

    #[test]
    fn with_network_leaves_a_clone_made_before_it_on_its_own_connections() {
        let subscriber = AlpacaSubscriber::new(AlpacaCredentials::new("key", "secret"));
        let before = subscriber.clone();

        let networked =
            subscriber.with_network(NetworkOptions::default().with_connect_timeout(THREE_SECONDS));

        assert_eq!(networked.network().connect_timeout(), Some(THREE_SECONDS));
        assert_eq!(networked.connection_handles(), 1);
        assert_eq!(before.network().connect_timeout(), None);
    }
}
