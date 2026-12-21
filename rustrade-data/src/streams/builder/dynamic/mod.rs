#[cfg(feature = "alpaca")]
use crate::exchange::alpaca::{AlpacaSubscriber, market::AlpacaInstrument};
#[cfg(feature = "hyperliquid")]
use crate::exchange::hyperliquid::market::HyperliquidInstrument;
#[cfg(feature = "lse")]
use crate::exchange::lse::{live::LseSubscriber, market::LseInstrument};
#[cfg(feature = "massive")]
use crate::exchange::massive::{MassiveSubscriber, market::MassiveInstrument};
use crate::{
    error::DataError,
    instrument::InstrumentData,
    streams::consumer::{MarketStreamOptions, MarketStreamResult},
    subscriber::WebSocketSubscriber,
    subscription::{
        SubKind, Subscription,
        book::{OrderBookEvent, OrderBookL1},
        candle::Candle,
        liquidation::Liquidation,
        price_band::PriceBand,
        trade::PublicTrade,
        trading_status::TradingStatus,
    },
};
use fnv::FnvHashMap;
use futures::{Stream, stream::SelectAll};
use futures_util::{StreamExt, future::join_all};
use itertools::Itertools;
use plan::{Route, Txs};
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    Validator,
    channel::{UnboundedRx, mpsc_unbounded},
    error::SocketError,
    protocol::network::NetworkOptions,
};
use std::fmt::Debug;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::UnboundedReceiverStream;
use vecmap::VecMap;

pub mod indexed;

mod plan;

/// Market streams of every [`SubKind`], one per [`ExchangeId`] in each kind's map.
///
/// Built only by [`init`](Self::init), [`init_with`](Self::init_with) and
/// [`init_with_options`](Self::init_with_options). It is `#[non_exhaustive]` because each kind
/// added later gains a field: destructure it with `..`.
#[derive(Debug)]
#[non_exhaustive]
pub struct DynamicStreams<InstrumentKey> {
    pub trades:
        VecMap<ExchangeId, UnboundedReceiverStream<MarketStreamResult<InstrumentKey, PublicTrade>>>,
    pub l1s:
        VecMap<ExchangeId, UnboundedReceiverStream<MarketStreamResult<InstrumentKey, OrderBookL1>>>,
    pub l2s: VecMap<
        ExchangeId,
        UnboundedReceiverStream<MarketStreamResult<InstrumentKey, OrderBookEvent>>,
    >,
    pub liquidations:
        VecMap<ExchangeId, UnboundedReceiverStream<MarketStreamResult<InstrumentKey, Liquidation>>>,
    pub candles:
        VecMap<ExchangeId, UnboundedReceiverStream<MarketStreamResult<InstrumentKey, Candle>>>,
    pub trading_statuses: VecMap<
        ExchangeId,
        UnboundedReceiverStream<MarketStreamResult<InstrumentKey, TradingStatus>>,
    >,
    pub price_bands:
        VecMap<ExchangeId, UnboundedReceiverStream<MarketStreamResult<InstrumentKey, PriceBand>>>,
}

/// The subscribers [`DynamicStreams`] cannot build for itself, and the network options of those it
/// can.
///
/// Most venues are served by a [`WebSocketSubscriber`], which [`DynamicStreams`] builds from the
/// [`NetworkOptions`] given to [`Self::with_network`] (none set by default). A venue whose
/// subscriber carries credentials — or shares one connection among its streams — needs one built by
/// the caller and supplied here, through [`DynamicStreams::init_with`]. A subscription to such a
/// venue with no subscriber supplied fails with [`DataError::SubscriberRequired`].
///
/// Venues that need one:
/// - **Alpaca** (`alpaca` feature): `AlpacaCrypto`, `AlpacaIex` and `AlpacaSip`.
/// - **London Strategic Edge** (`lse` feature): every `Lse*` dataset.
/// - **Massive** (`massive` feature): `MassiveStocks`, `MassiveCrypto`, `MassiveForex` and
///   `MassiveOptions`.
///
/// # Example
/// ```ignore
/// use rustrade_data::exchange::lse::live::LseSubscriber;
/// use rustrade_data::streams::builder::dynamic::{DynamicStreams, DynamicSubscribers};
/// use rustrade_data::subscription::SubKind;
/// use rustrade_instrument::{
///     exchange::ExchangeId, instrument::market_data::kind::MarketDataInstrumentKind,
/// };
///
/// let subscribers = DynamicSubscribers::default().with_lse(LseSubscriber::from_env()?);
///
/// // Two connectors and both kinds: four streams, one connection to each one's socket.
/// let streams = DynamicStreams::init_with(&subscribers, [[
///     (ExchangeId::LseCrypto, "btc", "usd", MarketDataInstrumentKind::Spot, SubKind::PublicTrades),
///     (ExchangeId::LseCrypto, "btc", "usd", MarketDataInstrumentKind::Spot, SubKind::OrderBooksL1),
///     (ExchangeId::LseEquities, "aapl", "usd", MarketDataInstrumentKind::Spot, SubKind::PublicTrades),
///     (ExchangeId::LseEquities, "aapl", "usd", MarketDataInstrumentKind::Spot, SubKind::OrderBooksL1),
/// ]])
/// .await?;
/// ```
#[derive(Clone, Debug, Default)]
pub struct DynamicSubscribers {
    websocket: WebSocketSubscriber,
    #[cfg(feature = "alpaca")]
    alpaca: Option<AlpacaSubscriber>,
    #[cfg(feature = "lse")]
    lse: Option<LseSubscriber>,
    #[cfg(feature = "massive")]
    massive: Option<MassiveSubscriber>,
}

impl DynamicSubscribers {
    /// Make the connections of every venue served by a [`WebSocketSubscriber`] (every venue but
    /// those listed above) as `network` says, and the HTTP requests their streams make while
    /// they start up, such as Binance's order book snapshots: see
    /// [`WebSocketSubscriber::with_network`]. The options replace any set before.
    ///
    /// They do not reach the subscribers supplied with `with_alpaca`, `with_lse` or
    /// `with_massive`, which keep the options they were built with: give those theirs when
    /// building them.
    #[must_use]
    pub fn with_network(mut self, network: NetworkOptions) -> Self {
        self.websocket = WebSocketSubscriber::new().with_network(network);
        self
    }

    /// The subscriber of every venue served by a [`WebSocketSubscriber`].
    pub(crate) fn websocket(&self) -> &WebSocketSubscriber {
        &self.websocket
    }

    /// Serve every Alpaca subscription — any feed, either kind — from clones of `subscriber`.
    ///
    /// Alpaca allows an account one market data connection per feed and refuses a second on the
    /// same feed with `connection limit exceeded`. Clones of one subscriber share one connection per
    /// feed, so every `Alpaca*` group of every batch on a feed attaches to the same socket, and the
    /// crypto, IEX and SIP feeds each get one of their own. Any other stream the caller opens on the
    /// same account should take a clone of this subscriber too, rather than one built separately.
    ///
    /// Quotes arrive as [`OrderBookL1`]: `SubKind::OrderBooksL1` reads Alpaca's `quotes` channel,
    /// and a side quoted at a zero price is `None`. `SubKind::Quotes` is not served here; the
    /// typed [`Streams`](crate::streams::Streams) builder serves it. A confirmed crypto
    /// subscription may stay silent for minutes: Alpaca publishes a crypto quote only when the top
    /// of book changes. See [`exchange::alpaca`](crate::exchange::alpaca).
    ///
    /// `SubKind::TradingStatuses` and `SubKind::PriceBands` read the stock feeds' `statuses` and
    /// `lulds` channels; the crypto feed has neither. See
    /// [`exchange::alpaca::status`](crate::exchange::alpaca::status) and
    /// [`exchange::alpaca::luld`](crate::exchange::alpaca::luld) for how Alpaca's codes map.
    ///
    /// The `(channel, symbol)` pairs every stream on a feed holds count together against Alpaca's
    /// per-connection cap — 30 on the free IEX plan, as last measured. Trades and L1 on one symbol
    /// are two pairs.
    #[cfg(feature = "alpaca")]
    #[must_use]
    pub fn with_alpaca(mut self, subscriber: AlpacaSubscriber) -> Self {
        self.alpaca = Some(subscriber);
        self
    }

    /// Serve every London Strategic Edge subscription — any market, either kind — from clones of
    /// `subscriber`.
    ///
    /// Clones share the subscriber's connections, one per socket, which is the only way several
    /// streams on one socket can coexist on this provider: it allows a key one connection per
    /// socket and refuses a second with `TOO_MANY_CONNECTIONS`. So every `Lse*` group of every
    /// batch attaches to its socket's one connection, and so should any other stream the caller
    /// opens for the same key — pass it a clone of this subscriber rather than building another.
    ///
    /// Configure any socket replaced with
    /// [`LseSubscriber::with_endpoint`] *before* passing the subscriber here.
    ///
    /// # ⚠️ The data is not redistributable
    /// London Strategic Edge's licence allows an account's data for its holder's own personal use;
    /// supplying it to anyone else, or use by or for an organisation, needs the provider's licence.
    /// See [`exchange::lse`](crate::exchange::lse), <https://londonstrategicedge.com/licence> and
    /// <https://londonstrategicedge.com/terms>.
    #[cfg(feature = "lse")]
    #[must_use]
    pub fn with_lse(mut self, subscriber: LseSubscriber) -> Self {
        self.lse = Some(subscriber);
        self
    }

    /// Serve every Massive subscription — any cluster, any kind — from clones of `subscriber`.
    ///
    /// Massive allows a key a fixed number of WebSocket connections per cluster, one on an
    /// individual plan, and past it does not refuse the new connection: it **closes the older
    /// one**. Clones of one subscriber share one connection per cluster, so every `Massive*` group
    /// of every batch on a cluster attaches to the same socket, and the stocks, crypto, forex and
    /// options clusters each get one of their own. Any other stream the caller opens on the same
    /// key should take a clone of this subscriber too: one built separately evicts this one's
    /// connection, and the warning logged for the lost connection quotes Massive's
    /// `max_connections` status.
    ///
    /// What each cluster serves:
    /// - `SubKind::PublicTrades` on every cluster but forex, which publishes no trades.
    /// - `SubKind::OrderBooksL1`, read from the cluster's quote channel. A side quoted at a zero
    ///   price is `None`, and a forex quote carries no sizes, so its amounts are zero.
    ///   `SubKind::Quotes` is not served here; the typed [`Streams`](crate::streams::Streams)
    ///   builder serves it.
    /// - `SubKind::Candles` at `CandleInterval::Sec1` and `Min1`, the only intervals Massive
    ///   aggregates at. Forex candles report no volume. Both intervals on one cluster arrive on its
    ///   one candle stream; see [`DynamicStreams::select_candles`].
    ///
    /// `MassiveOptions` takes option contracts only and has never been run against the live feed,
    /// which needs an options subscription. An instrument given as
    /// [`MarketInstrumentData`](crate::instrument::MarketInstrumentData) is subscribed by its
    /// `name_exchange` as given, so that must be the cluster's own spelling: `AAPL`, `BTC-USD`,
    /// `EUR/USD` or `O:AAPL251219C00150000`. See [`exchange::massive`](crate::exchange::massive).
    ///
    /// # ⚠️ The data is not redistributable
    /// Massive's terms prohibit redistributing the data it serves. See
    /// <https://massive.com/legal/market-data-terms-of-service> (§5(c)).
    #[cfg(feature = "massive")]
    #[must_use]
    pub fn with_massive(mut self, subscriber: MassiveSubscriber) -> Self {
        self.massive = Some(subscriber);
        self
    }
}

/// An instrument type every venue [`DynamicStreams`] routes to can subscribe with.
///
/// Implemented for [`MarketDataInstrument`](rustrade_instrument::instrument::market_data::MarketDataInstrument),
/// [`Keyed`](rustrade_instrument::Keyed) over it, and
/// [`MarketInstrumentData`](crate::instrument::MarketInstrumentData): the representations every
/// connector can name a market for. It stands for the whole set of per-connector identifier
/// bounds, so a caller generic over the instrument states this one bound rather than one per
/// connector and kind.
///
/// Which connectors it covers depends on the cargo features enabled: with `alpaca` it also
/// requires `AlpacaInstrument`, with `lse` `LseInstrument`, with `massive` `MassiveInstrument`,
/// with `hyperliquid` `HyperliquidInstrument` (see [`DynamicAlpacaInstrument`],
/// [`DynamicLseInstrument`], [`DynamicMassiveInstrument`] and [`DynamicHyperliquidInstrument`],
/// which exist in every build). The three types above satisfy every combination.
///
/// # Only this crate's instrument types implement it
/// It is sealed: its supertrait lives in a private module, so no crate but this one can name it
/// or implement it. This crate implements that supertrait once, as a blanket impl requiring an
/// `Identifier<ExchangeMarket>` impl for a `Subscription` over the type, per connector and kind.
/// A downstream crate cannot write those impls for a type of its own either: the coherence rules
/// leave them to the crate that owns `Identifier`, `Subscription` and the market types, which is
/// this one. So the set of qualifying types is exactly the three above, in every build, whichever
/// features any crate in the build enables. A custom instrument type streams through the typed
/// [`Streams`](crate::streams::Streams) builder instead, for a connector whose identifier it can
/// provide: `LseInstrument`, behind the `lse` feature, is implementable for a downstream type, for
/// example.
pub trait DynamicInstrument: Route {}

impl<Instrument> DynamicInstrument for Instrument where Instrument: Route {}

/// Requires [`AlpacaInstrument`] when the `alpaca` feature is enabled, and nothing otherwise. See
/// [`DynamicLseInstrument`] for why this is a trait.
#[cfg(feature = "alpaca")]
pub trait DynamicAlpacaInstrument: AlpacaInstrument {}

#[cfg(feature = "alpaca")]
impl<Instrument> DynamicAlpacaInstrument for Instrument where Instrument: AlpacaInstrument {}

/// Requires `AlpacaInstrument` when the `alpaca` feature is enabled, and nothing otherwise.
#[cfg(not(feature = "alpaca"))]
pub trait DynamicAlpacaInstrument {}

#[cfg(not(feature = "alpaca"))]
impl<Instrument> DynamicAlpacaInstrument for Instrument {}

/// Requires [`LseInstrument`] when the `lse` feature is enabled, and nothing otherwise.
///
/// A where-clause bound cannot be `cfg`-gated on stable Rust, but a supertrait of a trait declared
/// twice can: this is how [`DynamicInstrument`] requires London Strategic Edge support only in
/// builds that have it.
#[cfg(feature = "lse")]
pub trait DynamicLseInstrument: LseInstrument {}

#[cfg(feature = "lse")]
impl<Instrument> DynamicLseInstrument for Instrument where Instrument: LseInstrument {}

/// Requires `LseInstrument` when the `lse` feature is enabled, and nothing otherwise.
#[cfg(not(feature = "lse"))]
pub trait DynamicLseInstrument {}

#[cfg(not(feature = "lse"))]
impl<Instrument> DynamicLseInstrument for Instrument {}

/// Requires [`MassiveInstrument`] when the `massive` feature is enabled, and nothing otherwise. See
/// [`DynamicLseInstrument`] for why this is a trait.
#[cfg(feature = "massive")]
pub trait DynamicMassiveInstrument: MassiveInstrument {}

#[cfg(feature = "massive")]
impl<Instrument> DynamicMassiveInstrument for Instrument where Instrument: MassiveInstrument {}

/// Requires `MassiveInstrument` when the `massive` feature is enabled, and nothing otherwise.
#[cfg(not(feature = "massive"))]
pub trait DynamicMassiveInstrument {}

#[cfg(not(feature = "massive"))]
impl<Instrument> DynamicMassiveInstrument for Instrument {}

/// Requires [`HyperliquidInstrument`] when the `hyperliquid` feature is enabled, and nothing
/// otherwise. See [`DynamicLseInstrument`] for why this is a trait.
#[cfg(feature = "hyperliquid")]
pub trait DynamicHyperliquidInstrument: HyperliquidInstrument {}

#[cfg(feature = "hyperliquid")]
impl<Instrument> DynamicHyperliquidInstrument for Instrument where Instrument: HyperliquidInstrument {}

/// Requires `HyperliquidInstrument` when the `hyperliquid` feature is enabled, and nothing
/// otherwise.
#[cfg(not(feature = "hyperliquid"))]
pub trait DynamicHyperliquidInstrument {}

#[cfg(not(feature = "hyperliquid"))]
impl<Instrument> DynamicHyperliquidInstrument for Instrument {}

impl<InstrumentKey> DynamicStreams<InstrumentKey> {
    /// Initialise a set of `Streams` by providing one or more [`Subscription`] batches, for venues
    /// that need no subscriber from the caller.
    ///
    /// Equivalent to [`init_with`](Self::init_with) with no [`DynamicSubscribers`]: a subscription
    /// to a venue that needs one fails with [`DataError::SubscriberRequired`].
    ///
    /// ## Examples
    /// Please see rustrade-data-rs/examples/dynamic_multi_stream_multi_exchange.rs for a
    /// comprehensive example of how to use this market data stream initialiser.
    pub async fn init<SubBatchIter, SubIter, Sub, Instrument>(
        subscription_batches: SubBatchIter,
    ) -> Result<Self, DataError>
    where
        SubBatchIter: IntoIterator<Item = SubIter>,
        SubIter: IntoIterator<Item = Sub>,
        Sub: Into<Subscription<ExchangeId, Instrument, SubKind>>,
        Instrument: DynamicInstrument + InstrumentData<Key = InstrumentKey>,
        InstrumentKey: Debug + Clone + PartialEq + Send + Sync + 'static,
    {
        Self::init_with(&DynamicSubscribers::default(), subscription_batches).await
    }

    /// Initialise a set of `Streams` by providing one or more [`Subscription`] batches, and the
    /// subscribers for venues that cannot be served without one.
    ///
    /// Each batch (ie/ `impl Iterator<Item = Subscription>`) will initialise at-least-one
    /// `Stream` under the hood. If the batch contains more-than-one [`ExchangeId`] and/or
    /// [`SubKind`], it will be further split under the hood for compile-time reasons.
    ///
    /// # Streams sharing a connection
    /// A venue supplied through `subscribers` receives a clone of that subscriber for every group,
    /// whichever batch it came from. Where clones share a connection, every group on that venue
    /// shares it: across datasets and kinds on London Strategic Edge, across kinds on each Alpaca
    /// feed, and across kinds on each Massive cluster.
    ///
    /// # Errors
    /// Nothing is connected until every group has been routed, so these fail the call with no
    /// connection opened:
    /// - a subscription the support matrix refuses (see
    ///   [`exchange_supports_instrument_kind_sub_kind`](crate::subscription::exchange_supports_instrument_kind_sub_kind));
    /// - [`DataError::Unsupported`] for a pair the matrix accepts but no connector here serves;
    /// - [`DataError::SubscriberRequired`] for a venue `subscribers` has no subscriber for;
    /// - [`DataError::FeatureDisabled`] for a venue whose cargo feature this build lacks.
    ///
    /// Every group is then initialised concurrently. If any fails, the call waits for the rest to
    /// finish initialising, stops every stream that succeeded, and returns the first error — so a
    /// failed call leaves no stream running: each is dropped before the call returns.
    ///
    /// A dropped London Strategic Edge, Alpaca or Massive stream asks its connection to release
    /// its share, and the connection does so asynchronously, closing the socket once no stream
    /// remains. A retry through the same subscriber, or a clone of it, reuses that connection
    /// whatever state it is in. A retry through a subscriber built separately for the same account
    /// may still be refused — [`DataError::ConnectionLimitReached`] on London Strategic Edge and
    /// Alpaca — until the socket has closed. Massive refuses nothing: it closes the
    /// older socket instead, ending every stream still on it.
    ///
    /// Every connection uses [`MarketStreamOptions::default`]; use
    /// [`init_with_options`](Self::init_with_options) to set them per batch.
    ///
    /// ## Examples
    /// Please see rustrade-data-rs/examples/dynamic_multi_stream_multi_exchange.rs for a
    /// comprehensive example of how to use this market data stream initialiser.
    pub async fn init_with<SubBatchIter, SubIter, Sub, Instrument>(
        subscribers: &DynamicSubscribers,
        subscription_batches: SubBatchIter,
    ) -> Result<Self, DataError>
    where
        SubBatchIter: IntoIterator<Item = SubIter>,
        SubIter: IntoIterator<Item = Sub>,
        Sub: Into<Subscription<ExchangeId, Instrument, SubKind>>,
        Instrument: DynamicInstrument + InstrumentData<Key = InstrumentKey>,
        InstrumentKey: Debug + Clone + PartialEq + Send + Sync + 'static,
    {
        Self::init_with_options(
            subscribers,
            subscription_batches
                .into_iter()
                .map(|batch| (batch, MarketStreamOptions::default())),
        )
        .await
    }

    /// As [`init_with`](Self::init_with), with the [`MarketStreamOptions`] for each batch's
    /// connections: their reconnect backoff, and a silence timeout that ends one when it delivers
    /// nothing.
    ///
    /// A batch is split into one connection per `(ExchangeId, SubKind)` group, as in
    /// [`init_with`](Self::init_with), and each of its connections has the batch's options. To give
    /// two kinds on one venue different options, such as a silence timeout for a candle stream
    /// only, put them in separate batches.
    pub async fn init_with_options<SubBatchIter, SubIter, Sub, Instrument>(
        subscribers: &DynamicSubscribers,
        subscription_batches: SubBatchIter,
    ) -> Result<Self, DataError>
    where
        SubBatchIter: IntoIterator<Item = (SubIter, MarketStreamOptions)>,
        SubIter: IntoIterator<Item = Sub>,
        Sub: Into<Subscription<ExchangeId, Instrument, SubKind>>,
        Instrument: DynamicInstrument + InstrumentData<Key = InstrumentKey>,
        InstrumentKey: Debug + Clone + PartialEq + Send + Sync + 'static,
    {
        let (batches, options): (Vec<_>, Vec<_>) = subscription_batches.into_iter().unzip();

        // Validate & dedup Subscription batches
        let batches = validate_batches(batches)?;

        // Generate required Channels from Subscription batches
        let Channels { txs, rxs } = Channels::try_from(&batches)?;

        let groups = route_batches(batches.into_iter().zip(options), &txs, subscribers)?;

        settle(join_all(groups).await).await?;

        Ok(Self {
            trades: rxs
                .trades
                .into_iter()
                .map(|(exchange, rx)| (exchange, rx.into_stream()))
                .collect(),
            l1s: rxs
                .l1s
                .into_iter()
                .map(|(exchange, rx)| (exchange, rx.into_stream()))
                .collect(),
            l2s: rxs
                .l2s
                .into_iter()
                .map(|(exchange, rx)| (exchange, rx.into_stream()))
                .collect(),
            liquidations: rxs
                .liquidations
                .into_iter()
                .map(|(exchange, rx)| (exchange, rx.into_stream()))
                .collect(),
            candles: rxs
                .candles
                .into_iter()
                .map(|(exchange, rx)| (exchange, rx.into_stream()))
                .collect(),
            trading_statuses: rxs
                .trading_statuses
                .into_iter()
                .map(|(exchange, rx)| (exchange, rx.into_stream()))
                .collect(),
            price_bands: rxs
                .price_bands
                .into_iter()
                .map(|(exchange, rx)| (exchange, rx.into_stream()))
                .collect(),
        })
    }

    /// Remove an exchange [`PublicTrade`] `Stream` from the [`DynamicStreams`] collection.
    ///
    /// Note that calling this method will permanently remove this `Stream` from [`Self`].
    pub fn select_trades(
        &mut self,
        exchange: ExchangeId,
    ) -> Option<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, PublicTrade>>> {
        self.trades.remove(&exchange)
    }

    /// Select and merge every exchange [`PublicTrade`] `Stream` using
    /// [`SelectAll`](futures_util::stream::select_all::select_all).
    pub fn select_all_trades(
        &mut self,
    ) -> SelectAll<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, PublicTrade>>> {
        futures_util::stream::select_all::select_all(std::mem::take(&mut self.trades).into_values())
    }

    /// Remove an exchange [`OrderBookL1`] `Stream` from the [`DynamicStreams`] collection.
    ///
    /// Note that calling this method will permanently remove this `Stream` from [`Self`].
    pub fn select_l1s(
        &mut self,
        exchange: ExchangeId,
    ) -> Option<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, OrderBookL1>>> {
        self.l1s.remove(&exchange)
    }

    /// Select and merge every exchange [`OrderBookL1`] `Stream` using
    /// [`SelectAll`](futures_util::stream::select_all::select_all).
    pub fn select_all_l1s(
        &mut self,
    ) -> SelectAll<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, OrderBookL1>>> {
        futures_util::stream::select_all::select_all(std::mem::take(&mut self.l1s).into_values())
    }

    /// Remove an exchange [`OrderBookEvent`] `Stream` from the [`DynamicStreams`] collection.
    ///
    /// Note that calling this method will permanently remove this `Stream` from [`Self`].
    pub fn select_l2s(
        &mut self,
        exchange: ExchangeId,
    ) -> Option<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, OrderBookEvent>>> {
        self.l2s.remove(&exchange)
    }

    /// Select and merge every exchange [`OrderBookEvent`] `Stream` using
    /// [`SelectAll`](futures_util::stream::select_all::select_all).
    pub fn select_all_l2s(
        &mut self,
    ) -> SelectAll<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, OrderBookEvent>>> {
        futures_util::stream::select_all::select_all(std::mem::take(&mut self.l2s).into_values())
    }

    /// Remove an exchange [`Liquidation`] `Stream` from the [`DynamicStreams`] collection.
    ///
    /// Note that calling this method will permanently remove this `Stream` from [`Self`].
    pub fn select_liquidations(
        &mut self,
        exchange: ExchangeId,
    ) -> Option<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, Liquidation>>> {
        self.liquidations.remove(&exchange)
    }

    /// Select and merge every exchange [`Liquidation`] `Stream` using
    /// [`SelectAll`](futures_util::stream::select_all::select_all).
    pub fn select_all_liquidations(
        &mut self,
    ) -> SelectAll<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, Liquidation>>> {
        futures_util::stream::select_all::select_all(
            std::mem::take(&mut self.liquidations).into_values(),
        )
    }

    /// Remove an exchange [`Candle`] `Stream` from the [`DynamicStreams`] collection.
    ///
    /// Note that calling this method will permanently remove this `Stream` from [`Self`].
    ///
    /// # Mixed intervals
    ///
    /// `DynamicStreams` keys candle streams by [`ExchangeId`] only, so subscribing to
    /// multiple intervals on one exchange (e.g. `Candles { Min1 }` + `Candles { Hour1 }`
    /// on `BinanceSpot`) merges them into this single per-exchange stream. Each distinct
    /// interval is a separate upstream WebSocket subscription (mind venue per-connection
    /// stream limits at high symbol × interval fan-out). Because [`Candle`] carries no
    /// `interval` field, a consumer mixing intervals must recover it from `close_time`
    /// spacing or the originating subscription; if per-interval routing matters, use the
    /// typed [`Streams`](crate::streams::Streams) builder with one
    /// [`StreamSelector`](crate::exchange::StreamSelector) per interval.
    pub fn select_candles(
        &mut self,
        exchange: ExchangeId,
    ) -> Option<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, Candle>>> {
        self.candles.remove(&exchange)
    }

    /// Select and merge every exchange [`Candle`] `Stream` using
    /// [`SelectAll`](futures_util::stream::select_all::select_all).
    ///
    /// See [`select_candles`](Self::select_candles) for how multiple intervals on one
    /// exchange are merged — the merged `Candle`s carry no `interval` to disambiguate them.
    pub fn select_all_candles(
        &mut self,
    ) -> SelectAll<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, Candle>>> {
        futures_util::stream::select_all::select_all(
            std::mem::take(&mut self.candles).into_values(),
        )
    }

    /// Remove an exchange [`TradingStatus`] `Stream` from the [`DynamicStreams`] collection.
    ///
    /// Note that calling this method will permanently remove this `Stream` from [`Self`].
    pub fn select_trading_statuses(
        &mut self,
        exchange: ExchangeId,
    ) -> Option<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, TradingStatus>>> {
        self.trading_statuses.remove(&exchange)
    }

    /// Select and merge every exchange [`TradingStatus`] `Stream` using
    /// [`SelectAll`](futures_util::stream::select_all::select_all).
    pub fn select_all_trading_statuses(
        &mut self,
    ) -> SelectAll<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, TradingStatus>>> {
        futures_util::stream::select_all::select_all(
            std::mem::take(&mut self.trading_statuses).into_values(),
        )
    }

    /// Remove an exchange [`PriceBand`] `Stream` from the [`DynamicStreams`] collection.
    ///
    /// Note that calling this method will permanently remove this `Stream` from [`Self`].
    pub fn select_price_bands(
        &mut self,
        exchange: ExchangeId,
    ) -> Option<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, PriceBand>>> {
        self.price_bands.remove(&exchange)
    }

    /// Select and merge every exchange [`PriceBand`] `Stream` using
    /// [`SelectAll`](futures_util::stream::select_all::select_all).
    pub fn select_all_price_bands(
        &mut self,
    ) -> SelectAll<UnboundedReceiverStream<MarketStreamResult<InstrumentKey, PriceBand>>> {
        futures_util::stream::select_all::select_all(
            std::mem::take(&mut self.price_bands).into_values(),
        )
    }

    /// Select and merge every exchange `Stream` for every data type using [`select_all`](futures_util::stream::select_all::select_all)
    ///
    /// Note that using [`MarketStreamResult<Instrument, DataKind>`] as the `Output` is suitable for most
    /// use cases.
    pub fn select_all<Output>(self) -> impl Stream<Item = Output>
    where
        InstrumentKey: Send + 'static,
        Output: 'static,
        MarketStreamResult<InstrumentKey, PublicTrade>: Into<Output>,
        MarketStreamResult<InstrumentKey, OrderBookL1>: Into<Output>,
        MarketStreamResult<InstrumentKey, OrderBookEvent>: Into<Output>,
        MarketStreamResult<InstrumentKey, Liquidation>: Into<Output>,
        MarketStreamResult<InstrumentKey, Candle>: Into<Output>,
        MarketStreamResult<InstrumentKey, TradingStatus>: Into<Output>,
        MarketStreamResult<InstrumentKey, PriceBand>: Into<Output>,
    {
        let Self {
            trades,
            l1s,
            l2s,
            liquidations,
            candles,
            trading_statuses,
            price_bands,
        } = self;

        let trades = trades
            .into_values()
            .map(|stream| stream.map(MarketStreamResult::into).boxed());

        let l1s = l1s
            .into_values()
            .map(|stream| stream.map(MarketStreamResult::into).boxed());

        let l2s = l2s
            .into_values()
            .map(|stream| stream.map(MarketStreamResult::into).boxed());

        let liquidations = liquidations
            .into_values()
            .map(|stream| stream.map(MarketStreamResult::into).boxed());

        let candles = candles
            .into_values()
            .map(|stream| stream.map(MarketStreamResult::into).boxed());

        let trading_statuses = trading_statuses
            .into_values()
            .map(|stream| stream.map(MarketStreamResult::into).boxed());

        let price_bands = price_bands
            .into_values()
            .map(|stream| stream.map(MarketStreamResult::into).boxed());

        let all = trades
            .chain(l1s)
            .chain(l2s)
            .chain(liquidations)
            .chain(candles)
            .chain(trading_statuses)
            .chain(price_bands);

        futures_util::stream::select_all::select_all(all)
    }
}

pub fn validate_batches<SubBatchIter, SubIter, Sub, Instrument>(
    batches: SubBatchIter,
) -> Result<Vec<Vec<Subscription<ExchangeId, Instrument, SubKind>>>, DataError>
where
    SubBatchIter: IntoIterator<Item = SubIter>,
    SubIter: IntoIterator<Item = Sub>,
    Sub: Into<Subscription<ExchangeId, Instrument, SubKind>>,
    Instrument: InstrumentData + Ord,
{
    batches
        .into_iter()
        .map(validate_subscriptions::<SubIter, Sub, Instrument>)
        .collect()
}

pub fn validate_subscriptions<SubIter, Sub, Instrument>(
    batch: SubIter,
) -> Result<Vec<Subscription<ExchangeId, Instrument, SubKind>>, DataError>
where
    SubIter: IntoIterator<Item = Sub>,
    Sub: Into<Subscription<ExchangeId, Instrument, SubKind>>,
    Instrument: InstrumentData + Ord,
{
    // Validate Subscriptions
    let mut batch = batch
        .into_iter()
        .map(Sub::into)
        .map(Validator::validate)
        .collect::<Result<Vec<_>, SocketError>>()?;

    // Remove duplicate Subscriptions
    batch.sort();
    batch.dedup();

    Ok(batch)
}

/// Route every `(ExchangeId, SubKind)` group of every batch, with its batch's options, connecting
/// none.
///
/// Routing all of them first is what lets a group nothing can serve fail the call before any
/// connection is opened.
fn route_batches<Instrument>(
    batches: impl IntoIterator<
        Item = (
            Vec<Subscription<ExchangeId, Instrument, SubKind>>,
            MarketStreamOptions,
        ),
    >,
    txs: &Txs<Instrument::Key>,
    subscribers: &DynamicSubscribers,
) -> Result<Vec<plan::GroupFuture>, DataError>
where
    Instrument: DynamicInstrument,
{
    group_batches(batches)
        .into_iter()
        .map(|group| {
            Instrument::route(
                group.exchange,
                group.sub_kind,
                group.subscriptions,
                txs,
                subscribers,
                group.options,
            )
        })
        .collect()
}

/// The subscriptions of one batch that share a venue and a kind, and so one connection.
#[derive(Debug, PartialEq)]
struct Group<Instrument> {
    exchange: ExchangeId,
    sub_kind: SubKind,
    subscriptions: Vec<Subscription<ExchangeId, Instrument, SubKind>>,
    options: MarketStreamOptions,
}

/// Split each batch into its `(ExchangeId, SubKind)` groups, each with its batch's options.
fn group_batches<Instrument>(
    batches: impl IntoIterator<
        Item = (
            Vec<Subscription<ExchangeId, Instrument, SubKind>>,
            MarketStreamOptions,
        ),
    >,
) -> Vec<Group<Instrument>> {
    batches
        .into_iter()
        .flat_map(|(mut batch, options)| {
            batch.sort_unstable_by_key(|sub| (sub.exchange, sub.kind));
            batch
                .into_iter()
                .chunk_by(|sub| (sub.exchange, sub.kind))
                .into_iter()
                .map(|((exchange, sub_kind), subs)| Group {
                    exchange,
                    sub_kind,
                    subscriptions: subs.collect(),
                    options: options.clone(),
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Keep every group's forwarder if all of them initialised, or stop them all and return the first
/// error.
///
/// Stopping them is what makes a failed initialisation leave nothing running: a forwarder owns its
/// stream, and a stream on a shared connection holds its share of it for as long as it lives. Each
/// aborted forwarder is awaited, because an abort only schedules the cancellation: awaiting it is
/// what guarantees the stream has been dropped by the time this returns.
async fn settle(results: Vec<Result<JoinHandle<()>, DataError>>) -> Result<(), DataError> {
    let (forwarders, errors): (Vec<_>, Vec<_>) = results.into_iter().partition_result();

    match errors.into_iter().next() {
        None => Ok(()),
        Some(error) => {
            forwarders.iter().for_each(JoinHandle::abort);
            join_all(forwarders).await;
            Err(error)
        }
    }
}

struct Channels<InstrumentKey> {
    txs: Txs<InstrumentKey>,
    rxs: Rxs<InstrumentKey>,
}

impl<'a, Instrument> TryFrom<&'a Vec<Vec<Subscription<ExchangeId, Instrument, SubKind>>>>
    for Channels<Instrument::Key>
where
    Instrument: InstrumentData,
{
    type Error = DataError;

    fn try_from(
        value: &'a Vec<Vec<Subscription<ExchangeId, Instrument, SubKind>>>,
    ) -> Result<Self, Self::Error> {
        let mut txs = Txs::default();
        let mut rxs = Rxs::default();

        for sub in value.iter().flatten() {
            match sub.kind {
                SubKind::PublicTrades => {
                    if let (None, None) =
                        (txs.trades.get(&sub.exchange), rxs.trades.get(&sub.exchange))
                    {
                        let (tx, rx) = mpsc_unbounded();
                        txs.trades.insert(sub.exchange, tx);
                        rxs.trades.insert(sub.exchange, rx);
                    }
                }
                SubKind::OrderBooksL1 => {
                    if let (None, None) = (txs.l1s.get(&sub.exchange), rxs.l1s.get(&sub.exchange)) {
                        let (tx, rx) = mpsc_unbounded();
                        txs.l1s.insert(sub.exchange, tx);
                        rxs.l1s.insert(sub.exchange, rx);
                    }
                }
                SubKind::OrderBooksL2 => {
                    if let (None, None) = (txs.l2s.get(&sub.exchange), rxs.l2s.get(&sub.exchange)) {
                        let (tx, rx) = mpsc_unbounded();
                        txs.l2s.insert(sub.exchange, tx);
                        rxs.l2s.insert(sub.exchange, rx);
                    }
                }
                SubKind::Liquidations => {
                    if let (None, None) = (
                        txs.liquidations.get(&sub.exchange),
                        rxs.liquidations.get(&sub.exchange),
                    ) {
                        let (tx, rx) = mpsc_unbounded();
                        txs.liquidations.insert(sub.exchange, tx);
                        rxs.liquidations.insert(sub.exchange, rx);
                    }
                }
                SubKind::Candles { .. } => {
                    if let (None, None) = (
                        txs.candles.get(&sub.exchange),
                        rxs.candles.get(&sub.exchange),
                    ) {
                        let (tx, rx) = mpsc_unbounded();
                        txs.candles.insert(sub.exchange, tx);
                        rxs.candles.insert(sub.exchange, rx);
                    }
                }
                SubKind::TradingStatuses => {
                    if let (None, None) = (
                        txs.trading_statuses.get(&sub.exchange),
                        rxs.trading_statuses.get(&sub.exchange),
                    ) {
                        let (tx, rx) = mpsc_unbounded();
                        txs.trading_statuses.insert(sub.exchange, tx);
                        rxs.trading_statuses.insert(sub.exchange, rx);
                    }
                }
                SubKind::PriceBands => {
                    if let (None, None) = (
                        txs.price_bands.get(&sub.exchange),
                        rxs.price_bands.get(&sub.exchange),
                    ) {
                        let (tx, rx) = mpsc_unbounded();
                        txs.price_bands.insert(sub.exchange, tx);
                        rxs.price_bands.insert(sub.exchange, rx);
                    }
                }
                sub_kind @ (SubKind::OrderBooksL3 | SubKind::Quotes) => {
                    return Err(DataError::Unsupported {
                        exchange: sub.exchange,
                        sub_kind,
                    });
                }
            }
        }

        Ok(Channels { txs, rxs })
    }
}

struct Rxs<InstrumentKey> {
    trades: FnvHashMap<ExchangeId, UnboundedRx<MarketStreamResult<InstrumentKey, PublicTrade>>>,
    l1s: FnvHashMap<ExchangeId, UnboundedRx<MarketStreamResult<InstrumentKey, OrderBookL1>>>,
    l2s: FnvHashMap<ExchangeId, UnboundedRx<MarketStreamResult<InstrumentKey, OrderBookEvent>>>,
    liquidations:
        FnvHashMap<ExchangeId, UnboundedRx<MarketStreamResult<InstrumentKey, Liquidation>>>,
    candles: FnvHashMap<ExchangeId, UnboundedRx<MarketStreamResult<InstrumentKey, Candle>>>,
    trading_statuses:
        FnvHashMap<ExchangeId, UnboundedRx<MarketStreamResult<InstrumentKey, TradingStatus>>>,
    price_bands: FnvHashMap<ExchangeId, UnboundedRx<MarketStreamResult<InstrumentKey, PriceBand>>>,
}

impl<InstrumentKey> Default for Rxs<InstrumentKey> {
    fn default() -> Self {
        Self {
            trades: Default::default(),
            l1s: Default::default(),
            l2s: Default::default(),
            liquidations: Default::default(),
            candles: Default::default(),
            trading_statuses: Default::default(),
            price_bands: Default::default(),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::subscriber::Subscriber;
    use crate::subscription::{candle::CandleInterval, exchange_supports_instrument_kind_sub_kind};

    use jiff::Timestamp;
    use rust_decimal::Decimal;
    use rustrade_instrument::instrument::{
        kind::option::{OptionExercise, OptionKind},
        market_data::{
            MarketDataInstrument,
            kind::{MarketDataFutureContract, MarketDataInstrumentKind, MarketDataOptionContract},
        },
    };

    #[test]
    fn with_network_gives_the_websocket_venues_the_options() {
        let address = std::net::IpAddr::from([127, 0, 0, 2]);

        let subscribers = DynamicSubscribers::default()
            .with_network(NetworkOptions::default().with_local_address(address));

        assert_eq!(
            subscribers.websocket().network().local_address(),
            Some(address)
        );
        assert_eq!(
            DynamicSubscribers::default()
                .websocket()
                .network()
                .local_address(),
            None
        );
    }

    /// From 192.0.2.1, a documentation address no host holds, the connection fails here, before
    /// reaching Binance.
    #[tokio::test]
    async fn init_with_connects_the_websocket_venues_as_the_network_options_say() {
        let unassigned = std::net::IpAddr::from([192, 0, 2, 1]);
        let subscribers = DynamicSubscribers::default()
            .with_network(NetworkOptions::default().with_local_address(unassigned));

        let error = DynamicStreams::init_with(
            &subscribers,
            [[Subscription::<_, MarketDataInstrument, _>::from((
                ExchangeId::BinanceSpot,
                "btc",
                "usdt",
                MarketDataInstrumentKind::Spot,
                SubKind::PublicTrades,
            ))]],
        )
        .await
        .err()
        .expect("no host holds the local address");

        assert!(
            matches!(&error, DataError::Socket(message) if message.contains("192.0.2.1")),
            "{error:?}"
        );
    }

    /// Every [`ExchangeId`] variant.
    fn every_exchange() -> Vec<ExchangeId> {
        use ExchangeId::*;

        let every = vec![
            Other,
            Simulated,
            Mock,
            BinanceFuturesCoin,
            BinanceFuturesUsd,
            BinanceMargin,
            BinanceOptions,
            BinancePortfolioMargin,
            BinanceSpot,
            BinanceUs,
            Bitazza,
            Bitfinex,
            Bitflyer,
            Bitget,
            Bitmart,
            BitmartFuturesUsd,
            Bitmex,
            Bitso,
            Bitstamp,
            Bitvavo,
            Bithumb,
            BybitPerpetualsUsd,
            BybitSpot,
            Cexio,
            Coinbase,
            CoinbaseInternational,
            Cryptocom,
            DatabentoDbeq,
            DatabentoGlbx,
            DatabentoOpra,
            DatabentoXnas,
            DatabentoXnys,
            Deribit,
            GateioFuturesBtc,
            GateioFuturesUsd,
            GateioOptions,
            GateioPerpetualsBtc,
            GateioPerpetualsUsd,
            GateioSpot,
            Gemini,
            Hitbtc,
            Htx,
            HyperliquidPerp,
            HyperliquidSpot,
            AlpacaBroker,
            AlpacaCrypto,
            AlpacaIex,
            AlpacaSip,
            Ibkr,
            Kraken,
            Kucoin,
            Liquid,
            Massive,
            Mexc,
            Okx,
            Poloniex,
            LseFx,
            LseCrypto,
            LseEquities,
            LseFutures,
            LseCfd,
            LseOptions,
            MassiveStocks,
            MassiveCrypto,
            MassiveForex,
            MassiveOptions,
            ThetaDataStocks,
            ThetaDataOptions,
            ThetaDataIndices,
            LseUkEquities,
            LseEuEquities,
            LseCaEquities,
        ];

        // Exhaustive, so a new variant fails to compile here. The compiler cannot see the list
        // above, so add the variant there too when adding it to this match.
        for exchange in &every {
            match exchange {
                Other
                | Simulated
                | Mock
                | BinanceFuturesCoin
                | BinanceFuturesUsd
                | BinanceMargin
                | BinanceOptions
                | BinancePortfolioMargin
                | BinanceSpot
                | BinanceUs
                | Bitazza
                | Bitfinex
                | Bitflyer
                | Bitget
                | Bitmart
                | BitmartFuturesUsd
                | Bitmex
                | Bitso
                | Bitstamp
                | Bitvavo
                | Bithumb
                | BybitPerpetualsUsd
                | BybitSpot
                | Cexio
                | Coinbase
                | CoinbaseInternational
                | Cryptocom
                | DatabentoDbeq
                | DatabentoGlbx
                | DatabentoOpra
                | DatabentoXnas
                | DatabentoXnys
                | Deribit
                | GateioFuturesBtc
                | GateioFuturesUsd
                | GateioOptions
                | GateioPerpetualsBtc
                | GateioPerpetualsUsd
                | GateioSpot
                | Gemini
                | Hitbtc
                | Htx
                | HyperliquidPerp
                | HyperliquidSpot
                | AlpacaBroker
                | AlpacaCrypto
                | AlpacaIex
                | AlpacaSip
                | Ibkr
                | Kraken
                | Kucoin
                | Liquid
                | Massive
                | Mexc
                | Okx
                | Poloniex
                | LseFx
                | LseCrypto
                | LseEquities
                | LseFutures
                | LseCfd
                | LseOptions
                | MassiveStocks
                | MassiveCrypto
                | MassiveForex
                | MassiveOptions
                | ThetaDataStocks
                | ThetaDataOptions
                | ThetaDataIndices
                | LseUkEquities
                | LseEuEquities
                | LseCaEquities => {}
            }
        }

        every
    }

    /// One [`MarketDataInstrumentKind`] per variant.
    fn instrument_kinds() -> [MarketDataInstrumentKind; 5] {
        let expiry = "2030-01-01T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let every = [
            MarketDataInstrumentKind::Spot,
            MarketDataInstrumentKind::Perpetual,
            MarketDataInstrumentKind::Cfd,
            MarketDataInstrumentKind::Future(MarketDataFutureContract { expiry }),
            option(),
        ];

        // Exhaustive, so a new variant fails to compile here. The compiler cannot see the list
        // above, so add the variant there too when adding it to this match.
        for kind in &every {
            match kind {
                MarketDataInstrumentKind::Spot
                | MarketDataInstrumentKind::Perpetual
                | MarketDataInstrumentKind::Cfd
                | MarketDataInstrumentKind::Future(_)
                | MarketDataInstrumentKind::Option(_) => {}
            }
        }

        every
    }

    /// Every [`SubKind`] variant, with [`SubKind::Candles`] at every [`CandleInterval`].
    fn sub_kinds() -> Vec<SubKind> {
        let every: Vec<SubKind> = [
            SubKind::PublicTrades,
            SubKind::OrderBooksL1,
            SubKind::OrderBooksL2,
            SubKind::OrderBooksL3,
            SubKind::Liquidations,
            SubKind::Quotes,
            SubKind::TradingStatuses,
            SubKind::PriceBands,
        ]
        .into_iter()
        .chain(
            CandleInterval::ALL
                .into_iter()
                .map(|interval| SubKind::Candles { interval }),
        )
        .collect();

        // Exhaustive, so a new variant fails to compile here. The compiler cannot see the list
        // above, so add the variant there too when adding it to this match.
        for sub_kind in &every {
            match sub_kind {
                SubKind::PublicTrades
                | SubKind::OrderBooksL1
                | SubKind::OrderBooksL2
                | SubKind::OrderBooksL3
                | SubKind::Liquidations
                | SubKind::Candles { .. }
                | SubKind::Quotes
                | SubKind::TradingStatuses
                | SubKind::PriceBands => {}
            }
        }

        every
    }

    fn subscription(
        exchange: ExchangeId,
        kind: MarketDataInstrumentKind,
        sub_kind: SubKind,
    ) -> Subscription<ExchangeId, MarketDataInstrument, SubKind> {
        Subscription::new(
            exchange,
            MarketDataInstrument::new("btc", "usd", kind),
            sub_kind,
        )
    }

    /// Route `batches` as `init_with` does, without connecting anything.
    fn route(
        batches: Vec<Vec<Subscription<ExchangeId, MarketDataInstrument, SubKind>>>,
        subscribers: &DynamicSubscribers,
    ) -> Result<Vec<plan::GroupFuture>, DataError> {
        let Channels { txs, rxs: _ } = Channels::try_from(&batches)?;
        let batches = batches
            .into_iter()
            .map(|batch| (batch, MarketStreamOptions::default()));
        route_batches(batches, &txs, subscribers)
    }

    /// Subscribers for every venue that needs one in this build.
    fn every_subscriber() -> DynamicSubscribers {
        let subscribers = DynamicSubscribers::default();

        #[cfg(feature = "alpaca")]
        let subscribers = subscribers.with_alpaca(alpaca_subscriber());

        #[cfg(feature = "lse")]
        let subscribers = subscribers.with_lse(LseSubscriber::new(
            crate::exchange::lse::live::LseCredentials::new("test-key"),
        ));

        #[cfg(feature = "massive")]
        let subscribers = subscribers.with_massive(massive_subscriber());

        subscribers
    }

    #[cfg(feature = "massive")]
    fn massive_subscriber() -> MassiveSubscriber {
        MassiveSubscriber::new(crate::exchange::massive::MassiveCredentials::new(
            "test-key",
        ))
    }

    fn option() -> MarketDataInstrumentKind {
        MarketDataInstrumentKind::Option(MarketDataOptionContract {
            kind: OptionKind::Call,
            exercise: OptionExercise::American,
            expiry: "2030-01-01T00:00:00Z".parse::<jiff::Timestamp>().unwrap(),
            strike: Decimal::ONE_HUNDRED,
        })
    }

    #[cfg(feature = "alpaca")]
    fn alpaca_subscriber() -> AlpacaSubscriber {
        AlpacaSubscriber::new(crate::exchange::alpaca::AlpacaCredentials::new(
            "test-key",
            "test-secret",
        ))
    }

    fn feature_enabled(feature: &str) -> bool {
        match feature {
            "alpaca" => cfg!(feature = "alpaca"),
            "lse" => cfg!(feature = "lse"),
            "massive" => cfg!(feature = "massive"),
            "hyperliquid" => cfg!(feature = "hyperliquid"),
            other => panic!("no dynamic route is gated on the `{other}` feature"),
        }
    }

    /// A `DynamicStreams` holding one trading status and one price band stream on `AlpacaIex`, each
    /// with one event waiting.
    fn streams_with_a_status_and_a_band() -> DynamicStreams<u8> {
        use crate::{
            event::MarketEvent, streams::reconnect::Event,
            subscription::trading_status::TradingState,
        };
        fn event<Kind>(kind: Kind) -> MarketStreamResult<u8, Kind> {
            Event::Item(Ok(MarketEvent {
                time_exchange: Timestamp::new(0, 0).unwrap(),
                time_received: Timestamp::new(0, 0).unwrap(),
                exchange: ExchangeId::AlpacaIex,
                instrument: 1_u8,
                kind,
            }))
        }
        let (status_tx, status_rx) = tokio::sync::mpsc::unbounded_channel();
        let (band_tx, band_rx) = tokio::sync::mpsc::unbounded_channel();
        status_tx
            .send(event(TradingStatus::new(TradingState::Halted)))
            .unwrap();
        band_tx
            .send(event(PriceBand::new(Some(Decimal::TEN), None)))
            .unwrap();

        DynamicStreams {
            trades: VecMap::new(),
            l1s: VecMap::new(),
            l2s: VecMap::new(),
            liquidations: VecMap::new(),
            candles: VecMap::new(),
            trading_statuses: [(
                ExchangeId::AlpacaIex,
                UnboundedReceiverStream::new(status_rx),
            )]
            .into_iter()
            .collect(),
            price_bands: [(ExchangeId::AlpacaIex, UnboundedReceiverStream::new(band_rx))]
                .into_iter()
                .collect(),
        }
    }

    #[tokio::test]
    async fn each_status_and_band_stream_is_selected_once_by_its_exchange() {
        let mut streams = streams_with_a_status_and_a_band();

        assert!(
            streams
                .select_trading_statuses(ExchangeId::AlpacaSip)
                .is_none()
        );
        let mut statuses = streams
            .select_trading_statuses(ExchangeId::AlpacaIex)
            .unwrap();
        assert!(
            streams
                .select_trading_statuses(ExchangeId::AlpacaIex)
                .is_none()
        );
        let mut bands = streams.select_price_bands(ExchangeId::AlpacaIex).unwrap();
        assert!(streams.select_price_bands(ExchangeId::AlpacaIex).is_none());

        assert!(matches!(
            statuses.next().await,
            Some(crate::streams::reconnect::Event::Item(Ok(_)))
        ));
        assert!(matches!(
            bands.next().await,
            Some(crate::streams::reconnect::Event::Item(Ok(_)))
        ));
    }

    #[tokio::test]
    async fn select_all_of_one_kind_merges_its_streams_and_takes_them() {
        let mut streams = streams_with_a_status_and_a_band();

        let mut statuses = streams.select_all_trading_statuses();
        let mut bands = streams.select_all_price_bands();

        assert!(streams.trading_statuses.is_empty() && streams.price_bands.is_empty());
        assert!(matches!(
            statuses.next().await,
            Some(crate::streams::reconnect::Event::Item(Ok(_)))
        ));
        assert!(matches!(
            bands.next().await,
            Some(crate::streams::reconnect::Event::Item(Ok(_)))
        ));
    }

    #[tokio::test]
    async fn select_all_carries_statuses_and_bands_as_data_kinds() {
        use crate::{event::DataKind, streams::reconnect::Event};
        let streams = streams_with_a_status_and_a_band();

        let mut all = streams.select_all::<MarketStreamResult<u8, DataKind>>();
        let mut kinds = Vec::new();
        for _ in 0..2 {
            let Some(Event::Item(Ok(event))) = all.next().await else {
                panic!("expected an event");
            };
            kinds.push(event.kind.kind_name().to_owned());
        }
        kinds.sort();

        assert_eq!(kinds, ["price_band", "trading_status"]);
    }

    #[test]
    fn each_group_carries_its_own_batch_options() {
        let spot = || MarketDataInstrumentKind::Spot;
        let trades = subscription(ExchangeId::BinanceSpot, spot(), SubKind::PublicTrades);
        let l1 = subscription(ExchangeId::BinanceSpot, spot(), SubKind::OrderBooksL1);
        let silenced = MarketStreamOptions::default()
            .with_silence_timeout(std::time::Duration::from_secs(5))
            .unwrap();

        // The same venue and kind in two batches is two connections, each with its batch's options
        let groups = group_batches([
            (
                vec![trades.clone(), l1.clone()],
                MarketStreamOptions::default(),
            ),
            (vec![trades.clone()], silenced.clone()),
        ]);

        let summary = |options: &MarketStreamOptions| {
            let mut kinds = groups
                .iter()
                .filter(|group| &group.options == options)
                .map(|group| {
                    assert_eq!(group.exchange, ExchangeId::BinanceSpot);
                    (group.sub_kind, group.subscriptions.clone())
                })
                .collect::<Vec<_>>();
            kinds.sort_by_key(|(sub_kind, _)| *sub_kind);
            kinds
        };
        let mut expected_default = vec![
            (SubKind::PublicTrades, vec![trades.clone()]),
            (SubKind::OrderBooksL1, vec![l1]),
        ];
        expected_default.sort_by_key(|(sub_kind, _)| *sub_kind);

        assert_eq!(groups.len(), 3);
        assert_eq!(summary(&MarketStreamOptions::default()), expected_default);
        assert_eq!(
            summary(&silenced),
            vec![(SubKind::PublicTrades, vec![trades])]
        );
    }

    #[test]
    fn every_pair_the_support_matrix_accepts_is_routed() {
        let subscribers = every_subscriber();
        let mut routed = 0;

        for exchange in every_exchange() {
            for kind in instrument_kinds() {
                for sub_kind in sub_kinds() {
                    if !exchange_supports_instrument_kind_sub_kind(&exchange, &kind, sub_kind) {
                        continue;
                    }

                    // The futures are dropped unpolled, so nothing connects.
                    match route(
                        vec![vec![subscription(exchange, kind.clone(), sub_kind)]],
                        &subscribers,
                    ) {
                        Ok(groups) => {
                            assert_eq!(groups.len(), 1);
                            routed += 1;
                        }
                        Err(DataError::FeatureDisabled { feature, .. }) => assert!(
                            !feature_enabled(&feature),
                            "{exchange} ({kind}, {sub_kind}) reported `{feature}` disabled in a \
                             build that enables it"
                        ),
                        Err(error) => panic!(
                            "the matrix accepts {exchange} ({kind}, {sub_kind}), but routing it \
                             failed: {error}"
                        ),
                    }
                }
            }
        }

        // Guards against the loop passing vacuously.
        assert!(routed > 30, "only {routed} pairs were routed");
    }

    #[test]
    fn a_pair_nothing_serves_is_unsupported_before_its_subscriber_is_asked_for() {
        let every = every_subscriber();
        let none = DynamicSubscribers::default();
        let mut unsupported = 0;

        for exchange in every_exchange() {
            for sub_kind in sub_kinds() {
                let batches = || {
                    vec![vec![subscription(
                        exchange,
                        MarketDataInstrumentKind::Spot,
                        sub_kind,
                    )]]
                };
                if !matches!(route(batches(), &every), Err(DataError::Unsupported { .. })) {
                    continue;
                }
                unsupported += 1;
                // Without any subscriber, the answer is still that nothing serves the pair, not
                // that a subscriber is missing.
                assert!(
                    matches!(route(batches(), &none), Err(DataError::Unsupported { .. })),
                    "{exchange} ({sub_kind}) is unsupported with every subscriber but not without"
                );
            }
        }

        // Guards against the loop passing vacuously.
        assert!(
            unsupported > 30,
            "only {unsupported} pairs were unsupported"
        );
    }

    #[test]
    fn every_pair_the_router_serves_is_accepted_by_the_support_matrix() {
        let subscribers = every_subscriber();
        let mut served = 0;

        for exchange in every_exchange() {
            for sub_kind in sub_kinds() {
                // The router has no instrument-kind dimension, so any kind stands in for all.
                // The futures are dropped unpolled, so nothing connects.
                match route(
                    vec![vec![subscription(
                        exchange,
                        MarketDataInstrumentKind::Spot,
                        sub_kind,
                    )]],
                    &subscribers,
                ) {
                    Err(DataError::Unsupported { .. }) => continue,
                    Ok(_) | Err(DataError::FeatureDisabled { .. }) => {}
                    Err(error) => panic!(
                        "routing {exchange} ({sub_kind}) failed with neither a route nor \
                         Unsupported: {error}"
                    ),
                }
                served += 1;

                // The router's candle arms take every interval and the matrix narrows them per
                // exchange, so a candle pair needs the matrix to accept only some interval.
                let candidates = match sub_kind {
                    SubKind::Candles { .. } => CandleInterval::ALL
                        .into_iter()
                        .map(|interval| SubKind::Candles { interval })
                        .collect(),
                    other => vec![other],
                };
                let accepted = instrument_kinds().iter().any(|kind| {
                    candidates.iter().any(|candidate| {
                        exchange_supports_instrument_kind_sub_kind(&exchange, kind, *candidate)
                    })
                });
                assert!(
                    accepted,
                    "the router serves {exchange} ({sub_kind}), but the support matrix accepts \
                     it for no instrument kind"
                );
            }
        }

        // Guards against the loop passing vacuously.
        assert!(served > 30, "only {served} pairs were served");
    }

    #[test]
    fn a_pair_the_support_matrix_refuses_is_refused_before_routing() {
        // Options publish no quote, so an options L1 stream is refused rather than left silent.
        let error = validate_batches([[subscription(
            ExchangeId::LseOptions,
            option(),
            SubKind::OrderBooksL1,
        )]])
        .unwrap_err();

        assert!(
            matches!(&error, DataError::Socket(message) if message.contains("lse_options")),
            "{error:?}"
        );
    }

    #[cfg(feature = "hyperliquid")]
    #[test]
    fn hyperliquid_spot_trades_and_depth_are_validated_and_routed() {
        let batch: Vec<_> = [SubKind::PublicTrades, SubKind::OrderBooksL2]
            .into_iter()
            .map(|sub_kind| {
                subscription(
                    ExchangeId::HyperliquidSpot,
                    MarketDataInstrumentKind::Spot,
                    sub_kind,
                )
            })
            .collect();

        let batches = validate_batches([batch]).unwrap();
        let groups = route(batches, &DynamicSubscribers::default()).unwrap();

        // One group per kind; the futures are dropped unpolled, so nothing connects.
        assert_eq!(groups.len(), 2);
    }

    #[cfg(not(feature = "hyperliquid"))]
    #[test]
    fn a_hyperliquid_spot_subscription_without_the_feature_names_the_feature() {
        let error = route(
            vec![vec![subscription(
                ExchangeId::HyperliquidSpot,
                MarketDataInstrumentKind::Spot,
                SubKind::PublicTrades,
            )]],
            &DynamicSubscribers::default(),
        )
        .err()
        .unwrap();

        assert_eq!(
            error,
            DataError::FeatureDisabled {
                exchange: ExchangeId::HyperliquidSpot,
                feature: "hyperliquid".to_owned(),
            }
        );
    }

    #[cfg(feature = "alpaca")]
    #[test]
    fn one_alpaca_batch_across_feeds_and_kinds_shares_one_subscriber() {
        let subscriber = alpaca_subscriber();
        let subscribers = DynamicSubscribers::default().with_alpaca(subscriber.clone());
        let before = subscriber.connection_handles();

        let groups = route(
            vec![vec![
                subscription(
                    ExchangeId::AlpacaCrypto,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                ),
                subscription(
                    ExchangeId::AlpacaCrypto,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                ),
                subscription(
                    ExchangeId::AlpacaIex,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                ),
                subscription(
                    ExchangeId::AlpacaIex,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                ),
            ]],
            &subscribers,
        )
        .unwrap();

        // One group per (feed, kind), each holding a clone of the one subscriber: a group given a
        // subscriber of its own would open a second socket to its feed, which Alpaca refuses.
        assert_eq!(groups.len(), 4);
        assert_eq!(subscriber.connection_handles(), before + groups.len());

        drop(groups);
        assert_eq!(subscriber.connection_handles(), before);
    }

    #[cfg(feature = "alpaca")]
    #[test]
    fn an_alpaca_subscription_without_a_subscriber_fails_the_call_before_any_group_connects() {
        let error = route(
            vec![
                vec![subscription(
                    ExchangeId::BinanceSpot,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                )],
                vec![subscription(
                    ExchangeId::AlpacaIex,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                )],
            ],
            &DynamicSubscribers::default(),
        )
        .err()
        .unwrap();

        assert_eq!(
            error,
            DataError::SubscriberRequired {
                exchange: ExchangeId::AlpacaIex
            }
        );
    }

    #[cfg(not(feature = "alpaca"))]
    #[test]
    fn an_alpaca_subscription_without_the_feature_names_the_feature() {
        let error = route(
            vec![vec![subscription(
                ExchangeId::AlpacaCrypto,
                MarketDataInstrumentKind::Spot,
                SubKind::PublicTrades,
            )]],
            &DynamicSubscribers::default(),
        )
        .err()
        .unwrap();

        assert_eq!(
            error,
            DataError::FeatureDisabled {
                exchange: ExchangeId::AlpacaCrypto,
                feature: "alpaca".to_owned(),
            }
        );
    }

    #[test]
    fn alpaca_quotes_are_refused_before_routing_because_dynamic_streams_carry_no_quote() {
        let error = validate_batches([[subscription(
            ExchangeId::AlpacaCrypto,
            MarketDataInstrumentKind::Spot,
            SubKind::Quotes,
        )]])
        .unwrap_err();

        assert!(
            matches!(&error, DataError::Socket(message) if message.contains("alpaca_crypto")),
            "{error:?}"
        );
    }

    #[cfg(feature = "massive")]
    #[test]
    fn one_massive_batch_across_clusters_and_kinds_shares_one_subscriber() {
        let subscriber = massive_subscriber();
        let subscribers = DynamicSubscribers::default().with_massive(subscriber.clone());
        let before = subscriber.connection_handles();

        let groups = route(
            vec![vec![
                subscription(
                    ExchangeId::MassiveStocks,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                ),
                subscription(
                    ExchangeId::MassiveCrypto,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                ),
                subscription(
                    ExchangeId::MassiveCrypto,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                ),
                subscription(
                    ExchangeId::MassiveCrypto,
                    MarketDataInstrumentKind::Spot,
                    SubKind::Candles {
                        interval: CandleInterval::Min1,
                    },
                ),
                subscription(
                    ExchangeId::MassiveForex,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                ),
                subscription(ExchangeId::MassiveOptions, option(), SubKind::PublicTrades),
            ]],
            &subscribers,
        )
        .unwrap();

        // One group per (cluster, kind), each holding a clone of the one subscriber: a group given
        // a subscriber of its own would open a second socket to its cluster, and Massive would close
        // the older one.
        assert_eq!(groups.len(), 6);
        assert_eq!(subscriber.connection_handles(), before + groups.len());

        drop(groups);
        assert_eq!(subscriber.connection_handles(), before);
    }

    #[cfg(feature = "massive")]
    #[test]
    fn a_massive_subscription_without_a_subscriber_fails_the_call_before_any_group_connects() {
        let error = route(
            vec![
                vec![subscription(
                    ExchangeId::BinanceSpot,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                )],
                vec![subscription(
                    ExchangeId::MassiveForex,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                )],
            ],
            &DynamicSubscribers::default(),
        )
        .err()
        .unwrap();

        assert_eq!(
            error,
            DataError::SubscriberRequired {
                exchange: ExchangeId::MassiveForex
            }
        );
    }

    #[cfg(not(feature = "massive"))]
    #[test]
    fn a_massive_subscription_without_the_feature_names_the_feature() {
        let error = route(
            vec![vec![subscription(
                ExchangeId::MassiveCrypto,
                MarketDataInstrumentKind::Spot,
                SubKind::PublicTrades,
            )]],
            &DynamicSubscribers::default(),
        )
        .err()
        .unwrap();

        assert_eq!(
            error,
            DataError::FeatureDisabled {
                exchange: ExchangeId::MassiveCrypto,
                feature: "massive".to_owned(),
            }
        );
    }

    #[test]
    fn massive_pairs_outside_the_support_matrix_are_refused_before_routing() {
        let spot = MarketDataInstrumentKind::Spot;
        for (exchange, kind, sub_kind) in [
            (
                ExchangeId::MassiveForex,
                spot.clone(),
                SubKind::Candles {
                    interval: CandleInterval::Min5,
                },
            ),
            // Forex publishes no trades, and the engine's market data carries no quote.
            (
                ExchangeId::MassiveForex,
                spot.clone(),
                SubKind::PublicTrades,
            ),
            (ExchangeId::MassiveForex, spot.clone(), SubKind::Quotes),
            // Each cluster streams its own instrument kind only.
            (ExchangeId::MassiveOptions, spot, SubKind::PublicTrades),
            (ExchangeId::MassiveStocks, option(), SubKind::PublicTrades),
        ] {
            let error =
                validate_batches([[subscription(exchange, kind.clone(), sub_kind)]]).unwrap_err();

            assert!(
                matches!(&error, DataError::Socket(message) if message.contains(exchange.as_str())),
                "{exchange} ({kind}, {sub_kind}): {error:?}"
            );
        }
    }

    #[cfg(feature = "lse")]
    #[test]
    fn one_lse_batch_across_datasets_and_kinds_shares_one_subscriber() {
        let subscriber =
            LseSubscriber::new(crate::exchange::lse::live::LseCredentials::new("test-key"));
        let subscribers = DynamicSubscribers::default().with_lse(subscriber.clone());
        let before = subscriber.connection_handles();

        let groups = route(
            vec![vec![
                subscription(
                    ExchangeId::LseCrypto,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                ),
                subscription(
                    ExchangeId::LseCrypto,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                ),
                subscription(
                    ExchangeId::LseEquities,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                ),
                subscription(
                    ExchangeId::LseEquities,
                    MarketDataInstrumentKind::Spot,
                    SubKind::OrderBooksL1,
                ),
            ]],
            &subscribers,
        )
        .unwrap();

        // One group per (dataset, kind), each holding a clone of the one subscriber: a group given
        // a subscriber of its own would open a second socket, which the provider refuses.
        assert_eq!(groups.len(), 4);
        assert_eq!(subscriber.connection_handles(), before + groups.len());

        drop(groups);
        assert_eq!(subscriber.connection_handles(), before);
    }

    #[cfg(feature = "lse")]
    #[test]
    fn an_lse_subscription_without_a_subscriber_fails_the_call_before_any_group_connects() {
        let error = route(
            vec![
                vec![subscription(
                    ExchangeId::BinanceSpot,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                )],
                vec![subscription(
                    ExchangeId::LseFx,
                    MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades,
                )],
            ],
            &DynamicSubscribers::default(),
        )
        .err()
        .unwrap();

        assert_eq!(
            error,
            DataError::SubscriberRequired {
                exchange: ExchangeId::LseFx
            }
        );
    }

    #[cfg(not(feature = "lse"))]
    #[test]
    fn an_lse_subscription_without_the_feature_names_the_feature() {
        let error = route(
            vec![vec![subscription(
                ExchangeId::LseFx,
                MarketDataInstrumentKind::Spot,
                SubKind::PublicTrades,
            )]],
            &DynamicSubscribers::default(),
        )
        .err()
        .unwrap();

        assert_eq!(
            error,
            DataError::FeatureDisabled {
                exchange: ExchangeId::LseFx,
                feature: "lse".to_owned(),
            }
        );
    }

    #[tokio::test]
    async fn a_failed_group_stops_every_forwarder_that_started() {
        struct OnDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                let _ = self.0.take().map(|tx| tx.send(()));
            }
        }

        // Built outside the task, so it is dropped with it whether or not the task ever ran.
        let (dropped_tx, mut dropped) = tokio::sync::oneshot::channel();
        let guard = OnDrop(Some(dropped_tx));
        let forwarder = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });

        let error = settle(vec![
            Ok(forwarder),
            Err(DataError::SubscriberRequired {
                exchange: ExchangeId::LseFx,
            }),
        ])
        .await
        .unwrap_err();

        assert_eq!(
            error,
            DataError::SubscriberRequired {
                exchange: ExchangeId::LseFx
            }
        );
        // The forwarder's task, and with it the stream it owned, was dropped before `settle`
        // returned: nothing further needs to run for the drop to have happened.
        assert_eq!(dropped.try_recv(), Ok(()));
    }

    #[tokio::test]
    async fn forwarders_keep_running_when_every_group_initialised() {
        let forwarder = tokio::spawn(std::future::pending::<()>());
        let abort = forwarder.abort_handle();

        settle(vec![Ok(forwarder)]).await.unwrap();
        tokio::task::yield_now().await;

        assert!(!abort.is_finished());
        abort.abort();
    }
}
