//! Routing each `(ExchangeId, SubKind)` group of a dynamic batch to the connector that serves it.
//!
//! Routing is synchronous and separate from connecting: every group of every batch is routed before
//! any is polled, so a group nothing serves — or one missing the subscriber or the cargo feature it
//! needs — fails the whole initialisation with nothing opened.

use super::DynamicSubscribers;
#[cfg(feature = "hyperliquid")]
use crate::exchange::hyperliquid::{Hyperliquid, HyperliquidSpot};
#[cfg(feature = "lse")]
use crate::exchange::lse::{
    LseCaEquities, LseCfd, LseCrypto, LseEquities, LseEuEquities, LseFutures, LseFx, LseOptions,
    LseUkEquities, live::LseSubscriber, market::LseInstrument,
};
#[cfg(feature = "massive")]
use crate::exchange::massive::{
    MassiveCrypto, MassiveForex, MassiveOptions, MassiveStocks, MassiveSubscriber,
    market::MassiveInstrument,
};
use crate::{
    Identifier,
    error::DataError,
    exchange::{
        StreamSelector,
        binance::{
            futures::{BinanceFuturesUsd, BinanceFuturesUsdMarket},
            market::BinanceMarket,
            spot::BinanceSpot,
        },
        bitfinex::{Bitfinex, market::BitfinexMarket},
        bitmex::{Bitmex, market::BitmexMarket},
        bybit::{futures::BybitPerpetualsUsd, market::BybitMarket, spot::BybitSpot},
        coinbase::{Coinbase, market::CoinbaseMarket},
        gateio::{
            future::{GateioFuturesBtc, GateioFuturesUsd},
            market::GateioMarket,
            option::GateioOptions,
            perpetual::{GateioPerpetualsBtc, GateioPerpetualsUsd},
            spot::GateioSpot,
        },
        kraken::{Kraken, market::KrakenMarket},
        okx::{Okx, market::OkxMarket},
    },
    instrument::InstrumentData,
    streams::{
        consumer::{MarketStreamOptions, MarketStreamResult, init_market_stream},
        reconnect::stream::ReconnectingStream,
    },
    subscriber::WebSocketSubscriber,
    subscription::{
        SubKind, Subscription, SubscriptionKind,
        book::{OrderBookEvent, OrderBookL1, OrderBooksL1, OrderBooksL2},
        candle::{Candle, Candles},
        liquidation::{Liquidation, Liquidations},
        price_band::PriceBand,
        trade::{PublicTrade, PublicTrades},
        trading_status::TradingStatus,
    },
};
#[cfg(feature = "alpaca")]
use crate::{
    exchange::alpaca::{
        AlpacaCrypto, AlpacaIex, AlpacaSip, AlpacaSubscriber, market::AlpacaInstrument,
    },
    subscription::{price_band::PriceBands, trading_status::TradingStatuses},
};
use fnv::FnvHashMap;
use futures::future::BoxFuture;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::channel::UnboundedTx;
use std::fmt::{Debug, Display};
use tokio::task::JoinHandle;

/// Initialises one group's stream, then resolves to the task forwarding it into its channel.
pub type GroupFuture = BoxFuture<'static, Result<JoinHandle<()>, DataError>>;

/// The sender each `(ExchangeId, kind)` channel is fed through.
#[derive(Debug)]
pub struct Txs<InstrumentKey> {
    pub trades: FnvHashMap<ExchangeId, UnboundedTx<MarketStreamResult<InstrumentKey, PublicTrade>>>,
    pub l1s: FnvHashMap<ExchangeId, UnboundedTx<MarketStreamResult<InstrumentKey, OrderBookL1>>>,
    pub l2s: FnvHashMap<ExchangeId, UnboundedTx<MarketStreamResult<InstrumentKey, OrderBookEvent>>>,
    pub liquidations:
        FnvHashMap<ExchangeId, UnboundedTx<MarketStreamResult<InstrumentKey, Liquidation>>>,
    pub candles: FnvHashMap<ExchangeId, UnboundedTx<MarketStreamResult<InstrumentKey, Candle>>>,
    pub trading_statuses:
        FnvHashMap<ExchangeId, UnboundedTx<MarketStreamResult<InstrumentKey, TradingStatus>>>,
    pub price_bands:
        FnvHashMap<ExchangeId, UnboundedTx<MarketStreamResult<InstrumentKey, PriceBand>>>,
}

impl<InstrumentKey> Default for Txs<InstrumentKey> {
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

/// Implied by [`DynamicInstrument`](super::DynamicInstrument); the crate's only implementation is
/// the blanket one below, which states every connector's identifier bound in one place.
pub trait Route: InstrumentData + Ord + Display + Send + Sync + Sized + 'static {
    /// Route one group — every subscription in it shares `exchange` and `sub_kind` — to the
    /// connector serving it, returning the future that initialises its stream, with `options`,
    /// without polling it.
    ///
    /// The arms here, with those of the Alpaca, London Strategic Edge and Massive routers it hands
    /// their exchanges to (`route_alpaca`, `route_lse`, `route_massive`), and
    /// [`exchange_supports_instrument_kind_sub_kind`](crate::subscription::exchange_supports_instrument_kind_sub_kind)
    /// must agree. Two tests in this module's parent hold them together, one per direction:
    /// `every_pair_the_support_matrix_accepts_is_routed` and
    /// `every_pair_the_router_serves_is_accepted_by_the_support_matrix`. The router has no
    /// instrument-kind dimension and its candle arms take every interval; the matrix narrows both.
    ///
    /// # Errors
    /// - [`DataError::Unsupported`] if no connector serves the pair.
    /// - [`DataError::SubscriberRequired`] if its connector needs a subscriber `subscribers` lacks.
    /// - [`DataError::FeatureDisabled`] if its connector is behind a cargo feature this build lacks.
    fn route(
        exchange: ExchangeId,
        sub_kind: SubKind,
        subscriptions: Vec<Subscription<ExchangeId, Self, SubKind>>,
        txs: &Txs<Self::Key>,
        subscribers: &DynamicSubscribers,
        options: MarketStreamOptions,
    ) -> Result<GroupFuture, DataError>;
}

impl<Instrument> Route for Instrument
where
    Instrument: InstrumentData
        + Ord
        + Display
        + Send
        + Sync
        + 'static
        + super::DynamicAlpacaInstrument
        + super::DynamicLseInstrument
        + super::DynamicMassiveInstrument
        + super::DynamicHyperliquidInstrument,
    Instrument::Key: Debug + Clone + PartialEq + Send + Sync + 'static,
    Subscription<BinanceSpot, Instrument, PublicTrades>: Identifier<BinanceMarket>,
    Subscription<BinanceSpot, Instrument, OrderBooksL1>: Identifier<BinanceMarket>,
    Subscription<BinanceSpot, Instrument, OrderBooksL2>: Identifier<BinanceMarket>,
    Subscription<BinanceFuturesUsd, Instrument, PublicTrades>: Identifier<BinanceMarket>,
    Subscription<BinanceFuturesUsd, Instrument, OrderBooksL1>: Identifier<BinanceMarket>,
    Subscription<BinanceFuturesUsd, Instrument, OrderBooksL2>: Identifier<BinanceMarket>,
    Subscription<BinanceFuturesUsdMarket, Instrument, Liquidations>: Identifier<BinanceMarket>,
    Subscription<BinanceSpot, Instrument, Candles>: Identifier<BinanceMarket>,
    Subscription<BinanceFuturesUsdMarket, Instrument, Candles>: Identifier<BinanceMarket>,
    Subscription<Bitfinex, Instrument, PublicTrades>: Identifier<BitfinexMarket>,
    Subscription<Bitmex, Instrument, PublicTrades>: Identifier<BitmexMarket>,
    Subscription<BybitSpot, Instrument, PublicTrades>: Identifier<BybitMarket>,
    Subscription<BybitSpot, Instrument, OrderBooksL1>: Identifier<BybitMarket>,
    Subscription<BybitSpot, Instrument, OrderBooksL2>: Identifier<BybitMarket>,
    Subscription<BybitPerpetualsUsd, Instrument, PublicTrades>: Identifier<BybitMarket>,
    Subscription<BybitPerpetualsUsd, Instrument, OrderBooksL1>: Identifier<BybitMarket>,
    Subscription<BybitPerpetualsUsd, Instrument, OrderBooksL2>: Identifier<BybitMarket>,
    Subscription<Coinbase, Instrument, PublicTrades>: Identifier<CoinbaseMarket>,
    Subscription<GateioSpot, Instrument, PublicTrades>: Identifier<GateioMarket>,
    Subscription<GateioFuturesUsd, Instrument, PublicTrades>: Identifier<GateioMarket>,
    Subscription<GateioFuturesBtc, Instrument, PublicTrades>: Identifier<GateioMarket>,
    Subscription<GateioPerpetualsUsd, Instrument, PublicTrades>: Identifier<GateioMarket>,
    Subscription<GateioPerpetualsBtc, Instrument, PublicTrades>: Identifier<GateioMarket>,
    Subscription<GateioOptions, Instrument, PublicTrades>: Identifier<GateioMarket>,
    Subscription<Kraken, Instrument, PublicTrades>: Identifier<KrakenMarket>,
    Subscription<Kraken, Instrument, OrderBooksL1>: Identifier<KrakenMarket>,
    Subscription<Okx, Instrument, PublicTrades>: Identifier<OkxMarket>,
{
    fn route(
        exchange: ExchangeId,
        sub_kind: SubKind,
        subscriptions: Vec<Subscription<ExchangeId, Self, SubKind>>,
        txs: &Txs<Self::Key>,
        subscribers: &DynamicSubscribers,
        options: MarketStreamOptions,
    ) -> Result<GroupFuture, DataError> {
        use SubKind::{OrderBooksL1 as L1, OrderBooksL2 as L2, PublicTrades as Trades};

        // Only the Alpaca, London Strategic Edge and Massive arms take a subscriber from the caller.
        #[cfg(not(any(feature = "alpaca", feature = "lse", feature = "massive")))]
        let _ = subscribers;

        let subs = subscriptions;
        let ws = WebSocketSubscriber;

        Ok(match (exchange, sub_kind) {
            (ExchangeId::BinanceSpot, Trades) => group(
                ws,
                BinanceSpot::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::BinanceSpot, L1) => group(
                ws,
                BinanceSpot::default(),
                OrderBooksL1,
                subs,
                tx(&txs.l1s, exchange),
                options,
            ),
            (ExchangeId::BinanceSpot, L2) => group(
                ws,
                BinanceSpot::default(),
                OrderBooksL2,
                subs,
                tx(&txs.l2s, exchange),
                options,
            ),
            (ExchangeId::BinanceFuturesUsd, Trades) => group(
                ws,
                BinanceFuturesUsd::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::BinanceFuturesUsd, L1) => group(
                ws,
                BinanceFuturesUsd::default(),
                OrderBooksL1,
                subs,
                tx(&txs.l1s, exchange),
                options,
            ),
            (ExchangeId::BinanceFuturesUsd, L2) => group(
                ws,
                BinanceFuturesUsd::default(),
                OrderBooksL2,
                subs,
                tx(&txs.l2s, exchange),
                options,
            ),
            // `@forceOrder` is a `/market`-tier stream, so the market-tier server type is used for
            // its `/market/ws` URL. Both server types share the `BinanceFuturesUsd` id, so the
            // output still reaches its channel.
            (ExchangeId::BinanceFuturesUsd, SubKind::Liquidations) => group(
                ws,
                BinanceFuturesUsdMarket::default(),
                Liquidations,
                subs,
                tx(&txs.liquidations, exchange),
                options,
            ),
            // A group shares one `SubKind`, so its `interval` is every subscription's interval.
            (ExchangeId::BinanceSpot, SubKind::Candles { interval }) => group(
                ws,
                BinanceSpot::default(),
                Candles { interval },
                subs,
                tx(&txs.candles, exchange),
                options,
            ),
            // Futures klines are `/market`-tier too; see the liquidations arm.
            (ExchangeId::BinanceFuturesUsd, SubKind::Candles { interval }) => group(
                ws,
                BinanceFuturesUsdMarket::default(),
                Candles { interval },
                subs,
                tx(&txs.candles, exchange),
                options,
            ),
            (ExchangeId::Bitfinex, Trades) => group(
                ws,
                Bitfinex,
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::Bitmex, Trades) => group(
                ws,
                Bitmex,
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::BybitSpot, Trades) => group(
                ws,
                BybitSpot::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::BybitSpot, L1) => group(
                ws,
                BybitSpot::default(),
                OrderBooksL1,
                subs,
                tx(&txs.l1s, exchange),
                options,
            ),
            (ExchangeId::BybitSpot, L2) => group(
                ws,
                BybitSpot::default(),
                OrderBooksL2,
                subs,
                tx(&txs.l2s, exchange),
                options,
            ),
            (ExchangeId::BybitPerpetualsUsd, Trades) => group(
                ws,
                BybitPerpetualsUsd::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::BybitPerpetualsUsd, L1) => group(
                ws,
                BybitPerpetualsUsd::default(),
                OrderBooksL1,
                subs,
                tx(&txs.l1s, exchange),
                options,
            ),
            (ExchangeId::BybitPerpetualsUsd, L2) => group(
                ws,
                BybitPerpetualsUsd::default(),
                OrderBooksL2,
                subs,
                tx(&txs.l2s, exchange),
                options,
            ),
            (ExchangeId::Coinbase, Trades) => group(
                ws,
                Coinbase,
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::GateioSpot, Trades) => group(
                ws,
                GateioSpot::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::GateioFuturesUsd, Trades) => group(
                ws,
                GateioFuturesUsd::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::GateioFuturesBtc, Trades) => group(
                ws,
                GateioFuturesBtc::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::GateioPerpetualsUsd, Trades) => group(
                ws,
                GateioPerpetualsUsd::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::GateioPerpetualsBtc, Trades) => group(
                ws,
                GateioPerpetualsBtc::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::GateioOptions, Trades) => group(
                ws,
                GateioOptions::default(),
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::Kraken, Trades) => group(
                ws,
                Kraken,
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            (ExchangeId::Kraken, L1) => group(
                ws,
                Kraken,
                OrderBooksL1,
                subs,
                tx(&txs.l1s, exchange),
                options,
            ),
            (ExchangeId::Okx, Trades) => group(
                ws,
                Okx,
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),

            #[cfg(feature = "hyperliquid")]
            (ExchangeId::HyperliquidPerp, Trades) => group(
                ws,
                Hyperliquid,
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            #[cfg(feature = "hyperliquid")]
            (ExchangeId::HyperliquidPerp, L2) => group(
                ws,
                Hyperliquid,
                OrderBooksL2,
                subs,
                tx(&txs.l2s, exchange),
                options,
            ),
            #[cfg(feature = "hyperliquid")]
            (ExchangeId::HyperliquidSpot, Trades) => group(
                ws,
                HyperliquidSpot,
                PublicTrades,
                subs,
                tx(&txs.trades, exchange),
                options,
            ),
            #[cfg(feature = "hyperliquid")]
            (ExchangeId::HyperliquidSpot, L2) => group(
                ws,
                HyperliquidSpot,
                OrderBooksL2,
                subs,
                tx(&txs.l2s, exchange),
                options,
            ),
            #[cfg(not(feature = "hyperliquid"))]
            (ExchangeId::HyperliquidPerp | ExchangeId::HyperliquidSpot, Trades | L2) => {
                return Err(feature_disabled(exchange, "hyperliquid"));
            }

            #[cfg(feature = "alpaca")]
            (ExchangeId::AlpacaCrypto | ExchangeId::AlpacaIex | ExchangeId::AlpacaSip, _) => {
                route_alpaca(exchange, sub_kind, subs, txs, subscribers, options)?
            }

            #[cfg(not(feature = "alpaca"))]
            (
                ExchangeId::AlpacaCrypto | ExchangeId::AlpacaIex | ExchangeId::AlpacaSip,
                Trades | L1,
            )
            | (
                ExchangeId::AlpacaIex | ExchangeId::AlpacaSip,
                SubKind::TradingStatuses | SubKind::PriceBands,
            ) => {
                return Err(feature_disabled(exchange, "alpaca"));
            }

            #[cfg(feature = "lse")]
            (
                ExchangeId::LseCaEquities
                | ExchangeId::LseCfd
                | ExchangeId::LseCrypto
                | ExchangeId::LseEquities
                | ExchangeId::LseEuEquities
                | ExchangeId::LseFutures
                | ExchangeId::LseFx
                | ExchangeId::LseOptions
                | ExchangeId::LseUkEquities,
                _,
            ) => route_lse(exchange, sub_kind, subs, txs, subscribers, options)?,

            #[cfg(not(feature = "lse"))]
            (
                ExchangeId::LseFx
                | ExchangeId::LseCrypto
                | ExchangeId::LseEquities
                | ExchangeId::LseFutures
                | ExchangeId::LseCfd
                | ExchangeId::LseUkEquities
                | ExchangeId::LseCaEquities,
                Trades | L1,
            )
            | (ExchangeId::LseOptions | ExchangeId::LseEuEquities, Trades) => {
                return Err(feature_disabled(exchange, "lse"));
            }

            #[cfg(feature = "massive")]
            (
                ExchangeId::MassiveCrypto
                | ExchangeId::MassiveForex
                | ExchangeId::MassiveOptions
                | ExchangeId::MassiveStocks,
                _,
            ) => route_massive(exchange, sub_kind, subs, txs, subscribers, options)?,

            #[cfg(not(feature = "massive"))]
            (
                ExchangeId::MassiveStocks | ExchangeId::MassiveCrypto | ExchangeId::MassiveOptions,
                Trades | L1 | SubKind::Candles { .. },
            )
            | (ExchangeId::MassiveForex, L1 | SubKind::Candles { .. }) => {
                return Err(feature_disabled(exchange, "massive"));
            }

            (exchange, sub_kind) => return Err(DataError::Unsupported { exchange, sub_kind }),
        })
    }
}

/// [`Route::route`] for the Alpaca exchanges, each group to its connector.
///
/// Every Alpaca group takes a clone of the ONE subscriber supplied, so the groups on each feed
/// share its connection to it: Alpaca allows an account one per feed.
///
/// A pair none of its connectors serves is [`DataError::Unsupported`], checked before the
/// subscriber, as for every other exchange.
///
/// Its arms must agree with the support matrix, as [`Route::route`] says.
#[cfg(feature = "alpaca")]
fn route_alpaca<Instrument>(
    exchange: ExchangeId,
    sub_kind: SubKind,
    subs: Vec<Subscription<ExchangeId, Instrument, SubKind>>,
    txs: &Txs<Instrument::Key>,
    subscribers: &DynamicSubscribers,
    options: MarketStreamOptions,
) -> Result<GroupFuture, DataError>
where
    Instrument: InstrumentData + Display + Send + Sync + 'static + AlpacaInstrument,
    Instrument::Key: Debug + Clone + PartialEq + Send + Sync + 'static,
{
    use SubKind::{OrderBooksL1 as L1, PublicTrades as Trades};

    Ok(match (exchange, sub_kind) {
        (ExchangeId::AlpacaCrypto, Trades) => group(
            alpaca(subscribers, exchange)?,
            AlpacaCrypto::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        // Alpaca's top of book is its quote, read from the `quotes` channel.
        (ExchangeId::AlpacaCrypto, L1) => group(
            alpaca(subscribers, exchange)?,
            AlpacaCrypto::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::AlpacaIex, Trades) => group(
            alpaca(subscribers, exchange)?,
            AlpacaIex::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::AlpacaIex, L1) => group(
            alpaca(subscribers, exchange)?,
            AlpacaIex::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::AlpacaSip, Trades) => group(
            alpaca(subscribers, exchange)?,
            AlpacaSip::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::AlpacaSip, L1) => group(
            alpaca(subscribers, exchange)?,
            AlpacaSip::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        // Trading status and Limit Up-Limit Down bands: the stock feeds only.
        (ExchangeId::AlpacaIex, SubKind::TradingStatuses) => group(
            alpaca(subscribers, exchange)?,
            AlpacaIex::default(),
            TradingStatuses,
            subs,
            tx(&txs.trading_statuses, exchange),
            options,
        ),
        (ExchangeId::AlpacaIex, SubKind::PriceBands) => group(
            alpaca(subscribers, exchange)?,
            AlpacaIex::default(),
            PriceBands,
            subs,
            tx(&txs.price_bands, exchange),
            options,
        ),
        (ExchangeId::AlpacaSip, SubKind::TradingStatuses) => group(
            alpaca(subscribers, exchange)?,
            AlpacaSip::default(),
            TradingStatuses,
            subs,
            tx(&txs.trading_statuses, exchange),
            options,
        ),
        (ExchangeId::AlpacaSip, SubKind::PriceBands) => group(
            alpaca(subscribers, exchange)?,
            AlpacaSip::default(),
            PriceBands,
            subs,
            tx(&txs.price_bands, exchange),
            options,
        ),
        (exchange, sub_kind) => return Err(DataError::Unsupported { exchange, sub_kind }),
    })
}

/// [`Route::route`] for the London Strategic Edge exchanges, each group to its connector.
///
/// Every London Strategic Edge group takes a clone of the ONE subscriber supplied, so they all
/// share its connection: the provider allows a key a single socket.
///
/// A pair none of its connectors serves is [`DataError::Unsupported`], checked before the
/// subscriber, as for every other exchange.
///
/// Its arms must agree with the support matrix, as [`Route::route`] says.
#[cfg(feature = "lse")]
fn route_lse<Instrument>(
    exchange: ExchangeId,
    sub_kind: SubKind,
    subs: Vec<Subscription<ExchangeId, Instrument, SubKind>>,
    txs: &Txs<Instrument::Key>,
    subscribers: &DynamicSubscribers,
    options: MarketStreamOptions,
) -> Result<GroupFuture, DataError>
where
    Instrument: InstrumentData + Display + Send + Sync + 'static + LseInstrument,
    Instrument::Key: Debug + Clone + PartialEq + Send + Sync + 'static,
{
    use SubKind::{OrderBooksL1 as L1, PublicTrades as Trades};

    Ok(match (exchange, sub_kind) {
        (ExchangeId::LseFx, Trades) => group(
            lse(subscribers, exchange)?,
            LseFx::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseFx, L1) => group(
            lse(subscribers, exchange)?,
            LseFx::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::LseCrypto, Trades) => group(
            lse(subscribers, exchange)?,
            LseCrypto::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseCrypto, L1) => group(
            lse(subscribers, exchange)?,
            LseCrypto::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::LseEquities, Trades) => group(
            lse(subscribers, exchange)?,
            LseEquities::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseEquities, L1) => group(
            lse(subscribers, exchange)?,
            LseEquities::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::LseFutures, Trades) => group(
            lse(subscribers, exchange)?,
            LseFutures::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseFutures, L1) => group(
            lse(subscribers, exchange)?,
            LseFutures::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::LseCfd, Trades) => group(
            lse(subscribers, exchange)?,
            LseCfd::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseCfd, L1) => group(
            lse(subscribers, exchange)?,
            LseCfd::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::LseUkEquities, Trades) => group(
            lse(subscribers, exchange)?,
            LseUkEquities::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseUkEquities, L1) => group(
            lse(subscribers, exchange)?,
            LseUkEquities::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        // European bids and asks are modelled, not quoted, so there is no L1 arm; the support
        // matrix refuses one.
        (ExchangeId::LseEuEquities, Trades) => group(
            lse(subscribers, exchange)?,
            LseEuEquities::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseCaEquities, Trades) => group(
            lse(subscribers, exchange)?,
            LseCaEquities::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::LseCaEquities, L1) => group(
            lse(subscribers, exchange)?,
            LseCaEquities::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        // Options publish no quote, so there is no L1 arm; the support matrix refuses one.
        (ExchangeId::LseOptions, Trades) => group(
            lse(subscribers, exchange)?,
            LseOptions::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (exchange, sub_kind) => return Err(DataError::Unsupported { exchange, sub_kind }),
    })
}

/// [`Route::route`] for the Massive exchanges, each group to its connector.
///
/// Every Massive group takes a clone of the ONE subscriber supplied, so the groups on each cluster
/// share its connection to it: past its per-cluster cap, Massive closes the older connection. The
/// top of book is the cluster's quote channel, and the candle interval, Sec1 or Min1, picks its
/// aggregate channel; see the Binance candle arm.
///
/// A pair none of its connectors serves is [`DataError::Unsupported`], checked before the
/// subscriber, as for every other exchange.
///
/// Its arms must agree with the support matrix, as [`Route::route`] says.
#[cfg(feature = "massive")]
fn route_massive<Instrument>(
    exchange: ExchangeId,
    sub_kind: SubKind,
    subs: Vec<Subscription<ExchangeId, Instrument, SubKind>>,
    txs: &Txs<Instrument::Key>,
    subscribers: &DynamicSubscribers,
    options: MarketStreamOptions,
) -> Result<GroupFuture, DataError>
where
    Instrument: InstrumentData + Display + Send + Sync + 'static + MassiveInstrument,
    Instrument::Key: Debug + Clone + PartialEq + Send + Sync + 'static,
{
    use SubKind::{OrderBooksL1 as L1, PublicTrades as Trades};

    Ok(match (exchange, sub_kind) {
        (ExchangeId::MassiveStocks, Trades) => group(
            massive(subscribers, exchange)?,
            MassiveStocks::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::MassiveStocks, L1) => group(
            massive(subscribers, exchange)?,
            MassiveStocks::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::MassiveStocks, SubKind::Candles { interval }) => group(
            massive(subscribers, exchange)?,
            MassiveStocks::default(),
            Candles { interval },
            subs,
            tx(&txs.candles, exchange),
            options,
        ),
        (ExchangeId::MassiveCrypto, Trades) => group(
            massive(subscribers, exchange)?,
            MassiveCrypto::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::MassiveCrypto, L1) => group(
            massive(subscribers, exchange)?,
            MassiveCrypto::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::MassiveCrypto, SubKind::Candles { interval }) => group(
            massive(subscribers, exchange)?,
            MassiveCrypto::default(),
            Candles { interval },
            subs,
            tx(&txs.candles, exchange),
            options,
        ),
        // Forex publishes no trades, so there is no trades arm; the support matrix refuses one.
        (ExchangeId::MassiveForex, L1) => group(
            massive(subscribers, exchange)?,
            MassiveForex::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::MassiveForex, SubKind::Candles { interval }) => group(
            massive(subscribers, exchange)?,
            MassiveForex::default(),
            Candles { interval },
            subs,
            tx(&txs.candles, exchange),
            options,
        ),
        (ExchangeId::MassiveOptions, Trades) => group(
            massive(subscribers, exchange)?,
            MassiveOptions::default(),
            PublicTrades,
            subs,
            tx(&txs.trades, exchange),
            options,
        ),
        (ExchangeId::MassiveOptions, L1) => group(
            massive(subscribers, exchange)?,
            MassiveOptions::default(),
            OrderBooksL1,
            subs,
            tx(&txs.l1s, exchange),
            options,
        ),
        (ExchangeId::MassiveOptions, SubKind::Candles { interval }) => group(
            massive(subscribers, exchange)?,
            MassiveOptions::default(),
            Candles { interval },
            subs,
            tx(&txs.candles, exchange),
            options,
        ),
        (exchange, sub_kind) => return Err(DataError::Unsupported { exchange, sub_kind }),
    })
}

/// Build the future initialising one group's stream on `exchange`, with `options`, and forwarding
/// it into `tx`.
fn group<Exchange, Instrument, Kind>(
    subscriber: Exchange::Subscriber,
    exchange: Exchange,
    kind: Kind,
    subscriptions: Vec<Subscription<ExchangeId, Instrument, SubKind>>,
    tx: UnboundedTx<MarketStreamResult<Instrument::Key, Kind::Event>>,
    options: MarketStreamOptions,
) -> GroupFuture
where
    Exchange: StreamSelector<Instrument, Kind> + Clone + Send + Sync + 'static,
    Instrument: InstrumentData + Display + Send + Sync + 'static,
    Instrument::Key: Send + 'static,
    Kind: SubscriptionKind + Copy + Display + Send + Sync + 'static,
    Kind::Event: Clone + Send + 'static,
    Subscription<Exchange, Instrument, Kind>:
        Identifier<Exchange::Channel> + Identifier<Exchange::Market>,
{
    let subscriptions = subscriptions
        .into_iter()
        .map(|sub| Subscription::new(exchange.clone(), sub.instrument, kind))
        .collect();

    Box::pin(async move {
        let stream = init_market_stream(options, subscriber, subscriptions).await?;
        Ok(tokio::spawn(stream.forward_to(tx)))
    })
}

/// The sender for `exchange`'s channel of one kind.
#[allow(clippy::unwrap_used)] // Invariant: `Channels::try_from` opens a channel for every (exchange, kind) in the batches, and groups are drawn from the same batches
fn tx<Tx: Clone>(txs: &FnvHashMap<ExchangeId, Tx>, exchange: ExchangeId) -> Tx {
    txs.get(&exchange).unwrap().clone()
}

/// A clone of the Alpaca subscriber, sharing its connection to each feed.
#[cfg(feature = "alpaca")]
fn alpaca(
    subscribers: &DynamicSubscribers,
    exchange: ExchangeId,
) -> Result<AlpacaSubscriber, DataError> {
    subscribers
        .alpaca
        .clone()
        .ok_or(DataError::SubscriberRequired { exchange })
}

/// A clone of the London Strategic Edge subscriber, sharing its connection.
#[cfg(feature = "lse")]
fn lse(subscribers: &DynamicSubscribers, exchange: ExchangeId) -> Result<LseSubscriber, DataError> {
    subscribers
        .lse
        .clone()
        .ok_or(DataError::SubscriberRequired { exchange })
}

/// A clone of the Massive subscriber, sharing its connection to each cluster.
#[cfg(feature = "massive")]
fn massive(
    subscribers: &DynamicSubscribers,
    exchange: ExchangeId,
) -> Result<MassiveSubscriber, DataError> {
    subscribers
        .massive
        .clone()
        .ok_or(DataError::SubscriberRequired { exchange })
}

#[cfg(any(
    not(feature = "alpaca"),
    not(feature = "lse"),
    not(feature = "massive"),
    not(feature = "hyperliquid")
))]
fn feature_disabled(exchange: ExchangeId, feature: &str) -> DataError {
    DataError::FeatureDisabled {
        exchange,
        feature: feature.to_owned(),
    }
}
