use crate::{
    exchange::Connector, instrument::InstrumentData, subscription::candle::CandleInterval,
};
use derive_more::Display;
use fnv::FnvHashMap;
use rustrade_instrument::{
    Keyed,
    asset::name::AssetNameInternal,
    exchange::ExchangeId,
    instrument::market_data::{MarketDataInstrument, kind::MarketDataInstrumentKind},
};
use rustrade_integration::{
    Validator, error::SocketError, protocol::websocket::WsMessage, subscription::SubscriptionId,
};
use serde::{Deserialize, Serialize};
use smol_str::{ToSmolStr, format_smolstr};
use std::{borrow::Borrow, fmt::Debug, hash::Hash};

/// OrderBook [`SubscriptionKind`]s and the associated output data models.
pub mod book;

/// Candle [`SubscriptionKind`] and the associated output data model.
pub mod candle;

/// Option Greeks data model for options analytics.
pub mod greeks;

/// Liquidation [`SubscriptionKind`] and the associated output data model.
pub mod liquidation;

/// Quote [`SubscriptionKind`] and the associated output data model.
pub mod quote;

/// Price band [`SubscriptionKind`] and the associated output data model: the prices a venue lets
/// an instrument trade between.
pub mod price_band;

/// Public trade [`SubscriptionKind`] and the associated output data model.
pub mod trade;

/// Trading status [`SubscriptionKind`] and the associated output data model: halts, pauses and
/// resumptions a venue reports.
pub mod trading_status;

/// Defines kind of a [`Subscription`], and the output [`Self::Event`] that it yields.
pub trait SubscriptionKind
where
    Self: Debug + Clone,
{
    type Event: Debug;
    fn as_str(&self) -> &'static str;
}

/// [`Subscription`] used to subscribe to a [`SubscriptionKind`] for a particular exchange
/// [`MarketDataInstrument`].
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct Subscription<Exchange = ExchangeId, Inst = MarketDataInstrument, Kind = SubKind> {
    pub exchange: Exchange,
    #[serde(flatten)]
    pub instrument: Inst,
    #[serde(alias = "type")]
    pub kind: Kind,
}

pub fn display_subscriptions_without_exchange<Exchange, Instrument, Kind>(
    subscriptions: &[Subscription<Exchange, Instrument, Kind>],
) -> String
where
    Instrument: std::fmt::Display,
    Kind: std::fmt::Display,
{
    subscriptions
        .iter()
        .map(
            |Subscription {
                 exchange: _,
                 instrument,
                 kind,
             }| { format_smolstr!("({instrument}, {kind})") },
        )
        .collect::<Vec<_>>()
        .join(",")
}

impl<Exchange, Instrument, Kind> std::fmt::Display for Subscription<Exchange, Instrument, Kind>
where
    Exchange: std::fmt::Display,
    Instrument: std::fmt::Display,
    Kind: std::fmt::Display,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "({}|{}|{})", self.exchange, self.kind, self.instrument)
    }
}

/// The kind of data a [`Subscription`] asks a venue for, chosen at runtime.
///
/// New kinds are added as venues publish them, so a `match` outside this crate needs a wildcard
/// arm.
#[non_exhaustive]
#[derive(
    Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Display, Deserialize, Serialize,
)]
pub enum SubKind {
    PublicTrades,
    OrderBooksL1,
    OrderBooksL2,
    OrderBooksL3,
    Liquidations,
    /// Candle (kline) subscription at a specific [`CandleInterval`] resolution.
    ///
    /// Unlike the other [`SubKind`]s, a candle subscription is **not** fully specified
    /// without a resolution — there is no venue-agnostic "default" candle stream — so the
    /// [`interval`](CandleInterval) is carried in the variant. The `derive_more::Display`
    /// tag is the fixed `"candles"` (independent of the interval), matching the typed
    /// [`Candles`](candle::Candles) kind tag.
    #[display("candles")]
    Candles {
        interval: CandleInterval,
    },
    /// Real-time top-of-book quotes (best bid/ask). Generic subscription kind
    /// that may be supported by multiple exchanges providing quote data.
    Quotes,
    /// Halts, pauses and resumptions, from a venue that publishes them on a channel of their own.
    /// See [`TradingStatuses`](trading_status::TradingStatuses).
    TradingStatuses,
    /// The price bands a venue publishes. See [`PriceBands`](price_band::PriceBands).
    PriceBands,
}

impl<Exchange, S, Kind> From<(Exchange, S, S, MarketDataInstrumentKind, Kind)>
    for Subscription<Exchange, MarketDataInstrument, Kind>
where
    S: Into<AssetNameInternal>,
{
    fn from(
        (exchange, base, quote, instrument_kind, kind): (
            Exchange,
            S,
            S,
            MarketDataInstrumentKind,
            Kind,
        ),
    ) -> Self {
        Self::new(exchange, (base, quote, instrument_kind), kind)
    }
}

impl<InstrumentKey, Exchange, S, Kind>
    From<(
        InstrumentKey,
        Exchange,
        S,
        S,
        MarketDataInstrumentKind,
        Kind,
    )> for Subscription<Exchange, Keyed<InstrumentKey, MarketDataInstrument>, Kind>
where
    S: Into<AssetNameInternal>,
{
    fn from(
        (instrument_id, exchange, base, quote, instrument_kind, kind): (
            InstrumentKey,
            Exchange,
            S,
            S,
            MarketDataInstrumentKind,
            Kind,
        ),
    ) -> Self {
        let instrument = Keyed::new(instrument_id, (base, quote, instrument_kind).into());

        Self::new(exchange, instrument, kind)
    }
}

impl<Exchange, I, Instrument, Kind> From<(Exchange, I, Kind)>
    for Subscription<Exchange, Instrument, Kind>
where
    I: Into<Instrument>,
{
    fn from((exchange, instrument, kind): (Exchange, I, Kind)) -> Self {
        Self::new(exchange, instrument, kind)
    }
}

impl<Instrument, Exchange, Kind> Subscription<Exchange, Instrument, Kind> {
    /// Constructs a new [`Subscription`] using the provided configuration.
    pub fn new<I>(exchange: Exchange, instrument: I, kind: Kind) -> Self
    where
        I: Into<Instrument>,
    {
        Self {
            exchange,
            instrument: instrument.into(),
            kind,
        }
    }
}

impl<Exchange, Instrument, Kind> Validator for Subscription<Exchange, Instrument, Kind>
where
    Exchange: Connector,
    Instrument: InstrumentData,
{
    type Error = SocketError;

    fn validate(self) -> Result<Self, Self::Error>
    where
        Self: Sized,
    {
        // Validate the Exchange supports the Subscription InstrumentKind
        if exchange_supports_instrument_kind(Exchange::ID, self.instrument.kind()) {
            Ok(self)
        } else {
            Err(SocketError::Unsupported {
                entity: Exchange::ID.to_string(),
                item: self.instrument.kind().to_string(),
            })
        }
    }
}

/// Determines whether the [`Connector`] associated with this [`ExchangeId`] supports the
/// ingestion of market data for the provided [`MarketDataInstrumentKind`].
// The arms are grouped by `MarketDataInstrumentKind`, each group granting the exchanges whose
// connector serves that kind and denying the rest. Collapsing to `matches!` would fold the groups
// into one boolean expression, leaving nowhere to record which exchanges were verified.
#[allow(clippy::match_like_matches_macro)]
pub fn exchange_supports_instrument_kind(
    exchange: ExchangeId,
    instrument_kind: &MarketDataInstrumentKind,
) -> bool {
    use rustrade_instrument::{
        exchange::ExchangeId::*, instrument::market_data::kind::MarketDataInstrumentKind::*,
    };

    match (exchange, instrument_kind) {
        // Spot: granted per exchange whose connector serves a spot market, denied to every other,
        // as the other kinds are. A new connector serving spot must be added here, or its spot
        // subscriptions fail validation, which says so.
        (
            AlpacaCrypto | AlpacaIex | AlpacaSip | BinanceSpot | Bitfinex | BybitSpot | Coinbase
            | GateioSpot | HyperliquidSpot | Kraken | LseFx | LseCrypto | LseEquities
            | LseUkEquities | LseEuEquities | LseCaEquities | MassiveStocks | MassiveCrypto
            | MassiveForex | Okx,
            Spot,
        ) => true,
        (_, Spot) => false,

        // Future
        (GateioFuturesUsd | GateioFuturesBtc | Okx, Future { .. }) => true,
        (_, Future { .. }) => false,

        // Perpetual
        (
            BinanceFuturesUsd | Bitmex | Okx | BybitPerpetualsUsd | GateioPerpetualsUsd
            | GateioPerpetualsBtc | HyperliquidPerp,
            Perpetual,
        ) => true,
        (_, Perpetual) => false,

        // Option
        (GateioOptions | Okx | LseOptions | MassiveOptions, Option { .. }) => true,
        (_, Option { .. }) => false,

        // Cfd
        (LseCfd | LseFutures, Cfd) => true,
        (_, Cfd) => false,
    }
}

impl<Instrument> Validator for Subscription<ExchangeId, Instrument, SubKind>
where
    Instrument: InstrumentData,
{
    type Error = SocketError;

    fn validate(self) -> Result<Self, Self::Error>
    where
        Self: Sized,
    {
        // Validate the Exchange supports the Subscription InstrumentKind
        if exchange_supports_instrument_kind_sub_kind(
            &self.exchange,
            self.instrument.kind(),
            self.kind,
        ) {
            Ok(self)
        } else {
            Err(SocketError::Unsupported {
                entity: self.exchange.to_string(),
                item: format!("({}, {})", self.instrument.kind(), self.kind),
            })
        }
    }
}

/// Determines whether the [`Connector`] associated with this [`ExchangeId`] supports the
/// ingestion of market data for the provided [`MarketDataInstrumentKind`] and [`SubKind`] combination.
///
/// [`SubKind::Candles`] carries its resolution, so support is checked **per interval**:
/// [`CandleInterval`] is the venue-agnostic union of every resolution any connector
/// serves, and no venue serves all of it (Binance publishes no `5s`/`15s`/`30s` kline).
pub fn exchange_supports_instrument_kind_sub_kind(
    exchange_id: &ExchangeId,
    instrument_kind: &MarketDataInstrumentKind,
    sub_kind: SubKind,
) -> bool {
    use ExchangeId::*;
    use MarketDataInstrumentKind::*;
    use SubKind::*;

    match (exchange_id, instrument_kind, sub_kind) {
        (BinanceSpot, Spot, PublicTrades | OrderBooksL1 | OrderBooksL2) => true,
        (BinanceSpot, Spot, Candles { interval }) => {
            crate::exchange::binance::supports_candle_interval(interval)
        }
        (
            BinanceFuturesUsd,
            Perpetual,
            PublicTrades | OrderBooksL1 | OrderBooksL2 | Liquidations,
        ) => true,
        (BinanceFuturesUsd, Perpetual, Candles { interval }) => {
            crate::exchange::binance::supports_candle_interval(interval)
        }
        (Bitfinex, Spot, PublicTrades) => true,
        (Bitmex, Perpetual, PublicTrades) => true,
        (BybitSpot, Spot, PublicTrades | OrderBooksL1 | OrderBooksL2) => true,
        (BybitPerpetualsUsd, Perpetual, PublicTrades | OrderBooksL1 | OrderBooksL2) => true,
        (Coinbase, Spot, PublicTrades) => true,
        (GateioSpot, Spot, PublicTrades) => true,
        (GateioFuturesUsd, Future { .. }, PublicTrades) => true,
        (GateioFuturesBtc, Future { .. }, PublicTrades) => true,
        (GateioPerpetualsUsd, Perpetual, PublicTrades) => true,
        (GateioPerpetualsBtc, Perpetual, PublicTrades) => true,
        (GateioOptions, Option { .. }, PublicTrades) => true,
        (Kraken, Spot, PublicTrades | OrderBooksL1) => true,
        (Okx, Spot | Future { .. } | Perpetual | Option { .. }, PublicTrades) => true,
        (HyperliquidPerp, Perpetual, PublicTrades | OrderBooksL2) => true,
        (HyperliquidSpot, Spot, PublicTrades | OrderBooksL2) => true,

        // Alpaca's top of book is its quote: `OrderBooksL1` reads the `quotes` channel, which the
        // typed `Quotes` kind also serves. `Quotes` itself has no arm because `DynamicStreams`, the
        // one caller of this matrix, carries no quote channel, and the engine's market data no quote
        // event. IEX quotes are IEX's own top of book rather than the NBBO; SIP quotes are the NBBO.
        //
        // ⚠️ `AlpacaSip` is declared on the strength of the code path, which it shares with IEX, and
        // has never been run against the real feed: it needs a paid subscription. See
        // `exchange::alpaca`.
        (AlpacaCrypto | AlpacaIex | AlpacaSip, Spot, PublicTrades | OrderBooksL1) => true,
        // Trading status and Limit Up-Limit Down bands are US equity data: the stock feeds publish
        // them, and the crypto feed does not.
        (AlpacaIex | AlpacaSip, Spot, TradingStatuses | PriceBands) => true,

        // London Strategic Edge serves both kinds from ONE frame: its WebSocket publishes a single
        // tick carrying `price`, `bid`, `ask` and `volume` together, so a dataset that serves one
        // of these kinds necessarily serves the other. The two arms differ only in instrument kind,
        // which is fixed per dataset.
        //
        // ⚠️ A `PublicTrade` from this feed MAY NOT BE A PRINT. The tick's `price` equals its `bid`
        // on every sample taken -- 3,966 of 3,966 ticks spanning every dataset family -- so a trade
        // decoded from it is a bid-side quote wearing a trade's shape, and its arrival is not
        // evidence that a transaction occurred, at that price or at all.
        //
        // ⚠️ And its `amount` is genuine on two of these venues and FABRICATED on the other two,
        // with no in-band signal separating them. `LseCrypto` and `LseEquities` carry a real
        // per-tick size, which reconciles against the provider's own one-minute candles to the last
        // decimal. `LseFx` and `LseCfd` carry a hard-coded `1.0` on every tick of every symbol
        // sampled -- a placeholder that, being a plausible positive number, aggregates into a
        // legitimate-looking total at any resolution, leaving volume-weighted prices and size
        // filters on those two meaningless rather than merely imprecise.
        //
        // Support is declared regardless, and uniformly: the frame is identical across datasets, so
        // withholding the kind would hide the feed rather than the hazard. Saying so is the useful
        // answer. The full reasoning lives on the trade decoder in the `lse` module.
        (
            LseFx | LseCrypto | LseEquities | LseUkEquities | LseCaEquities,
            Spot,
            PublicTrades | OrderBooksL1,
        ) => true,
        // European equities publish a bid and an ask the provider MODELS rather than quotes (every
        // tick is stamped `spread_basis: "modeled"`), so no top of book is served from them.
        (LseEuEquities, Spot, PublicTrades) => true,
        (LseCfd | LseFutures, Cfd, PublicTrades | OrderBooksL1) => true,
        // Option contracts tick on the same frame, subscribed per underlying, but with `bid` and
        // `ask` null on every one -- there is no quote to serve, so `PublicTrades` is the only
        // kind. Unlike the venues above, these trades ARE prints: they reconcile one-for-one
        // against the provider's REST option-print tape.
        (LseOptions, Option { .. }, PublicTrades) => true,
        // No `Candles` arm exists for any London Strategic Edge venue, deliberately: the provider's
        // WebSocket carries no candle channel at all -- the tick above is its only data frame, so
        // there is nothing to subscribe to. Its candles are served exclusively over the REST vault,
        // by a path that never reaches this matrix. The absence is a decision, not an omission.

        // Massive: a cluster per `ExchangeId`. The top of book is the cluster's quote channel, read
        // as `OrderBooksL1`; `Quotes` itself has no arm, for the reason given for Alpaca above.
        // Forex publishes no trades. Candles are Massive's per-second and per-minute aggregates,
        // the only intervals it aggregates at; the connectors refuse any other, and this matrix
        // refuses it first. `Massive` alone is the REST client's id and streams nothing.
        //
        // ⚠️ `MassiveOptions` is declared on the strength of the code path, which it shares with
        // stocks, and has never been run against the real feed: it needs an options subscription.
        (MassiveStocks | MassiveCrypto, Spot, PublicTrades | OrderBooksL1) => true,
        (MassiveForex, Spot, OrderBooksL1) => true,
        (MassiveOptions, Option { .. }, PublicTrades | OrderBooksL1) => true,
        (
            MassiveStocks | MassiveCrypto | MassiveForex,
            Spot,
            Candles {
                interval: CandleInterval::Sec1 | CandleInterval::Min1,
            },
        ) => true,
        (
            MassiveOptions,
            Option { .. },
            Candles {
                interval: CandleInterval::Sec1 | CandleInterval::Min1,
            },
        ) => true,

        (_, _, _) => false,
    }
}

/// Metadata generated from a collection of [`Subscription`]s, including the exchange
/// specific subscription payloads that are sent to the exchange.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct SubscriptionMeta<InstrumentKey> {
    /// `HashMap` containing the mapping between a [`SubscriptionId`] and
    /// its associated [`MarketDataInstrument`].
    pub instrument_map: Map<InstrumentKey>,
    /// Collection of [`WsMessage`]s containing exchange specific subscription payloads to be sent.
    pub ws_subscriptions: Vec<WsMessage>,
}

/// New type`HashMap` that maps a [`SubscriptionId`] to some associated type `T`.
///
/// Used by [`ExchangeTransformer`](crate::transformer::ExchangeTransformer)s to identify the
/// [`MarketDataInstrument`] associated with incoming exchange messages.
#[derive(Clone, Eq, PartialEq, Debug, Deserialize, Serialize)]
pub struct Map<T>(pub FnvHashMap<SubscriptionId, T>);

impl<T> FromIterator<(SubscriptionId, T)> for Map<T> {
    fn from_iter<Iter>(iter: Iter) -> Self
    where
        Iter: IntoIterator<Item = (SubscriptionId, T)>,
    {
        Self(iter.into_iter().collect::<FnvHashMap<SubscriptionId, T>>())
    }
}

impl<T> Map<T> {
    /// Find the `InstrumentKey` associated with the provided [`SubscriptionId`].
    pub fn find<SubId>(&self, id: &SubId) -> Result<&T, SocketError>
    where
        SubscriptionId: Borrow<SubId>,
        SubId: AsRef<str> + Hash + Eq + ?Sized,
    {
        self.0
            .get(id)
            .ok_or_else(|| SocketError::Unidentifiable(SubscriptionId(id.as_ref().to_smolstr())))
    }

    /// Find the mutable reference to `T` associated with the provided [`SubscriptionId`].
    pub fn find_mut<SubId>(&mut self, id: &SubId) -> Result<&mut T, SocketError>
    where
        SubscriptionId: Borrow<SubId>,
        SubId: AsRef<str> + Hash + Eq + ?Sized,
    {
        self.0
            .get_mut(id)
            .ok_or_else(|| SocketError::Unidentifiable(SubscriptionId(id.as_ref().to_smolstr())))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    mod supports {
        use super::*;
        use chrono::{DateTime, Utc};
        use rust_decimal::Decimal;
        use rustrade_instrument::{
            exchange::ExchangeId,
            instrument::{
                kind::option::{OptionExercise, OptionKind},
                market_data::kind::MarketDataOptionContract,
            },
        };

        /// Spot is granted to exactly the exchanges whose connector serves a spot market, and
        /// denied to every other, connector or not, rather than claimed by default.
        #[test]
        fn spot_is_granted_only_where_a_connector_serves_it() {
            use ExchangeId::*;
            for exchange in [
                AlpacaCrypto,
                AlpacaIex,
                AlpacaSip,
                BinanceSpot,
                Bitfinex,
                BybitSpot,
                Coinbase,
                GateioSpot,
                HyperliquidSpot,
                Kraken,
                LseFx,
                LseCrypto,
                LseEquities,
                LseUkEquities,
                LseEuEquities,
                LseCaEquities,
                MassiveStocks,
                MassiveCrypto,
                MassiveForex,
                Okx,
            ] {
                assert!(
                    exchange_supports_instrument_kind(exchange, &MarketDataInstrumentKind::Spot),
                    "{exchange:?}"
                );
            }
            for exchange in [
                BinanceFuturesUsd,
                Bitmex,
                BybitPerpetualsUsd,
                GateioFuturesBtc,
                GateioFuturesUsd,
                GateioOptions,
                GateioPerpetualsBtc,
                GateioPerpetualsUsd,
                HyperliquidPerp,
                LseCfd,
                LseFutures,
                LseOptions,
                MassiveOptions,
                // No connector at all: a sample, as `ExchangeId` cannot be enumerated. Add a new
                // connector-backed exchange to one of the two lists.
                BinanceMargin,
                Deribit,
                Other,
            ] {
                assert!(
                    !exchange_supports_instrument_kind(exchange, &MarketDataInstrumentKind::Spot),
                    "{exchange:?}"
                );
            }
        }

        /// The London Strategic Edge datasets, paired with the single
        /// [`MarketDataInstrumentKind`] each one serves.
        const LSE: [(ExchangeId, MarketDataInstrumentKind); 8] = [
            (ExchangeId::LseFx, MarketDataInstrumentKind::Spot),
            (ExchangeId::LseCrypto, MarketDataInstrumentKind::Spot),
            (ExchangeId::LseEquities, MarketDataInstrumentKind::Spot),
            (ExchangeId::LseUkEquities, MarketDataInstrumentKind::Spot),
            (ExchangeId::LseEuEquities, MarketDataInstrumentKind::Spot),
            (ExchangeId::LseCaEquities, MarketDataInstrumentKind::Spot),
            (ExchangeId::LseFutures, MarketDataInstrumentKind::Cfd),
            (ExchangeId::LseCfd, MarketDataInstrumentKind::Cfd),
        ];

        #[test]
        fn test_lse_supports_exactly_its_own_kind() {
            // Each dataset serves one kind and must deny the others.
            for (exchange, supported) in LSE {
                assert!(
                    exchange_supports_instrument_kind(exchange, &supported),
                    "{exchange:?} should support {supported:?}"
                );

                for denied in [
                    MarketDataInstrumentKind::Spot,
                    MarketDataInstrumentKind::Cfd,
                    MarketDataInstrumentKind::Perpetual,
                ] {
                    if denied == supported {
                        continue;
                    }
                    assert!(
                        !exchange_supports_instrument_kind(exchange, &denied),
                        "{exchange:?} should not support {denied:?}"
                    );
                }
            }
        }

        fn option_kind() -> MarketDataInstrumentKind {
            MarketDataInstrumentKind::Option(MarketDataOptionContract {
                kind: OptionKind::Call,
                exercise: OptionExercise::American,
                expiry: DateTime::<Utc>::MAX_UTC,
                strike: Decimal::ONE,
            })
        }

        #[test]
        fn test_lse_options_supports_only_the_option_kind() {
            assert!(exchange_supports_instrument_kind(
                ExchangeId::LseOptions,
                &option_kind()
            ));
            for denied in [
                MarketDataInstrumentKind::Spot,
                MarketDataInstrumentKind::Cfd,
                MarketDataInstrumentKind::Perpetual,
            ] {
                assert!(
                    !exchange_supports_instrument_kind(ExchangeId::LseOptions, &denied),
                    "LseOptions should not support {denied:?}"
                );
            }
        }

        #[test]
        fn only_the_alpaca_stock_feeds_serve_trading_statuses_and_price_bands() {
            use ExchangeId::*;
            for sub_kind in [SubKind::TradingStatuses, SubKind::PriceBands] {
                for exchange in [AlpacaIex, AlpacaSip] {
                    assert!(
                        exchange_supports_instrument_kind_sub_kind(
                            &exchange,
                            &MarketDataInstrumentKind::Spot,
                            sub_kind
                        ),
                        "{exchange:?} should serve {sub_kind}"
                    );
                }
                // The crypto feed publishes neither, and no other venue declares them.
                for exchange in [AlpacaCrypto, BinanceSpot, LseEquities, MassiveStocks, Ibkr] {
                    assert!(
                        !exchange_supports_instrument_kind_sub_kind(
                            &exchange,
                            &MarketDataInstrumentKind::Spot,
                            sub_kind
                        ),
                        "{exchange:?} should not serve {sub_kind}"
                    );
                }
            }
        }

        #[test]
        fn test_lse_options_serves_public_trades_only() {
            assert!(exchange_supports_instrument_kind_sub_kind(
                &ExchangeId::LseOptions,
                &option_kind(),
                SubKind::PublicTrades
            ));

            // Every option tick publishes `bid` and `ask` as null, so there is no quote to serve.
            for sub_kind in [
                SubKind::OrderBooksL1,
                SubKind::OrderBooksL2,
                SubKind::OrderBooksL3,
            ] {
                assert!(
                    !exchange_supports_instrument_kind_sub_kind(
                        &ExchangeId::LseOptions,
                        &option_kind(),
                        sub_kind
                    ),
                    "LseOptions should not serve {sub_kind}"
                );
            }

            assert!(
                !exchange_supports_instrument_kind_sub_kind(
                    &ExchangeId::LseOptions,
                    &MarketDataInstrumentKind::Spot,
                    SubKind::PublicTrades
                ),
                "LseOptions serves option contracts only"
            );
        }

        #[test]
        fn test_cfd_denied_for_non_cfd_exchanges() {
            for exchange in [
                ExchangeId::BinanceSpot,
                ExchangeId::Coinbase,
                ExchangeId::Okx,
                ExchangeId::GateioOptions,
                ExchangeId::Mock,
            ] {
                assert!(
                    !exchange_supports_instrument_kind(exchange, &MarketDataInstrumentKind::Cfd),
                    "{exchange:?} should not support Cfd"
                );
            }
        }

        #[test]
        fn test_lse_supports_both_tick_derived_sub_kinds_for_its_own_kind_only() {
            // One tick frame carries price, bid, ask and size together, so every dataset serves
            // both kinds decoded from it -- and serves neither under an instrument kind it does
            // not model. European equities are the exception: their bid and ask are modelled.
            for (exchange, supported) in LSE {
                for sub_kind in [SubKind::PublicTrades, SubKind::OrderBooksL1] {
                    if exchange == ExchangeId::LseEuEquities && sub_kind == SubKind::OrderBooksL1 {
                        assert!(
                            !exchange_supports_instrument_kind_sub_kind(
                                &exchange, &supported, sub_kind
                            ),
                            "a modelled spread is not a top of book"
                        );
                        continue;
                    }
                    assert!(
                        exchange_supports_instrument_kind_sub_kind(&exchange, &supported, sub_kind),
                        "{exchange:?} should support ({supported:?}, {sub_kind})"
                    );

                    for denied in [
                        MarketDataInstrumentKind::Spot,
                        MarketDataInstrumentKind::Cfd,
                        MarketDataInstrumentKind::Perpetual,
                    ] {
                        if denied == supported {
                            continue;
                        }
                        assert!(
                            !exchange_supports_instrument_kind_sub_kind(
                                &exchange, &denied, sub_kind
                            ),
                            "{exchange:?} should not support ({denied:?}, {sub_kind})"
                        );
                    }
                }
            }
        }

        #[test]
        fn test_lse_serves_no_candle_stream_at_any_interval() {
            // Pins the absent `Candles` arm as a decision: the provider's WebSocket has no candle
            // channel, and its candles reach users over the REST vault, which never consults this
            // matrix. A future edit that "completes" the LSE rows fails here.
            for (exchange, kind) in LSE {
                for interval in CandleInterval::ALL {
                    assert!(
                        !exchange_supports_instrument_kind_sub_kind(
                            &exchange,
                            &kind,
                            SubKind::Candles { interval },
                        ),
                        "{exchange:?} serves no candle stream, including {interval:?}"
                    );
                }
            }
        }

        #[test]
        fn test_lse_denies_sub_kinds_its_tick_cannot_serve() {
            // The tick is top-of-book, so there is no depth to serve; the feed publishes no
            // liquidations at all. `Quotes` is denied here as it is for every other venue -- no
            // exchange declares it in this matrix.
            for (exchange, kind) in LSE {
                for sub_kind in [
                    SubKind::OrderBooksL2,
                    SubKind::OrderBooksL3,
                    SubKind::Liquidations,
                    SubKind::Quotes,
                ] {
                    assert!(
                        !exchange_supports_instrument_kind_sub_kind(&exchange, &kind, sub_kind),
                        "{exchange:?} should not support ({kind:?}, {sub_kind})"
                    );
                }
            }
        }

        #[test]
        fn hyperliquid_serves_trades_and_depth_on_each_connector_for_its_own_kind_only() {
            for (exchange, kind) in [
                (
                    ExchangeId::HyperliquidPerp,
                    MarketDataInstrumentKind::Perpetual,
                ),
                (ExchangeId::HyperliquidSpot, MarketDataInstrumentKind::Spot),
            ] {
                for sub_kind in [SubKind::PublicTrades, SubKind::OrderBooksL2] {
                    assert!(
                        exchange_supports_instrument_kind_sub_kind(&exchange, &kind, sub_kind),
                        "{exchange:?} should support ({kind:?}, {sub_kind})"
                    );
                }
                for sub_kind in [
                    SubKind::OrderBooksL1,
                    SubKind::OrderBooksL3,
                    SubKind::Liquidations,
                    SubKind::Quotes,
                ] {
                    assert!(
                        !exchange_supports_instrument_kind_sub_kind(&exchange, &kind, sub_kind),
                        "{exchange:?} should not support ({kind:?}, {sub_kind})"
                    );
                }
            }
            assert!(!exchange_supports_instrument_kind_sub_kind(
                &ExchangeId::HyperliquidSpot,
                &MarketDataInstrumentKind::Perpetual,
                SubKind::PublicTrades
            ));
            assert!(!exchange_supports_instrument_kind_sub_kind(
                &ExchangeId::HyperliquidPerp,
                &MarketDataInstrumentKind::Spot,
                SubKind::PublicTrades
            ));
        }
    }

    mod supports_massive {
        use super::*;
        use rustrade_instrument::instrument::{
            kind::option::{OptionExercise, OptionKind},
            market_data::kind::MarketDataOptionContract,
        };

        fn option_kind() -> MarketDataInstrumentKind {
            MarketDataInstrumentKind::Option(MarketDataOptionContract {
                kind: OptionKind::Call,
                exercise: OptionExercise::American,
                expiry: chrono::DateTime::<chrono::Utc>::MAX_UTC,
                strike: rust_decimal::Decimal::ONE,
            })
        }

        /// Each cluster, paired with the one instrument kind it streams.
        fn clusters() -> [(ExchangeId, MarketDataInstrumentKind); 4] {
            [
                (ExchangeId::MassiveStocks, MarketDataInstrumentKind::Spot),
                (ExchangeId::MassiveCrypto, MarketDataInstrumentKind::Spot),
                (ExchangeId::MassiveForex, MarketDataInstrumentKind::Spot),
                (ExchangeId::MassiveOptions, option_kind()),
            ]
        }

        fn other_kinds() -> [MarketDataInstrumentKind; 4] {
            [
                MarketDataInstrumentKind::Spot,
                MarketDataInstrumentKind::Perpetual,
                MarketDataInstrumentKind::Cfd,
                option_kind(),
            ]
        }

        #[test]
        fn each_cluster_supports_exactly_its_own_instrument_kind() {
            for (exchange, supported) in clusters() {
                assert!(
                    exchange_supports_instrument_kind(exchange, &supported),
                    "{exchange:?} should support {supported:?}"
                );
                for denied in other_kinds().into_iter().filter(|kind| *kind != supported) {
                    assert!(
                        !exchange_supports_instrument_kind(exchange, &denied),
                        "{exchange:?} should not support {denied:?}"
                    );
                    assert!(
                        !exchange_supports_instrument_kind_sub_kind(
                            &exchange,
                            &denied,
                            SubKind::OrderBooksL1
                        ),
                        "{exchange:?} should not serve {denied:?}"
                    );
                }
            }
        }

        #[test]
        fn every_cluster_but_forex_serves_trades_and_every_cluster_serves_top_of_book() {
            for (exchange, kind) in clusters() {
                assert_eq!(
                    exchange_supports_instrument_kind_sub_kind(
                        &exchange,
                        &kind,
                        SubKind::PublicTrades
                    ),
                    exchange != ExchangeId::MassiveForex,
                    "{exchange:?} trades"
                );
                assert!(
                    exchange_supports_instrument_kind_sub_kind(
                        &exchange,
                        &kind,
                        SubKind::OrderBooksL1
                    ),
                    "{exchange:?} top of book"
                );
            }
        }

        #[test]
        fn candles_are_served_at_one_second_and_one_minute_only() {
            for (exchange, kind) in clusters() {
                for interval in CandleInterval::ALL {
                    assert_eq!(
                        exchange_supports_instrument_kind_sub_kind(
                            &exchange,
                            &kind,
                            SubKind::Candles { interval }
                        ),
                        matches!(interval, CandleInterval::Sec1 | CandleInterval::Min1),
                        "{exchange:?} candles at {interval:?}"
                    );
                }
            }
        }

        #[test]
        fn quotes_depth_and_liquidations_are_refused() {
            for (exchange, kind) in clusters() {
                for sub_kind in [
                    SubKind::Quotes,
                    SubKind::OrderBooksL2,
                    SubKind::OrderBooksL3,
                    SubKind::Liquidations,
                ] {
                    assert!(
                        !exchange_supports_instrument_kind_sub_kind(&exchange, &kind, sub_kind),
                        "{exchange:?} should not serve {sub_kind}"
                    );
                }
            }
        }

        #[test]
        fn the_rest_client_id_streams_nothing() {
            for kind in other_kinds() {
                for sub_kind in [SubKind::PublicTrades, SubKind::OrderBooksL1] {
                    assert!(!exchange_supports_instrument_kind_sub_kind(
                        &ExchangeId::Massive,
                        &kind,
                        sub_kind
                    ));
                }
            }
        }
    }

    mod subscription {
        use super::*;
        use crate::{
            exchange::{coinbase::Coinbase, okx::Okx},
            subscription::trade::PublicTrades,
        };
        use rustrade_instrument::instrument::market_data::MarketDataInstrument;

        mod de {
            use super::*;
            use crate::{
                exchange::{
                    binance::{futures::BinanceFuturesUsd, spot::BinanceSpot},
                    gateio::perpetual::GateioPerpetualsUsd,
                    okx::Okx,
                },
                subscription::{book::OrderBooksL2, trade::PublicTrades},
            };
            use rustrade_instrument::instrument::market_data::MarketDataInstrument;

            #[test]
            fn test_subscription_okx_spot_public_trades() {
                let input = r#"
                {
                    "exchange": "okx",
                    "base": "btc",
                    "quote": "usdt",
                    "instrument_kind": "spot",
                    "kind": "public_trades"
                }
                "#;

                serde_json::from_str::<Subscription<Okx, MarketDataInstrument, PublicTrades>>(
                    input,
                )
                .unwrap();
            }

            #[test]
            fn test_subscription_binance_spot_public_trades() {
                let input = r#"
                {
                    "exchange": "binance_spot",
                    "base": "btc",
                    "quote": "usdt",
                    "instrument_kind": "spot",
                    "kind": "public_trades"
                }
                "#;

                serde_json::from_str::<Subscription<BinanceSpot, MarketDataInstrument, PublicTrades>>(input)
                    .unwrap();
            }

            #[test]
            fn test_subscription_binance_futures_usd_order_books_l2() {
                let input = r#"
                {
                    "exchange": "binance_futures_usd",
                    "base": "btc",
                    "quote": "usdt",
                    "instrument_kind": "perpetual",
                    "kind": "order_books_l2"
                }
                "#;

                serde_json::from_str::<
                    Subscription<BinanceFuturesUsd, MarketDataInstrument, OrderBooksL2>,
                >(input)
                .unwrap();
            }

            #[test]
            fn subscription_gateio_futures_usd_public_trades() {
                let input = r#"
                {
                    "exchange": "gateio_perpetuals_usd",
                    "base": "btc",
                    "quote": "usdt",
                    "instrument_kind": "perpetual",
                    "kind": "public_trades"
                }
                "#;

                serde_json::from_str::<
                    Subscription<GateioPerpetualsUsd, MarketDataInstrument, PublicTrades>,
                >(input)
                .unwrap();
            }
        }

        #[test]
        fn test_validate_bitfinex_public_trades() {
            struct TestCase {
                input: Subscription<Coinbase, MarketDataInstrument, PublicTrades>,
                expected:
                    Result<Subscription<Coinbase, MarketDataInstrument, PublicTrades>, SocketError>,
            }

            let tests = vec![
                TestCase {
                    // TC0: Valid Coinbase Spot PublicTrades subscription
                    input: Subscription::from((
                        Coinbase,
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Spot,
                        PublicTrades,
                    )),
                    expected: Ok(Subscription::from((
                        Coinbase,
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Spot,
                        PublicTrades,
                    ))),
                },
                TestCase {
                    // TC1: Invalid Coinbase FuturePerpetual PublicTrades subscription
                    input: Subscription::from((
                        Coinbase,
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Perpetual,
                        PublicTrades,
                    )),
                    expected: Err(SocketError::Unsupported {
                        entity: "".to_string(),
                        item: "".to_string(),
                    }),
                },
            ];

            for (index, test) in tests.into_iter().enumerate() {
                let actual = test.input.validate();
                match (actual, test.expected) {
                    (Ok(actual), Ok(expected)) => {
                        assert_eq!(actual, expected, "TC{} failed", index)
                    }
                    (Err(_), Err(_)) => {
                        // Test passed
                    }
                    (actual, expected) => {
                        // Test failed
                        panic!(
                            "TC{index} failed because actual != expected. \nActual: {actual:?}\nExpected: {expected:?}\n"
                        );
                    }
                }
            }
        }

        #[test]
        fn test_validate_okx_public_trades() {
            struct TestCase {
                input: Subscription<Okx, MarketDataInstrument, PublicTrades>,
                expected:
                    Result<Subscription<Okx, MarketDataInstrument, PublicTrades>, SocketError>,
            }

            let tests = vec![
                TestCase {
                    // TC0: Valid Okx Spot PublicTrades subscription
                    input: Subscription::from((
                        Okx,
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Spot,
                        PublicTrades,
                    )),
                    expected: Ok(Subscription::from((
                        Okx,
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Spot,
                        PublicTrades,
                    ))),
                },
                TestCase {
                    // TC1: Valid Okx FuturePerpetual PublicTrades subscription
                    input: Subscription::from((
                        Okx,
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Perpetual,
                        PublicTrades,
                    )),
                    expected: Ok(Subscription::from((
                        Okx,
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Perpetual,
                        PublicTrades,
                    ))),
                },
            ];

            for (index, test) in tests.into_iter().enumerate() {
                let actual = test.input.validate();
                match (actual, test.expected) {
                    (Ok(actual), Ok(expected)) => {
                        assert_eq!(actual, expected, "TC{} failed", index)
                    }
                    (Err(_), Err(_)) => {
                        // Test passed
                    }
                    (actual, expected) => {
                        // Test failed
                        panic!(
                            "TC{index} failed because actual != expected. \nActual: {actual:?}\nExpected: {expected:?}\n"
                        );
                    }
                }
            }
        }
    }

    mod sub_kind {
        use super::*;

        #[test]
        fn candles_variant_serde_round_trips() {
            let kind = SubKind::Candles {
                interval: CandleInterval::Min1,
            };

            let json = serde_json::to_string(&kind).unwrap();
            let back = serde_json::from_str::<SubKind>(&json).unwrap();

            assert_eq!(kind, back, "SubKind::Candles must serde round-trip");
        }

        #[test]
        fn candles_variant_serde_shape_is_externally_tagged() {
            // `SubKind` is an externally-tagged enum (no `#[serde(tag = ...)]`), so the struct
            // variant serialises as `{"Candles":{"interval":"1m"}}` — NOT an internally-tagged
            // `{"type":"candles",...}` form. Pin the wire shape so a future tag/rename change is
            // caught here rather than silently shipped to config-driven consumers.
            let json = serde_json::to_string(&SubKind::Candles {
                interval: CandleInterval::Min1,
            })
            .unwrap();
            assert_eq!(json, r#"{"Candles":{"interval":"1m"}}"#);
        }

        #[test]
        fn candles_display_tag_is_interval_independent() {
            // The `derive_more::Display` tag is the fixed kind name, never the interval.
            assert_eq!(
                SubKind::Candles {
                    interval: CandleInterval::Sec1
                }
                .to_string(),
                "candles"
            );
            assert_eq!(
                SubKind::Candles {
                    interval: CandleInterval::Month1
                }
                .to_string(),
                "candles"
            );
        }

        #[test]
        fn candles_supported_per_interval_on_both_binance_venues() {
            // `CandleInterval` is a venue-agnostic union, so candle support is decided
            // per interval, not per `SubKind`: both Binance venues serve every interval
            // Binance publishes a kline for, and neither serves `5s`/`15s`/`30s`.
            for interval in CandleInterval::ALL {
                let expected = crate::exchange::binance::supports_candle_interval(interval);
                assert_eq!(
                    exchange_supports_instrument_kind_sub_kind(
                        &ExchangeId::BinanceSpot,
                        &MarketDataInstrumentKind::Spot,
                        SubKind::Candles { interval },
                    ),
                    expected,
                    "BinanceSpot/Spot Candles {interval:?}"
                );
                assert_eq!(
                    exchange_supports_instrument_kind_sub_kind(
                        &ExchangeId::BinanceFuturesUsd,
                        &MarketDataInstrumentKind::Perpetual,
                        SubKind::Candles { interval },
                    ),
                    expected,
                    "BinanceFuturesUsd/Perpetual Candles {interval:?}"
                );
            }
        }

        #[test]
        fn candles_rejected_for_unsupported_venue_kind_pairing() {
            // A supported venue with the wrong instrument kind is still rejected.
            assert!(
                !exchange_supports_instrument_kind_sub_kind(
                    &ExchangeId::BinanceSpot,
                    &MarketDataInstrumentKind::Perpetual,
                    SubKind::Candles {
                        interval: CandleInterval::Min1,
                    },
                ),
                "BinanceSpot does not serve Perpetual candles"
            );
        }
    }

    mod instrument_map {
        use super::*;
        use rustrade_instrument::instrument::market_data::MarketDataInstrument;

        #[test]
        fn test_find_instrument() {
            // Initialise SubscriptionId-InstrumentKey HashMap
            let ids = Map(FnvHashMap::from_iter([(
                SubscriptionId::from("present"),
                MarketDataInstrument::from(("base", "quote", MarketDataInstrumentKind::Spot)),
            )]));

            struct TestCase {
                input: SubscriptionId,
                expected: Result<MarketDataInstrument, SocketError>,
            }

            let cases = vec![
                TestCase {
                    // TC0: SubscriptionId (channel) is present in the HashMap
                    input: SubscriptionId::from("present"),
                    expected: Ok(MarketDataInstrument::from((
                        "base",
                        "quote",
                        MarketDataInstrumentKind::Spot,
                    ))),
                },
                TestCase {
                    // TC1: SubscriptionId (channel) is not present in the HashMap
                    input: SubscriptionId::from("not present"),
                    expected: Err(SocketError::Unidentifiable(SubscriptionId::from(
                        "not present",
                    ))),
                },
            ];

            for (index, test) in cases.into_iter().enumerate() {
                let actual = ids.find(&test.input);
                match (actual, test.expected) {
                    (Ok(actual), Ok(expected)) => {
                        assert_eq!(*actual, expected, "TC{} failed", index)
                    }
                    (Err(_), Err(_)) => {
                        // Test passed
                    }
                    (actual, expected) => {
                        // Test failed
                        panic!(
                            "TC{index} failed because actual != expected. \nActual: {actual:?}\nExpected: {expected:?}\n"
                        );
                    }
                }
            }
        }
    }
}
