use crate::{
    AccountEventKind, UnindexedAccountEvent, UnindexedAccountSnapshot,
    balance::AssetBalance,
    borrow_capacity::BorrowCapacity,
    client::{BorrowCapacityClient, ExecutionClient, OptionExerciseClient, OrderStatusClient},
    corporate_action::VenueCorporateAction,
    error::{
        ClientError, ConnectivityError, NotPlacedReason, OrderError, StreamTerminationReason,
        UnindexedClientError, UnindexedOrderError,
    },
    exchange::mock::{
        CorporateActionResponse,
        request::{MockExchangeRequest, OnApplied},
    },
    exercise::{ExerciseAck, ExerciseInstruction},
    expiry::{ExpiryDayCutoff, ExpirySellOut, LapseDeadline, LongOptionExpiry},
    fee::{FeeAssetConfig, FeeModelConfig, FeeModelOverrides, SpotFeeAsset},
    fill::{
        BandPolicy, HaltPolicy, ImmediateRemainder, MarketOrderTiming, PostOnlyCrossing,
        QueueModel, RestingFill, RestingLiquidity, SimFillConfig, StaleMarketPolicy,
    },
    impact::MarketImpactConfig,
    margin::SpotMarginRegime,
    order::{
        Order, OrderKey, TimeInForce, TimeInForceKind, UnindexedInactiveOrder, UnindexedOrderKey,
        amend::{AmendAllowed, AmendPriority, AmendSupport},
        request::{
            OrderRequestAmend, OrderRequestCancel, OrderRequestOpen, UnindexedOrderResponseAmend,
            UnindexedOrderResponseCancel,
        },
        state::{Open, OrderState, UnindexedOrderState},
    },
    rules::OrderRules,
    short_option::ShortPutCollateral,
    slippage::SlippageConfig,
    trade::TradesRead,
};
use derive_more::Constructor;
use futures::{StreamExt, stream::BoxStream};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    calendar::{DailySession, SessionCalendar},
    exchange::ExchangeId,
    instrument::{
        kind::InstrumentKindDiscriminant, name::InstrumentNameExchange,
        overrides::InstrumentOverrides,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::wrappers::BroadcastStream;
use tracing::error;

/// How a simulated venue behaves: which exchange it stands in for, the account it starts with, how
/// long a request takes to reach it, and the rules it fills, charges and refuses by.
///
/// Build one with [`new`](Self::new), which takes the three settings that have no neutral value,
/// then change any other setting with its `with_*` method. Every other setting defaults to the
/// simplest venue: no fees, fills at the last price, no slippage, a cash account, and every time in
/// force it can model accepted. Each field's documentation names its default. Deserialising
/// applies the same defaults to the fields a stored config leaves out, and requires the three that
/// [`new`](Self::new) takes.
///
/// `#[non_exhaustive]`, so a setting can be added without breaking a caller. Outside this crate,
/// construct it with [`new`](Self::new) rather than a struct literal. The fields stay public, so a
/// built config's settings can still be read and assigned in place.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct MockExecutionConfig {
    /// The exchange the simulated venue stands in for: the [`ExchangeId`] on every event and
    /// snapshot it reports.
    pub mocked_exchange: ExchangeId,
    /// The account the venue starts with: its balances, positions and resting orders.
    pub initial_state: UnindexedAccountSnapshot,
    /// How long a request takes to reach the venue, and the venue's answer to come back. See
    /// [`VenueLatency`].
    ///
    /// It is applied by the driver that carries requests to the venue, not by the venue itself;
    /// each driver documents how it applies the two legs (see
    /// [`MockExchange`](crate::exchange::mock::MockExchange)).
    pub latency: VenueLatency,
    /// Fee model used by the mock exchange to compute trading fees, for every instrument no entry
    /// of [`fee_model_overrides`](Self::fee_model_overrides) matches.
    ///
    /// Defaults to [`FeeModelConfig::Zero`]. Use [`FeeModelConfig::Percentage`]
    /// for spot/futures simulation (e.g. 0.1% taker fee), and [`FeeModelConfig::Composite`] for a
    /// schedule of several fees, such as a broker's regulatory pass-through fees. Wrap any of them
    /// in [`FeeModelConfig::Dated`] for fees that change over a backtest's span.
    #[serde(default)]
    pub fee_model: FeeModelConfig,
    /// Fill model used by the mock exchange to compute execution prices.
    ///
    /// Defaults to [`SimFillConfig::LastPrice`], which fills at the snapshot's `last_price`,
    /// falling back to the side of the book a taker would cross to. Whatever the model, a taker
    /// on the side a book with one side lacks gets no price (see
    /// [`MarketSnapshot::lacks_counterparty`](crate::market::MarketSnapshot::lacks_counterparty)).
    /// Switch to
    /// [`SimFillConfig::BidAsk`] or [`SimFillConfig::Midpoint`] for more realistic spread-cost
    /// simulation when market prices are injected alongside orders.
    #[serde(default)]
    pub fill_model: SimFillConfig,
    /// Which asset the mock exchange charges a spot fill's fee in.
    ///
    /// Defaults to [`SpotFeeAsset::Quote`], on both sides. [`SpotFeeAsset::Received`] takes a
    /// buy's fee out of the base it receives, as Binance spot does by default.
    #[serde(default)]
    pub spot_fee_asset: SpotFeeAsset,
    /// How far the mock exchange moves each taker fill against the order, after the
    /// [`fill_model`](Self::fill_model) has priced it.
    ///
    /// Defaults to [`SlippageConfig::none`]. A seeded [`SlippageConfig::uniform`] draws a fresh
    /// rate for each fill, reproducibly from its seed. See [`SlippageConfig`] for what it applies
    /// to and how.
    #[serde(default)]
    pub slippage: SlippageConfig,
    /// When the mock exchange fills a market order.
    ///
    /// Defaults to [`MarketOrderTiming::OnArrival`]: against the market the venue holds when the
    /// order arrives, which on bar data is the close of the bar the sender has just seen.
    /// [`MarketOrderTiming::NextBar`] holds it for the instrument's next bar instead, and needs a
    /// driver that feeds the venue bars, as `SimRunner` does on a candle feed.
    #[serde(default)]
    pub market_order_timing: MarketOrderTiming,
    /// How long after a bar began an order held for it may arrive and still trade at the bar's
    /// open, under [`NextBarPrice::Open`](crate::fill::NextBarPrice::Open). An order that arrives
    /// later trades at the bar's close.
    ///
    /// Defaults to `None`: two round trips of [`latency`](Self::latency). An order sent on a bar's
    /// close then trades at the next bar's open, though it arrives `to_venue` after that bar began.
    /// So does one sent in answer to a fill at that close, and an open that waits for the answer to
    /// a cancel sent at either moment, such as the `rustrade` crate's cancel-then-open group.
    ///
    /// Set it longer for a sender that takes time of its own to decide, and on a live feed, which
    /// delivers a bar some time after it ended: see
    /// [`NextBarPrice::Open`](crate::fill::NextBarPrice::Open). A grace of zero gives the
    /// open only to an order there by the time the bar began. Without effect under any other
    /// [`market_order_timing`](Self::market_order_timing).
    ///
    /// Written as an ISO 8601 duration (`"PT0.25S"`), and left out when it is `None`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "jiff::fmt::serde::unsigned_duration::optional"
    )]
    pub next_bar_grace: Option<Duration>,
    /// What the mock exchange does with an order when the instrument's market is stale.
    ///
    /// Defaults to [`StaleMarketPolicy::Off`]: it fills against the market it holds, however old.
    /// [`StaleMarketPolicy::Wait`] makes an order on an instrument with no fresh observation within
    /// an age wait for the next one, and needs a driver that feeds the venue a market, as
    /// `SimRunner` does.
    #[serde(default)]
    pub stale_market: StaleMarketPolicy,
    /// What the mock exchange does with an order while the instrument is halted, paused or
    /// quoting only, as its market feed reports.
    ///
    /// Defaults to [`HaltPolicy::Hold`]: it accepts the order and holds it until the instrument
    /// trades again, as US equity exchanges do. [`HaltPolicy::Reject`] refuses it instead. Either
    /// needs a driver that feeds the venue the instrument's trading state, as `SimRunner` does
    /// from a feed's trading statuses. A feed that reports none never halts anything.
    #[serde(default)]
    pub halt_policy: HaltPolicy,
    /// What the mock exchange does with an order at the instrument's price band, such as a Limit
    /// Up-Limit Down band, as its market feed reports it.
    ///
    /// Defaults to [`BandPolicy::Clip`]: it accepts an order priced through the band, keeps its
    /// limit, and never fills it beyond the band, as a broker's client sees it.
    /// [`BandPolicy::Reject`] refuses it instead. Either needs a driver that feeds the venue the
    /// instrument's band, as `SimRunner` does from a feed's price bands. A feed that reports none
    /// never limits anything.
    #[serde(default)]
    pub band_policy: BandPolicy,
    /// How the mock exchange ends the part of an immediate-or-cancel or fill-or-kill order that
    /// could not trade, and the part of a market order the book had no size left for.
    ///
    /// Defaults to [`ImmediateRemainder::Cancelled`]: it ends them as cancelled, as Alpaca and IBKR
    /// do. [`ImmediateRemainder::Expired`] ends them as expired instead, as Binance spot does, with
    /// an [`EndReason`](crate::order::state::EndReason) that names which. Its fills, the
    /// balances it holds and releases, and the events and their order are the same; the order's
    /// last state differs, which a later lookup reports, and a later cancel or amend of it is
    /// answered with
    /// [`ApiError::OrderAlreadyCancelled`](crate::error::ApiError::OrderAlreadyCancelled) or
    /// [`ApiError::OrderAlreadyExpired`](crate::error::ApiError::OrderAlreadyExpired) to match.
    /// [`ImmediateRemainder::RefusedWhenUnfilled`] refuses an order that traded nothing on arrival
    /// instead, as Hyperliquid does, with
    /// [`ApiError::OpenRefused`](crate::error::ApiError::OpenRefused).
    #[serde(default)]
    pub immediate_remainder: ImmediateRemainder,
    /// What the mock exchange does with a post-only order that would trade at once when it
    /// arrives.
    ///
    /// Defaults to [`PostOnlyCrossing::Refused`]: it refuses the order with
    /// [`ApiError::OpenRefused`](crate::error::ApiError::OpenRefused), as Binance spot and
    /// Hyperliquid do. [`PostOnlyCrossing::Cancelled`] accepts it and cancels it at once instead,
    /// as a venue that does so would. An order the venue held on arrival that would take
    /// liquidity when released is cancelled under both, and an amend that would make a resting
    /// post-only order take liquidity is refused under both: see [`PostOnlyCrossing`].
    #[serde(default)]
    pub post_only_crossing: PostOnlyCrossing,
    /// What the mock exchange does with an order carrying
    /// [`RequestOpen::venue_options`](crate::order::request::RequestOpen::venue_options), such as
    /// an IB algo. See [`VenueOptionsPolicy`].
    ///
    /// Defaults to [`VenueOptionsPolicy::Refused`]: it refuses the order with
    /// [`OrderError::UnsupportedVenueOptions`],
    /// since it cannot work the order as the options ask.
    /// [`VenueOptionsPolicy::FilledAsBase`] places the order as if it carried none.
    #[serde(default)]
    pub venue_order_options: VenueOptionsPolicy,
    /// What trade price the mock exchange takes as having filled a resting limit order: a print
    /// on a feed with no book, and a bar's low or high.
    ///
    /// Defaults to [`RestingFill::TradeThrough`]: only a trade strictly through the limit fills
    /// it, since a trade at the limit may have been an order ahead of it in the queue.
    /// [`RestingFill::Touch`] fills it on a trade at the limit too. A book is judged at the touch
    /// under both: see [`RestingFill`].
    #[serde(default)]
    pub resting_fill: RestingFill,
    /// How much of a resting limit order the mock exchange fills when the market reaches it.
    ///
    /// Defaults to [`RestingLiquidity::Unlimited`]: its whole remainder, however little traded.
    /// [`RestingLiquidity::Capped`] fills at most what traded in the trade print or the bar that
    /// reaches it, and keeps the rest resting. It needs a driver that reports each trade's size
    /// and each bar's volume, as `SimRunner` does from a feed that has them: see
    /// [`RestingLiquidity`] for what it caps and what it leaves uncapped.
    #[serde(default)]
    pub resting_liquidity: RestingLiquidity,
    /// Whether the mock exchange models what stands ahead of a resting limit order at its price.
    ///
    /// Defaults to [`QueueModel::Ignored`]: what traded at or through the limit goes to this
    /// account's order as if it were first in line. [`QueueModel::Displayed`] puts the size the
    /// feed displays at the touch ahead of an order that joins there, and fills it only from the
    /// volume that trades beyond it. It needs a driver that reports the book's sizes and each
    /// print's size, and delivers a print before the book update it belongs to: see
    /// [`QueueModel`] for what it changes and what it cannot see. Set separately from
    /// [`resting_fill`](Self::resting_fill) and [`resting_liquidity`](Self::resting_liquidity),
    /// and combines with each.
    #[serde(default)]
    pub resting_queue: QueueModel,
    /// What the mock exchange charges a taker for its size, and the most of recent volume it may
    /// take, where the feed gives no size on offer: candles, or trades alone.
    ///
    /// Defaults to `None`: such a taker fills whole at one price, whatever its size. Set, it pays
    /// for its share of the volume traded over a trailing window, and is rejected until the window
    /// is full. It needs a driver that reports each bar's period and volume, or each trade's size.
    /// See [`MarketImpactConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_impact: Option<MarketImpactConfig>,
    /// Whether the mock exchange lends a spot order what the account lacks, as a margin account
    /// does.
    ///
    /// Defaults to `None`: a cash account, whose spot orders are paid for with what it holds, and
    /// whose balances report no loans. A [`SpotMarginRegime`] makes it a margin account that
    /// borrows under each order's [`MarginEffect`](crate::margin::MarginEffect), as far as that
    /// regime allows: under [`SpotMarginRegime::Cross`], up to a leverage limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spot_margin: Option<SpotMarginRegime>,
    /// A third asset the mock exchange charges spot fees in, at a discount, while the account
    /// holds enough of it, as Binance's "pay fees with BNB" does.
    ///
    /// Defaults to `None`: every fee is charged under [`spot_fee_asset`](Self::spot_fee_asset).
    /// See [`FeeAssetConfig`] for what a fill pays and when it falls back to that rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_asset: Option<FeeAssetConfig>,
    /// How the venue settles a long option it holds at expiry: exercised when in the money, the
    /// default, or lapsed. See [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue)'s
    /// `# How an option is accounted`.
    ///
    /// A request-priced venue ([`SimulatedVenue::new`](crate::exchange::mock::SimulatedVenue::new),
    /// and so [`MockExchange::new`](crate::exchange::mock::MockExchange::new)) has no market feed
    /// to price an underlying at expiry, so it takes an option buy only under
    /// [`LongOptionExpiry::Lapse`].
    ///
    /// A long the account cannot afford to exercise can be sold before expiry instead: see
    /// [`expiry_sell_out`](Self::expiry_sell_out).
    #[serde(default)]
    pub long_option_expiry: LongOptionExpiry,
    /// How much quote a short put holds on the venue: the full strike, the default, or the
    /// strike less the premium the sale receives. See [`ShortPutCollateral`].
    #[serde(default)]
    pub short_put_collateral: ShortPutCollateral,
    /// What the mock exchange amends in place, and whether an amended order keeps its venue
    /// order id. See [`AmendConfig`].
    ///
    /// Defaults to [`AmendConfig::FULL`]: a resting order's price and quantity can be amended,
    /// together or alone, and the order keeps its id.
    #[serde(default)]
    pub amend: AmendConfig,
    /// Which [`TimeInForce`] the mock exchange takes for each kind of instrument, on top of the
    /// ones it can model at all. See [`TimeInForceRules`].
    ///
    /// Defaults to no rules: every time in force the venue can model is taken on every kind.
    /// Orders seeded through `initial_state` are not checked: they stand for orders the live
    /// venue has already taken.
    #[serde(default, skip_serializing_if = "TimeInForceRules::is_empty")]
    pub time_in_force: TimeInForceRules,
    /// When the mock exchange's trading sessions open and close, and what it does with orders
    /// while they are closed. See [`SessionConfig`].
    ///
    /// A session close is when a [`TimeInForce::GoodUntilEndOfDay`] limit order expires. Outside
    /// a session, the venue matches nothing and holds or refuses arriving orders as the entry's
    /// [`ClosedSessionPolicy`] says, unless that is [`ClosedSessionPolicy::Off`], the default.
    ///
    /// Defaults to `None`: the venue has no session calendar, refuses a day limit order with
    /// [`OrderError::UnsupportedTimeInForce`], and trades at every hour. A calendar of your own can
    /// be attached instead with [`SimulatedVenue::with_session_calendar`]. Read from a
    /// configuration under its former name `session_close` too.
    ///
    /// [`SimulatedVenue::with_session_calendar`]:
    ///     crate::exchange::mock::SimulatedVenue::with_session_calendar
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "session_close"
    )]
    pub sessions: Option<SessionConfig>,
    /// Trading sessions for some instruments in place of [`sessions`](Self::sessions), by name,
    /// by kind and underlying, or by kind: a venue whose index options close at 16:15 while
    /// everything else closes at 16:00, or whose crypto trades around the clock
    /// ([`SessionCalendarConfig::Continuous`]) while its equities keep exchange hours. See
    /// [`SessionOverrides`] for which entry an instrument takes.
    ///
    /// An instrument an entry matches takes its entry's sessions and policy even when `sessions`
    /// is `None`, and keeps them when a calendar is attached with
    /// [`SimulatedVenue::with_session_calendar`], which replaces only `sessions`. When it builds,
    /// the venue logs a warning for each name, and each kind and underlying, that none of its
    /// instruments has, as it does for [`fee_model_overrides`](Self::fee_model_overrides).
    ///
    /// Defaults to empty: every instrument trades under `sessions`. Read from a configuration
    /// under its former name `session_close_overrides` too.
    ///
    /// [`SimulatedVenue::with_session_calendar`]:
    ///     crate::exchange::mock::SimulatedVenue::with_session_calendar
    #[serde(
        default,
        skip_serializing_if = "SessionOverrides::is_empty",
        alias = "session_close_overrides"
    )]
    pub session_overrides: SessionOverrides,
    /// Fee models for some instruments in place of [`fee_model`](Self::fee_model), by name, by
    /// kind and underlying, or by kind: a venue whose options and shares pay different fees, or
    /// whose index options pay more than its equity options. See [`FeeModelOverrides`] for which
    /// entry an instrument pays.
    ///
    /// When it builds, the venue logs a warning for each name, and each kind and underlying, that
    /// none of its instruments has: likely a typo, which would otherwise charge that instrument the
    /// default. An entry by kind is not checked, since one config often serves venues of different
    /// instruments.
    ///
    /// Defaults to empty: every instrument pays [`fee_model`](Self::fee_model).
    #[serde(default, skip_serializing_if = "FeeModelOverrides::is_empty")]
    pub fee_model_overrides: FeeModelOverrides,
    /// Whether the mock exchange sells a long option the account cannot afford to exercise, at a
    /// set time before its expiry day's close or before its expiry, as a broker sells out an
    /// account short of the cash or shares. See [`ExpirySellOut`]. One anchored
    /// [before the close](crate::expiry::ExpiryAnchor::BeforeClose) or
    /// [at a local time](crate::expiry::ExpiryAnchor::AtLocalTime) on the expiry day needs a
    /// session calendar for each option: [`sessions`](Self::sessions), an entry of
    /// [`session_overrides`](Self::session_overrides), or one the venue is given later.
    ///
    /// Defaults to `None`: every long option is held to expiry and settles under
    /// [`long_option_expiry`](Self::long_option_expiry), an exercise the account cannot cover
    /// taking its free balance below zero, or borrowing on a venue with
    /// [`spot_margin`](Self::spot_margin).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiry_sell_out: Option<ExpirySellOut>,
    /// Whether the mock exchange refuses an order that would open or increase a position in an
    /// option from a set time before its expiry day's close, or before its expiry, until it
    /// expires, as a broker stops taking new exposure in an expiring option. See
    /// [`ExpiryDayCutoff`]. One anchored to the session calendar needs one for each option, as
    /// [`expiry_sell_out`](Self::expiry_sell_out) does.
    ///
    /// Defaults to `None`: an option takes opening orders until its expiry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiry_day_cutoff: Option<ExpiryDayCutoff>,
    /// Whether the mock exchange refuses a
    /// [`Lapse`](crate::exercise::ExerciseInstruction::Lapse) instruction for an option from a set
    /// time before its expiry day's close or before its expiry, or at a local time on its expiry
    /// day, and optionally on any day but its expiry day, as a broker sets a window for
    /// instructions not to exercise. See [`LapseDeadline`]. One anchored to the session calendar,
    /// or [held to the expiry day](LapseDeadline::expiry_day_only), needs a session calendar for
    /// each option, as [`expiry_sell_out`](Self::expiry_sell_out) does.
    ///
    /// Defaults to `None`: an option takes lapse instructions until its expiry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lapse_deadline: Option<LapseDeadline>,
    /// What a stock split does to the mock exchange's open orders on the split equity: cancelled,
    /// or adjusted. See [`SplitConfig`].
    ///
    /// Defaults to [`SplitConfig::CANCEL`]: every order on the equity is cancelled.
    #[serde(default)]
    pub split: SplitConfig,
    /// The order rules of some instruments, by name: the tick a price must sit on, the step and
    /// range of a quantity, and the range of a notional, as the live venue publishes them. See
    /// [`OrderRules`].
    ///
    /// The venue refuses an order on an instrument with rules that breaks one, unsent to its
    /// book, with the error a live client that loads the same rules refuses it with:
    /// [`OrderError::InvalidPrecision`] for a value off its grid, [`OrderError::OutOfBounds`] for
    /// one outside its range. It never rounds. Each order is checked by [`OrderRules::check`] when
    /// it arrives, and a market order also by [`OrderRules::check_market_notional`], at the price
    /// the venue's fill model gives it before slippage, times the quantity asked for. An amend is
    /// checked in the same way, on the whole order as amended (on the part left to fill under
    /// [`AmendConfig::cancels_first`]), and against the instrument's
    /// [`OrderRules::amend`] rule: an amend on an instrument that takes none is refused with
    /// [`AmendRefusal::Venue`](crate::error::AmendRefusal::Venue), unsent, as a live client
    /// refuses it, and one past a limit on amends per order with [`OrderError::Rejected`], as the
    /// venue refuses it. The venue counts each order's amends that it made, and keeps the count
    /// when an amend gives the order a new venue order id.
    ///
    /// Defaults to empty: an instrument with no entry is not checked. Rules are never derived
    /// from an instrument's [`InstrumentSpec`](rustrade_instrument::instrument::spec::InstrumentSpec),
    /// which holds less than they do.
    ///
    /// An entry's [`OrderRules::reference_band`] holds orders and trades to the bands the venue
    /// computes around a reference price: see
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue)'s `# Reference-price bands`.
    ///
    /// Building the venue refuses an entry for an instrument it does not trade, which would
    /// otherwise check nothing unnoticed, a rule whose minimum is above its maximum, and a
    /// reference band that cannot be enforced. See
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue)'s `# Order rules` for what the
    /// venue cannot match.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub order_rules: BTreeMap<InstrumentNameExchange, OrderRules>,
}

/// What a simulated venue does with an order carrying
/// [`RequestOpen::venue_options`](crate::order::request::RequestOpen::venue_options), as
/// [`MockExecutionConfig::venue_order_options`] selects. Defaults to [`Refused`](Self::Refused).
///
/// Venue options ask the venue to work the order its own way, such as IB's Adaptive algo, which
/// works a limit or market order between the bid and the ask. A simulated venue models none of
/// them, so it cannot fill such an order as the live venue would.
///
/// `#[non_exhaustive]`: other ways of standing in for an option may be added.
///
/// Serialised as the variant's name (`"Refused"`, `"FilledAsBase"`). The names are a stored format:
/// they are not renamed. A config naming a variant a build does not know does not deserialise in
/// that build.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum VenueOptionsPolicy {
    /// Refuse the order unsent with
    /// [`OrderError::UnsupportedVenueOptions`],
    /// so a backtest never fills an order the way its live venue would not.
    #[default]
    Refused,

    /// Ignore the options and place the order beneath them, as if it carried none.
    ///
    /// # Known gap
    /// The fill is the base order's, not the live venue's: an algo such as IB's Adaptive may fill
    /// later and at a better price than the base order (inside the spread for a market order), or
    /// not at all where the base order would. It also skips the live venue's rules for the
    /// options: IB works Adaptive in regular trading hours only, and refuses it on an order routed
    /// to a named exchange, neither of which this checks. Use it where those differences do not
    /// matter to the result.
    FilledAsBase,
}

/// How long a request takes to reach a simulated venue, and how long the venue's answer takes to
/// come back: the two legs of a round trip, set separately.
///
/// - `to_venue` runs from the request being sent to the venue acting on it. It is the window in
///   which the market can move away from an order that has not arrived yet, or fill an order whose
///   cancel is still on its way, so it changes prices and fills, not only timing.
/// - `from_venue` runs from the venue acting to its answer (a response, a fill, an expiry) reaching
///   the client. A fill nothing requested, such as a resting order crossed by the market, pays this
///   leg alone.
///
/// Live venues are often asymmetric, the way in more than the way back, and the way in grows under
/// load. Set each leg to what was measured against the live venue: from the client's send time to
/// the venue's own timestamp on its answer, and from that timestamp to the answer's arrival. Those
/// two need synchronised clocks; with only a round trip measured on one clock,
/// [`round_trip`](Self::round_trip) splits it evenly.
///
/// A leg of zero means the venue acts at the instant a request is sent, or the client learns of
/// it at the instant it happens, which no live venue does: a strategy can learn to trade on prices
/// it could not have reached in time.
///
/// # Known limitations
/// - Each leg is fixed. Real latency varies and rises when the market is busy, which is when fills
///   and cancels race, so a fixed value suits testing strategy logic and accounting better than
///   estimating fill rates against other participants.
/// - Every request pays the same `to_venue`: a cancel is not faster or slower than a new order.
/// - On a feed of bars, an order sent on a bar's close reaches the venue after the next bar began,
///   where that one begins at that close, as within a session or around the clock. So that bar's
///   low and high do not count for it if it rests: see [`RestingFill`]'s "Which bars count for an
///   order".
/// - Market data has no leg here. Data replayed at the venue's own timestamps reaches the strategy
///   with no delay; data replayed at the times it was recorded as received already carries the
///   recorder's delay, so adding to it would count that delay twice.
///
/// # Limits
/// A `VenueLatency` holds any leg, but each driver refuses one it cannot run:
/// - A [`MockExchange`](crate::exchange::mock::MockExchange), which waits each leg in real time,
///   takes legs of up to [`MAX_LATENCY_LEG`](crate::exchange::mock::MockExchange::MAX_LATENCY_LEG)
///   (a day). Its constructors panic on a longer one; check first with
///   [`latency_fits`](crate::exchange::mock::MockExchange::latency_fits).
/// - The `rustrade` crate's backtest venues (`SimExecutionBuilder::add_venue`) return an error for
///   a leg longer than the whole range of a [`jiff::Timestamp`].
///
/// # Serialisation
/// Each leg is written as an ISO 8601 duration (`"PT0.02S"`). Reading also accepts the friendly
/// form (`"20ms"`) and refuses a negative duration.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct VenueLatency {
    /// From a request being sent to the venue acting on it.
    #[serde(with = "jiff::fmt::serde::unsigned_duration::required")]
    pub to_venue: Duration,
    /// From the venue acting to its answer reaching the client.
    #[serde(with = "jiff::fmt::serde::unsigned_duration::required")]
    pub from_venue: Duration,
}

impl VenueLatency {
    /// No delay on either leg. Unlike any live venue; see the type's documentation.
    pub const ZERO: Self = Self::new(Duration::ZERO, Duration::ZERO);

    /// A request reaches the venue `to_venue` after it is sent, and the venue's answer comes back
    /// `from_venue` after the venue acts.
    pub const fn new(to_venue: Duration, from_venue: Duration) -> Self {
        Self {
            to_venue,
            from_venue,
        }
    }

    /// A round trip of `total`, split evenly between the two legs to the nanosecond. An odd
    /// nanosecond goes to `from_venue`, so the legs always add up to `total` exactly.
    pub fn round_trip(total: Duration) -> Self {
        let to_venue = total / 2;
        Self::new(to_venue, total - to_venue)
    }

    /// The whole round trip, `to_venue` plus `from_venue`, saturating at [`Duration::MAX`].
    pub fn total(&self) -> Duration {
        self.to_venue.saturating_add(self.from_venue)
    }
}

impl MockExecutionConfig {
    /// A venue standing in for `mocked_exchange`, starting with the account `initial_state`, with
    /// the request and answer delays of `latency` (see [`latency`](Self::latency)).
    ///
    /// Every other setting takes its default, named in its field's documentation. Change one with
    /// its `with_*` method.
    pub fn new(
        mocked_exchange: ExchangeId,
        initial_state: UnindexedAccountSnapshot,
        latency: VenueLatency,
    ) -> Self {
        Self {
            mocked_exchange,
            initial_state,
            latency,
            fee_model: FeeModelConfig::default(),
            fill_model: SimFillConfig::default(),
            spot_fee_asset: SpotFeeAsset::default(),
            slippage: SlippageConfig::default(),
            market_order_timing: MarketOrderTiming::default(),
            next_bar_grace: None,
            stale_market: StaleMarketPolicy::default(),
            halt_policy: HaltPolicy::default(),
            band_policy: BandPolicy::default(),
            immediate_remainder: ImmediateRemainder::default(),
            post_only_crossing: PostOnlyCrossing::default(),
            venue_order_options: VenueOptionsPolicy::default(),
            resting_fill: RestingFill::default(),
            resting_liquidity: RestingLiquidity::default(),
            resting_queue: QueueModel::default(),
            market_impact: None,
            spot_margin: None,
            fee_asset: None,
            long_option_expiry: LongOptionExpiry::default(),
            short_put_collateral: ShortPutCollateral::default(),
            amend: AmendConfig::default(),
            time_in_force: TimeInForceRules::default(),
            sessions: None,
            session_overrides: SessionOverrides::default(),
            fee_model_overrides: FeeModelOverrides::default(),
            expiry_sell_out: None,
            expiry_day_cutoff: None,
            lapse_deadline: None,
            split: SplitConfig::default(),
            order_rules: BTreeMap::new(),
        }
    }

    /// This config with its [`fee_model`](Self::fee_model) set to `fee_model`.
    #[must_use]
    pub fn with_fee_model(self, fee_model: FeeModelConfig) -> Self {
        Self { fee_model, ..self }
    }

    /// This config with its [`fill_model`](Self::fill_model) set to `fill_model`.
    #[must_use]
    pub fn with_fill_model(self, fill_model: SimFillConfig) -> Self {
        Self { fill_model, ..self }
    }

    /// This config with its [`spot_fee_asset`](Self::spot_fee_asset) set to `spot_fee_asset`.
    #[must_use]
    pub fn with_spot_fee_asset(self, spot_fee_asset: SpotFeeAsset) -> Self {
        Self {
            spot_fee_asset,
            ..self
        }
    }

    /// This config with its [`slippage`](Self::slippage) set to `slippage`.
    #[must_use]
    pub fn with_slippage(self, slippage: SlippageConfig) -> Self {
        Self { slippage, ..self }
    }

    /// This config with its [`market_order_timing`](Self::market_order_timing) set to
    /// `market_order_timing`.
    #[must_use]
    pub fn with_market_order_timing(self, market_order_timing: MarketOrderTiming) -> Self {
        Self {
            market_order_timing,
            ..self
        }
    }

    /// This config with its [`next_bar_grace`](Self::next_bar_grace) set to `next_bar_grace`.
    #[must_use]
    pub fn with_next_bar_grace(self, next_bar_grace: Duration) -> Self {
        Self {
            next_bar_grace: Some(next_bar_grace),
            ..self
        }
    }

    /// This config with its [`stale_market`](Self::stale_market) policy set to `stale_market`.
    #[must_use]
    pub fn with_stale_market(self, stale_market: StaleMarketPolicy) -> Self {
        Self {
            stale_market,
            ..self
        }
    }

    /// This config with its [`halt_policy`](Self::halt_policy) set to `halt_policy`.
    #[must_use]
    pub fn with_halt_policy(self, halt_policy: HaltPolicy) -> Self {
        Self {
            halt_policy,
            ..self
        }
    }

    /// This config with its [`band_policy`](Self::band_policy) set to `band_policy`.
    #[must_use]
    pub fn with_band_policy(self, band_policy: BandPolicy) -> Self {
        Self {
            band_policy,
            ..self
        }
    }

    /// This config with its [`immediate_remainder`](Self::immediate_remainder) set to
    /// `immediate_remainder`.
    #[must_use]
    pub fn with_immediate_remainder(self, immediate_remainder: ImmediateRemainder) -> Self {
        Self {
            immediate_remainder,
            ..self
        }
    }

    /// This config with its [`post_only_crossing`](Self::post_only_crossing) set to
    /// `post_only_crossing`.
    #[must_use]
    pub fn with_post_only_crossing(self, post_only_crossing: PostOnlyCrossing) -> Self {
        Self {
            post_only_crossing,
            ..self
        }
    }

    /// This config with its [`venue_order_options`](Self::venue_order_options) policy set to
    /// `policy`.
    #[must_use]
    pub fn with_venue_order_options(self, policy: VenueOptionsPolicy) -> Self {
        Self {
            venue_order_options: policy,
            ..self
        }
    }

    /// This config with its [`resting_fill`](Self::resting_fill) set to `resting_fill`.
    #[must_use]
    pub fn with_resting_fill(self, resting_fill: RestingFill) -> Self {
        Self {
            resting_fill,
            ..self
        }
    }

    /// This config with its [`resting_liquidity`](Self::resting_liquidity) set to
    /// `resting_liquidity`.
    #[must_use]
    pub fn with_resting_liquidity(self, resting_liquidity: RestingLiquidity) -> Self {
        Self {
            resting_liquidity,
            ..self
        }
    }

    /// This config with its [`market_impact`](Self::market_impact) set to `market_impact`.
    #[must_use]
    pub fn with_market_impact(self, market_impact: MarketImpactConfig) -> Self {
        Self {
            market_impact: Some(market_impact),
            ..self
        }
    }

    /// This config with its [`resting_queue`](Self::resting_queue) set to `resting_queue`.
    #[must_use]
    pub fn with_resting_queue(self, resting_queue: QueueModel) -> Self {
        Self {
            resting_queue,
            ..self
        }
    }

    /// This config as a margin account that lends spot orders what the account lacks, under
    /// `spot_margin`, a [`SpotMarginConfig`](crate::margin::SpotMarginConfig) or a regime: see
    /// [`spot_margin`](Self::spot_margin).
    #[must_use]
    pub fn with_spot_margin(self, spot_margin: impl Into<SpotMarginRegime>) -> Self {
        Self {
            spot_margin: Some(spot_margin.into()),
            ..self
        }
    }

    /// This config charging spot fees in a third asset, under `fee_asset`: see
    /// [`fee_asset`](Self::fee_asset).
    #[must_use]
    pub fn with_fee_asset(self, fee_asset: FeeAssetConfig) -> Self {
        Self {
            fee_asset: Some(fee_asset),
            ..self
        }
    }

    /// This config with its [`long_option_expiry`](Self::long_option_expiry) set to
    /// `long_option_expiry`.
    #[must_use]
    pub fn with_long_option_expiry(self, long_option_expiry: LongOptionExpiry) -> Self {
        Self {
            long_option_expiry,
            ..self
        }
    }

    /// This config with its [`short_put_collateral`](Self::short_put_collateral) set to
    /// `short_put_collateral`.
    #[must_use]
    pub fn with_short_put_collateral(self, short_put_collateral: ShortPutCollateral) -> Self {
        Self {
            short_put_collateral,
            ..self
        }
    }

    /// This config with its [`amend`](Self::amend) support set to `amend`.
    #[must_use]
    pub fn with_amend(self, amend: AmendConfig) -> Self {
        Self { amend, ..self }
    }

    /// This config with its [`time_in_force`](Self::time_in_force) rules set to `time_in_force`.
    #[must_use]
    pub fn with_time_in_force(self, time_in_force: TimeInForceRules) -> Self {
        Self {
            time_in_force,
            ..self
        }
    }

    /// This config with trading sessions under `sessions`: see [`sessions`](Self::sessions). A
    /// [`SessionCalendarConfig`] alone is taken with [`ClosedSessionPolicy::Off`].
    #[must_use]
    pub fn with_sessions(self, sessions: impl Into<SessionConfig>) -> Self {
        Self {
            sessions: Some(sessions.into()),
            ..self
        }
    }

    /// This config with its [`session_overrides`](Self::session_overrides) set to
    /// `session_overrides`.
    #[must_use]
    pub fn with_session_overrides(self, session_overrides: SessionOverrides) -> Self {
        Self {
            session_overrides,
            ..self
        }
    }

    /// This config with its [`fee_model_overrides`](Self::fee_model_overrides) set to
    /// `fee_model_overrides`.
    #[must_use]
    pub fn with_fee_model_overrides(self, fee_model_overrides: FeeModelOverrides) -> Self {
        Self {
            fee_model_overrides,
            ..self
        }
    }

    /// This config selling out a long option the account cannot afford to exercise, under
    /// `expiry_sell_out`: see [`expiry_sell_out`](Self::expiry_sell_out).
    #[must_use]
    pub fn with_expiry_sell_out(self, expiry_sell_out: ExpirySellOut) -> Self {
        Self {
            expiry_sell_out: Some(expiry_sell_out),
            ..self
        }
    }

    /// This config refusing orders that open a position in an option about to expire, under
    /// `expiry_day_cutoff`: see [`expiry_day_cutoff`](Self::expiry_day_cutoff).
    #[must_use]
    pub fn with_expiry_day_cutoff(self, expiry_day_cutoff: ExpiryDayCutoff) -> Self {
        Self {
            expiry_day_cutoff: Some(expiry_day_cutoff),
            ..self
        }
    }

    /// This config refusing lapse instructions for an option about to expire, under
    /// `lapse_deadline`: see [`lapse_deadline`](Self::lapse_deadline).
    #[must_use]
    pub fn with_lapse_deadline(self, lapse_deadline: LapseDeadline) -> Self {
        Self {
            lapse_deadline: Some(lapse_deadline),
            ..self
        }
    }

    /// This config with its [`split`](Self::split) rule set to `split`.
    #[must_use]
    pub fn with_split(self, split: SplitConfig) -> Self {
        Self { split, ..self }
    }

    /// This config checking orders on `instrument` against `rules`, replacing any rules it had:
    /// see [`order_rules`](Self::order_rules).
    #[must_use]
    pub fn with_order_rules(
        mut self,
        instrument: InstrumentNameExchange,
        rules: OrderRules,
    ) -> Self {
        self.order_rules.insert(instrument, rules);
        self
    }

    /// This config checking orders on each instrument in `rules` against its rules: see
    /// [`order_rules`](Self::order_rules). Takes a map as a live client's `load_rules` returns it,
    /// or one built by hand.
    ///
    /// It adds to the rules already set, instrument by instrument: an instrument in `rules`
    /// has its earlier rules replaced, and an instrument not in `rules` keeps the rules it had.
    /// To drop an instrument's rules, remove it from [`order_rules`](Self::order_rules).
    #[must_use]
    pub fn with_order_rules_from(
        mut self,
        rules: impl IntoIterator<Item = (InstrumentNameExchange, OrderRules)>,
    ) -> Self {
        self.order_rules.extend(rules);
        self
    }
}

/// A simulated venue's trading sessions, and what it does with orders while they are closed: a
/// [`SessionCalendarConfig`] and a [`ClosedSessionPolicy`].
///
/// Serialised as the calendar's own form with a `when_closed` key beside it, left out while it is
/// [`ClosedSessionPolicy::Off`], so a configuration written before the policy existed reads as
/// `Off`.
///
/// ```
/// use jiff::civil::time;
/// use rustrade_execution::client::mock::{
///     ClosedSessionPolicy, SessionCalendarConfig, SessionConfig,
/// };
/// use rustrade_instrument::{calendar::DailySession, zone};
///
/// // US equity hours, holding what arrives outside them until the next open.
/// let hours = SessionCalendarConfig::Daily(
///     DailySession::new(time(9, 30, 0, 0), time(16, 0, 0, 0), zone::new_york().clone()).unwrap(),
/// );
/// let sessions = SessionConfig::new(hours).with_when_closed(ClosedSessionPolicy::Hold);
/// ```
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct SessionConfig {
    /// When the sessions open and close.
    #[serde(flatten)]
    pub calendar: SessionCalendarConfig,
    /// What the venue does with orders while a session is closed. Has no effect under
    /// [`SessionCalendarConfig::Continuous`], which never closes.
    #[serde(default, skip_serializing_if = "ClosedSessionPolicy::is_off")]
    pub when_closed: ClosedSessionPolicy,
}

impl SessionConfig {
    /// Sessions under `calendar`, trading at every hour ([`ClosedSessionPolicy::Off`]).
    pub fn new(calendar: SessionCalendarConfig) -> Self {
        Self {
            calendar,
            when_closed: ClosedSessionPolicy::Off,
        }
    }

    /// These sessions, handling orders as `when_closed` says while a session is closed.
    #[must_use]
    pub fn with_when_closed(self, when_closed: ClosedSessionPolicy) -> Self {
        Self {
            when_closed,
            ..self
        }
    }
}

impl From<SessionCalendarConfig> for SessionConfig {
    fn from(calendar: SessionCalendarConfig) -> Self {
        Self::new(calendar)
    }
}

/// When a simulated venue's trading sessions open and close: what a
/// [`TimeInForce::GoodUntilEndOfDay`] limit order lives until, and, under a
/// [`ClosedSessionPolicy`] other than `Off`, when the venue matches orders at all.
///
/// A day limit order the venue accepts expires at the first instant after the next close (see
/// [`SessionCalendar::next_close_after`]), as a [`TimeInForce::GoodTillDate`] order expires at
/// its `expiry`. Something trading at the close itself can still fill it, though the session, as
/// [`Session::contains`] reads it, ends just before the close. An order sent after the close, on a
/// weekend or before the open is accepted and expires at the next close, so one sent after
/// Friday's close expires at Monday's. Whether it can fill before Monday's open is the
/// [`ClosedSessionPolicy`]'s to say.
///
/// # Known limitations
/// - **Holidays and early closes only as listed** in [`Daily`](Self::Daily): a day order lives
///   through a market holiday, and past an early close, that its [`SessionDates`] do not list, and
///   the venue trades on such a holiday.
/// - **The open must come before the close on every date**: a date where a clock change puts it
///   at or after the close refuses each day order whose search for the next close reads that
///   date ([`CalendarError::InvalidSession`]): one sent that day, the day after (the search starts
///   the day before), or earlier when no close comes between (the day before after its close, or
///   across days with no session). Under a policy other than `Off`, the venue cannot tell whether
///   such a date is in a session, and trades through it, logging a warning.
/// - **One rule per instrument, fixed when the venue is built**: a venue whose instruments keep
///   different hours (US equity options until 16:00 ET, index options until 16:15 ET, crypto
///   around the clock) gives each class its own with [`MockExecutionConfig::session_overrides`].
///   Refuse a day order where the live venue refuses one with [`MockExecutionConfig::time_in_force`].
///
/// `#[non_exhaustive]`, so other sources of sessions can be added without breaking a caller. Not
/// `Copy`, since a [`DailySession`] holds its holiday and early-close dates; `Ord` and `Hash` are
/// what [`MockExecutionConfig`] requires.
///
/// [`SessionDates`]: rustrade_instrument::calendar::SessionDates
/// [`Session::contains`]: rustrade_instrument::calendar::Session::contains
/// [`CalendarError::InvalidSession`]: rustrade_instrument::calendar::CalendarError::InvalidSession
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionCalendarConfig {
    /// One session in a time zone, every weekday: see [`DailySession`].
    ///
    /// ```
    /// use jiff::civil::time;
    /// use rustrade_execution::client::mock::SessionCalendarConfig;
    /// use rustrade_instrument::{calendar::DailySession, zone};
    ///
    /// // US equity options trade from 09:30 to 16:00 New York time.
    /// let hours = SessionCalendarConfig::Daily(DailySession::new(
    ///     time(9, 30, 0, 0),
    ///     time(16, 0, 0, 0),
    ///     zone::new_york().clone(),
    /// )
    /// .unwrap());
    /// ```
    Daily(DailySession),
    /// Trading around the clock, every day, as crypto does: no session ever closes.
    ///
    /// An instrument under it has no session calendar, so the venue refuses a day limit order on
    /// it, and an expiry rule anchored to a session close cannot be placed for it. Its point is an
    /// entry of [`MockExecutionConfig::session_overrides`] that keeps such an instrument out of a
    /// venue-wide calendar, so that the venue neither closes it at the exchange's close nor holds
    /// its orders overnight.
    Continuous,
}

/// Trading sessions for some instruments, each in place of a venue's
/// [`sessions`](MockExecutionConfig::sessions): by the instrument's exact name, by its kind and
/// underlying, or by its kind alone.
///
/// The keys, the order an instrument's entry is picked in and the serialised form are
/// [`InstrumentOverrides`]'. An instrument no entry matches trades under the venue's `sessions`.
pub type SessionOverrides = InstrumentOverrides<SessionConfig>;

impl SessionCalendarConfig {
    /// The calendar this configuration names, or `None` for
    /// [`Continuous`](Self::Continuous), which has no sessions to answer.
    pub fn calendar(&self) -> Option<Arc<dyn SessionCalendar>> {
        match self {
            Self::Daily(close) => Some(Arc::new(close.clone())),
            Self::Continuous => None,
        }
    }
}

/// What a simulated venue does with orders on an instrument while its trading session is closed:
/// after the close, before the open, and on a date with no session.
///
/// A live venue does not trade outside its sessions unless an order asks for extended hours, which
/// a rustrade order cannot. US equity brokers queue an order that arrives after the close and work
/// it from the next open; some refuse a market order instead, as Alpaca does for options. The
/// default, [`Off`](Self::Off), keeps a venue trading at every hour, so a backtest whose feed
/// stamps its observations at instants outside the session (a daily bar labelled at midnight)
/// still fills as it did before sessions were read.
///
/// # While closed
/// Under every policy but `Off`:
/// - **Nothing matches.** An observation outside the session moves the price the venue holds, but
///   crosses no resting order and releases no held one, as during a halt (see [`HaltPolicy`]).
///   Deadlines still expire orders.
/// - **The session is `[open, close]`**, the close included, so a print stamped at the close can
///   fill a resting order, as it can fill a day order before that order's deadline. An observation
///   is judged at its own instant, except one carrying a [`MarketBar`](crate::market::MarketBar):
///   a bar with a period is in the session if any length of its period is (so a minute bar ending
///   at the open is not), and one without is taken as in the session whatever its instant. An
///   arriving order is judged at the venue's clock, and one held for the next open trades on no
///   observation from before it, such as a print of this session that is given after the close.
/// - **An order arriving is refused or held**, as below. A held market order waits for the first
///   observation in a session that releases held orders: the first fresh one, or the next bar
///   under [`MarketOrderTiming::NextBar`], and fills at its price. A held limit order rests on the
///   book, and the first observation in a session that crosses it fills it at the order's own
///   limit, as every resting order fills here. The exception is a session whose first observation
///   is a bar that opens through the limit, if the bar states its period, or is stamped in the
///   session and is not the instrument's first: its open, the nearest this venue has to an opening
///   auction's single price, fills the order.
/// - **[`ImmediateOrCancel`](TimeInForce::ImmediateOrCancel) and
///   [`FillOrKill`](TimeInForce::FillOrKill) are refused**, since neither waits for the open.
/// - **An amend of an order that arrived while closed is refused until its session opens**, as a
///   live broker refuses to replace an order it has queued for the open, with
///   [`AmendRefusal::NotYetAccepted`](crate::error::AmendRefusal::NotYetAccepted). An amend of an
///   order that was already resting when the session closed is made as during a halt under
///   [`HaltPolicy::Hold`]: against no market, so it trades nothing. A cancel is always taken.
/// - Every other refusal is [`ApiError::NotTrading`](crate::error::ApiError::NotTrading) with
///   [`VenueTradingState::Closed`](crate::market::VenueTradingState::Closed).
///
/// # After the open
/// Until the venue observes the instrument in the session, the price it holds is from before the
/// open, so under every policy but `Off` an order waits as after a halt resumes (see
/// [`HaltPolicy`]), even though the session is open: a market order is held and a limit order
/// rests uncrossed until the first observation in the session, an amend trades nothing, and an
/// [`ImmediateOrCancel`](TimeInForce::ImmediateOrCancel) or [`FillOrKill`](TimeInForce::FillOrKill)
/// order is refused with [`ApiError::OrderRejected`](crate::error::ApiError::OrderRejected). On a
/// sparse feed, such as an illiquid option's, that can last well into the session.
///
/// A venue that cannot place the session for an instant (its calendar answers an error) trades as
/// if open, and logs a warning the first time for each instrument.
///
/// A cross margin account's liquidation is not held: it trades at the market the venue holds,
/// whatever the hour, as during a halt. A US stock margin account's waits for the stock to trade:
/// see [`UsEquityMarginConfig`](crate::stock_margin::UsEquityMarginConfig).
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ClosedSessionPolicy {
    /// Trade at every hour: the session's open and close are read only for day orders' deadlines.
    #[default]
    Off,
    /// Hold every order that can wait for the open, market and limit alike.
    Hold,
    /// Hold a limit order and refuse a market order: a venue that takes market orders only during
    /// market hours, as Alpaca does for options.
    HoldLimits,
    /// Refuse every new order and every amend.
    Reject,
}

impl ClosedSessionPolicy {
    /// Whether this policy trades at every hour.
    pub fn is_off(&self) -> bool {
        matches!(self, Self::Off)
    }
}

/// Which [`TimeInForce`] a simulated venue takes for each kind of instrument, so it refuses what
/// the live venue it stands in for refuses.
///
/// A kind with no rule takes every time in force the venue can model (see
/// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue)'s "Which `TimeInForce` this venue
/// honours"). A kind with a rule takes only the [`TimeInForceKind`]s listed, and an order with
/// any other is refused with [`OrderError::UnsupportedTimeInForce`], as the live client refuses
/// it. A rule can only narrow what the venue models: listing a time in force it cannot model does
/// not make it take one.
///
/// For example, Alpaca takes a US options order only as `day` or `gtc`. A venue standing in for
/// it takes the same set for options:
///
/// ```
/// use rustrade_execution::{client::mock::TimeInForceRules, order::TimeInForceKind};
/// use rustrade_instrument::instrument::kind::InstrumentKindDiscriminant;
///
/// let rules = TimeInForceRules::new().with_accepted(
///     InstrumentKindDiscriminant::Option,
///     &[TimeInForceKind::GoodUntilEndOfDay, TimeInForceKind::GoodUntilCancelled],
/// );
/// ```
///
/// With the `alpaca` feature, `AlpacaClient::OPTION_TIME_IN_FORCE` is that set, so
/// `with_accepted(InstrumentKindDiscriminant::Option, AlpacaClient::OPTION_TIME_IN_FORCE)` keeps
/// the venue and the client in step.
#[derive(Debug, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(transparent)]
pub struct TimeInForceRules(BTreeMap<InstrumentKindDiscriminant, BTreeSet<TimeInForceKind>>);

impl TimeInForceRules {
    /// No rules: every kind takes every time in force the venue can model.
    pub fn new() -> Self {
        Self::default()
    }

    /// With `kind` taking only the time in force in `accepted`, replacing any rule it had.
    #[must_use]
    pub fn with_accepted(
        mut self,
        kind: InstrumentKindDiscriminant,
        accepted: &[TimeInForceKind],
    ) -> Self {
        self.0.insert(kind, accepted.iter().copied().collect());
        self
    }

    /// The time in force `kind` is limited to, or `None` if it has no rule.
    pub fn accepted(&self, kind: InstrumentKindDiscriminant) -> Option<&BTreeSet<TimeInForceKind>> {
        self.0.get(&kind)
    }

    /// Whether an order on an instrument of `kind` may carry `time_in_force`.
    pub fn accepts(&self, kind: InstrumentKindDiscriminant, time_in_force: TimeInForce) -> bool {
        self.accepted(kind)
            .is_none_or(|accepted| accepted.contains(&time_in_force.kind()))
    }

    /// Whether there are no rules.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// What the mock exchange amends in place: see
/// [`ExecutionClient::amend_order`].
///
/// The simulated venue amends a resting limit order's price and total quantity. It has no
/// conditional orders, so it never amends a trigger price.
///
/// - **Priority**, as [`priority`](AmendConfig::priority) says: by default an order keeps its
///   place in the queue only when its quantity is lowered and its price is left alone. Any other
///   amend sends it to the back of the queue at its price, as if it had arrived when the amend
///   did.
/// - **Crossing the market.** An amend whose new price crosses the market trades as a taker, as an
///   arriving limit order does, and what is left rests at the new price. A post-only order's
///   amend that would cross is refused instead, and under
///   [`cancels_first`](AmendConfig::cancels_first) the order ends with it, as it does on a
///   refusal for the new order's bounds or the balance it needs.
/// - **Reported.** The account stream reports the amended order's snapshot, stating every term,
///   with its [`Open::time_exchange`](crate::order::state::Open::time_exchange) stamped at the
///   amend whichever way it ranks.
/// - **Refused** with [`AmendRefusal::NotYetAccepted`](crate::error::AmendRefusal::NotYetAccepted):
///   an order the venue is holding for a later bar or a fresh market, as a live venue refuses one
///   it is still routing. A held limit order can be amended once it is on the book; a held market
///   order fills on its release. With [`AmendRefusal::Venue`](crate::error::AmendRefusal::Venue):
///   an order seeded through [`MockExecutionConfig::initial_state`], and an option order.
/// - **Per instrument.** An instrument's [`OrderRules::amend`] rule, in
///   [`MockExecutionConfig::order_rules`], can refuse every amend of its orders, or limit how many
///   each order may take. This config is the venue's; that rule is the instrument's.
/// - **Changed outside the client.**
///   [`SimulatedVenue::modify_externally`](crate::exchange::mock::SimulatedVenue::modify_externally)
///   is not limited by this, which says what a client may ask to amend. The other rules above
///   are the book's and apply to it too, except that it can change a seeded order, can rename
///   the order to a new client order id, and ends an order amended down to its filled quantity
///   rather than refusing it.
/// - **Client order ids.** A client's amend keeps the order's client order id. A venue whose
///   amends give the order a new one is simulated only for a change outside the client.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// start from [`AmendConfig::FULL`] or [`AmendConfig::NONE`] and the `with_*` methods. A field
/// missing from a serialized config takes its value from `FULL`.
#[non_exhaustive]
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(default)]
pub struct AmendConfig {
    /// Whether an amend may change the limit price.
    pub price: AmendAllowed,
    /// Whether an amend may change the total quantity.
    pub quantity: AmendAllowed,
    /// Whether one amend may change both.
    pub multi_field: bool,
    /// Whether an amended order is given a new venue order id, as a venue that amends by
    /// replacing the order does. The answer's
    /// [`Amended::previous_id`](crate::order::amend::Amended::previous_id) then names the old
    /// one. A fill the amend itself makes is reported under the old id, and an amend that fills
    /// the order outright reassigns none. Priority still follows the rule above: a quantity
    /// decrease at the same price keeps the order's place under its new id.
    ///
    /// The account stream's snapshot of the amended order names the new id, links the old one
    /// in [`OrderReport::replaces`](crate::order::report::OrderReport::replaces), and arrives
    /// before the answer that says which id it replaced, as a live venue's stream can.
    ///
    /// The order keeps its client order id. A venue that replaces an order under a new client
    /// order id too, as Alpaca does, can be simulated only for a change made from outside any
    /// client: [`SimulatedVenue::modify_externally`] with
    /// [`ExternalChange::with_cid`] renames the order. A client's own amend cannot rename it yet.
    ///
    /// [`SimulatedVenue::modify_externally`]: crate::exchange::mock::SimulatedVenue::modify_externally
    /// [`ExternalChange::with_cid`]: crate::exchange::mock::ExternalChange::with_cid
    pub reassign_id: bool,
    /// With [`reassign_id`](Self::reassign_id): whether the order under its new id starts
    /// afresh, as a venue that carries out an amend by cancelling the order and placing a new
    /// one does, rather than going on as the same order under another id.
    ///
    /// The order under the old id then ends: after the snapshot of the amended order, the
    /// account stream reports it cancelled under the old id, with the quantity filled under that
    /// id. The amended order is still reported in totals, its filled quantity counting what
    /// filled under the old id, as a client reports it after adding the venue's figures back up
    /// (see [`OrderReport`](crate::order::report::OrderReport)'s producer obligations). So
    /// what a reader sees differ is that report of the old id ending.
    ///
    /// Does nothing without [`reassign_id`](Self::reassign_id), or for an amend that fills the
    /// order outright.
    pub filled_restarts: bool,
    /// What an amend does to the order's place in the queue, and what the client declares
    /// ([`AmendSupport::priority`]):
    /// - [`AmendPriority::KeptOnQuantityDecrease`], the default: the order keeps its place only
    ///   when its quantity is lowered and its price is left alone;
    /// - [`AmendPriority::Lost`]: every amend sends it to the back of the queue at its price, as
    ///   on a venue that amends by replacing the order, such as Hyperliquid;
    /// - [`AmendPriority::Unknown`] is simulated as `KeptOnQuantityDecrease`, and declared
    ///   `Unknown`.
    pub priority: AmendPriority,
    /// Whether the venue carries out an amend by cancelling the order and then placing it again
    /// with the new terms, so that an amend it refuses for the new order ends the order, as
    /// Hyperliquid's does.
    ///
    /// The new order is the part left to fill, so the instrument's [`OrderRules`] are checked
    /// against that rather than the total. The refusals that end the order are those of the new
    /// order's own terms, which such a venue checks only after the cancel, as measured on
    /// Hyperliquid:
    /// - a post-only order's price the market crosses
    ///   ([`AmendRefusal::WouldTakeLiquidity`](crate::error::AmendRefusal::WouldTakeLiquidity));
    /// - a value outside the rules' bounds ([`OrderError::OutOfBounds`]: a price, trigger price,
    ///   trailing offset, quantity or notional), such as below a minimum order value;
    /// - a want of balance or margin, a borrow it would need refused, or a short the venue cannot
    ///   lend.
    ///
    /// The amend is answered [`OrderError::AmendEndedOrder`], the venue's reason in
    /// [`AmendRefusal::Venue`](crate::error::AmendRefusal::Venue) for all but the first, and the
    /// account stream reports what the order held released, then the order cancelled with
    /// [`EndReason::AmendRefused`](crate::order::state::EndReason::AmendRefused). Every other
    /// refusal leaves the order as it was: of the amend itself, a price outside the venue's band
    /// (which Hyperliquid checks before it cancels), the market or session, and a value off the
    /// instrument's precision (which a live client checks before it sends). A change through
    /// [`SimulatedVenue::modify_externally`](crate::exchange::mock::SimulatedVenue::modify_externally)
    /// is refused without ending the order.
    ///
    /// Where this cannot match Hyperliquid:
    /// - Hyperliquid takes a reduce-only order below its minimum order value. Set
    ///   [`OrderRules::min_notional_scope`](crate::rules::OrderRules::min_notional_scope) to
    ///   [`ExceptReduceOnly`](crate::rules::MinNotionalScope::ExceptReduceOnly) to do the same
    ///   here; under the default, such an amend ends the order.
    /// - The live Hyperliquid client refuses unsent, the order unchanged, an amend whose new order
    ///   is below the minimum order value. No client check stands in front of this venue, so here
    ///   the amend ends the order.
    /// - The rules are checked before the price band, which Hyperliquid checks first: an amend
    ///   outside both ends the order here and leaves it unchanged there.
    pub cancels_first: bool,
}

impl Default for AmendConfig {
    /// [`AmendConfig::FULL`].
    fn default() -> Self {
        Self::FULL
    }
}

impl AmendConfig {
    /// Price and quantity can each be amended to any value, together or alone, and the order
    /// keeps its id.
    pub const FULL: Self = Self {
        price: AmendAllowed::Any,
        quantity: AmendAllowed::Any,
        multi_field: true,
        reassign_id: false,
        filled_restarts: false,
        priority: AmendPriority::KeptOnQuantityDecrease,
        cancels_first: false,
    };

    /// Nothing can be amended: every amend is refused, as a venue without amends refuses it.
    pub const NONE: Self = Self {
        price: AmendAllowed::Unsupported,
        quantity: AmendAllowed::Unsupported,
        multi_field: false,
        reassign_id: false,
        filled_restarts: false,
        priority: AmendPriority::KeptOnQuantityDecrease,
        cancels_first: false,
    };

    /// With [`price`](Self::price): whether the limit price may be amended.
    #[must_use]
    pub fn with_price(self, price: AmendAllowed) -> Self {
        Self { price, ..self }
    }

    /// With [`quantity`](Self::quantity): whether the total quantity may be amended.
    #[must_use]
    pub fn with_quantity(self, quantity: AmendAllowed) -> Self {
        Self { quantity, ..self }
    }

    /// With [`multi_field`](Self::multi_field): whether one amend may change both.
    #[must_use]
    pub fn with_multi_field(self, multi_field: bool) -> Self {
        Self {
            multi_field,
            ..self
        }
    }

    /// With [`reassign_id`](Self::reassign_id): whether an amended order gets a new venue order
    /// id.
    #[must_use]
    pub fn with_reassign_id(self, reassign_id: bool) -> Self {
        Self {
            reassign_id,
            ..self
        }
    }

    /// With [`filled_restarts`](Self::filled_restarts): whether an order given a new venue order
    /// id starts afresh under it, the order under the old id reported cancelled.
    #[must_use]
    pub fn with_filled_restarts(self, filled_restarts: bool) -> Self {
        Self {
            filled_restarts,
            ..self
        }
    }

    /// With [`priority`](Self::priority): what an amend does to the order's place in the queue.
    #[must_use]
    pub fn with_priority(self, priority: AmendPriority) -> Self {
        Self { priority, ..self }
    }

    /// With [`cancels_first`](Self::cancels_first): whether an amend whose new order the venue
    /// refuses ends the order.
    #[must_use]
    pub fn with_cancels_first(self, cancels_first: bool) -> Self {
        Self {
            cancels_first,
            ..self
        }
    }

    /// What a client of a venue configured this way declares: no trigger price, since the venue
    /// has no conditional orders, and [`priority`](Self::priority).
    pub fn support(&self) -> AmendSupport {
        AmendSupport::NONE
            .with_price(self.price)
            .with_quantity(self.quantity)
            .with_multi_field(self.multi_field)
            .with_keeps_id(!self.reassign_id)
            .with_priority(self.priority)
    }
}

/// What a simulated venue does with its open orders on an equity that splits, and so what
/// [`MockExecutionConfig::split`] sets. One [`SplitAction`] for a forward split (a ratio of one or
/// more) and one for a reverse split (a ratio below one).
///
/// The default, [`SplitConfig::CANCEL`], cancels every order on a split of either kind.
/// [`SplitConfig::ADJUST_FORWARD`] adjusts on a forward split and cancels on a reverse one, as
/// US equity venues and brokers do under FINRA Rule 5330. It does not apply to orders on options
/// of the equity, which a split always cancels. Whatever the action, the venue rescales the
/// account's holdings of the equity: see
/// [`SimulatedVenue::apply_corporate_action`](crate::exchange::mock::SimulatedVenue::apply_corporate_action).
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// start from a constant and the `with_*` methods. A field missing from a serialized config takes
/// its value from `CANCEL`.
#[non_exhaustive]
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(default)]
pub struct SplitConfig {
    /// What a split with a ratio of one or more does to the open orders on its equity.
    pub forward: SplitAction,
    /// What a split with a ratio below one does to the open orders on its equity.
    pub reverse: SplitAction,
}

impl Default for SplitConfig {
    /// [`SplitConfig::CANCEL`].
    fn default() -> Self {
        Self::CANCEL
    }
}

impl SplitConfig {
    /// Every order on the equity is cancelled, on a split of either kind.
    pub const CANCEL: Self = Self {
        forward: SplitAction::Cancel,
        reverse: SplitAction::Cancel,
    };

    /// Buy limit orders are adjusted on a forward split, and every order is cancelled on a reverse
    /// split, as FINRA Rule 5330 has US brokers do.
    pub const ADJUST_FORWARD: Self = Self {
        forward: SplitAction::Adjust,
        reverse: SplitAction::Cancel,
    };

    /// With [`forward`](Self::forward): what a forward split does to the orders.
    #[must_use]
    pub fn with_forward(self, forward: SplitAction) -> Self {
        Self { forward, ..self }
    }

    /// With [`reverse`](Self::reverse): what a reverse split does to the orders.
    #[must_use]
    pub fn with_reverse(self, reverse: SplitAction) -> Self {
        Self { reverse, ..self }
    }

    /// The action for a split of `ratio`: [`reverse`](Self::reverse) below one, else
    /// [`forward`](Self::forward).
    pub fn action(self, ratio: Decimal) -> SplitAction {
        if ratio < Decimal::ONE {
            self.reverse
        } else {
            self.forward
        }
    }
}

/// What a simulated venue does with the open orders on an equity that splits: see
/// [`SplitConfig`].
///
/// `#[non_exhaustive]`, so an action can be added without breaking a caller.
#[non_exhaustive]
#[derive(
    Debug, Copy, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum SplitAction {
    /// Every order on the equity, resting or held, is cancelled, releasing what it held.
    #[default]
    Cancel,
    /// Each resting buy limit order is adjusted to the split, as FINRA Rule 5330 has US brokers
    /// adjust one, and every other order is cancelled: a sell limit order, and a market order
    /// held for a later bar or a fresh market.
    ///
    /// The limit price is divided by the ratio and rounded down to the instrument's tick size. The
    /// unfilled quantity is multiplied by the ratio and rounded down as the action's
    /// [`SplitRoundingPolicy`](rustrade_instrument::corporate_action::SplitRoundingPolicy) says, to
    /// a whole share under `Floor`, and then to the instrument's quantity step. What has filled is
    /// multiplied by the ratio exactly. With no tick size or step, the price or quantity is exact.
    /// An order whose price or unfilled quantity rounds to zero is cancelled instead.
    Adjust,
}

#[derive(Debug, Constructor)]
pub struct MockExecutionClientConfig<FnTime> {
    pub mocked_exchange: ExchangeId,
    pub clock: FnTime,
    pub request_tx: mpsc::UnboundedSender<MockExchangeRequest>,
    pub event_rx: broadcast::Receiver<UnindexedAccountEvent>,
    /// What the client declares it can amend: the venue's [`AmendConfig::support`]. The
    /// `rustrade` execution builders read it from the same [`MockExecutionConfig::amend`] the
    /// venue was built with. A client built by hand must do the same, or it declares amends its
    /// venue refuses, or refuses amends its venue would make.
    pub amend_support: AmendSupport,
}

impl<FnTime> Clone for MockExecutionClientConfig<FnTime>
where
    FnTime: Clone,
{
    fn clone(&self) -> Self {
        Self {
            mocked_exchange: self.mocked_exchange,
            clock: self.clock.clone(),
            request_tx: self.request_tx.clone(),
            event_rx: self.event_rx.resubscribe(),
            amend_support: self.amend_support,
        }
    }
}

#[derive(Debug, Constructor)]
pub struct MockExecution<FnTime> {
    pub mocked_exchange: ExchangeId,
    pub clock: FnTime,
    pub request_tx: mpsc::UnboundedSender<MockExchangeRequest>,
    pub event_rx: broadcast::Receiver<UnindexedAccountEvent>,
    /// What [`amend_support`](ExecutionClient::amend_support) declares: see
    /// [`MockExecutionClientConfig::amend_support`].
    pub amend_support: AmendSupport,
}

impl<FnTime> Clone for MockExecution<FnTime>
where
    FnTime: Clone,
{
    fn clone(&self) -> Self {
        Self {
            mocked_exchange: self.mocked_exchange,
            clock: self.clock.clone(),
            request_tx: self.request_tx.clone(),
            event_rx: self.event_rx.resubscribe(),
            amend_support: self.amend_support,
        }
    }
}

impl<FnTime> MockExecution<FnTime>
where
    FnTime: Fn() -> Timestamp,
{
    pub fn time_request(&self) -> Timestamp {
        (self.clock)()
    }
}

impl<FnTime> ExecutionClient for MockExecution<FnTime>
where
    FnTime: Fn() -> Timestamp + Clone + Send + Sync,
{
    const EXCHANGE: ExchangeId = ExchangeId::Mock;

    // `MockExchange` models no funding schedule or margin for a future, so `Perpetual` and `Future`
    // have no faithful projection onto it. `Spot` and `Cfd` are positions the mock can open, close
    // and mark without simulating a lifecycle, and an `Option` is one it settles itself at expiry.
    // Kept in step with the projection in `generate_mock_exchange_instruments`.
    const SUPPORTED_KINDS: &'static [InstrumentKindDiscriminant] = &[
        InstrumentKindDiscriminant::Spot,
        InstrumentKindDiscriminant::Cfd,
        InstrumentKindDiscriminant::Option,
    ];
    type Config = MockExecutionClientConfig<FnTime>;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    fn new(config: Self::Config) -> Self {
        Self {
            mocked_exchange: config.mocked_exchange,
            clock: config.clock,
            request_tx: config.request_tx,
            event_rx: config.event_rx,
            amend_support: config.amend_support,
        }
    }

    async fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx
            .send(MockExchangeRequest::fetch_account_snapshot(
                self.time_request(),
                assets.to_vec(),
                instruments.to_vec(),
                response_tx,
            ))
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?;

        response_rx
            .await
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?
            .map_err(ClientError::Api)
    }

    async fn account_stream(
        &self,
        _: &[AssetNameExchange],
        _: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        // A lag is delivered in-band as one StreamTerminated, where `map_while` would end the
        // stream with a silent EOF. Whatever its source, a StreamTerminated is terminal by
        // contract, so the stream ends on the poll after it: a lag, or one the venue sends itself,
        // as a market-driven venue does when its market feed lags. It ends there rather than on the
        // next broadcast item, which a quiet venue may never send.
        let exchange = self.mocked_exchange;
        let events = BroadcastStream::new(self.event_rx.resubscribe()).map(move |result| {
            result.unwrap_or_else(|error| {
                error!(
                    ?error,
                    "MockExchange Broadcast AccountStream lagged - terminating"
                );
                UnindexedAccountEvent::stream_terminated(
                    exchange,
                    StreamTerminationReason::Error("mock broadcast stream lagged".to_string()),
                )
            })
        });
        Ok(
            futures::stream::unfold((events, false), |(mut events, ended)| async move {
                if ended {
                    return None;
                }
                let event = events.next().await?;
                let ended = matches!(event.kind, AccountEventKind::StreamTerminated(_));
                Some((event, (events, ended)))
            })
            // `unfold` panics when polled again after it ends, which a combinator downstream may do.
            .fuse()
            .boxed(),
        )
    }

    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseCancel {
        let (response_tx, response_rx) = oneshot::channel();

        let key = OrderKey {
            exchange: request.key.exchange,
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };

        if self
            .request_tx
            .send(MockExchangeRequest::cancel_order(
                self.time_request(),
                response_tx,
                request.into_owned_instrument(),
            ))
            .is_err()
        {
            return UnindexedOrderResponseCancel {
                key,
                state: Err(UnindexedOrderError::Connectivity(
                    ConnectivityError::ExchangeOffline(self.mocked_exchange),
                )),
            };
        }

        match response_rx.await {
            Ok(response) => response,
            Err(_) => UnindexedOrderResponseCancel {
                key,
                state: Err(UnindexedOrderError::Connectivity(
                    ConnectivityError::ExchangeOffline(self.mocked_exchange),
                )),
            },
        }
    }

    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
        let (response_tx, response_rx) = oneshot::channel();

        let request = request.into_owned_instrument();

        if self
            .request_tx
            .send(MockExchangeRequest::open_order(
                self.time_request(),
                response_tx,
                // Carries the snapshot the engine sampled when it decided to send this order on
                // `RequestOpen::market`. It is the venue's only price source for a Market order,
                // which carries no limit price of its own. `None` there means nothing sampled
                // one, and the venue rejects rather than guessing.
                request.clone(),
            ))
            .is_err()
        {
            // The venue's channel is closed, so the request never reached it.
            return Order {
                key: request.key,
                side: request.state.side,
                price: request.state.price,
                quantity: request.state.quantity,
                kind: request.state.kind,
                time_in_force: request.state.time_in_force,
                state: OrderState::inactive(OrderError::NotPlaced(NotPlacedReason::NotSent(
                    ConnectivityError::ExchangeOffline(self.mocked_exchange),
                ))),
            };
        }

        match response_rx.await {
            Ok(response) => response,
            Err(_) => Order {
                key: request.key,
                side: request.state.side,
                price: request.state.price,
                quantity: request.state.quantity,
                kind: request.state.kind,
                time_in_force: request.state.time_in_force,
                state: OrderState::inactive(OrderError::Connectivity(
                    ConnectivityError::ExchangeOffline(self.mocked_exchange),
                )),
            },
        }
    }

    fn amend_support(&self) -> AmendSupport {
        self.amend_support
    }

    async fn amend_order(
        &self,
        request: OrderRequestAmend<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseAmend {
        let (response_tx, response_rx) = oneshot::channel();

        let request = request.into_owned_instrument();
        let key = request.key.clone();
        let offline =
            || OrderError::Connectivity(ConnectivityError::ExchangeOffline(self.mocked_exchange));

        if self
            .request_tx
            .send(MockExchangeRequest::amend_order(
                self.time_request(),
                response_tx,
                request,
            ))
            .is_err()
        {
            // The venue's channel is closed. Answered as a cancel's is, as a lost connection,
            // which the manager settles by looking the order up.
            return UnindexedOrderResponseAmend {
                key,
                state: Err(offline()),
            };
        }

        response_rx
            .await
            .unwrap_or_else(|_| UnindexedOrderResponseAmend {
                key,
                state: Err(offline()),
            })
    }

    async fn fetch_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx
            .send(MockExchangeRequest::fetch_balances(
                self.time_request(),
                assets.to_vec(),
                response_tx,
            ))
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?;

        response_rx.await.map_err(|_| {
            UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                self.mocked_exchange,
            ))
        })
    }

    async fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx
            .send(MockExchangeRequest::fetch_orders_open(
                self.time_request(),
                instruments.to_vec(),
                response_tx,
            ))
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?;

        response_rx
            .await
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?
            .map_err(ClientError::Api)
    }

    /// The mock venue holds every trade and answers a span whole, so the read is always
    /// complete.
    async fn fetch_trades(
        &self,
        start: Timestamp,
        end: Timestamp,
        instruments: &[InstrumentNameExchange],
    ) -> Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx
            .send(MockExchangeRequest::fetch_trades(
                self.time_request(),
                response_tx,
                start,
                end,
                instruments.to_vec(),
            ))
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?;

        let trades = response_rx
            .await
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?
            .map_err(ClientError::Api)?;
        Ok(TradesRead::complete(trades))
    }
}

/// Answered from the venue's own ledger: an order it filled, cancelled or retired at its deadline
/// is reported, and one still open or never held is omitted. The venue rejects an order only on
/// arrival, in the response to its open request, so it never reports `OpenFailed`.
impl<FnTime> OrderStatusClient for MockExecution<FnTime>
where
    FnTime: Fn() -> Timestamp + Clone + Send + Sync,
{
    async fn fetch_ended_orders(
        &self,
        orders: &[UnindexedOrderKey],
    ) -> Result<Vec<UnindexedInactiveOrder>, UnindexedClientError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx
            .send(MockExchangeRequest::fetch_orders_ended(
                self.time_request(),
                orders.to_vec(),
                response_tx,
            ))
            .map_err(|_| {
                UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                    self.mocked_exchange,
                ))
            })?;

        response_rx.await.map_err(|_| {
            UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(
                self.mocked_exchange,
            ))
        })
    }
}

/// Answered by the simulated venue from its own ledger and the markets it holds: see
/// [`SimulatedVenue::borrow_capacity`](crate::exchange::mock::venue::SimulatedVenue::borrow_capacity)
/// for how it values the account, and when it answers `None` or an error. A venue without a
/// [`SpotMarginRegime`] lends against no instrument, so answers
/// [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid) for every one.
impl<FnTime> BorrowCapacityClient for MockExecution<FnTime>
where
    FnTime: Fn() -> Timestamp + Clone + Send + Sync,
{
    async fn fetch_borrow_capacity(
        &self,
        instrument: &InstrumentNameExchange,
        side: Side,
    ) -> Result<BorrowCapacity, UnindexedClientError> {
        request_borrow_capacity(
            &self.request_tx,
            self.mocked_exchange,
            self.time_request(),
            instrument,
            side,
        )
        .await
    }
}

/// Asks the [`MockExchange`](crate::exchange::mock::MockExchange) that reads `request_tx` how much
/// the account can borrow now for an order on `instrument` on `side`, with the request stamped
/// `time_request`.
///
/// What [`MockExecution`]'s [`BorrowCapacityClient`] implementation sends, for a caller that holds
/// the exchange's request channel without a client, such as a handle to a paper venue. The answer
/// and its errors are the same.
///
/// # Errors
/// - [`ConnectivityError::ExchangeOffline`] for `mocked_exchange` when the exchange is not running:
///   it never started, or it has stopped.
/// - [`ClientError::Api`] with the venue's own error, as
///   [`SimulatedVenue::borrow_capacity`](crate::exchange::mock::venue::SimulatedVenue::borrow_capacity)
///   says.
pub async fn request_borrow_capacity(
    request_tx: &mpsc::UnboundedSender<MockExchangeRequest>,
    mocked_exchange: ExchangeId,
    time_request: Timestamp,
    instrument: &InstrumentNameExchange,
    side: Side,
) -> Result<BorrowCapacity, UnindexedClientError> {
    let offline =
        || UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(mocked_exchange));
    let (response_tx, response_rx) = oneshot::channel();

    request_tx
        .send(MockExchangeRequest::fetch_borrow_capacity(
            time_request,
            instrument.clone(),
            side,
            response_tx,
        ))
        .map_err(|_| offline())?;

    response_rx
        .await
        .map_err(|_| offline())?
        .map_err(ClientError::Api)
}

/// Answered by the simulated venue, which honours a lapse instruction when the option expires: see
/// [`SimulatedVenue::instruct_exercise`](crate::exchange::mock::venue::SimulatedVenue::instruct_exercise)
/// for what it takes, what it refuses, and what a later trade does to an instruction. A repeat
/// of an accepted instruction is accepted again.
impl<FnTime> OptionExerciseClient for MockExecution<FnTime>
where
    FnTime: Fn() -> Timestamp + Clone + Send + Sync,
{
    async fn instruct_exercise(
        &self,
        instrument: &InstrumentNameExchange,
        instruction: ExerciseInstruction,
    ) -> Result<ExerciseAck, UnindexedClientError> {
        request_exercise_instruction(
            &self.request_tx,
            self.mocked_exchange,
            self.time_request(),
            instrument,
            instruction,
        )
        .await
    }
}

/// Sends `instruction` for the long held in the option `instrument` to the
/// [`MockExchange`](crate::exchange::mock::MockExchange) that reads `request_tx`, with the request
/// stamped `time_request`.
///
/// What [`MockExecution`]'s [`OptionExerciseClient`] implementation sends, for a caller that holds
/// the exchange's request channel without a client, such as a handle to a paper venue. The answer
/// and its errors are the same.
///
/// The venue takes the instruction once the request reaches it, whether or not this call is
/// still awaited.
///
/// # Errors
/// - [`ConnectivityError::ExchangeOffline`] for `mocked_exchange` when the exchange is not running:
///   it never started, or it has stopped.
/// - [`ClientError::Api`] with the venue's own error, as
///   [`SimulatedVenue::instruct_exercise`](crate::exchange::mock::venue::SimulatedVenue::instruct_exercise)
///   says.
pub async fn request_exercise_instruction(
    request_tx: &mpsc::UnboundedSender<MockExchangeRequest>,
    mocked_exchange: ExchangeId,
    time_request: Timestamp,
    instrument: &InstrumentNameExchange,
    instruction: ExerciseInstruction,
) -> Result<ExerciseAck, UnindexedClientError> {
    let offline =
        || UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(mocked_exchange));
    let (response_tx, response_rx) = oneshot::channel();

    request_tx
        .send(MockExchangeRequest::instruct_exercise(
            time_request,
            instrument.clone(),
            instruction,
            response_tx,
        ))
        .map_err(|_| offline())?;

    response_rx
        .await
        .map_err(|_| offline())?
        .map_err(ClientError::Api)
}

/// Asks the [`MockExchange`](crate::exchange::mock::MockExchange) that reads `request_tx` to send a
/// [`VenueCheckpoint`](crate::exchange::mock::venue::VenueCheckpoint) on its account stream, with
/// the request stamped `time_request`.
///
/// Answers with the checkpoint's id once the exchange has sent it, after every account event it
/// produced before it. Sent is not received: a consumer whose account stream ended or lagged
/// before the checkpoint reached it never sees it, and should ask again.
///
/// The exchange takes the checkpoint once the request reaches it, whether or not this call is
/// still awaited, so a dropped call can still put a checkpoint on the account stream.
///
/// # Errors
/// [`ConnectivityError::ExchangeOffline`] for `mocked_exchange` when the exchange is not running:
/// it never started, or it has stopped.
pub async fn request_checkpoint(
    request_tx: &mpsc::UnboundedSender<MockExchangeRequest>,
    mocked_exchange: ExchangeId,
    time_request: Timestamp,
) -> Result<u64, UnindexedClientError> {
    let offline =
        || UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(mocked_exchange));
    let (response_tx, response_rx) = oneshot::channel();
    request_tx
        .send(MockExchangeRequest::checkpoint(time_request, response_tx))
        .map_err(|_| offline())?;
    response_rx.await.map_err(|_| offline())
}

/// Asks the [`MockExchange`](crate::exchange::mock::MockExchange) that reads `request_tx` to apply
/// `action`, with the request stamped `time_request`.
///
/// The exchange applies it when the request reaches it, as
/// [`SimulatedVenue::apply_corporate_action`](crate::exchange::mock::venue::SimulatedVenue::apply_corporate_action)
/// says, sends it and what it caused on its account stream, and answers with what it did. It
/// applies it whether or not this call is still awaited. `on_applied` is called as it applies it:
/// see [`OnApplied`].
///
/// # Errors
/// [`ConnectivityError::ExchangeOffline`] for `mocked_exchange` when the exchange is not running:
/// it never started, or it has stopped.
pub async fn request_corporate_action(
    request_tx: &mpsc::UnboundedSender<MockExchangeRequest>,
    mocked_exchange: ExchangeId,
    time_request: Timestamp,
    action: VenueCorporateAction<InstrumentNameExchange>,
    on_applied: Option<OnApplied>,
) -> Result<CorporateActionResponse, UnindexedClientError> {
    let offline =
        || UnindexedClientError::Connectivity(ConnectivityError::ExchangeOffline(mocked_exchange));
    let (response_tx, response_rx) = oneshot::channel();
    request_tx
        .send(MockExchangeRequest::corporate_action(
            time_request,
            response_tx,
            action,
            on_applied,
        ))
        .map_err(|_| offline())?;
    response_rx.await.map_err(|_| offline())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::{AccountEventKind, balance::Balance, expiry::ExpiryAnchor};
    use jiff::SignedDuration;
    use rust_decimal::Decimal;
    use rustrade_integration::collection::snapshot::Snapshot;

    #[test]
    fn a_split_config_takes_its_reverse_action_below_a_ratio_of_one_and_its_forward_one_otherwise()
    {
        let config = SplitConfig::CANCEL.with_forward(SplitAction::Adjust);
        assert_eq!(config.action(Decimal::new(5, 1)), SplitAction::Cancel);
        assert_eq!(config.action(Decimal::ONE), SplitAction::Adjust);
        assert_eq!(config.action(Decimal::TWO), SplitAction::Adjust);
        assert_eq!(
            SplitConfig::ADJUST_FORWARD.with_reverse(SplitAction::Adjust),
            SplitConfig {
                forward: SplitAction::Adjust,
                reverse: SplitAction::Adjust,
            }
        );
        assert_eq!(SplitConfig::default(), SplitConfig::CANCEL);
    }

    #[test]
    fn a_stored_config_without_a_split_rule_cancels_and_a_partial_rule_takes_cancel_for_the_rest() {
        let config = MockExecutionConfig::new(
            ExchangeId::Simulated,
            UnindexedAccountSnapshot {
                exchange: ExchangeId::Simulated,
                balances: vec![],
                instruments: vec![],
            },
            VenueLatency::ZERO,
        );
        let mut json = serde_json::to_value(&config).unwrap();
        json.as_object_mut().unwrap().remove("split");
        let read: MockExecutionConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(read.split, SplitConfig::CANCEL);

        json["split"] = serde_json::json!({ "forward": "adjust" });
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(read.split, SplitConfig::ADJUST_FORWARD);
    }

    #[test]
    fn a_stored_config_without_a_halt_policy_holds() {
        let config = MockExecutionConfig::new(
            ExchangeId::Simulated,
            UnindexedAccountSnapshot {
                exchange: ExchangeId::Simulated,
                balances: vec![],
                instruments: vec![],
            },
            VenueLatency::ZERO,
        )
        .with_halt_policy(HaltPolicy::Reject);
        let mut json = serde_json::to_value(&config).unwrap();
        assert_eq!(json["halt_policy"], serde_json::json!("Reject"));
        json.as_object_mut().unwrap().remove("halt_policy");
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(read.halt_policy, HaltPolicy::Hold);
    }

    #[test]
    fn a_stored_config_without_an_immediate_remainder_cancels() {
        let config = MockExecutionConfig::new(
            ExchangeId::Simulated,
            UnindexedAccountSnapshot {
                exchange: ExchangeId::Simulated,
                balances: vec![],
                instruments: vec![],
            },
            VenueLatency::ZERO,
        );
        assert_eq!(config.immediate_remainder, ImmediateRemainder::Cancelled);

        let config = config.with_immediate_remainder(ImmediateRemainder::Expired);
        let mut json = serde_json::to_value(&config).unwrap();
        assert_eq!(json["immediate_remainder"], serde_json::json!("Expired"));
        let read: MockExecutionConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(read.immediate_remainder, ImmediateRemainder::Expired);

        json.as_object_mut().unwrap().remove("immediate_remainder");
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(read.immediate_remainder, ImmediateRemainder::Cancelled);

        let config = config.with_immediate_remainder(ImmediateRemainder::RefusedWhenUnfilled);
        let json = serde_json::to_value(&config).unwrap();
        assert_eq!(
            json["immediate_remainder"],
            serde_json::json!("RefusedWhenUnfilled")
        );
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(
            read.immediate_remainder,
            ImmediateRemainder::RefusedWhenUnfilled
        );
    }

    #[test]
    fn a_stored_config_without_a_post_only_crossing_refuses() {
        let config = MockExecutionConfig::new(
            ExchangeId::Simulated,
            UnindexedAccountSnapshot {
                exchange: ExchangeId::Simulated,
                balances: vec![],
                instruments: vec![],
            },
            VenueLatency::ZERO,
        );
        assert_eq!(config.post_only_crossing, PostOnlyCrossing::Refused);

        let config = config.with_post_only_crossing(PostOnlyCrossing::Cancelled);
        let mut json = serde_json::to_value(&config).unwrap();
        assert_eq!(json["post_only_crossing"], serde_json::json!("Cancelled"));
        let read: MockExecutionConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(read.post_only_crossing, PostOnlyCrossing::Cancelled);

        json.as_object_mut().unwrap().remove("post_only_crossing");
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(read.post_only_crossing, PostOnlyCrossing::Refused);
    }

    #[test]
    fn a_stored_config_without_a_venue_options_policy_refuses() {
        let config = MockExecutionConfig::new(
            ExchangeId::Simulated,
            UnindexedAccountSnapshot {
                exchange: ExchangeId::Simulated,
                balances: vec![],
                instruments: vec![],
            },
            VenueLatency::ZERO,
        );
        assert_eq!(config.venue_order_options, VenueOptionsPolicy::Refused);

        let config = config.with_venue_order_options(VenueOptionsPolicy::FilledAsBase);
        let mut json = serde_json::to_value(&config).unwrap();
        assert_eq!(
            json["venue_order_options"],
            serde_json::json!("FilledAsBase")
        );
        let read: MockExecutionConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(read.venue_order_options, VenueOptionsPolicy::FilledAsBase);

        json.as_object_mut().unwrap().remove("venue_order_options");
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(read.venue_order_options, VenueOptionsPolicy::Refused);
    }

    #[test]
    fn a_stored_config_without_a_resting_fill_trades_through() {
        let config = MockExecutionConfig::new(
            ExchangeId::Simulated,
            UnindexedAccountSnapshot {
                exchange: ExchangeId::Simulated,
                balances: vec![],
                instruments: vec![],
            },
            VenueLatency::ZERO,
        );
        assert_eq!(config.resting_fill, RestingFill::TradeThrough);

        let config = config.with_resting_fill(RestingFill::Touch);
        let mut json = serde_json::to_value(&config).unwrap();
        assert_eq!(json["resting_fill"], serde_json::json!("Touch"));
        let read: MockExecutionConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(read.resting_fill, RestingFill::Touch);

        json.as_object_mut().unwrap().remove("resting_fill");
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(read.resting_fill, RestingFill::TradeThrough);
    }

    #[test]
    fn an_amend_config_declares_what_it_allows_and_never_a_trigger() {
        let full = AmendConfig::FULL.support();
        assert_eq!(
            full,
            AmendSupport::NONE
                .with_price(AmendAllowed::Any)
                .with_quantity(AmendAllowed::Any)
                .with_multi_field(true)
                .with_keeps_id(true)
                .with_priority(AmendPriority::KeptOnQuantityDecrease)
        );

        let narrow = AmendConfig::NONE
            .with_quantity(AmendAllowed::DecreaseOnly)
            .with_reassign_id(true)
            .support();
        assert_eq!(narrow.price, AmendAllowed::Unsupported);
        assert_eq!(narrow.quantity, AmendAllowed::DecreaseOnly);
        assert_eq!(narrow.trigger_price, AmendAllowed::Unsupported);
        assert!(!narrow.multi_field);
        assert!(!narrow.keeps_id);
        assert!(AmendConfig::NONE.support().is_none());
        assert_eq!(AmendConfig::default(), AmendConfig::FULL);
    }

    #[test]
    fn time_in_force_rules_narrow_only_the_kinds_they_name() {
        let rules = TimeInForceRules::new().with_accepted(
            InstrumentKindDiscriminant::Option,
            &[
                TimeInForceKind::GoodUntilEndOfDay,
                TimeInForceKind::GoodUntilCancelled,
            ],
        );
        let option = InstrumentKindDiscriminant::Option;
        assert!(rules.accepts(option, TimeInForce::GoodUntilEndOfDay));
        assert!(rules.accepts(option, TimeInForce::GoodUntilCancelled { post_only: false }));
        assert!(!rules.accepts(option, TimeInForce::GoodUntilCancelled { post_only: true }));
        assert!(!rules.accepts(option, TimeInForce::ImmediateOrCancel));
        assert!(rules.accepts(
            InstrumentKindDiscriminant::Spot,
            TimeInForce::ImmediateOrCancel
        ));
        assert!(TimeInForceRules::new().accepts(option, TimeInForce::FillOrKill));
        assert!(!rules.is_empty());

        let json = serde_json::to_value(&rules).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"option": ["GoodUntilCancelled", "GoodUntilEndOfDay"]})
        );
        assert_eq!(
            serde_json::from_value::<TimeInForceRules>(json).unwrap(),
            rules
        );
    }

    fn empty_snapshot() -> UnindexedAccountSnapshot {
        UnindexedAccountSnapshot {
            exchange: ExchangeId::Mock,
            balances: Vec::new(),
            instruments: Vec::new(),
        }
    }

    #[test]
    fn a_new_config_holds_the_defaults_a_stored_config_reads_with() {
        let built = MockExecutionConfig::new(
            ExchangeId::Mock,
            empty_snapshot(),
            VenueLatency::new(Duration::from_millis(30), Duration::from_millis(10)),
        );
        let read: MockExecutionConfig = serde_json::from_value(serde_json::json!({
            "mocked_exchange": serde_json::to_value(ExchangeId::Mock).unwrap(),
            "initial_state": serde_json::to_value(empty_snapshot()).unwrap(),
            "latency": {"to_venue": "PT0.03S", "from_venue": "10ms"},
        }))
        .unwrap();
        assert_eq!(built, read);

        let missing_latency = serde_json::json!({
            "mocked_exchange": serde_json::to_value(ExchangeId::Mock).unwrap(),
            "initial_state": serde_json::to_value(empty_snapshot()).unwrap(),
        });
        assert!(
            serde_json::from_value::<MockExecutionConfig>(missing_latency).is_err(),
            "a stored config must state its latency"
        );

        let round_trip_in_milliseconds = serde_json::json!({
            "mocked_exchange": serde_json::to_value(ExchangeId::Mock).unwrap(),
            "initial_state": serde_json::to_value(empty_snapshot()).unwrap(),
            "latency_ms": 40,
        });
        assert!(
            serde_json::from_value::<MockExecutionConfig>(round_trip_in_milliseconds).is_err(),
            "a config stored with the old round trip must not load with some latency in its place"
        );
    }

    #[test]
    fn venue_latency_writes_iso_durations_and_reads_both_forms() {
        let latency = VenueLatency::new(Duration::from_millis(20), Duration::from_micros(1500));
        let json = serde_json::to_value(latency).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"to_venue": "PT0.02S", "from_venue": "PT0.0015S"})
        );
        assert_eq!(
            serde_json::from_value::<VenueLatency>(json).unwrap(),
            latency
        );
        assert_eq!(
            serde_json::from_value::<VenueLatency>(
                serde_json::json!({"to_venue": "20ms", "from_venue": "1.5ms"})
            )
            .unwrap(),
            latency
        );
    }

    #[test]
    fn venue_latency_refuses_a_negative_leg() {
        let negative = serde_json::json!({"to_venue": "-PT0.02S", "from_venue": "PT0.02S"});
        assert!(serde_json::from_value::<VenueLatency>(negative).is_err());
    }

    #[test]
    fn a_round_trip_splits_evenly_and_keeps_its_odd_nanosecond() {
        let even = VenueLatency::round_trip(Duration::from_millis(40));
        assert_eq!(even.to_venue, Duration::from_millis(20));
        assert_eq!(even.from_venue, Duration::from_millis(20));

        // 1 ms was a zero round trip when each leg was a whole number of milliseconds.
        let one_ms = VenueLatency::round_trip(Duration::from_millis(1));
        assert_eq!(one_ms.to_venue, Duration::from_micros(500));
        assert_eq!(one_ms.from_venue, Duration::from_micros(500));

        let odd = VenueLatency::round_trip(Duration::from_nanos(3));
        assert_eq!(odd.to_venue, Duration::from_nanos(1));
        assert_eq!(odd.from_venue, Duration::from_nanos(2));
        assert_eq!(odd.total(), Duration::from_nanos(3));
    }

    #[test]
    fn total_adds_the_legs_and_saturates() {
        assert_eq!(
            VenueLatency::new(Duration::from_millis(30), Duration::from_millis(5)).total(),
            Duration::from_millis(35)
        );
        assert_eq!(
            VenueLatency::new(Duration::MAX, Duration::from_nanos(1)).total(),
            Duration::MAX
        );
        assert_eq!(VenueLatency::ZERO.total(), Duration::ZERO);
    }

    #[test]
    fn each_setter_sets_its_own_setting() {
        use crate::{
            fee::PercentageFeeModel,
            fill::{BidAskFillModel, NextBarPrice},
            margin::MarginEffect,
        };
        use jiff::civil::Time;
        use rust_decimal_macros::dec;
        use std::time::Duration;

        let fee_model = FeeModelConfig::Percentage(PercentageFeeModel::new(dec!(0.001)));
        let option_fee = FeeModelConfig::Percentage(PercentageFeeModel::new(dec!(0.002)));
        let fee_model_overrides =
            FeeModelOverrides::new().with_kind(InstrumentKindDiscriminant::Option, option_fee);
        let slippage = SlippageConfig::uniform(dec!(0.0001), dec!(0.0002), 7).unwrap();
        let stale_market = StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(5),
        };
        let spot_margin = crate::margin::SpotMarginConfig::new(
            AssetNameExchange::new("usdt"),
            dec!(3),
            MarginEffect::Borrow,
        )
        .unwrap();
        let fee_asset = FeeAssetConfig::new(AssetNameExchange::new("bnb"), dec!(0.25)).unwrap();
        let time_in_force = TimeInForceRules::new().with_accepted(
            InstrumentKindDiscriminant::Option,
            &[TimeInForceKind::GoodUntilEndOfDay],
        );
        let sessions = SessionConfig::new(SessionCalendarConfig::Daily(
            DailySession::new(
                Time::new(9, 30, 0, 0).unwrap(),
                Time::new(16, 0, 0, 0).unwrap(),
                rustrade_instrument::zone::new_york().clone(),
            )
            .unwrap(),
        ))
        .with_when_closed(ClosedSessionPolicy::Hold);
        let session_overrides = SessionOverrides::new().with_kind(
            InstrumentKindDiscriminant::Option,
            SessionConfig::new(SessionCalendarConfig::Daily(
                DailySession::new(
                    Time::new(9, 30, 0, 0).unwrap(),
                    Time::new(16, 15, 0, 0).unwrap(),
                    rustrade_instrument::zone::new_york().clone(),
                )
                .unwrap(),
            ))
            .with_when_closed(ClosedSessionPolicy::HoldLimits),
        );
        let expiry_sell_out =
            ExpirySellOut::new(ExpiryAnchor::BeforeClose(Duration::from_secs(3600)));
        let expiry_day_cutoff =
            ExpiryDayCutoff::new(ExpiryAnchor::BeforeClose(Duration::from_secs(2700)));
        let lapse_deadline =
            LapseDeadline::new(ExpiryAnchor::BeforeClose(Duration::from_secs(3600)));

        let config = MockExecutionConfig::new(
            ExchangeId::Mock,
            empty_snapshot(),
            VenueLatency::round_trip(Duration::from_millis(40)),
        )
        .with_fee_model(fee_model.clone())
        .with_fill_model(SimFillConfig::BidAsk(BidAskFillModel))
        .with_spot_fee_asset(SpotFeeAsset::Received)
        .with_slippage(slippage)
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open))
        .with_next_bar_grace(Duration::from_millis(250))
        .with_stale_market(stale_market)
        .with_halt_policy(HaltPolicy::Reject)
        .with_immediate_remainder(ImmediateRemainder::Expired)
        .with_post_only_crossing(PostOnlyCrossing::Cancelled)
        .with_spot_margin(spot_margin.clone())
        .with_fee_asset(fee_asset.clone())
        .with_long_option_expiry(LongOptionExpiry::Lapse)
        .with_short_put_collateral(ShortPutCollateral::StrikeLessPremium)
        .with_amend(AmendConfig::NONE)
        .with_time_in_force(time_in_force.clone())
        .with_sessions(sessions.clone())
        .with_session_overrides(session_overrides.clone())
        .with_fee_model_overrides(fee_model_overrides.clone())
        .with_expiry_sell_out(expiry_sell_out)
        .with_expiry_day_cutoff(expiry_day_cutoff)
        .with_lapse_deadline(lapse_deadline);

        assert_eq!(config.mocked_exchange, ExchangeId::Mock);
        assert_eq!(config.initial_state, empty_snapshot());
        assert_eq!(
            config.latency,
            VenueLatency::round_trip(Duration::from_millis(40))
        );
        assert_eq!(config.fee_model, fee_model);
        assert_eq!(config.fill_model, SimFillConfig::BidAsk(BidAskFillModel));
        assert_eq!(config.spot_fee_asset, SpotFeeAsset::Received);
        assert_eq!(config.slippage, slippage);
        assert_eq!(
            (config.market_order_timing, config.next_bar_grace),
            (
                MarketOrderTiming::NextBar(NextBarPrice::Open),
                Some(Duration::from_millis(250))
            )
        );
        assert_eq!(config.stale_market, stale_market);
        assert_eq!(config.halt_policy, HaltPolicy::Reject);
        assert_eq!(config.immediate_remainder, ImmediateRemainder::Expired);
        assert_eq!(config.post_only_crossing, PostOnlyCrossing::Cancelled);
        assert_eq!(config.spot_margin, Some(spot_margin.into()));
        assert_eq!(config.fee_asset, Some(fee_asset));
        assert_eq!(config.long_option_expiry, LongOptionExpiry::Lapse);
        assert_eq!(
            config.short_put_collateral,
            ShortPutCollateral::StrikeLessPremium
        );
        assert_eq!(config.amend, AmendConfig::NONE);
        assert_eq!(config.time_in_force, time_in_force);
        assert_eq!(config.sessions, Some(sessions));
        assert_eq!(config.session_overrides, session_overrides);
        assert_eq!(config.expiry_sell_out, Some(expiry_sell_out));
        assert_eq!(config.expiry_day_cutoff, Some(expiry_day_cutoff));
        assert_eq!(config.lapse_deadline, Some(lapse_deadline));
        assert_eq!(config.fee_model_overrides, fee_model_overrides);
    }

    #[test]
    fn an_amend_config_missing_from_a_serialized_config_is_full() {
        let config = MockExecutionConfig::new(
            ExchangeId::Mock,
            UnindexedAccountSnapshot {
                exchange: ExchangeId::Mock,
                balances: Vec::new(),
                instruments: Vec::new(),
            },
            VenueLatency::ZERO,
        )
        .with_amend(AmendConfig::NONE);
        let mut json = serde_json::to_value(&config).unwrap();
        assert!(
            json.get("time_in_force").is_none(),
            "no rules are left out of a written config"
        );
        json.as_object_mut().unwrap().remove("amend");
        let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
        assert_eq!(read.amend, AmendConfig::FULL);
        assert!(read.time_in_force.is_empty());

        let partial: AmendConfig = serde_json::from_str(r#"{"reassign_id": true}"#).unwrap();
        assert_eq!(partial, AmendConfig::FULL.with_reassign_id(true));
    }

    #[test]
    fn sessions_round_trip_and_read_from_their_former_names() {
        use jiff::civil::Time;

        let hours = SessionCalendarConfig::Daily(
            DailySession::new(
                Time::new(9, 30, 0, 0).unwrap(),
                Time::new(16, 0, 0, 0).unwrap(),
                rustrade_instrument::zone::new_york().clone(),
            )
            .unwrap(),
        );
        let config =
            MockExecutionConfig::new(ExchangeId::Mock, empty_snapshot(), VenueLatency::ZERO)
                .with_sessions(
                    SessionConfig::new(hours.clone()).with_when_closed(ClosedSessionPolicy::Hold),
                )
                .with_session_overrides(SessionOverrides::new().with_kind(
                    InstrumentKindDiscriminant::Spot,
                    SessionConfig::new(SessionCalendarConfig::Continuous),
                ));

        let json = serde_json::to_value(&config).unwrap();
        assert_eq!(json["sessions"]["when_closed"], "hold");
        assert!(json["sessions"].get("daily").is_some(), "{json}");
        let read: MockExecutionConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(read, config);

        // A configuration written before sessions had a policy, under the former names, reads as
        // trading at every hour.
        let mut old = json;
        let object = old.as_object_mut().unwrap();
        let mut sessions = object.remove("sessions").unwrap();
        sessions.as_object_mut().unwrap().remove("when_closed");
        object.insert("session_close".to_owned(), sessions);
        let overrides = object.remove("session_overrides").unwrap();
        object.insert("session_close_overrides".to_owned(), overrides);
        let read: MockExecutionConfig = serde_json::from_value(old).unwrap();
        assert_eq!(read.sessions, Some(SessionConfig::new(hours)));
        assert_eq!(read.session_overrides, config.session_overrides);
    }

    fn filler_event() -> UnindexedAccountEvent {
        // Content is irrelevant — these events are overwritten by the lag before they can be
        // delivered; they exist only to overflow the broadcast buffer.
        UnindexedAccountEvent::new(
            ExchangeId::Mock,
            AccountEventKind::BalanceSnapshot(Snapshot::new(AssetBalance {
                asset: AssetNameExchange::new("btc"),
                balance: Balance::new(Decimal::ONE, Decimal::ONE),
                time_exchange: Timestamp::now(),
            })),
        )
    }

    /// `fetch_trades` asks the mock exchange for its span and the requested instruments, and
    /// answers with what the venue read, whole.
    #[tokio::test]
    async fn fetch_trades_reads_the_span_for_the_requested_instruments() {
        use crate::{
            order::id::{OrderId, StrategyId},
            trade::{AssetFees, Trade, TradeId},
        };
        use rustrade_instrument::Side;

        let (_event_tx, event_rx) = broadcast::channel::<UnindexedAccountEvent>(1);
        let (request_tx, mut request_rx) = mpsc::unbounded_channel();
        let client = MockExecution::new(
            ExchangeId::Mock,
            Timestamp::now,
            request_tx,
            event_rx,
            AmendSupport::NONE,
        );
        let start = Timestamp::now() - SignedDuration::from_hours(1);
        let end = Timestamp::now();

        let trade = move |instrument: &str| {
            Trade::new(
                TradeId::new(instrument),
                OrderId::new("order"),
                InstrumentNameExchange::new(instrument),
                StrategyId::unknown(),
                start,
                Side::Buy,
                Decimal::ONE,
                Decimal::ONE,
                None,
                AssetFees::new(AssetNameExchange::new("usdt"), Decimal::ZERO, None),
            )
        };
        let exchange = tokio::spawn(async move {
            let request = request_rx.recv().await.expect("a request");
            let crate::exchange::mock::request::MockExchangeRequestKind::FetchTrades {
                response_tx,
                start: asked_start,
                end: asked_end,
                instruments,
            } = request.kind
            else {
                panic!("expected FetchTrades, got {:?}", request.kind);
            };
            assert_eq!((asked_start, asked_end), (start, end));
            assert_eq!(instruments, [InstrumentNameExchange::new("eth_usdt")]);
            response_tx
                .send(Ok(vec![trade("eth_usdt")]))
                .expect("the client awaits the answer");
        });

        let read = client
            .fetch_trades(start, end, &[InstrumentNameExchange::new("eth_usdt")])
            .await
            .unwrap();
        exchange.await.unwrap();
        assert_eq!(read, TradesRead::complete(vec![trade("eth_usdt")]));
    }

    /// The client sends the assets and instruments it was asked for in its snapshot request, for
    /// the venue to filter the balances and the instruments by.
    #[tokio::test]
    async fn account_snapshot_asks_the_venue_for_the_requested_assets_and_instruments() {
        let (request_tx, mut request_rx) = mpsc::unbounded_channel::<MockExchangeRequest>();
        let (_event_tx, event_rx) = broadcast::channel::<UnindexedAccountEvent>(1);
        let client = MockExecution::new(
            ExchangeId::Mock,
            Timestamp::now,
            request_tx,
            event_rx,
            AmendSupport::NONE,
        );
        let exchange = tokio::spawn(async move {
            let request = request_rx.recv().await.expect("a request");
            let crate::exchange::mock::request::MockExchangeRequestKind::FetchAccountSnapshot {
                assets,
                instruments,
                response_tx,
            } = request.kind
            else {
                panic!("expected FetchAccountSnapshot, got {:?}", request.kind);
            };
            response_tx
                .send(Ok(empty_snapshot()))
                .expect("the caller awaits the answer");
            (assets, instruments)
        });

        let assets = [AssetNameExchange::new("usdt")];
        let instruments = [InstrumentNameExchange::new("BTCUSDT")];
        client
            .account_snapshot(&assets, &instruments)
            .await
            .unwrap();

        assert_eq!(
            exchange.await.unwrap(),
            (assets.to_vec(), instruments.to_vec())
        );
    }

    /// Each read naming instruments returns the venue's refusal of one as the client's
    /// `ClientError::Api`, unchanged.
    #[tokio::test]
    async fn a_read_returns_the_venue_s_refusal_of_an_instrument() {
        use crate::{error::ApiError, exchange::mock::request::MockExchangeRequestKind};

        let (request_tx, mut request_rx) = mpsc::unbounded_channel::<MockExchangeRequest>();
        let (_event_tx, event_rx) = broadcast::channel::<UnindexedAccountEvent>(1);
        let client = MockExecution::new(
            ExchangeId::Mock,
            Timestamp::now,
            request_tx,
            event_rx,
            AmendSupport::NONE,
        );
        let unknown = InstrumentNameExchange::new("ETHUSDT");
        let refusal = {
            let unknown = unknown.clone();
            move || ApiError::InstrumentInvalid(unknown.clone(), "unknown".to_string())
        };
        let exchange = tokio::spawn({
            let refusal = refusal.clone();
            async move {
                for _ in 0..3 {
                    let request = request_rx.recv().await.expect("a request");
                    let sent = match request.kind {
                        MockExchangeRequestKind::FetchAccountSnapshot { response_tx, .. } => {
                            response_tx.send(Err(refusal())).is_ok()
                        }
                        MockExchangeRequestKind::FetchOrdersOpen { response_tx, .. } => {
                            response_tx.send(Err(refusal())).is_ok()
                        }
                        MockExchangeRequestKind::FetchTrades { response_tx, .. } => {
                            response_tx.send(Err(refusal())).is_ok()
                        }
                        other => panic!("expected a read, got {other:?}"),
                    };
                    assert!(sent, "the client awaits the answer");
                }
            }
        });

        let instruments = std::slice::from_ref(&unknown);
        assert_eq!(
            client.account_snapshot(&[], instruments).await.unwrap_err(),
            ClientError::Api(refusal())
        );
        assert_eq!(
            client.fetch_open_orders(instruments).await.unwrap_err(),
            ClientError::Api(refusal())
        );
        assert_eq!(
            client
                .fetch_trades(Timestamp::now(), Timestamp::now(), instruments)
                .await
                .unwrap_err(),
            ClientError::Api(refusal())
        );
        exchange.await.unwrap();
    }

    /// `request_checkpoint` asks the mock exchange for a checkpoint and answers with the id the
    /// exchange gave it, or that the exchange is offline once it has stopped.
    #[tokio::test]
    async fn request_checkpoint_answers_with_the_exchange_s_id() {
        let (request_tx, mut request_rx) = mpsc::unbounded_channel::<MockExchangeRequest>();
        let exchange = tokio::spawn(async move {
            let request = request_rx.recv().await.expect("a request");
            let crate::exchange::mock::request::MockExchangeRequestKind::Checkpoint { response_tx } =
                request.kind
            else {
                panic!("expected Checkpoint, got {:?}", request.kind);
            };
            response_tx.send(7).expect("the caller awaits the answer");
        });

        let id = request_checkpoint(&request_tx, ExchangeId::Mock, Timestamp::now()).await;
        // Checked before joining the exchange's task, which waits for a request until one comes.
        assert_eq!(id.unwrap(), 7);
        exchange.await.unwrap();

        // The exchange's task has ended and dropped its receiver.
        assert!(matches!(
            request_checkpoint(&request_tx, ExchangeId::Mock, Timestamp::now()).await,
            Err(UnindexedClientError::Connectivity(
                ConnectivityError::ExchangeOffline(ExchangeId::Mock)
            ))
        ));
    }

    /// Broadcast lag is a terminal stream death: the account stream must deliver an in-band
    /// `StreamTerminated(Error)` (not a silent EOF) and then end.
    #[tokio::test]
    async fn account_stream_emits_stream_terminated_on_broadcast_lag() {
        // Capacity 1 so a burst of sends with no reader immediately overflows → lag.
        let (event_tx, event_rx) = broadcast::channel::<UnindexedAccountEvent>(1);
        let (request_tx, _request_rx) = mpsc::unbounded_channel();
        // `MockExecution` derives `Constructor`, so its inherent `new` takes the four fields
        // directly (the `ExecutionClient::new(config)` trait method is shadowed here).
        let client = MockExecution::new(
            ExchangeId::Mock,
            Timestamp::now,
            request_tx,
            event_rx,
            AmendSupport::NONE,
        );

        let mut stream = client.account_stream(&[], &[]).await.unwrap();

        // Overflow the buffer before the stream's receiver reads anything → force a lag.
        for _ in 0..3 {
            event_tx.send(filler_event()).unwrap();
        }

        // The lag is surfaced in-band as the terminal event...
        let event = stream.next().await.expect("expected a terminal event");
        assert!(
            matches!(
                event.kind,
                AccountEventKind::StreamTerminated(StreamTerminationReason::Error(_))
            ),
            "expected StreamTerminated(Error) on broadcast lag, got {:?}",
            event.kind
        );
        assert_eq!(event.exchange, ExchangeId::Mock);

        // ...after which the stream ends.
        assert!(
            stream.next().await.is_none(),
            "stream must end after the terminal event"
        );
    }

    /// A terminal event the venue sends itself, as a market-driven one does when its market feed
    /// lags, ends the stream on the next poll, without waiting for an event a quiet venue may
    /// never send.
    #[tokio::test]
    async fn account_stream_ends_right_after_a_terminal_event_from_the_venue() {
        let (event_tx, event_rx) = broadcast::channel::<UnindexedAccountEvent>(16);
        let (request_tx, _request_rx) = mpsc::unbounded_channel();
        let client = MockExecution::new(
            ExchangeId::Mock,
            Timestamp::now,
            request_tx,
            event_rx,
            AmendSupport::NONE,
        );
        let mut stream = client.account_stream(&[], &[]).await.unwrap();

        event_tx.send(filler_event()).unwrap();
        event_tx
            .send(UnindexedAccountEvent::stream_terminated(
                ExchangeId::Mock,
                StreamTerminationReason::Error("market feed lagged".to_string()),
            ))
            .unwrap();

        assert!(matches!(
            stream.next().await.map(|event| event.kind),
            Some(AccountEventKind::BalanceSnapshot(_))
        ));
        assert!(matches!(
            stream.next().await.map(|event| event.kind),
            Some(AccountEventKind::StreamTerminated(_))
        ));
        assert_eq!(
            futures::FutureExt::now_or_never(stream.next()),
            Some(None),
            "the stream must end on the poll after its terminal event, with the sender still open"
        );
        assert_eq!(
            futures::FutureExt::now_or_never(stream.next()),
            Some(None),
            "and stay ended however often it is polled"
        );
        drop(event_tx);
    }
}
