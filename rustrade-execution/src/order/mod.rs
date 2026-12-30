use crate::order::{
    id::StrategyId,
    request::{OrderRequestCancel, OrderRequestOpen, RequestCancel, RequestOpen},
    state::UnindexedOrderState,
};
use derive_more::{Constructor, Display};
use id::ClientOrderId;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::{InstrumentIndex, name::InstrumentNameExchange},
};
use serde::{Deserialize, Serialize};
use state::{
    ActiveOrderState, AmendInFlight, Cancelled, Expired, InactiveOrderState, Open, OpenInFlight,
    OrderState,
};

/// `Order` related identifiers.
pub mod id;

/// `Order` states.
///
/// eg/ `OpenInFlight`, `Open`, `Rejected`, `Expired`, etc.
pub mod state;

/// Order open and cancel request types.
///
/// ie/ `OrderRequestOpen` & `OrderRequestCancel`.
pub mod request;

/// Bracket order types for the [`BracketOrderClient`](crate::client::BracketOrderClient) trait.
pub mod bracket;

/// Amending a working order in place: [`AmendPatch`](amend::AmendPatch),
/// [`AmendSupport`](amend::AmendSupport) and [`Amended`](amend::Amended).
pub mod amend;

/// An order as a venue reported it, with which of its terms the report states:
/// [`OrderReport`](report::OrderReport) and [`ReportedTerms`](report::ReportedTerms).
pub mod report;

/// The deadline of an order sent with
/// [`RequestOpen::cancel_after`](request::RequestOpen::cancel_after):
/// [`OrderDeadline`](deadline::OrderDeadline).
pub mod deadline;

/// Order options that one venue alone takes, set on
/// [`RequestOpen::venue_options`](request::RequestOpen::venue_options):
/// [`VenueOrderOptions`](venue_options::VenueOrderOptions).
pub mod venue_options;

/// Convenient type alias for an [`Order`] keyed with [`ExchangeId`] and [`InstrumentNameExchange`].
pub type UnindexedOrder = Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState>;

/// Convenient type alias for an [`OrderKey`] keyed with [`ExchangeId`]
/// and [`InstrumentNameExchange`].
pub type UnindexedOrderKey = OrderKey<ExchangeId, InstrumentNameExchange>;

/// Convenient type alias for an [`Order`] that has ended, keyed with [`ExchangeId`] and
/// [`InstrumentNameExchange`].
pub type UnindexedInactiveOrder =
    Order<ExchangeId, InstrumentNameExchange, state::UnindexedInactiveOrderState>;

/// Convenient type alias for an [`OrderSnapshot`] keyed with [`ExchangeId`], [`AssetNameExchange`],
/// and [`InstrumentNameExchange`].
pub type UnindexedOrderSnapshot = Order<
    ExchangeId,
    InstrumentNameExchange,
    OrderState<AssetNameExchange, InstrumentNameExchange>,
>;

/// Convenient type alias for an [`Order`] [`OrderState`] snapshot.
pub type OrderSnapshot<
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> = Order<ExchangeKey, InstrumentKey, OrderState<AssetKey, InstrumentKey>>;

#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]

pub struct OrderEvent<State, ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex> {
    pub key: OrderKey<ExchangeKey, InstrumentKey>,
    pub state: State,
}

#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct OrderKey<ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex> {
    pub exchange: ExchangeKey,
    pub instrument: InstrumentKey,
    pub strategy: StrategyId,
    pub cid: ClientOrderId,
}

impl<ExchangeKey, InstrumentKey> OrderKey<ExchangeKey, &InstrumentKey>
where
    InstrumentKey: Clone,
{
    /// Clones the borrowed instrument key, producing a key that outlives what it was read from.
    ///
    /// An index that maps an [`InstrumentIndex`] back to an exchange-native name hands out a
    /// borrow of the name it owns. Anything that stores the key, sends it to another task, or
    /// hands it to a venue needs it owned, and every such site would otherwise write out this
    /// same four-field rebuild.
    pub fn into_owned_instrument(self) -> OrderKey<ExchangeKey, InstrumentKey> {
        let Self {
            exchange,
            instrument,
            strategy,
            cid,
        } = self;

        OrderKey {
            exchange,
            instrument: instrument.clone(),
            strategy,
            cid,
        }
    }
}

impl<State, ExchangeKey, InstrumentKey> OrderEvent<State, ExchangeKey, &InstrumentKey>
where
    InstrumentKey: Clone,
{
    /// Clones the borrowed instrument key, producing an event that outlives what it was read from.
    ///
    /// See [`OrderKey::into_owned_instrument`]; the state travels untouched.
    pub fn into_owned_instrument(self) -> OrderEvent<State, ExchangeKey, InstrumentKey> {
        let Self { key, state } = self;

        OrderEvent {
            key: key.into_owned_instrument(),
            state,
        }
    }
}

#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct Order<ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex, State = OrderState> {
    pub key: OrderKey<ExchangeKey, InstrumentKey>,
    pub side: Side,
    /// Limit price for the order. `None` for Market/Stop/TrailingStop orders, and for a
    /// TrailingStopLimit, whose limit follows its stop; the fixed limit of a
    /// TrailingStopFixedLimit.
    pub price: Option<Decimal>,
    pub quantity: Decimal,
    pub kind: OrderKind,
    pub time_in_force: TimeInForce,
    pub state: State,
}

impl<ExchangeKey, InstrumentKey, State> Order<ExchangeKey, InstrumentKey, State> {
    /// This order with its state replaced by `f` of it, every other field unchanged.
    pub fn map_state<NewState>(
        self,
        f: impl FnOnce(State) -> NewState,
    ) -> Order<ExchangeKey, InstrumentKey, NewState> {
        let Order {
            key,
            side,
            price,
            quantity,
            kind,
            time_in_force,
            state,
        } = self;

        Order {
            key,
            side,
            price,
            quantity,
            kind,
            time_in_force,
            state: f(state),
        }
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey>
    Order<ExchangeKey, InstrumentKey, OrderState<AssetKey, InstrumentKey>>
{
    pub fn to_active(&self) -> Option<Order<ExchangeKey, InstrumentKey, ActiveOrderState>>
    where
        ExchangeKey: Clone,
        InstrumentKey: Clone,
    {
        let OrderState::Active(state) = &self.state else {
            return None;
        };

        Some(Order {
            key: self.key.clone(),
            side: self.side,
            price: self.price,
            quantity: self.quantity,
            kind: self.kind,
            time_in_force: self.time_in_force,
            state: state.clone(),
        })
    }

    pub fn to_inactive(
        &self,
    ) -> Option<Order<ExchangeKey, InstrumentKey, InactiveOrderState<AssetKey, InstrumentKey>>>
    where
        ExchangeKey: Clone,
        AssetKey: Clone,
        InstrumentKey: Clone,
    {
        let OrderState::Inactive(state) = &self.state else {
            return None;
        };

        Some(Order {
            key: self.key.clone(),
            side: self.side,
            price: self.price,
            quantity: self.quantity,
            kind: self.kind,
            time_in_force: self.time_in_force,
            state: state.clone(),
        })
    }
}

impl<ExchangeKey, InstrumentKey> Order<ExchangeKey, InstrumentKey, ActiveOrderState>
where
    ExchangeKey: Clone,
    InstrumentKey: Clone,
{
    /// A cancel of this order, or `None` when a cancel is already in flight.
    ///
    /// An order with an amend in flight is still working at the venue, so it is cancelled by the
    /// identifier it was last reported under. A venue that issues a new identifier on amend may
    /// not know that one once the amend is made.
    pub fn to_request_cancel(&self) -> Option<OrderRequestCancel<ExchangeKey, InstrumentKey>> {
        let Order { key, state, .. } = self;

        let request_cancel = match state {
            ActiveOrderState::OpenInFlight(_) => RequestCancel { id: None },
            ActiveOrderState::Open(open)
            | ActiveOrderState::AmendInFlight(AmendInFlight { order: open, .. }) => RequestCancel {
                id: Some(open.id.clone()),
            },
            ActiveOrderState::CancelInFlight(_) => return None,
        };

        Some(OrderRequestCancel {
            key: key.clone(),
            state: request_cancel,
        })
    }
}

/// Specifies how the trailing offset is measured for trailing stop orders.
///
/// Different exchanges support different offset types:
/// - IBKR: Absolute (dollar amount) and Percentage
/// - Binance: BasisPoints (1/100th of 1%)
/// - Alpaca/Coinbase: Do not support trailing stops
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Display,
)]
pub enum TrailingOffsetType {
    /// Absolute dollar/currency amount (e.g., $2.00 trailing distance).
    Absolute,
    /// Percentage of the current price (e.g., 5% trailing distance).
    Percentage,
    /// Basis points (1/100th of 1%). What Binance's `trailingDelta` takes.
    BasisPoints,
}

#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Display,
)]
#[non_exhaustive]
pub enum OrderKind {
    Market,
    Limit,
    /// Stop (market) order - triggers a market order when trigger_price is reached.
    #[display("Stop({trigger_price})")]
    Stop {
        trigger_price: Decimal,
    },
    /// Stop-limit order - triggers a limit order at Order.price when trigger_price is reached.
    #[display("StopLimit({trigger_price})")]
    StopLimit {
        trigger_price: Decimal,
    },
    /// Take-profit (market) order - triggers a market order when trigger_price is reached.
    /// Opposite of Stop: triggers when price moves favorably (above for longs, below for shorts).
    #[display("TakeProfit({trigger_price})")]
    TakeProfit {
        trigger_price: Decimal,
    },
    /// Take-profit limit order - triggers a limit order at Order.price when trigger_price is reached.
    #[display("TakeProfitLimit({trigger_price})")]
    TakeProfitLimit {
        trigger_price: Decimal,
    },
    /// Trailing stop order - stop price trails the market by a specified offset.
    #[display("TrailingStop({offset}, {offset_type}, activation: {activation_price:?})")]
    TrailingStop {
        offset: Decimal,
        offset_type: TrailingOffsetType,
        /// The price the market must reach before the stop starts trailing, or `None` to trail
        /// from the next trade.
        ///
        /// Which way the market must reach it is the venue's. On Binance spot and margin, whose
        /// trailing stop is a `STOP_LOSS` with a `stopPrice`, a sell starts trailing once the
        /// market is at or below it and a buy once at or above it. A client whose venue has no
        /// activation price rejects `Some` with
        /// [`OrderError::UnsupportedOrderType`](crate::error::OrderError::UnsupportedOrderType),
        /// and one that sends it refuses a price that is not positive.
        ///
        /// Read back from a venue, it is the price the venue reports in the same field, which
        /// Binance does not document as fixed once the stop activates.
        activation_price: Option<Decimal>,
    },
    /// Trailing stop-limit order - when triggered, submits a limit order offset from the stop.
    ///
    /// The limit price follows from the stop and `limit_offset`, so the order takes no `price`.
    #[display("TrailingStopLimit({offset}, {offset_type}, {stop_price}, {limit_offset})")]
    TrailingStopLimit {
        offset: Decimal,
        offset_type: TrailingOffsetType,
        /// The stop price at submission; it then trails the market by `offset`. Must be positive.
        ///
        /// The venue may trail it straight away. On IBKR paper, a stop within `offset` of the
        /// market was kept as placed, and one further away moved to `offset` from the market
        /// within seconds of IB accepting the order, for buys and sells, absolute and percentage
        /// trails, and IB then lists the stop as it trails. So an order read back from a venue
        /// listing may report the stop after it has trailed, not the one it was placed with. The
        /// IBKR client reports the stop it holds for an order it tracks (the one it placed, or the
        /// one listed when it adopted the order), and the trailed one for an order it does not.
        stop_price: Decimal,
        /// Offset from the triggered stop price to set the limit price.
        limit_offset: Decimal,
    },
    /// Trailing stop whose limit price is fixed when it is placed: only the trigger trails, and
    /// once it triggers the order works at [`OrderRequestOpen`]'s `price`, as a
    /// [`StopLimit`](Self::StopLimit) does. Binance spot and margin's `STOP_LOSS_LIMIT` with a
    /// `trailingDelta`.
    ///
    /// Unlike [`TrailingStopLimit`](Self::TrailingStopLimit), whose limit follows the triggered
    /// stop. A client whose venue has no such order rejects it with
    /// [`OrderError::UnsupportedOrderType`](crate::error::OrderError::UnsupportedOrderType).
    #[display("TrailingStopFixedLimit({offset}, {offset_type}, activation: {activation_price:?})")]
    TrailingStopFixedLimit {
        offset: Decimal,
        offset_type: TrailingOffsetType,
        /// As [`TrailingStop`](Self::TrailingStop)'s `activation_price`.
        activation_price: Option<Decimal>,
    },
    /// A conditional order a venue reported without saying whether its trigger is fixed or
    /// trails: one of [`family`](ConditionalFamily)'s fixed-trigger kind or its trailing
    /// counterpart, which the report cannot tell apart.
    ///
    /// Only read back from a venue, never placed: a client refuses one with
    /// [`OrderError::UnsupportedOrderType`](crate::error::OrderError::UnsupportedOrderType). A
    /// client reports it only for a live or ended order whose kind it does not know otherwise.
    /// When it knows the kind, from placing the order, from an earlier report that described it,
    /// or from the caller, it reports that kind instead. The order's client order id, venue id,
    /// side, quantity and any limit price are on the [`Order`] as usual, so a caller can match it
    /// to its own records.
    ///
    /// Binance margin is the venue that needs it: its REST order queries never report a trailing
    /// delta, and its isolated-margin account stream reports none even for a trailing order.
    #[display("ConditionalUnresolved({family}, trigger: {trigger_price:?})")]
    ConditionalUnresolved {
        family: ConditionalFamily,
        /// The price the venue reports for the order's trigger: the trigger of a fixed-trigger
        /// order, or the activation price of a trailing one. `None` when the venue reports none,
        /// as for a trailing order placed without an activation price.
        trigger_price: Option<Decimal>,
    },
}

impl OrderKind {
    /// Whether this is an [`OrderKind::ConditionalUnresolved`], which leaves open whether the
    /// order trails.
    pub fn is_conditional_unresolved(&self) -> bool {
        matches!(self, Self::ConditionalUnresolved { .. })
    }

    /// Whether orders of this kind carry a limit price in [`Order::price`]: a limit order, a
    /// stop-limit or take-profit-limit, and a trailing stop whose limit is fixed when placed.
    ///
    /// A [`TrailingStopLimit`](Self::TrailingStopLimit) carries none: its limit follows from its
    /// stop and `limit_offset`. An unresolved conditional answers for its
    /// [`family`](ConditionalFamily::has_limit_price).
    pub fn has_limit_price(&self) -> bool {
        match self {
            Self::Limit
            | Self::StopLimit { .. }
            | Self::TakeProfitLimit { .. }
            | Self::TrailingStopFixedLimit { .. } => true,
            Self::Market
            | Self::Stop { .. }
            | Self::TakeProfit { .. }
            | Self::TrailingStop { .. }
            | Self::TrailingStopLimit { .. } => false,
            Self::ConditionalUnresolved { family, .. } => family.has_limit_price(),
        }
    }
}

/// Which conditional order an [`OrderKind::ConditionalUnresolved`] is, before whether its trigger
/// trails is known.
///
/// `#[non_exhaustive]`, so a family another venue needs can be added without breaking a caller.
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Display,
)]
#[non_exhaustive]
pub enum ConditionalFamily {
    /// [`OrderKind::Stop`] or [`OrderKind::TrailingStop`].
    Stop,
    /// [`OrderKind::StopLimit`] or a trailing stop with a limit, such as
    /// [`OrderKind::TrailingStopFixedLimit`].
    StopLimit,
    /// [`OrderKind::TakeProfit`] or a trailing take-profit, which no other [`OrderKind`]
    /// describes.
    TakeProfit,
    /// [`OrderKind::TakeProfitLimit`] or a trailing take-profit with a limit, which no other
    /// [`OrderKind`] describes.
    TakeProfitLimit,
}

impl ConditionalFamily {
    /// Whether orders of this family carry a limit price.
    pub fn has_limit_price(self) -> bool {
        matches!(self, Self::StopLimit | Self::TakeProfitLimit)
    }
}

#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Display,
)]
pub enum TimeInForce {
    GoodUntilCancelled {
        post_only: bool,
    },
    GoodUntilEndOfDay,
    FillOrKill,
    ImmediateOrCancel,
    /// Good until a specific date/time. Order expires if not filled by the specified time.
    #[display("GoodTillDate({expiry})")]
    GoodTillDate {
        expiry: Timestamp,
    },
    /// Execute at market open (OPG). Valid for various order types.
    AtOpen,
    /// Execute at market close. Only valid with Market (→ MOC) or Limit (→ LOC) orders.
    AtClose,
    /// A time in force the venue did not state, or stated in a form that does not map to one of
    /// the others: the order has one, but the report does not say which.
    ///
    /// Only read back from a venue, never placed: every client, and the simulated venue, refuses
    /// one with [`OrderError::UnsupportedTimeInForce`](crate::error::OrderError::UnsupportedTimeInForce).
    /// A client reports it rather than guess, so a reader never takes a guessed time in force for
    /// the order's real one: for example a venue read path that carries no time in force at all,
    /// a time in force the client does not know, or a good-till-date order whose expiry the
    /// report leaves out.
    Unreported,
}

impl TimeInForce {
    /// Which kind of time in force this is, without its payload.
    pub fn kind(&self) -> TimeInForceKind {
        match self {
            Self::GoodUntilCancelled { post_only: false } => TimeInForceKind::GoodUntilCancelled,
            Self::GoodUntilCancelled { post_only: true } => TimeInForceKind::PostOnly,
            Self::GoodUntilEndOfDay => TimeInForceKind::GoodUntilEndOfDay,
            Self::FillOrKill => TimeInForceKind::FillOrKill,
            Self::ImmediateOrCancel => TimeInForceKind::ImmediateOrCancel,
            Self::GoodTillDate { .. } => TimeInForceKind::GoodTillDate,
            Self::AtOpen => TimeInForceKind::AtOpen,
            Self::AtClose => TimeInForceKind::AtClose,
            Self::Unreported => TimeInForceKind::Unreported,
        }
    }
}

/// Which [`TimeInForce`] an order carries, without its payload: the payload-free spelling a venue
/// uses to declare which ones it takes.
///
/// [`TimeInForce::GoodUntilCancelled`] is two kinds here, because a venue that takes a
/// good-until-cancelled order does not always take a post-only one.
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Display,
)]
pub enum TimeInForceKind {
    /// [`TimeInForce::GoodUntilCancelled`] without `post_only`.
    GoodUntilCancelled,
    /// [`TimeInForce::GoodUntilCancelled`] with `post_only`.
    PostOnly,
    /// [`TimeInForce::GoodUntilEndOfDay`].
    GoodUntilEndOfDay,
    /// [`TimeInForce::FillOrKill`].
    FillOrKill,
    /// [`TimeInForce::ImmediateOrCancel`].
    ImmediateOrCancel,
    /// [`TimeInForce::GoodTillDate`], whatever its expiry.
    GoodTillDate,
    /// [`TimeInForce::AtOpen`].
    AtOpen,
    /// [`TimeInForce::AtClose`].
    AtClose,
    /// [`TimeInForce::Unreported`], which no venue takes.
    Unreported,
}

impl<ExchangeKey, InstrumentKey> Order<ExchangeKey, InstrumentKey, ActiveOrderState>
where
    ExchangeKey: Clone,
    InstrumentKey: Clone,
{
    /// The order an open request describes, [`OpenInFlight`] since `time_sent`.
    pub fn open_in_flight(
        request: &OrderRequestOpen<ExchangeKey, InstrumentKey>,
        time_sent: Timestamp,
    ) -> Self {
        let OrderRequestOpen {
            key,
            state:
                RequestOpen {
                    side,
                    price,
                    quantity,
                    kind,
                    time_in_force,
                    position_id: _,
                    reduce_only: _, // used by adapters (e.g., Alpaca) to derive position_intent
                    market: _,      // decision-time provenance; not part of the resulting Order
                    margin_effect: _, // an instruction to the venue; not part of the resulting Order
                    cancel_after: _, // an instruction to the driver and engine; not part of the Order
                    venue_options: _, // an instruction to the venue; not part of the Order
                },
        } = request;

        Self {
            key: key.clone(),
            side: *side,
            price: *price,
            quantity: *quantity,
            kind: *kind,
            time_in_force: *time_in_force,
            state: ActiveOrderState::OpenInFlight(OpenInFlight::new(time_sent)),
        }
    }
}

impl<ExchangeKey, InstrumentKey> From<Order<ExchangeKey, InstrumentKey, Open>>
    for Order<ExchangeKey, InstrumentKey, ActiveOrderState>
{
    fn from(value: Order<ExchangeKey, InstrumentKey, Open>) -> Self {
        value.map_state(ActiveOrderState::Open)
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey> From<Order<ExchangeKey, InstrumentKey, Open>>
    for Order<ExchangeKey, InstrumentKey, OrderState<AssetKey, InstrumentKey>>
{
    fn from(value: Order<ExchangeKey, InstrumentKey, Open>) -> Self {
        value.map_state(|state| OrderState::Active(ActiveOrderState::Open(state)))
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey> From<Order<ExchangeKey, InstrumentKey, Cancelled>>
    for Order<ExchangeKey, InstrumentKey, OrderState<AssetKey, InstrumentKey>>
{
    fn from(value: Order<ExchangeKey, InstrumentKey, Cancelled>) -> Self {
        value.map_state(|state| OrderState::Inactive(InactiveOrderState::Cancelled(state)))
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey> From<Order<ExchangeKey, InstrumentKey, Expired>>
    for Order<ExchangeKey, InstrumentKey, OrderState<AssetKey, InstrumentKey>>
{
    fn from(value: Order<ExchangeKey, InstrumentKey, Expired>) -> Self {
        value.map_state(|state| OrderState::Inactive(InactiveOrderState::Expired(state)))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn a_time_in_force_names_its_kind_and_post_only_is_its_own() {
        let cases = [
            (
                TimeInForce::GoodUntilCancelled { post_only: false },
                TimeInForceKind::GoodUntilCancelled,
            ),
            (
                TimeInForce::GoodUntilCancelled { post_only: true },
                TimeInForceKind::PostOnly,
            ),
            (
                TimeInForce::GoodUntilEndOfDay,
                TimeInForceKind::GoodUntilEndOfDay,
            ),
            (TimeInForce::FillOrKill, TimeInForceKind::FillOrKill),
            (
                TimeInForce::ImmediateOrCancel,
                TimeInForceKind::ImmediateOrCancel,
            ),
            (
                TimeInForce::GoodTillDate {
                    expiry: Timestamp::MIN,
                },
                TimeInForceKind::GoodTillDate,
            ),
            (TimeInForce::AtOpen, TimeInForceKind::AtOpen),
            (TimeInForce::AtClose, TimeInForceKind::AtClose),
            (TimeInForce::Unreported, TimeInForceKind::Unreported),
        ];
        for (time_in_force, kind) in cases {
            assert_eq!(time_in_force.kind(), kind, "{time_in_force}");
        }
    }

    #[test]
    fn an_unreported_time_in_force_round_trips_through_serde() {
        let json = serde_json::to_string(&TimeInForce::Unreported).unwrap();
        assert_eq!(
            serde_json::from_str::<TimeInForce>(&json).unwrap(),
            TimeInForce::Unreported
        );
        let json = serde_json::to_string(&TimeInForceKind::Unreported).unwrap();
        assert_eq!(
            serde_json::from_str::<TimeInForceKind>(&json).unwrap(),
            TimeInForceKind::Unreported
        );
    }

    /// Only the kinds whose limit sits in the order's `price` carry one; a trailing stop-limit's
    /// limit follows from its stop.
    #[test]
    fn order_kind_has_limit_price() {
        let trigger_price = dec!(100);
        let (offset, offset_type) = (dec!(1), TrailingOffsetType::Absolute);
        for (kind, expected) in [
            (OrderKind::Market, false),
            (OrderKind::Limit, true),
            (OrderKind::Stop { trigger_price }, false),
            (OrderKind::StopLimit { trigger_price }, true),
            (OrderKind::TakeProfit { trigger_price }, false),
            (OrderKind::TakeProfitLimit { trigger_price }, true),
            (
                OrderKind::TrailingStop {
                    offset,
                    offset_type,
                    activation_price: None,
                },
                false,
            ),
            (
                OrderKind::TrailingStopLimit {
                    offset,
                    offset_type,
                    stop_price: trigger_price,
                    limit_offset: offset,
                },
                false,
            ),
            (
                OrderKind::TrailingStopFixedLimit {
                    offset,
                    offset_type,
                    activation_price: None,
                },
                true,
            ),
            (
                OrderKind::ConditionalUnresolved {
                    family: ConditionalFamily::StopLimit,
                    trigger_price: None,
                },
                true,
            ),
            (
                OrderKind::ConditionalUnresolved {
                    family: ConditionalFamily::Stop,
                    trigger_price: None,
                },
                false,
            ),
        ] {
            assert_eq!(kind.has_limit_price(), expected, "{kind}");
        }
    }

    #[test]
    fn order_kind_display_take_profit() {
        let tp = OrderKind::TakeProfit {
            trigger_price: dec!(100.50),
        };
        assert_eq!(tp.to_string(), "TakeProfit(100.50)");
    }

    #[test]
    fn order_kind_display_take_profit_limit() {
        let tpl = OrderKind::TakeProfitLimit {
            trigger_price: dec!(200.25),
        };
        assert_eq!(tpl.to_string(), "TakeProfitLimit(200.25)");
    }

    #[test]
    fn order_kind_serde_roundtrip_take_profit() {
        let original = OrderKind::TakeProfit {
            trigger_price: dec!(150.00),
        };
        let json = serde_json::to_string(&original).unwrap();
        let deserialized: OrderKind = serde_json::from_str(&json).unwrap();
        assert_eq!(original, deserialized);
    }

    #[test]
    fn order_kind_serde_roundtrip_take_profit_limit() {
        let original = OrderKind::TakeProfitLimit {
            trigger_price: dec!(250.75),
        };
        let json = serde_json::to_string(&original).unwrap();
        let deserialized: OrderKind = serde_json::from_str(&json).unwrap();
        assert_eq!(original, deserialized);
    }
    /// The trailing kinds round-trip with and without an activation price, and a `TrailingStop`
    /// stored before it had one still loads, without one. Display shows it.
    #[test]
    fn trailing_kinds_round_trip_and_a_stored_trailing_stop_loads() {
        for activation_price in [None, Some(dec!(105))] {
            for original in [
                OrderKind::TrailingStop {
                    offset: dec!(1),
                    offset_type: TrailingOffsetType::Percentage,
                    activation_price,
                },
                OrderKind::TrailingStopFixedLimit {
                    offset: dec!(25),
                    offset_type: TrailingOffsetType::BasisPoints,
                    activation_price,
                },
            ] {
                let json = serde_json::to_string(&original).unwrap();
                let deserialized: OrderKind = serde_json::from_str(&json).unwrap();
                assert_eq!(original, deserialized);
            }
        }
        let stored: OrderKind =
            serde_json::from_str(r#"{"TrailingStop":{"offset":"1","offset_type":"Percentage"}}"#)
                .unwrap();
        assert_eq!(
            stored,
            OrderKind::TrailingStop {
                offset: dec!(1),
                offset_type: TrailingOffsetType::Percentage,
                activation_price: None,
            }
        );
        assert_eq!(
            OrderKind::TrailingStop {
                offset: dec!(1),
                offset_type: TrailingOffsetType::Percentage,
                activation_price: Some(dec!(105)),
            }
            .to_string(),
            "TrailingStop(1, Percentage, activation: Some(105))"
        );
    }

    /// An order with an amend in flight is still working, so a cancel names it by the identifier
    /// it was last reported under; one with a cancel in flight gets no second cancel.
    #[test]
    fn an_order_with_an_amend_in_flight_can_be_cancelled() {
        use crate::order::{amend::AmendPatch, id::OrderId, state::CancelInFlight};

        let open = Open::new(
            id::VenueOrderId::Assigned(OrderId::new("venue-1")),
            Timestamp::UNIX_EPOCH,
            dec!(0),
        );
        let order = |state| Order {
            key: OrderKey {
                exchange: (),
                instrument: (),
                strategy: id::StrategyId::new("s"),
                cid: ClientOrderId::new("cid"),
            },
            side: Side::Buy,
            price: Some(dec!(100)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state,
        };

        let amending = order(ActiveOrderState::AmendInFlight(AmendInFlight::new(
            open.clone(),
            AmendPatch::default().with_price(dec!(101)),
            Timestamp::UNIX_EPOCH,
        )));
        assert_eq!(
            amending.to_request_cancel().map(|cancel| cancel.state.id),
            Some(Some(open.id.clone()))
        );

        let cancelling = order(ActiveOrderState::CancelInFlight(CancelInFlight::new(
            Some(open),
            Timestamp::UNIX_EPOCH,
            None,
            None,
        )));
        assert_eq!(cancelling.to_request_cancel(), None);
    }
}
