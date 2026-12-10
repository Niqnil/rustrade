use crate::{
    error::OrderError,
    order::{
        amend::AmendPatch,
        id::{OrderId, VenueOrderId},
    },
};
use derive_more::{Constructor, From};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    asset::{AssetIndex, name::AssetNameExchange},
    instrument::{InstrumentIndex, name::InstrumentNameExchange},
};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Convenient type alias for an [`OrderState`] keyed with [`AssetNameExchange`]
/// and [`InstrumentNameExchange`].
pub type UnindexedOrderState = OrderState<AssetNameExchange, InstrumentNameExchange>;

/// Convenient type alias for an [`InactiveOrderState`] keyed with [`AssetNameExchange`] and
/// [`InstrumentNameExchange`].
pub type UnindexedInactiveOrderState =
    InactiveOrderState<AssetNameExchange, InstrumentNameExchange>;

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, From)]
pub enum OrderState<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    Active(ActiveOrderState),
    Inactive(InactiveOrderState<AssetKey, InstrumentKey>),
}

impl<AssetKey, InstrumentKey> OrderState<AssetKey, InstrumentKey> {
    pub fn active<S>(state: S) -> Self
    where
        S: Into<ActiveOrderState>,
    {
        OrderState::Active(state.into())
    }

    pub fn inactive<S>(state: S) -> Self
    where
        S: Into<InactiveOrderState<AssetKey, InstrumentKey>>,
    {
        OrderState::Inactive(state.into())
    }

    pub fn fully_filled(filled: Filled) -> Self {
        Self::Inactive(InactiveOrderState::FullyFilled(filled))
    }

    pub fn expired(expired: Expired) -> Self {
        Self::Inactive(InactiveOrderState::Expired(expired))
    }

    pub fn time_exchange(&self) -> Option<Timestamp> {
        match self {
            Self::Active(active) => match active {
                ActiveOrderState::OpenInFlight(_) => None,
                ActiveOrderState::Open(state) => Some(state.time_exchange),
                ActiveOrderState::CancelInFlight(state) => {
                    state.order.as_ref().map(|order| order.time_exchange)
                }
                ActiveOrderState::AmendInFlight(state) => Some(state.order.time_exchange),
            },
            Self::Inactive(inactive) => match inactive {
                InactiveOrderState::Cancelled(state) => Some(state.time_exchange),
                InactiveOrderState::FullyFilled(state) => Some(state.time_exchange),
                InactiveOrderState::Expired(state) => Some(state.time_exchange),
                InactiveOrderState::OpenFailed(_) => None,
            },
        }
    }

    /// Returns `true` if the order was not rejected at placement.
    ///
    /// Returns `true` for all states except `Inactive(OpenFailed(_))`:
    /// - `Active(_)` — order is working on the exchange
    /// - `Inactive(FullyFilled(_))` — order completed successfully
    /// - `Inactive(Cancelled(_))` — order was accepted then cancelled
    /// - `Inactive(Expired(_))` — order was accepted then expired
    ///
    /// This is the opposite of [`is_failed()`](Self::is_failed).
    pub fn is_accepted(&self) -> bool {
        !self.is_failed()
    }

    /// Returns `true` if the order failed to open.
    ///
    /// That includes an open whose outcome is unknown (see
    /// [`is_outcome_unknown`](Self::is_outcome_unknown)), which may in fact be live.
    pub fn is_failed(&self) -> bool {
        matches!(self, Self::Inactive(InactiveOrderState::OpenFailed(_)))
    }

    /// Returns `true` if this is the answer to an open request whose outcome is unknown: the open
    /// failed with an error after which the order may still be live at the venue (see
    /// [`OrderError::is_outcome_unknown`]).
    ///
    /// Such a state does not end the order. Only a later report of the order, or a lookup at the
    /// venue, says whether it was placed.
    pub fn is_outcome_unknown(&self) -> bool {
        matches!(
            self,
            Self::Inactive(InactiveOrderState::OpenFailed(error)) if error.is_outcome_unknown()
        )
    }

    /// Returns `true` if the order is known to have ended: filled, cancelled, expired or refused.
    ///
    /// An open whose outcome is unknown has not (see
    /// [`is_outcome_unknown`](Self::is_outcome_unknown)): it may be working at the venue.
    pub fn has_ended(&self) -> bool {
        matches!(self, Self::Inactive(_)) && !self.is_outcome_unknown()
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, From)]
pub enum ActiveOrderState {
    OpenInFlight(OpenInFlight),
    Open(Open),
    CancelInFlight(CancelInFlight),
    AmendInFlight(AmendInFlight),
}

impl ActiveOrderState {
    /// When the request this order awaits an answer to was sent: `Some` for
    /// [`OpenInFlight`](Self::OpenInFlight), [`CancelInFlight`](Self::CancelInFlight) and
    /// [`AmendInFlight`](Self::AmendInFlight), `None` for [`Open`](Self::Open).
    pub fn time_sent(&self) -> Option<Timestamp> {
        match self {
            Self::OpenInFlight(open) => Some(open.time_sent),
            Self::Open(_) => None,
            Self::CancelInFlight(cancel) => Some(cancel.time_sent),
            Self::AmendInFlight(amend) => Some(amend.time_sent),
        }
    }

    pub fn open_meta(&self) -> Option<&Open> {
        match self {
            Self::OpenInFlight(_) => None,
            Self::Open(open) => Some(open),
            Self::CancelInFlight(cancel) => cancel.order.as_ref(),
            Self::AmendInFlight(amend) => Some(&amend.order),
        }
    }

    /// The working order's state as last reported, mutably: see [`Self::open_meta`].
    pub fn open_meta_mut(&mut self) -> Option<&mut Open> {
        match self {
            Self::OpenInFlight(_) => None,
            Self::Open(open) => Some(open),
            Self::CancelInFlight(cancel) => cancel.order.as_mut(),
            Self::AmendInFlight(amend) => Some(&mut amend.order),
        }
    }
}

/// An open request sent to the exchange that it has not yet answered.
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct OpenInFlight {
    /// When the request was sent, by the sender's clock: the engine's `EngineClock`, so a
    /// backtest stamps the simulated time.
    pub time_sent: Timestamp,
}

/// An order the exchange reports as working, in the state the exchange last reported it.
///
/// Successive `Open` values for one order describe that order over time -- an acknowledgement,
/// then each partial fill -- so consumers keep the later of two and discard the other. Use
/// [`Open::is_superseded_by`] to decide which is which; it does not rest on
/// [`Open::time_exchange`] alone, because not every venue supplies a usable one. Producers must
/// still stamp that field correctly where they can; see it for the obligation.
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct Open {
    /// How the venue addresses this order.
    ///
    /// [`VenueOrderId::ClientAssigned`] when the venue acknowledged the order without assigning an
    /// identifier of its own. A consumer deciding whether two `Open` values describe the same
    /// venue order must go through [`VenueOrderId::assigned`] rather than comparing this field
    /// directly, because two `ClientAssigned` values are equal without being evidence of anything.
    pub id: VenueOrderId,
    /// When the exchange last reported this state -- **not** when the order was created.
    ///
    /// ## Producer obligation
    ///
    /// A client building this from a venue response must use the venue's last-update field
    /// (Binance `updateTime`, Alpaca `updated_at`) rather than its creation field. Creation time
    /// is identical across every snapshot of one order, so a snapshot stamped with it cannot be
    /// ordered against the states that followed it and is discarded as stale by any consumer
    /// applying the rule above -- silently, and precisely for the partially-filled orders a
    /// reconciliation fetch exists to repair.
    pub time_exchange: Timestamp,
    /// Cumulative quantity filled across every execution against this order, as the exchange
    /// reports it -- not the size of the most recent execution.
    pub filled_quantity: Decimal,
}

impl Open {
    pub fn quantity_remaining(&self, initial_quantity: Decimal) -> Decimal {
        initial_quantity - self.filled_quantity
    }

    /// Whether `update` describes a later state of this order than `self` does, and so should
    /// replace it.
    ///
    /// Ordering rests on two properties of a single venue order:
    ///
    /// 1. **[`Open::time_exchange`]** is non-decreasing, where the venue supplies a usable one.
    /// 2. **[`Open::filled_quantity`]** is non-decreasing *always* -- cumulative fill is
    ///    append-only, because an execution against an order cannot be un-executed.
    ///
    /// The second is the stronger property, and it is used in both directions. An update
    /// reporting strictly **less** filled is out of sequence whatever its stamp says, so it is
    /// refused outright. Otherwise an update is taken as later when it is stamped no earlier
    /// **or** when it reports strictly more filled.
    ///
    /// Each direction carries a different class of venue:
    ///
    /// - Refusing a lower cumulative is what orders a venue whose stamps are *locally* applied.
    ///   IBKR's `orderStatus` callback carries no timestamp field at all, so its client stamps
    ///   `Timestamp::now()` on receipt; those rise in arrival order, which makes the stamp admit every
    ///   snapshot and degrades ordering to last-writer-wins. The fill invariant still rejects a
    ///   snapshot that overtook a newer one in flight.
    /// - Admitting a higher cumulative is what rescues a venue whose stamps are *too old* -- a
    ///   reconciliation fetch pinned to the order's creation time, whose snapshot would otherwise
    ///   be discarded along with the only accurate cumulative it carried.
    ///
    /// # Caller obligation
    ///
    /// Both values must already be known to describe the *same* venue order. This orders states,
    /// it does not establish identity -- check that first with [`VenueOrderId::contradicts`], or
    /// a snapshot belonging to a different order will be ordered against this one as though it
    /// were a later state of it.
    ///
    /// # Known limitations
    ///
    /// Two snapshots reporting the same cumulative fill are ordered on the stamp alone, so a
    /// venue that supplies no usable one is unordered across them. That covers an order's whole
    /// life before its first execution, which is why the producer obligation on
    /// [`Open::time_exchange`] still stands.
    ///
    /// A venue that *reduces* a reported cumulative -- busting or correcting an execution -- has
    /// its correction refused, since a decrease is indistinguishable from out-of-sequence
    /// delivery. The order is left on the higher cumulative until a later snapshot moves it. A
    /// venue that reports the bust or correction itself does so as
    /// [`AccountEventKind::TradeAmended`](crate::AccountEventKind::TradeAmended).
    ///
    /// A caller replacing `self` with `update` wholesale adopts `update`'s `time_exchange` too,
    /// which may be the earlier of the two. That is deliberate: an `Open` is one state the venue
    /// reported, and carrying the newer stamp onto the other's quantities would synthesise a
    /// state the venue never reported.
    pub fn is_superseded_by(&self, update: &Self) -> bool {
        if update.filled_quantity < self.filled_quantity {
            return false;
        }

        self.time_exchange <= update.time_exchange || update.filled_quantity > self.filled_quantity
    }
}

/// Metadata for a fully filled order.
///
/// Unlike [`Open`], this represents an order that has completed execution
/// and is no longer active on the exchange.
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct Filled {
    pub id: OrderId,
    pub time_exchange: Timestamp,
    pub filled_quantity: Decimal,
    /// Volume-weighted average execution price across all fills.
    ///
    /// `Some` when the exchange provides it in the response, `None` otherwise.
    /// When `None`, downstream consumers should compute from individual fill events.
    pub avg_price: Option<Decimal>,
}

/// A cancel request sent to the exchange that it has not yet answered.
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct CancelInFlight {
    /// The order as last reported working, if it was before the cancel was sent.
    pub order: Option<Open>,
    /// When the cancel was sent, by the sender's clock, as [`OpenInFlight::time_sent`].
    pub time_sent: Timestamp,
}

/// An amend sent to the exchange that it has not yet answered.
///
/// The order keeps working as last reported while it waits: fills advance
/// [`order`](Self::order), and the amend's values are taken only from its answer.
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct AmendInFlight {
    /// The order as last reported working.
    pub order: Open,
    /// What the amend changes.
    pub patch: AmendPatch,
    /// When the amend was sent, by the sender's clock, as [`OpenInFlight::time_sent`].
    pub time_sent: Timestamp,
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, From)]
pub enum InactiveOrderState<AssetKey, InstrumentKey> {
    Cancelled(Cancelled),
    FullyFilled(Filled),
    OpenFailed(OrderError<AssetKey, InstrumentKey>),
    Expired(Expired),
}

/// Metadata for a cancelled order.
///
/// Includes `filled_quantity` to handle IOC (Immediate-Or-Cancel) orders
/// that partially fill before the remainder is cancelled.
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct Cancelled {
    pub id: OrderId,
    /// Cancellation timestamp.
    ///
    /// Normally the venue-reported cancel time. When a venue's cancel response carries no
    /// timestamp, the client falls back to the local receive time, which can differ from the true
    /// venue cancel time by network latency. Consumers building fill ledgers or P&L should not
    /// assume sub-second venue accuracy.
    pub time_exchange: Timestamp,
    /// Quantity filled before the order was cancelled, or `None` when the venue did not report
    /// it.
    ///
    /// `Some(0)` for an order cancelled with no fills (e.g., GTC limit order cancelled by user).
    /// Non-zero for IOC orders that partially filled before cancellation.
    ///
    /// `None` is not zero: it means the fill is unknown, so the order may have partly filled.
    /// Some venues never report it in the response to a cancel request (Alpaca, Hyperliquid,
    /// IBKR), though their account streams may, and others omit it rarely.
    /// To learn it, read the order's fills from the account stream, or ask the venue through
    /// [`OrderStatusClient::fetch_ended_orders`](crate::client::OrderStatusClient::fetch_ended_orders)
    /// where the client implements it.
    pub filled_quantity: Option<Decimal>,
}

/// Metadata for an expired order.
///
/// Includes `filled_quantity` to handle GTD (Good-Till-Date) orders
/// that partially fill before expiration.
///
/// `#[non_exhaustive]`: build one with [`Expired::new`], and add what a venue said of the expiry
/// with [`Expired::with_reason`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct Expired {
    pub id: OrderId,
    pub time_exchange: Timestamp,
    /// Quantity filled before the order expired, or `None` when the venue did not report it.
    ///
    /// `None` is not zero: see [`Cancelled::filled_quantity`].
    pub filled_quantity: Option<Decimal>,
    /// Why the order expired, as the venue reported it, or `None` when the venue gave no reason.
    ///
    /// `None` is not a reason of its own: it says only that the venue (or the client reading it)
    /// named none. Alpaca and IBKR never name one. A state saved before this field existed reads
    /// as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<ExpiryReason>,
}

impl Expired {
    /// An expiry with no reason reported.
    #[must_use]
    pub fn new(id: OrderId, time_exchange: Timestamp, filled_quantity: Option<Decimal>) -> Self {
        Self {
            id,
            time_exchange,
            filled_quantity,
            reason: None,
        }
    }

    /// This expiry with `reason` as its [`reason`](Self::reason): `None` where the venue gave
    /// none.
    #[must_use]
    pub fn with_reason(mut self, reason: Option<ExpiryReason>) -> Self {
        self.reason = reason;
        self
    }
}

/// Why an order expired, as the venue reports it: an [`Expired`]'s
/// [`reason`](Expired::reason).
///
/// The variants name the venue's rule rather than its code, so that the simulated venue and each
/// live client report the same thing in the same words. Each variant's docs say which of them
/// report it. A reason the venue sent that has no variant is [`Other`](Self::Other), carrying the
/// venue's own text.
///
/// `#[non_exhaustive]`: a venue adds reasons, so match with a wildcard arm.
///
/// Serialised as the variant's name (`"TimeInForceElapsed"`), and `Other` as `{"Other": "text"}`.
/// The names are a stored format: they are not renamed. A state with a reason a build does not
/// know does not deserialise in that build. The derived ordering follows declaration order and is
/// not a stable contract: new variants are added before `Other`.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum ExpiryReason {
    /// The order's own time in force ran out: a good-till-date order reached its date, or a day
    /// order its session's close.
    ///
    /// Reported by the simulated venue. Binance has no such order, and Alpaca and IBKR give
    /// no reason.
    TimeInForceElapsed,
    /// The instrument itself expired (an option at its expiry), and with it every order working
    /// on it.
    ///
    /// Reported by the simulated venue only.
    InstrumentExpired,
    /// The order asked to trade at once (immediate-or-cancel, fill-or-kill) and some or all of
    /// its quantity could not. Which of the two it was is the order's own time in force.
    ///
    /// Reported by Binance. A simulated venue reports it under
    /// [`ImmediateRemainder::Expired`](crate::fill::ImmediateRemainder::Expired), for a limit
    /// order; by default it reports such a remainder as [`Cancelled`], as Alpaca and IBKR do.
    ImmediateUnfilled,
    /// The book held too little to match the order.
    ///
    /// Reported by Binance. Its documentation does not say which orders get it; a market order
    /// the book could not fill in full is the likely case, but that has not been observed on its
    /// testnet, whose books are too deep to exhaust. A simulated venue reports it under
    /// [`ImmediateRemainder::Expired`](crate::fill::ImmediateRemainder::Expired), for a market
    /// order whose leftover the book had no size for; by default it reports that leftover as
    /// [`Cancelled`].
    InsufficientLiquidity,
    /// The order would have traded at a price outside the venue's execution range, so what it had
    /// not filled expired.
    ///
    /// Reported by Binance (its price range execution rule on spot) and by a simulated venue given
    /// a reference band.
    OutsideExecutionRange,
    /// The order's quote-notional limit stopped the rest of it from trading or resting.
    ///
    /// Reported by Binance. The simulated venue never does.
    QuoteNotionalLimit,
    /// The order was amended down to the quantity it had filled, or less, which ended it.
    ///
    /// Reported by Binance and by the simulated venue.
    AmendedToFilled,
    /// The venue's self-trade prevention expired the order rather than let it trade against
    /// another order of the same account.
    ///
    /// Reported by Binance, from the order's status, as it names no reason for this. The
    /// simulated venue has no self-trade prevention.
    SelfTradePrevention,
    /// The order was a leg of an order list (one-cancels-the-other), and the other leg started
    /// working, or the whole pair expired.
    ///
    /// Reported by Binance. The simulated venue never does.
    LinkedOrderTriggered,
    /// The order was part of an order list whose working order expired, which expired the whole
    /// list.
    ///
    /// Reported by Binance. The simulated venue never does.
    LinkedOrderExpired,
    /// The order was held back until a condition was met, and the matching engine refused it when
    /// it came to place it on the book (for want of funds, or a filter).
    ///
    /// Reported by Binance. The simulated venue never does.
    RejectedOnRelease,
    /// The venue itself ended the order, as in a liquidation or maintenance.
    ///
    /// Reported by Binance. The simulated venue never does.
    ExchangeCancelled,
    /// The simulated venue's data ended before the order could trade, so it was expired at the
    /// last instant of the run.
    ///
    /// Reported only by a simulated venue, which has no live counterpart: no live venue ends an
    /// order for want of data. A backtest's statistics may want to leave such orders out.
    RunEnded,
    /// A reason the venue sent that no other variant names: its own text.
    ///
    /// The text is the venue's, for a person to read, and may change without notice. A reason that
    /// callers need to act on gets its own variant once a venue is seen to report it.
    Other(String),
}

impl fmt::Display for ExpiryReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimeInForceElapsed => f.write_str("time in force elapsed"),
            Self::InstrumentExpired => f.write_str("instrument expired"),
            Self::ImmediateUnfilled => f.write_str("immediate quantity unfilled"),
            Self::InsufficientLiquidity => f.write_str("insufficient liquidity"),
            Self::OutsideExecutionRange => f.write_str("outside the execution range"),
            Self::QuoteNotionalLimit => f.write_str("quote notional limit"),
            Self::AmendedToFilled => f.write_str("amended to the filled quantity"),
            Self::SelfTradePrevention => f.write_str("self-trade prevention"),
            Self::LinkedOrderTriggered => f.write_str("linked order triggered"),
            Self::LinkedOrderExpired => f.write_str("linked order expired"),
            Self::RejectedOnRelease => f.write_str("rejected on release"),
            Self::ExchangeCancelled => f.write_str("cancelled by the exchange"),
            Self::RunEnded => f.write_str("run ended"),
            Self::Other(text) => write!(f, "other: {text}"),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: a panic on bad input is the failure
mod tests {
    use super::*;
    use jiff::SignedDuration;
    use rust_decimal_macros::dec;

    /// An `Open` for one venue order, `secs` after an arbitrary epoch, reporting `filled`.
    fn open(secs: i64, filled: Decimal) -> Open {
        Open {
            id: VenueOrderId::Assigned(OrderId::new("1")),
            time_exchange: Timestamp::MIN + SignedDuration::from_secs(secs),
            filled_quantity: filled,
        }
    }

    /// Only an inactive state with a known outcome has ended: an active order is working, and an
    /// open whose outcome is unknown may be.
    #[test]
    fn has_ended_excludes_an_active_order_and_an_unknown_outcome() {
        use crate::error::{ApiError, ConnectivityError, OrderError};
        let rejected = OrderState::<AssetIndex, InstrumentIndex>::inactive(OrderError::Rejected(
            ApiError::OrderRejected("refused".into()),
        ));
        let unknown = OrderState::<AssetIndex, InstrumentIndex>::inactive(
            OrderError::Connectivity(ConnectivityError::Timeout),
        );
        assert!(
            unknown.is_outcome_unknown(),
            "the fixture is an unknown outcome"
        );

        assert!(rejected.has_ended());
        assert!(!unknown.has_ended());
        assert!(!OrderState::<AssetIndex, InstrumentIndex>::active(open(1, dec!(0))).has_ended());
    }

    /// An order with an amend in flight keeps working as last reported: its time and fill are
    /// the order's, and the time sent is the amend's.
    #[test]
    fn an_amend_in_flight_keeps_the_order_as_last_reported() {
        let order = open(5, dec!(1));
        let sent = Timestamp::MIN + SignedDuration::from_secs(7);
        let mut state = ActiveOrderState::AmendInFlight(AmendInFlight::new(
            order.clone(),
            AmendPatch::default().with_price(dec!(1)),
            sent,
        ));
        assert_eq!(state.time_sent(), Some(sent));
        assert_eq!(state.open_meta(), Some(&order));

        let Some(working) = state.open_meta_mut() else {
            panic!("an amend in flight has a working order");
        };
        working.filled_quantity = dec!(2);
        assert_eq!(
            state.open_meta().map(|open| open.filled_quantity),
            Some(dec!(2))
        );

        let state: OrderState = OrderState::Active(state);
        assert_eq!(state.time_exchange(), Some(order.time_exchange));
    }

    #[test]
    fn a_later_stamp_supersedes() {
        assert!(open(0, dec!(0)).is_superseded_by(&open(1, dec!(0))));
    }

    /// Deliberately `<=`. Venues report at a coarser resolution than they act, so two states of
    /// one order routinely share a stamp; the later-arriving one is taken as the later state.
    #[test]
    fn an_equal_stamp_supersedes() {
        assert!(open(1, dec!(0)).is_superseded_by(&open(1, dec!(0))));
    }

    #[test]
    fn an_earlier_stamp_alone_does_not_supersede() {
        assert!(!open(1, dec!(0)).is_superseded_by(&open(0, dec!(0))));
    }

    /// The creation-stamped reconciliation snapshot. Its stamp cannot place it after the states
    /// that followed the order's acknowledgement, but the cumulative it carries is evidence
    /// enough on its own.
    #[test]
    fn more_filled_supersedes_an_earlier_stamp() {
        assert!(open(1, dec!(0.3)).is_superseded_by(&open(0, dec!(0.6))));
    }

    /// The case the stamp cannot catch at a venue that stamps locally on receipt: a snapshot that
    /// overtook a newer one in flight carries the later stamp and the earlier state. Cumulative
    /// fill is append-only, so reporting less of it is proof the snapshot is out of sequence.
    #[test]
    fn less_filled_is_refused_despite_a_later_stamp() {
        assert!(!open(0, dec!(0.6)).is_superseded_by(&open(1, dec!(0.3))));
    }

    /// Both keys together are still weaker than a correct stamp: where the cumulative does not
    /// move, ordering falls back to the stamp alone. This is the whole of an order's life before
    /// its first execution.
    #[test]
    fn an_unmoved_cumulative_leaves_ordering_to_the_stamp() {
        assert!(!open(1, dec!(0.3)).is_superseded_by(&open(0, dec!(0.3))));
        assert!(open(0, dec!(0.3)).is_superseded_by(&open(1, dec!(0.3))));
    }

    fn expired() -> Expired {
        Expired::new(
            OrderId::new("1"),
            Timestamp::from_second(1_700_000_000).unwrap(),
            Some(dec!(0.5)),
        )
    }

    /// An expiry built without a reason has none, and one given a reason keeps it.
    #[test]
    fn an_expiry_has_the_reason_it_was_given() {
        assert_eq!(expired().reason, None);
        let reasoned = expired().with_reason(Some(ExpiryReason::AmendedToFilled));
        assert_eq!(reasoned.reason, Some(ExpiryReason::AmendedToFilled));
        assert_eq!(reasoned.with_reason(None).reason, None);
    }

    /// A state saved before the reason existed reads as one without it, and one without a reason
    /// writes as it did before, so stored states keep their shape.
    #[test]
    fn an_expiry_saved_without_a_reason_reads_and_writes_without_one() {
        let saved = serde_json::json!({
            "id": "1",
            "time_exchange": "2023-11-14T22:13:20Z",
            "filled_quantity": "0.5",
        });
        let read: Expired = serde_json::from_value(saved.clone()).unwrap();
        assert_eq!(read, expired());
        assert_eq!(serde_json::to_value(&read).unwrap(), saved);
    }

    /// A reason round-trips, as its variant's name, or as `Other` with the venue's text.
    #[test]
    fn an_expiry_reason_round_trips_by_name() {
        for (reason, written) in [
            (
                ExpiryReason::TimeInForceElapsed,
                serde_json::json!("TimeInForceElapsed"),
            ),
            (
                ExpiryReason::Other("SOMETHING_NEW".into()),
                serde_json::json!({"Other": "SOMETHING_NEW"}),
            ),
        ] {
            let expired = expired().with_reason(Some(reason.clone()));
            let value = serde_json::to_value(&expired).unwrap();
            assert_eq!(value["reason"], written);
            assert_eq!(serde_json::from_value::<Expired>(value).unwrap(), expired);
        }
    }

    /// Each reason says something to a person reading a log, and none says the same as another.
    #[test]
    fn every_expiry_reason_displays_distinctly() {
        let reasons = [
            ExpiryReason::TimeInForceElapsed,
            ExpiryReason::InstrumentExpired,
            ExpiryReason::ImmediateUnfilled,
            ExpiryReason::InsufficientLiquidity,
            ExpiryReason::OutsideExecutionRange,
            ExpiryReason::QuoteNotionalLimit,
            ExpiryReason::AmendedToFilled,
            ExpiryReason::SelfTradePrevention,
            ExpiryReason::LinkedOrderTriggered,
            ExpiryReason::LinkedOrderExpired,
            ExpiryReason::RejectedOnRelease,
            ExpiryReason::ExchangeCancelled,
            ExpiryReason::RunEnded,
            ExpiryReason::Other("text".into()),
        ];
        let shown: std::collections::BTreeSet<String> =
            reasons.iter().map(ToString::to_string).collect();
        assert_eq!(shown.len(), reasons.len(), "{shown:?}");
        assert_eq!(
            ExpiryReason::Other("text".into()).to_string(),
            "other: text"
        );
    }
}
