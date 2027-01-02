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
    /// When the order's latest request, the one its state names, was sent: `Some` for
    /// [`OpenInFlight`](Self::OpenInFlight), [`CancelInFlight`](Self::CancelInFlight) (the
    /// cancel's) and [`AmendInFlight`](Self::AmendInFlight), `None` for [`Open`](Self::Open).
    ///
    /// A cancel sent before the order's open was answered leaves that open in flight too, sent at
    /// [`CancelInFlight::open_sent`], and one sent before its amend was answered that amend, in
    /// [`CancelInFlight::amend`].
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
    /// When the order's open was sent, for a cancel sent before that open was answered: the
    /// [`OpenInFlight::time_sent`] the order held, kept so that a refused cancel returns the
    /// order to [`OpenInFlight`] as it was.
    ///
    /// Set only while [`order`](Self::order) is `None`, and ignored while it is `Some`: an order
    /// reported working has no open in flight. `None` when the order was working, and in state
    /// saved before this field existed: the engine then times a restored open from the cancel's
    /// [`time_sent`](Self::time_sent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_sent: Option<Timestamp>,
    /// The order's amend, for a cancel sent before that amend was answered: kept so that its
    /// answer is still applied, and so that a refused cancel returns the order to
    /// [`AmendInFlight`] as it was.
    ///
    /// The engine sets it only with [`order`](Self::order) `Some`, since only a working order is
    /// amended. `None` once the amend is answered, when no amend was in flight, and in state saved
    /// before this field existed. A refused cancel then returns a working order to [`Open`], and an
    /// amend's answer is ignored, unless it says that its refusal ended the order
    /// ([`OrderError::AmendEndedOrder`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amend: Option<UnansweredAmend>,
}

/// An amend still unanswered when a cancel of its order was sent: see [`CancelInFlight::amend`].
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct UnansweredAmend {
    /// What the amend changes, as [`AmendInFlight::patch`].
    pub patch: AmendPatch,
    /// When the amend was sent, as [`AmendInFlight::time_sent`].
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

impl<AssetKey, InstrumentKey> InactiveOrderState<AssetKey, InstrumentKey> {
    /// Why the order was cancelled or expired, whichever of the two the venue called it: the
    /// [`Cancelled`]'s or [`Expired`]'s reason. `None` for a filled or refused order, and for a
    /// cancel or expiry with no reason named.
    pub fn end_reason(&self) -> Option<&EndReason> {
        match self {
            Self::Cancelled(cancelled) => cancelled.reason.as_ref(),
            Self::Expired(expired) => expired.reason.as_ref(),
            Self::FullyFilled(_) | Self::OpenFailed(_) => None,
        }
    }
}

/// Metadata for a cancelled order.
///
/// Includes `filled_quantity` to handle IOC (Immediate-Or-Cancel) orders
/// that partially fill before the remainder is cancelled.
///
/// `#[non_exhaustive]`: build one with [`Cancelled::new`], and add what a venue said of the cancel
/// with [`Cancelled::with_reason`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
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
    /// Why the order was cancelled, or `None` when neither the venue nor the client knows.
    ///
    /// [`EndReason::Requested`] when the account asked for the cancel; any other reason is one the
    /// venue gave for cancelling the order itself.
    ///
    /// `None` is not a reason of its own: it says only that no cause was named. Alpaca names no
    /// cause for any cancel, so its stream and order lookups read
    /// [`Requested`](EndReason::Requested) only for an order this client, any clone of it, has
    /// asked Alpaca to cancel, and `None` for every other: a cancel from another session or
    /// Alpaca's web app, one Alpaca or an exchange made itself, and one this client asked for
    /// whose record it has since forgotten (see the Alpaca client's `cancel_order`). One Alpaca or
    /// an exchange made itself reads [`Requested`](EndReason::Requested) when this client had
    /// asked to cancel the order too: see [`EndReason::Requested`]. An immediate-or-cancel
    /// remainder cancelled by Alpaca, IBKR or a simulated venue has none, as those venues name
    /// none. IBKR's account stream carries the cause IB gives for a cancel it made itself as
    /// [`EndReason::Other`]; its order lookups read none. A state saved before this field existed
    /// reads as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<EndReason>,
}

impl Cancelled {
    /// A cancel with no reason reported.
    #[must_use]
    pub fn new(id: OrderId, time_exchange: Timestamp, filled_quantity: Option<Decimal>) -> Self {
        Self {
            id,
            time_exchange,
            filled_quantity,
            reason: None,
        }
    }

    /// This cancel with `reason` as its [`reason`](Self::reason): `None` where none is known.
    #[must_use]
    pub fn with_reason(mut self, reason: Option<EndReason>) -> Self {
        self.reason = reason;
        self
    }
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
    /// named none. Alpaca never names one. IBKR reports an expiry as a cancel, which its client
    /// reads as an expiry by the order's time in force; its account stream carries a cause IB
    /// gives with it as [`EndReason::Other`]. A state saved before this field existed reads as
    /// `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<EndReason>,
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
    pub fn with_reason(mut self, reason: Option<EndReason>) -> Self {
        self.reason = reason;
        self
    }
}

/// Why an order was cancelled or expired: a [`Cancelled`]'s [`reason`](Cancelled::reason) or an
/// [`Expired`]'s [`reason`](Expired::reason).
///
/// One type for both, because venues disagree on which of the two a cause ends an order as: a
/// self-trade prevention, a liquidation, a linked order and an immediate-or-cancel remainder
/// expire the order on one venue and cancel it on another. The state says what the venue called
/// the ending; the reason says why. [`InactiveOrderState::end_reason`] reads it from either.
///
/// The variants name the venue's rule rather than its code, so that the simulated venue and each
/// live client report the same thing in the same words. Each variant's docs say which venues
/// report it, and with which ending where only one applies. A reason the venue sent that has no
/// variant is [`Other`](Self::Other), carrying the venue's own text.
///
/// `#[non_exhaustive]`: a venue adds reasons, so match with a wildcard arm.
///
/// Serialised as the variant's name (`"TimeInForceElapsed"`), and `Other` as `{"Other": "text"}`.
/// The names are a stored format: they are not renamed. A state with a reason a build does not
/// know does not deserialise in that build. The derived ordering follows declaration order and is
/// not a stable contract: new variants are added before `Other`.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum EndReason {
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
    /// Hyperliquid refuses an order that trades nothing instead, and so does a simulated venue
    /// under
    /// [`ImmediateRemainder::RefusedWhenUnfilled`](crate::fill::ImmediateRemainder::RefusedWhenUnfilled).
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
    /// Reported by Binance as an expiry, from the order's status, as it names no reason for
    /// this, and by Hyperliquid as a cancel. The simulated venue has no self-trade prevention.
    SelfTradePrevention,
    /// The order was linked to another (one-cancels-the-other, or a take-profit and stop-loss
    /// pair), and the other one triggered or filled, or the whole pair expired.
    ///
    /// Reported by Binance as an expiry, when the other leg of an order list started working, and
    /// by Hyperliquid as a cancel, when the other order of a take-profit and stop-loss pair
    /// filled. The simulated venue never does.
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
    /// The venue itself ended the order, for a cause it does not name more narrowly, as in a
    /// liquidation or maintenance.
    ///
    /// Reported by Binance as an expiry. A simulated venue reports it as a cancel for the orders
    /// on a long option it sells out before expiry, for want of the funds to exercise it (see
    /// [`ExpirySellOut`](crate::expiry::ExpirySellOut)).
    ExchangeCancelled,
    /// The simulated venue's data ended before the order could trade, so it was expired at the
    /// last instant of the run.
    ///
    /// Reported only by a simulated venue, which has no live counterpart: no live venue ends an
    /// order for want of data. A backtest's statistics may want to leave such orders out.
    RunEnded,
    /// The account asked for the cancel: through this client, or another channel to the same
    /// account, such as another session or the venue's website.
    ///
    /// Only ever a [`Cancelled`]'s. Set on the answer to a cancel request by every client and by
    /// the simulated venue, which also sets it on the old order an amend replaced. Read from
    /// Hyperliquid's `canceled` status and Binance spot's `CANCELED`, which those venues report
    /// only for a cancel the account asked for, and from IBKR's `Cancelled` when this client asked
    /// for it, unless IB names a cause of its own for it, which IBKR's account stream reads as
    /// [`Other`](Self::Other) instead. Read from Alpaca's `canceled` on the stream or a lookup only
    /// for an order this client asked Alpaca to cancel: Alpaca reports it for a cancel it or an
    /// exchange made itself too, so a cancel asked for from another session or its web app reads no
    /// reason there, and one Alpaca made itself while this client was asking reads `Requested`. Not
    /// from Binance margin's `CANCELED`, nor from Alpaca's `replaced`, which those venues do not
    /// say only the account causes.
    Requested,
    /// The account set a deadline for its orders to be cancelled unless renewed (a dead man's
    /// switch), and it passed.
    ///
    /// Reported by Hyperliquid (`scheduledCancel`), as a cancel.
    DeadMansSwitch,
    /// The account could no longer pay for, or margin, the order's fill.
    ///
    /// Reported by Hyperliquid (`marginCanceled`), and by a simulated venue for a resting or held
    /// order whose fill the account could no longer afford when it came to fill it, or a resting
    /// option order it could no longer cover once the position moved, all as a cancel.
    InsufficientFunds,
    /// The account was liquidated, which cancelled its open orders.
    ///
    /// Reported by Hyperliquid (`liquidatedCanceled`) and by a simulated venue liquidating a margin
    /// account, both as a cancel. Binance names no liquidation cause: an order it ends itself may
    /// be reported as an expiry with [`ExchangeCancelled`](Self::ExchangeCancelled).
    Liquidation,
    /// The order was reduce-only and would no longer reduce the position, as when the position
    /// closed while it rested.
    ///
    /// Reported by Hyperliquid (`reduceOnlyCanceled`), as a cancel.
    ReduceOnlyWouldIncrease,
    /// The order would have increased open interest on an instrument whose open interest was at
    /// the venue's cap, at a price the venue judged too aggressive.
    ///
    /// Reported by Hyperliquid (`openInterestCapCanceled`), as a cancel.
    OpenInterestCap,
    /// The instrument was delisted, which cancelled the orders working on it.
    ///
    /// Reported by Hyperliquid (`delistedCanceled`), as a cancel.
    Delisted,
    /// A withdrawal from the vault the account trades for needed the order's funds.
    ///
    /// Reported by Hyperliquid (`vaultWithdrawalCanceled`), for a vault's orders only, as a
    /// cancel.
    VaultWithdrawal,
    /// A corporate action on the instrument, such as a stock split, cancelled the order rather
    /// than adjust it, or could not adjust it.
    ///
    /// Reported by a simulated venue, as a cancel, for the orders a split cancels under its
    /// [`SplitAction`](crate::client::mock::SplitAction), for every order on an option of the
    /// equity, and for an order the split would adjust whose hold the account can no longer afford
    /// at the adjusted terms. No live client reads it
    /// yet: Alpaca and IBKR name no reason for such a cancel.
    CorporateAction,
    /// The order was post-only and would have taken liquidity.
    ///
    /// Reported by a simulated venue, as a cancel: on arrival under
    /// [`PostOnlyCrossing::Cancelled`](crate::fill::PostOnlyCrossing::Cancelled), or for a held
    /// order on its release under either setting. By default a simulated venue refuses such an
    /// order on arrival, as Binance spot and Hyperliquid do:
    /// [`OpenRefusal::WouldTakeLiquidity`](crate::error::OpenRefusal::WouldTakeLiquidity).
    PostOnlyWouldTake,
    /// The market could no longer price a held order that the venue had accepted, as when a
    /// quote arrived with only the other side of the book, or an option's bar with a spread that
    /// leaves no bid above zero for a sell.
    ///
    /// Reported by a simulated venue, as a cancel, which has no live counterpart: a live venue
    /// does not hold an order for data.
    Unpriceable,
    /// An amend of the order was refused, and the order ended with it: the venue carries out an
    /// amend by cancelling the order and then placing it again with the new terms, and the cancel
    /// stood when the new order was refused.
    ///
    /// Reported by Hyperliquid, as a cancel, when a modify's new order is refused, and by a
    /// simulated venue configured to cancel first
    /// ([`AmendConfig::cancels_first`](crate::client::mock::AmendConfig::cancels_first)), as a
    /// cancel. The amend itself is answered
    /// [`OrderError::AmendEndedOrder`].
    AmendRefused,
    /// A reason the venue sent that no other variant names: its own text.
    ///
    /// The text is the venue's, for a person to read, and may change without notice. A reason that
    /// callers need to act on gets its own variant once a venue is seen to report it.
    ///
    /// Reported by Binance and Hyperliquid for a code this library does not know, and by IBKR's
    /// account stream with the cause IB gives (in its error 202, after the order's status) for an
    /// order it cancelled itself, such as its price check refusing an amend, with any HTML removed.
    Other(String),
}

impl fmt::Display for EndReason {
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
            Self::Requested => f.write_str("requested"),
            Self::DeadMansSwitch => f.write_str("dead man's switch"),
            Self::InsufficientFunds => f.write_str("insufficient funds"),
            Self::Liquidation => f.write_str("liquidation"),
            Self::ReduceOnlyWouldIncrease => f.write_str("reduce-only would increase the position"),
            Self::OpenInterestCap => f.write_str("open interest cap"),
            Self::Delisted => f.write_str("delisted"),
            Self::VaultWithdrawal => f.write_str("vault withdrawal"),
            Self::CorporateAction => f.write_str("corporate action"),
            Self::PostOnlyWouldTake => f.write_str("post-only would take"),
            Self::Unpriceable => f.write_str("unpriceable"),
            Self::AmendRefused => f.write_str("amend refused"),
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
        let reasoned = expired().with_reason(Some(EndReason::AmendedToFilled));
        assert_eq!(reasoned.reason, Some(EndReason::AmendedToFilled));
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

    /// A cancel saved before the open's send time was kept reads as one without it, and one
    /// without it writes as before, so stored states keep their shape; one with it round-trips.
    #[test]
    fn a_cancel_saved_without_its_opens_send_time_reads_and_writes_without_one() {
        let saved = serde_json::json!({
            "order": null,
            "time_sent": "2023-11-14T22:13:20Z",
        });
        let read: CancelInFlight = serde_json::from_value(saved.clone()).unwrap();
        let time_sent = Timestamp::from_second(1_700_000_000).unwrap();
        assert_eq!(read, CancelInFlight::new(None, time_sent, None, None));
        assert_eq!(serde_json::to_value(&read).unwrap(), saved);

        let kept = CancelInFlight::new(
            None,
            time_sent,
            Some(Timestamp::from_second(1_699_999_990).unwrap()),
            None,
        );
        let written = serde_json::to_value(&kept).unwrap();
        assert_eq!(written["open_sent"], "2023-11-14T22:13:10Z");
        assert_eq!(
            serde_json::from_value::<CancelInFlight>(written).unwrap(),
            kept
        );
    }

    /// A cancel sent behind an unanswered amend round-trips with it. One without it writes as
    /// before (see the test above).
    #[test]
    fn a_cancel_behind_an_unanswered_amend_round_trips_with_it() {
        let time_sent = Timestamp::from_second(1_700_000_000).unwrap();
        let cancel = CancelInFlight::new(
            Some(Open::new(
                VenueOrderId::Assigned(OrderId::new("1")),
                time_sent,
                Decimal::ZERO,
            )),
            time_sent,
            None,
            Some(UnansweredAmend::new(
                AmendPatch::default().with_quantity(Decimal::TEN),
                Timestamp::from_second(1_699_999_990).unwrap(),
            )),
        );
        let written = serde_json::to_value(&cancel).unwrap();
        assert_eq!(written["amend"]["time_sent"], "2023-11-14T22:13:10Z");
        assert_eq!(
            serde_json::from_value::<CancelInFlight>(written).unwrap(),
            cancel
        );
    }

    /// A reason round-trips, as its variant's name, or as `Other` with the venue's text.
    #[test]
    fn an_end_reason_round_trips_by_name() {
        for (reason, written) in [
            (
                EndReason::TimeInForceElapsed,
                serde_json::json!("TimeInForceElapsed"),
            ),
            (
                EndReason::Other("SOMETHING_NEW".into()),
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
    fn every_end_reason_displays_distinctly() {
        let reasons = [
            EndReason::TimeInForceElapsed,
            EndReason::InstrumentExpired,
            EndReason::ImmediateUnfilled,
            EndReason::InsufficientLiquidity,
            EndReason::OutsideExecutionRange,
            EndReason::QuoteNotionalLimit,
            EndReason::AmendedToFilled,
            EndReason::SelfTradePrevention,
            EndReason::LinkedOrderTriggered,
            EndReason::LinkedOrderExpired,
            EndReason::RejectedOnRelease,
            EndReason::ExchangeCancelled,
            EndReason::RunEnded,
            EndReason::Requested,
            EndReason::DeadMansSwitch,
            EndReason::InsufficientFunds,
            EndReason::Liquidation,
            EndReason::ReduceOnlyWouldIncrease,
            EndReason::OpenInterestCap,
            EndReason::Delisted,
            EndReason::VaultWithdrawal,
            EndReason::CorporateAction,
            EndReason::PostOnlyWouldTake,
            EndReason::Unpriceable,
            EndReason::AmendRefused,
            EndReason::Other("text".into()),
        ];
        let shown: std::collections::BTreeSet<String> =
            reasons.iter().map(ToString::to_string).collect();
        assert_eq!(shown.len(), reasons.len(), "{shown:?}");
        assert_eq!(EndReason::Other("text".into()).to_string(), "other: text");
    }

    fn cancelled() -> Cancelled {
        Cancelled::new(
            OrderId::new("1"),
            Timestamp::from_second(1_700_000_000).unwrap(),
            Some(dec!(0.5)),
        )
    }

    /// A cancel built without a reason has none, and one given a reason keeps it.
    #[test]
    fn a_cancel_has_the_reason_it_was_given() {
        assert_eq!(cancelled().reason, None);
        let reasoned = cancelled().with_reason(Some(EndReason::Requested));
        assert_eq!(reasoned.reason, Some(EndReason::Requested));
        assert_eq!(reasoned.with_reason(None).reason, None);
    }

    /// A cancel saved before the reason existed reads as one without it, one without a reason
    /// writes as it did before, and one with a reason round-trips it by name.
    #[test]
    fn a_cancel_saved_without_a_reason_reads_and_writes_without_one() {
        let saved = serde_json::json!({
            "id": "1",
            "time_exchange": "2023-11-14T22:13:20Z",
            "filled_quantity": "0.5",
        });
        let read: Cancelled = serde_json::from_value(saved.clone()).unwrap();
        assert_eq!(read, cancelled());
        assert_eq!(serde_json::to_value(&read).unwrap(), saved);

        let reasoned = cancelled().with_reason(Some(EndReason::Liquidation));
        let value = serde_json::to_value(&reasoned).unwrap();
        assert_eq!(value["reason"], serde_json::json!("Liquidation"));
        assert_eq!(
            serde_json::from_value::<Cancelled>(value).unwrap(),
            reasoned
        );
    }

    /// The reason of a cancel or an expiry reads the same through the inactive state, whichever
    /// of the two the venue called the ending; a fill and a refusal have none.
    #[test]
    fn the_end_reason_reads_from_a_cancel_or_an_expiry() {
        type State = InactiveOrderState<u8, u8>;
        let stp = Some(EndReason::SelfTradePrevention);
        assert_eq!(
            State::Cancelled(cancelled().with_reason(stp.clone())).end_reason(),
            stp.as_ref()
        );
        assert_eq!(
            State::Expired(expired().with_reason(stp.clone())).end_reason(),
            stp.as_ref()
        );
        assert_eq!(State::Cancelled(cancelled()).end_reason(), None);
        assert_eq!(State::Expired(expired()).end_reason(), None);
        let filled = Filled::new(OrderId::new("1"), Timestamp::MIN, dec!(1), None);
        assert_eq!(State::FullyFilled(filled).end_reason(), None);
        let refused = OrderError::Rejected(crate::error::ApiError::OrderRejected("no".into()));
        assert_eq!(State::OpenFailed(refused).end_reason(), None);
    }
}
