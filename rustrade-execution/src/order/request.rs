use crate::{
    error::OrderError,
    margin::MarginEffect,
    market::MarketSnapshot,
    order::{
        Order, OrderEvent, OrderKind, TimeInForce,
        amend::{AmendPatch, Amended, RequestAmend},
        id::{PositionId, VenueOrderId},
        state::{Cancelled, UnindexedOrderState},
        venue_options::VenueOrderOptions,
    },
};
use derive_more::Constructor;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::{InstrumentIndex, name::InstrumentNameExchange},
};
use serde::{Deserialize, Deserializer, Serialize};
use std::{fmt, time::Duration};

pub type OrderRequestOpen<ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex> =
    OrderEvent<RequestOpen, ExchangeKey, InstrumentKey>;

pub type OrderRequestCancel<ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex> =
    OrderEvent<RequestCancel, ExchangeKey, InstrumentKey>;

pub type OrderResponseCancel<
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> = OrderEvent<Result<Cancelled, OrderError<AssetKey, InstrumentKey>>, ExchangeKey, InstrumentKey>;

pub type UnindexedOrderResponseCancel =
    OrderResponseCancel<ExchangeId, AssetNameExchange, InstrumentNameExchange>;

/// An amend as a strategy or a command asks for it: the order to amend, named by its key, and
/// what to change. The engine builds the [`OrderRequestAmend`] it sends from the order it tracks
/// under that key.
pub type OrderAmend<ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex> =
    OrderEvent<AmendPatch, ExchangeKey, InstrumentKey>;

/// An amend of a working order: see [`RequestAmend`].
pub type OrderRequestAmend<ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex> =
    OrderEvent<RequestAmend, ExchangeKey, InstrumentKey>;

/// The answer to an amend: the order as amended, or why it was not.
pub type OrderResponseAmend<
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> = OrderEvent<Result<Amended, OrderError<AssetKey, InstrumentKey>>, ExchangeKey, InstrumentKey>;

pub type UnindexedOrderResponseAmend =
    OrderResponseAmend<ExchangeId, AssetNameExchange, InstrumentNameExchange>;

/// Parameters for opening a new order.
///
/// # Warning: `reduce_only` Default Behavior
///
/// The `reduce_only` field defaults to [`ReduceOnly::No`], which means:
/// - A `Sell` order defaults to `SellToOpen` (open short / write option)
/// - A `Buy` order defaults to `BuyToOpen` (open long)
///
/// **For closing positions, callers MUST explicitly set `reduce_only` to
/// [`ReduceOnly::Position`]** (or [`ReduceOnly::PositionAndFreeBase`]).
/// Failure to do so on non-crypto instruments (equities, options) will:
/// - On non-margin accounts: result in a 422 rejection from the exchange
/// - On margin accounts: silently open a short position instead of closing the long
///
/// The `close_open_positions_with_market_orders` helper sets this correctly. A caller building
/// its own closing request must set it with [`with_reduce_only`](Self::with_reduce_only).
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// build one with [`RequestOpen::new`] and the `with_*` methods, and change a copy by assigning
/// its public fields.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct RequestOpen {
    pub side: Side,
    /// Limit price for the order. Required for Limit/StopLimit orders, and for
    /// TrailingStopFixedLimit orders, whose limit stays fixed while the trigger trails.
    /// `None` for Market/Stop/TrailingStop orders (which execute at market price when triggered),
    /// and for TrailingStopLimit orders, whose limit price follows from their stop and
    /// `limit_offset`. A price given with a Market order anyway is ignored, by the simulated venue
    /// and by the live clients that accept market orders.
    pub price: Option<Decimal>,
    pub quantity: Decimal,
    pub kind: OrderKind,
    pub time_in_force: TimeInForce,
    /// Target `PositionId` for this order in `OmsMode::Hedging`.
    ///
    /// For opening orders: the position this fill should open or add to.
    /// For closing orders: the position this fill should reduce or close.
    /// In `OmsMode::Netting`, leave as `None` (ignored).
    #[serde(default)]
    pub position_id: Option<PositionId>,
    /// Constrain this order to only reduce existing positions, never open new ones: see
    /// [`ReduceOnly`].
    ///
    /// Used by exchanges that require explicit open/close intent (Alpaca, Interactive
    /// Brokers, Schwab). Adapters derive venue-specific semantics from
    /// [`ReduceOnly::is_reduce_only`] + `side`, so both reduce-only values map alike:
    /// - not reduce-only, Buy  → BuyToOpen (open long / add to long)
    /// - not reduce-only, Sell → SellToOpen (open short / write option)
    /// - reduce-only, Buy      → BuyToClose (close short)
    /// - reduce-only, Sell     → SellToClose (close long)
    ///
    /// Exchanges that infer intent from positions (Binance, Deribit) may map this to
    /// their `reduceOnly` parameter or ignore it entirely.
    ///
    /// The `rustrade` engine enforces it on fills, whatever the venue did with it: a fill of a
    /// reduce-only order never grows or flips the engine's position. A fill larger than the
    /// opposite position is cut so the position lands flat, and the excess is reported rather
    /// than applied. See [`Trade::holding_move`](crate::trade::Trade::holding_move).
    ///
    /// `#[serde(default)]` so requests serialised before this field existed still load, and a
    /// `true` or `false` serialised before it was a [`ReduceOnly`] loads as
    /// [`ReduceOnly::Position`] or [`ReduceOnly::No`].
    #[serde(default)]
    pub reduce_only: ReduceOnly,

    /// Market state observed at the instant this request was created, if any was sampled.
    ///
    /// This is **decision-time provenance**, not an instruction to the venue. It records what the
    /// sender was looking at when it chose to trade, which is the one price a fill can be measured
    /// against after the fact — implementation shortfall is the difference between this and the
    /// price actually obtained.
    ///
    /// # Live venues must ignore this field
    ///
    /// No live exchange adapter reads it and none should: a venue prices a fill from its own book,
    /// and an adapter that forwarded these prices would be sending the client's view of the market
    /// back as an instruction. Every adapter in this crate leaves it untouched.
    ///
    /// # A simulated venue fills from it only when it has no book of its own
    ///
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) reads this **only** in
    /// [`VenueRegime::RequestPriced`](crate::exchange::mock::venue::VenueRegime::RequestPriced), where it
    /// has no market feed and this snapshot is its only price source. That is the regime
    /// [`MockExecution`](crate::client::mock::MockExecution) and
    /// [`MockExchange`](crate::exchange::mock::MockExchange) use: the request's snapshot is priced
    /// through the venue's [`FillModel`](crate::fill::FillModel), and without it a market order
    /// has no limit price to fall back on — the venue ignores `price` on an
    /// [`OrderKind::Market`] — so the venue can only reject.
    ///
    /// A [`MarketDriven`](crate::exchange::mock::venue::VenueRegime::MarketDriven) venue ignores it and
    /// prices from its own book, like a live one. This field is then decision-time provenance
    /// alone, and the difference between it and the price obtained is implementation shortfall.
    ///
    /// Sampling it at creation rather than at fill time is deliberate. It is the one instant with a
    /// well-defined position on a simulated timeline *for the sender*: everything the sender had
    /// seen by then is in it, and nothing it had not seen can be. What makes it safe for a venue to
    /// hold a book instead is that its driver paces the feed — routing each market event to the
    /// venue before the client that reacts to it sees the same event, and booking each request at
    /// the instant it arrives. A venue that sampled a stream it shares with the engine but does not
    /// pace could fill against prices from arbitrarily far in the future, which is why the regime
    /// is a property of how the venue is driven rather than a configuration flag.
    ///
    /// # `None` versus an empty snapshot
    ///
    /// `None` means no snapshot was taken — a live path, or a caller that constructed the request
    /// directly. `Some` holding a [`MarketSnapshot::is_empty`] snapshot means one was taken and the
    /// instrument had no price yet, which is what a cold start looks like. A `RequestPriced`
    /// simulated venue distinguishes the two in its rejection, because the fixes differ.
    ///
    /// `#[serde(default)]` so requests serialised before this field existed still load.
    #[serde(default)]
    pub market: Option<MarketSnapshot>,

    /// What this order does to a margin account's loans, or `None` to take the client's default.
    ///
    /// Only a margin client or a simulated venue with spot margin acts on a borrow or a repay; see
    /// [`MarginEffect`] for the three values. A client that cannot honour a `Some` refuses the
    /// order unsent with
    /// [`OrderError::UnsupportedMarginEffect`]:
    /// a cash or spot-only account takes `Some(NoSideEffect)` alone, and a client that cannot
    /// promise it (account-level margin, or implicit borrowing as under Hyperliquid's portfolio
    /// margin) takes no `Some` at all, `NoSideEffect` included. A caller that sets an effect on
    /// every order must leave it `None` for those venues.
    ///
    /// `#[serde(default)]` so requests serialised before this field existed still load.
    #[serde(default)]
    pub margin_effect: Option<MarginEffect>,

    /// How long after the open is sent its unfilled remainder is cancelled, or `None` to leave it
    /// working under its [`time_in_force`](Self::time_in_force).
    ///
    /// For a venue that takes no immediate-or-cancel order for an instrument (US options at some
    /// brokers take only day or good-till-cancelled), send a day limit with a short
    /// `cancel_after` instead. The venue is not told: this is an instruction to the driver that
    /// sends the order and to the `rustrade` engine, so it composes with any time in force, and a
    /// client that sends the request directly ignores it.
    ///
    /// # What happens at the deadline
    ///
    /// The `rustrade` crate's `ExecutionManager` (live) and `SimRunner` (simulated, on simulated
    /// time) start the timer when they send the open to the venue, so the time includes the
    /// request's latency. When it runs out they put an
    /// [`AccountEventKind::OrderDeadline`](crate::AccountEventKind::OrderDeadline) on the account
    /// stream, and the engine sends an ordinary cancel for whatever is still working:
    /// - an open order is cancelled, whatever it has filled so far;
    /// - an open the venue has not acknowledged yet is cancelled once it is acknowledged, because
    ///   some venues cancel only by their own order id;
    /// - an order being amended is cancelled by the id the venue last gave it;
    /// - an order already being cancelled is left to that cancel, with no second attempt if it
    ///   fails;
    /// - an order that has ended is left alone.
    ///
    /// A cancel the venue refuses, because the order filled first, is an ordinary refused cancel.
    /// [`Duration::ZERO`] cancels the order as soon as the venue acknowledges it.
    ///
    /// # Known limitations
    ///
    /// - The deadline lives in the driver's memory: a restart, or an order first seen in a
    ///   snapshot, has none. For a bound the venue enforces, use
    ///   [`TimeInForce::GoodTillDate`] where the venue takes it.
    /// - An amend does not restart the timer.
    /// - A simulated run fires no deadline after its last market or auxiliary event.
    /// - A drain (the engine's `Shutdown::AfterDrain`) drops every deadline still to come, and
    ///   sends no cancel for one that has run out: the driver accepts no more requests. A
    ///   draining run leaves such an order working.
    ///
    /// `#[serde(default)]` so requests serialised before this field existed still load.
    #[serde(default)]
    pub cancel_after: Option<Duration>,

    /// Options that one venue alone takes, such as an IB algo, or `None` for an order every venue
    /// can take as it is: see [`VenueOrderOptions`].
    ///
    /// Only the client for the venue the options name reads them. Every other client refuses the
    /// order unsent with [`OrderError::UnsupportedVenueOptions`], and so does a
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) unless told to fill such orders as
    /// the order without them, because placing it without them would work it differently from
    /// what its sender asked.
    ///
    /// `#[serde(default)]` so requests serialised before this field existed still load.
    #[serde(default)]
    pub venue_options: Option<VenueOrderOptions>,
}

impl RequestOpen {
    /// A request with no [`position_id`](Self::position_id), not
    /// [`reduce_only`](Self::reduce_only), no [`market`](Self::market) snapshot, no
    /// [`margin_effect`](Self::margin_effect), no [`cancel_after`](Self::cancel_after) and no
    /// [`venue_options`](Self::venue_options). Set those with the `with_*` methods.
    pub fn new(
        side: Side,
        price: Option<Decimal>,
        quantity: Decimal,
        kind: OrderKind,
        time_in_force: TimeInForce,
    ) -> Self {
        Self {
            side,
            price,
            quantity,
            kind,
            time_in_force,
            position_id: None,
            reduce_only: ReduceOnly::No,
            market: None,
            margin_effect: None,
            cancel_after: None,
            venue_options: None,
        }
    }

    /// This request with the [`position_id`](Self::position_id) it targets in
    /// `OmsMode::Hedging`.
    #[must_use]
    pub fn with_position_id(self, position_id: PositionId) -> Self {
        Self {
            position_id: Some(position_id),
            ..self
        }
    }

    /// This request with its [`reduce_only`](Self::reduce_only) set to `reduce_only`.
    #[must_use]
    pub fn with_reduce_only(self, reduce_only: ReduceOnly) -> Self {
        Self {
            reduce_only,
            ..self
        }
    }

    /// This request with the [`market`](Self::market) its sender observed when it created it.
    #[must_use]
    pub fn with_market(self, market: MarketSnapshot) -> Self {
        Self {
            market: Some(market),
            ..self
        }
    }

    /// This request with its [`margin_effect`](Self::margin_effect) set to `margin_effect`,
    /// instead of the client's default.
    #[must_use]
    pub fn with_margin_effect(self, margin_effect: MarginEffect) -> Self {
        Self {
            margin_effect: Some(margin_effect),
            ..self
        }
    }

    /// This request with its unfilled remainder cancelled `cancel_after` after it is sent: see
    /// [`cancel_after`](Self::cancel_after).
    #[must_use]
    pub fn with_cancel_after(self, cancel_after: Duration) -> Self {
        Self {
            cancel_after: Some(cancel_after),
            ..self
        }
    }

    /// The request's [`venue_options`](Self::venue_options) when they name a venue other than
    /// `venue`: options a client for `venue` refuses with
    /// [`OrderError::UnsupportedVenueOptions`].
    pub fn venue_options_not_for(&self, venue: ExchangeId) -> Option<&VenueOrderOptions> {
        self.venue_options
            .as_ref()
            .filter(|options| options.venue() != venue)
    }

    /// This request with the [`venue_options`](Self::venue_options) of the one venue that takes
    /// them, such as `IbkrOrderOptions` for IBKR.
    #[must_use]
    pub fn with_venue_options(self, venue_options: impl Into<VenueOrderOptions>) -> Self {
        Self {
            venue_options: Some(venue_options.into()),
            ..self
        }
    }
}

/// Whether an open order may only reduce the position it closes, and whether it may also trade
/// the account's free base beyond it. Set on [`RequestOpen::reduce_only`].
///
/// A venue that takes an open or close intent, or a reduce-only flag, is sent the same for both
/// reduce-only values: see [`Self::is_reduce_only`]. They differ in how the `rustrade` engine
/// books a fill larger than the position. It cuts the fill so the position lands flat either way
/// (see [`Trade::holding_move`](crate::trade::Trade::holding_move)), and then:
/// - for [`Position`](Self::Position), reads the excess as a mistake: logged at WARN, and
///   counted as a reduce-only fill cut;
/// - for [`PositionAndFreeBase`](Self::PositionAndFreeBase) on a spot instrument, reads it as a
///   trade of free base the order was sized to make, when the fill moved against the position or
///   the position was flat: logged at INFO, and counted apart. A fill that only grows the
///   position is read as a mistake, as for [`Position`](Self::Position).
///
/// # Serialised form
/// `"no"`, `"position"` or `"position_and_free_base"`. In a human-readable format such as JSON, a
/// `false` or `true`, the form before this type replaced a flag, loads as [`No`](Self::No) or
/// [`Position`](Self::Position). A binary format, which cannot say which of the two it holds,
/// reads the variant alone, as serde derives it.
///
/// `#[non_exhaustive]`, so a value can be added without breaking a caller. An adapter reads
/// [`Self::is_reduce_only`] rather than matching the values.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum ReduceOnly {
    /// The order may open or grow a position.
    #[default]
    No,
    /// The order only reduces the position it closes. Excess over the position is a mistake.
    Position,
    /// The order reduces the position it closes, and may trade base beyond it out of, or into,
    /// the account's free balance. Meant for spot instruments, spot margin included.
    ///
    /// The excess must continue the way the order reduces: past the position, or from flat.
    /// - A sell above a long, or from flat, sells free base: the base-fee remainder that a spot
    ///   position leaves out (see the `rustrade` engine's `EngineState::free_base`), or base the
    ///   account holds for another reason.
    /// - A buy above a short, or from flat, buys base the account owes outside the position, as
    ///   one sized to cover a short's loan and its interest in base does.
    ///
    /// Size it from the base the account holds, or owes, outside the position, so the excess
    /// never sells more than the account has. The engine does not check the size: it takes the
    /// excess as the order was sized. A fill that only grows the position, a buy while long or a
    /// sell while short, reduces nothing, and is booked as for [`Position`](Self::Position).
    ///
    /// A venue that enforces reduce-only itself, rather than ignoring it, may refuse or trim
    /// the excess. On a derivative, which has no free base, the engine books excess as for
    /// [`Position`](Self::Position).
    PositionAndFreeBase,
}

impl ReduceOnly {
    /// Whether the order may only reduce a position: anything but [`No`](Self::No). The intent
    /// or flag an adapter sends the venue.
    pub const fn is_reduce_only(self) -> bool {
        !matches!(self, Self::No)
    }
}

/// [`ReduceOnly`]'s serialised form: every value is written through it, and read back through it
/// in a format that is not human-readable. A binary format stores a variant's index, so a value
/// is only ever added at the end, and never reordered or removed.
#[derive(Deserialize, Serialize)]
#[serde(rename = "ReduceOnly", rename_all = "snake_case")]
enum ReduceOnlyVariant {
    No,
    Position,
    PositionAndFreeBase,
}

// Matched exhaustively, so a value added to `ReduceOnly` does not build until it is added here.
impl From<ReduceOnly> for ReduceOnlyVariant {
    fn from(reduce_only: ReduceOnly) -> Self {
        match reduce_only {
            ReduceOnly::No => Self::No,
            ReduceOnly::Position => Self::Position,
            ReduceOnly::PositionAndFreeBase => Self::PositionAndFreeBase,
        }
    }
}

impl From<ReduceOnlyVariant> for ReduceOnly {
    fn from(variant: ReduceOnlyVariant) -> Self {
        match variant {
            ReduceOnlyVariant::No => Self::No,
            ReduceOnlyVariant::Position => Self::Position,
            ReduceOnlyVariant::PositionAndFreeBase => Self::PositionAndFreeBase,
        }
    }
}

impl Serialize for ReduceOnly {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ReduceOnlyVariant::from(*self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ReduceOnly {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ReduceOnlyVisitor;

        impl serde::de::Visitor<'_> for ReduceOnlyVisitor {
            type Value = ReduceOnly;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(r#""no", "position", "position_and_free_base", or a bool"#)
            }

            fn visit_bool<E: serde::de::Error>(self, reduce_only: bool) -> Result<Self::Value, E> {
                Ok(if reduce_only {
                    ReduceOnly::Position
                } else {
                    ReduceOnly::No
                })
            }

            fn visit_str<E: serde::de::Error>(self, name: &str) -> Result<Self::Value, E> {
                match name {
                    "no" => Ok(ReduceOnly::No),
                    "position" => Ok(ReduceOnly::Position),
                    "position_and_free_base" => Ok(ReduceOnly::PositionAndFreeBase),
                    _ => Err(E::unknown_variant(
                        name,
                        &["no", "position", "position_and_free_base"],
                    )),
                }
            }
        }

        // Only a self-describing format can say whether it holds a flag or a name.
        if deserializer.is_human_readable() {
            deserializer.deserialize_any(ReduceOnlyVisitor)
        } else {
            ReduceOnlyVariant::deserialize(deserializer).map(Self::from)
        }
    }
}

#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Default, Deserialize, Serialize, Constructor,
)]
pub struct RequestCancel {
    /// How the venue addresses the order to cancel, when that is known.
    ///
    /// Three cases, and a client must distinguish all three:
    /// - `None` -- the order is still in flight, so the venue has acknowledged nothing and there
    ///   is no identifier to cancel by.
    /// - `Some(VenueOrderId::Assigned(id))` -- cancel by the venue's identifier.
    /// - `Some(VenueOrderId::ClientAssigned)` -- the venue accepted the order without assigning an
    ///   identifier; cancel by the `ClientOrderId` in the request's key.
    ///
    /// Collapsing the last two into `None` would leave a client unable to tell "nothing to cancel"
    /// from "cancel by client id".
    pub id: Option<VenueOrderId>,
}

/// Cancels on one exchange, and the opens to send only once every one of them has been answered.
///
/// For a pair of requests that must not race: an exit that a resting stop would block or flip, or a
/// stop moved to a new trigger without two ever resting at once. Requests sent separately reach the
/// venue in no guaranteed order. A group's opens are held back until each of its cancels has its
/// answer, and are then sent, or dropped, as [`on_cancel_failure`](Self::on_cancel_failure) says.
///
/// # What is and is not guaranteed
/// - **Order.** No open leaves before every cancel in its group has been answered. The cancels go
///   out together, and so do the opens.
/// - **Not atomic.** Between the cancels' answers and the opens' arrival, nothing in the group
///   rests: a stop being moved leaves its position unprotected for one round trip to the venue.
///   A group of one cancel and one open that the client can send as one venue request (see
///   [`ExecutionClient::cancel_replace`](crate::client::ExecutionClient::cancel_replace)) is sent
///   that way, which takes that round trip out. The venue still cancels before it places, so even
///   then the two never rest together and the open is not placed atomically with the cancel.
/// - **Only within the group.** Requests outside it, including other groups, are not ordered
///   against it, except a cancel of one of its held opens (below).
/// - **A held open can be cancelled before it leaves.** The venue has never seen it, so a cancel
///   naming it, sent alone or in another group, is answered by the engine's execution side and
///   never sent: cancelled, with nothing filled, and the venue's identifier in the answer is the
///   order's client order id, since the venue never assigned one. The open leaves its group, and
///   the group's other opens are unaffected.
/// - **A group that cancels a held open takes its place.** Its opens wait for everything the
///   held open waited for, its group's cancels and anything that group waited for in turn, as
///   well as for its own cancels, and are sent or dropped by its own
///   [`on_cancel_failure`](Self::on_cancel_failure). A cancel of that group's that had already
///   failed before this group was sent counts as well, since it would have decided the held
///   open. A stop moved as `[cancel S1] -> [open S2]`
///   and then replaced by an exit as `[cancel S2] -> [open exit]` sends the exit only once S1's
///   cancel succeeded: an exit sent while S1 might still fill could double the position. Such a
///   group is never sent as one venue request.
/// - **Only a held open.** An open that has left, whether its group's cancels were answered or
///   it went with them as one venue request, is in flight like any other, and a cancel sent for
///   it before the venue acknowledges it may find no order.
/// - **One answer per leg.** Each cancel is answered as a cancel sent alone would be, or as above
///   when it names a held open. Each open is answered as an open sent alone would be, or, when it
///   is dropped, with an inactive order whose error is
///   [`NotPlacedReason::CancelFailed`](crate::error::NotPlacedReason::CancelFailed). An open
///   cancelled while held has its cancel's answer as its only answer.
///
/// # Valid groups
/// At least one cancel, at least one open, and every leg on one exchange: see
/// [`exchange`](Self::exchange).
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// build one with [`CancelThenOpen::new`] and [`with_on_cancel_failure`](Self::with_on_cancel_failure).
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct CancelThenOpen<ExchangeKey = ExchangeIndex, InstrumentKey = InstrumentIndex> {
    /// The cancels to send first, together.
    pub cancels: Vec<OrderRequestCancel<ExchangeKey, InstrumentKey>>,
    /// The opens to send once every cancel has been answered.
    pub opens: Vec<OrderRequestOpen<ExchangeKey, InstrumentKey>>,
    /// What to do with the opens when a cancel fails.
    ///
    /// `#[serde(default)]`, so a group serialised without it loads with the safe default.
    #[serde(default)]
    pub on_cancel_failure: OnCancelFailure,
}

impl<ExchangeKey, InstrumentKey> CancelThenOpen<ExchangeKey, InstrumentKey> {
    /// Send `cancels`, then `opens` once every cancel has been answered, dropping the opens if a
    /// cancel fails ([`OnCancelFailure::DropOpens`]).
    pub fn new(
        cancels: Vec<OrderRequestCancel<ExchangeKey, InstrumentKey>>,
        opens: Vec<OrderRequestOpen<ExchangeKey, InstrumentKey>>,
    ) -> Self {
        Self {
            cancels,
            opens,
            on_cancel_failure: OnCancelFailure::default(),
        }
    }

    /// Set what to do with the opens when a cancel fails.
    #[must_use]
    pub fn with_on_cancel_failure(self, on_cancel_failure: OnCancelFailure) -> Self {
        Self {
            on_cancel_failure,
            ..self
        }
    }

    /// The exchange every leg is on.
    ///
    /// # Errors
    /// A [`CancelThenOpenError`] if the group has no cancel, has no open, or names more than one
    /// exchange.
    pub fn exchange(&self) -> Result<&ExchangeKey, CancelThenOpenError>
    where
        ExchangeKey: PartialEq,
    {
        let first = self.cancels.first().ok_or(CancelThenOpenError::NoCancels)?;
        if self.opens.is_empty() {
            return Err(CancelThenOpenError::NoOpens);
        }
        let exchange = &first.key.exchange;
        let one_exchange = self
            .cancels
            .iter()
            .map(|cancel| &cancel.key.exchange)
            .chain(self.opens.iter().map(|open| &open.key.exchange))
            .all(|leg| leg == exchange);
        if one_exchange {
            Ok(exchange)
        } else {
            Err(CancelThenOpenError::MixedExchanges)
        }
    }
}

/// What a [`CancelThenOpen`] group does with its opens when one of its cancels fails.
///
/// A cancel fails when its answer is any error: the order already filled, already cancelled or
/// expired, not found, or a rejection. The likeliest failure is that the order has already filled,
/// which is exactly when sending an exit or a replacement is wrong, hence the default.
///
/// An answer that leaves unknown whether the order still works (a lost answer or a timeout, or
/// the venue saying only that the order is not live: see
/// [`OrderError::is_cancel_outcome_unknown`](crate::error::OrderError::is_cancel_outcome_unknown))
/// does not decide the group at once. The engine's execution manager looks the order up, and the
/// group waits for that settlement: the cancel succeeded if the venue lists the order cancelled,
/// whoever cancelled it, and failed if it lists it filled, expired or rejected, still live, or the
/// lookups cannot settle it.
///
/// Deliberately exhaustive: a new policy is a breaking change, so no code that sequences a group
/// falls back to one it was not written for.
#[derive(
    Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Default, Deserialize, Serialize,
)]
pub enum OnCancelFailure {
    /// Send none of the opens. Each is answered with an inactive order whose error is
    /// [`NotPlacedReason::CancelFailed`](crate::error::NotPlacedReason::CancelFailed), naming the
    /// cancel that failed: one of the group's own, or one it waited for in place of a held open it
    /// cancelled (see [`CancelThenOpen`]).
    #[default]
    DropOpens,
    /// Send the opens anyway, once every cancel has been answered.
    SendOpens,
}

/// Why a [`CancelThenOpen`] group is not valid.
#[non_exhaustive]
#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    Deserialize,
    Serialize,
    thiserror::Error,
)]
pub enum CancelThenOpenError {
    /// The group has no cancel, so there is nothing for its opens to wait on.
    #[error("a CancelThenOpen group needs at least one cancel")]
    NoCancels,
    /// The group has no open.
    #[error("a CancelThenOpen group needs at least one open")]
    NoOpens,
    /// The legs name more than one exchange. A group is sequenced by one exchange's execution
    /// link, which cannot order requests sent through another.
    #[error("every leg of a CancelThenOpen group must be on one exchange")]
    MixedExchanges,
}

/// The answer to a cancel and an open that a venue carried out as one request: see
/// [`ExecutionClient::cancel_replace`](crate::client::ExecutionClient::cancel_replace).
///
/// One answer per leg, each as the leg sent alone would have been answered.
#[derive(Debug, Clone, PartialEq)]
pub struct CancelReplaceAnswer {
    /// The cancel's answer, as [`cancel_order`](crate::client::ExecutionClient::cancel_order)
    /// would have given it.
    pub cancel: UnindexedOrderResponseCancel,
    /// The open's answer, as [`open_order`](crate::client::ExecutionClient::open_order) would
    /// have given it.
    ///
    /// `None` only when the cancel failed under [`OnCancelFailure::DropOpens`] and the venue did
    /// not attempt the open. The open was not placed, and is answered as a dropped open of a
    /// [`CancelThenOpen`] group is.
    pub open: Option<Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::order::{
        OrderKey,
        id::{ClientOrderId, StrategyId},
    };
    use rust_decimal_macros::dec;

    fn limit() -> RequestOpen {
        RequestOpen::new(
            Side::Sell,
            Some(dec!(101)),
            dec!(2),
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: false },
        )
    }

    #[test]
    fn new_sets_the_given_fields_and_defaults_the_rest() {
        let request = limit();

        assert_eq!(request.side, Side::Sell);
        assert_eq!(request.price, Some(dec!(101)));
        assert_eq!(request.quantity, dec!(2));
        assert_eq!(request.kind, OrderKind::Limit);
        assert_eq!(
            request.time_in_force,
            TimeInForce::GoodUntilCancelled { post_only: false }
        );
        assert_eq!(request.position_id, None);
        assert_eq!(request.reduce_only, ReduceOnly::No);
        assert_eq!(request.market, None);
        assert_eq!(request.margin_effect, None);
        assert_eq!(request.cancel_after, None);
        assert_eq!(request.venue_options, None);
        assert_eq!(
            request
                .with_cancel_after(Duration::from_secs(5))
                .cancel_after,
            Some(Duration::from_secs(5))
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn a_request_serialised_without_a_cancel_after_still_loads() {
        let mut json = serde_json::to_value(limit()).unwrap();
        json.as_object_mut().unwrap().remove("cancel_after");

        let request: RequestOpen = serde_json::from_value(json).unwrap();

        assert_eq!(request.cancel_after, None);
    }

    /// Venue options are set by the venue's own type, and named as not for any other venue.
    #[test]
    fn venue_options_are_not_for_another_venue() {
        use crate::order::venue_options::{IbkrOrderOptions, VenueOrderOptions, ibkr_adaptive};

        assert_eq!(
            limit().venue_options_not_for(ExchangeId::AlpacaBroker),
            None
        );

        let request = limit().with_venue_options(IbkrOrderOptions::new());
        assert_eq!(
            request.venue_options,
            Some(VenueOrderOptions::Ibkr(IbkrOrderOptions::new()))
        );
        assert_eq!(request.venue_options_not_for(ExchangeId::Ibkr), None);

        let request = limit().with_venue_options(ibkr_adaptive());
        assert_eq!(
            request.venue_options_not_for(ExchangeId::BinanceSpot),
            Some(&ibkr_adaptive())
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn a_request_serialised_without_venue_options_still_loads() {
        let mut json = serde_json::to_value(limit()).unwrap();
        json.as_object_mut().unwrap().remove("venue_options");

        let request: RequestOpen = serde_json::from_value(json).unwrap();

        assert_eq!(request.venue_options, None);
    }

    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn a_request_serialised_without_a_margin_effect_still_loads() {
        let mut json = serde_json::to_value(limit()).unwrap();
        json.as_object_mut().unwrap().remove("margin_effect");

        let request: RequestOpen = serde_json::from_value(json).unwrap();

        assert_eq!(request.margin_effect, None);
    }

    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn reduce_only_round_trips_by_name_and_loads_a_flag() {
        for (reduce_only, name) in [
            (ReduceOnly::No, "no"),
            (ReduceOnly::Position, "position"),
            (ReduceOnly::PositionAndFreeBase, "position_and_free_base"),
        ] {
            let json = serde_json::to_value(limit().with_reduce_only(reduce_only)).unwrap();
            assert_eq!(json["reduce_only"], name);
            let loaded: RequestOpen = serde_json::from_value(json).unwrap();
            assert_eq!(loaded.reduce_only, reduce_only);
        }

        for (flag, reduce_only) in [(false, ReduceOnly::No), (true, ReduceOnly::Position)] {
            let mut json = serde_json::to_value(limit()).unwrap();
            json["reduce_only"] = flag.into();
            let loaded: RequestOpen = serde_json::from_value(json).unwrap();
            assert_eq!(loaded.reduce_only, reduce_only);
        }

        let mut json = serde_json::to_value(limit()).unwrap();
        json.as_object_mut().unwrap().remove("reduce_only");
        let loaded: RequestOpen = serde_json::from_value(json).unwrap();
        assert_eq!(loaded.reduce_only, ReduceOnly::No);

        let mut json = serde_json::to_value(limit()).unwrap();
        json["reduce_only"] = "sometimes".into();
        let error = serde_json::from_value::<RequestOpen>(json).unwrap_err();
        assert!(error.to_string().contains("sometimes"), "{error}");

        // Neither a name nor a flag: the error says what would have been read.
        let mut json = serde_json::to_value(limit()).unwrap();
        json["reduce_only"] = 1.into();
        let error = serde_json::from_value::<RequestOpen>(json).unwrap_err();
        assert!(
            error
                .to_string()
                .contains(r#""no", "position", "position_and_free_base", or a bool"#),
            "{error}"
        );
    }

    /// A deserializer that reads its inner one as a binary format would: not human-readable, so
    /// it reads a value by the shape asked for, as an enum.
    struct NotHumanReadable<D>(D);

    impl<'de, D: Deserializer<'de>> Deserializer<'de> for NotHumanReadable<D> {
        type Error = D::Error;

        fn deserialize_any<V: serde::de::Visitor<'de>>(
            self,
            _: V,
        ) -> Result<V::Value, Self::Error> {
            Err(serde::de::Error::custom(
                "a binary format cannot deserialize_any",
            ))
        }

        fn deserialize_enum<V: serde::de::Visitor<'de>>(
            self,
            name: &'static str,
            variants: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            self.0.deserialize_enum(name, variants, visitor)
        }

        fn is_human_readable(&self) -> bool {
            false
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
            option unit unit_struct newtype_struct seq tuple tuple_struct map struct identifier
            ignored_any
        }
    }

    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn a_binary_format_reads_reduce_only_as_a_variant() {
        for reduce_only in [
            ReduceOnly::No,
            ReduceOnly::Position,
            ReduceOnly::PositionAndFreeBase,
        ] {
            let written = serde_json::to_value(reduce_only).unwrap();
            assert_eq!(
                ReduceOnly::deserialize(NotHumanReadable(&written)).unwrap(),
                reduce_only
            );
        }
        // A flag has no variant to read.
        assert!(ReduceOnly::deserialize(NotHumanReadable(&serde_json::Value::Bool(true))).is_err());
    }

    /// A binary format stores a variant's index, not its name, so the indices are pinned: a
    /// reordered value would read stored data back as another.
    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn a_binary_format_reads_reduce_only_by_its_variant_index() {
        use serde::de::value::{Error, U32Deserializer};

        let read =
            |index| ReduceOnly::deserialize(NotHumanReadable(U32Deserializer::<Error>::new(index)));
        assert_eq!(read(0).unwrap(), ReduceOnly::No);
        assert_eq!(read(1).unwrap(), ReduceOnly::Position);
        assert_eq!(read(2).unwrap(), ReduceOnly::PositionAndFreeBase);
        assert!(read(3).is_err());
    }

    #[test]
    fn only_no_is_not_reduce_only() {
        assert!(!ReduceOnly::No.is_reduce_only());
        assert!(ReduceOnly::Position.is_reduce_only());
        assert!(ReduceOnly::PositionAndFreeBase.is_reduce_only());
    }

    #[test]
    fn with_methods_set_only_their_own_field() {
        // Every optional field away from its default, so a builder that reset another field
        // would show.
        let set = RequestOpen {
            position_id: Some(PositionId::new("a")),
            reduce_only: ReduceOnly::Position,
            market: Some(MarketSnapshot::from_last_price(Some(dec!(100)))),
            margin_effect: Some(MarginEffect::Borrow),
            ..limit()
        };

        assert_eq!(
            set.clone().with_position_id(PositionId::new("b")),
            RequestOpen {
                position_id: Some(PositionId::new("b")),
                ..set.clone()
            }
        );
        assert_eq!(
            set.clone()
                .with_reduce_only(ReduceOnly::PositionAndFreeBase),
            RequestOpen {
                reduce_only: ReduceOnly::PositionAndFreeBase,
                ..set.clone()
            }
        );
        let market = MarketSnapshot::from_last_price(Some(dec!(200)));
        assert_eq!(
            set.clone().with_market(market),
            RequestOpen {
                market: Some(market),
                ..set.clone()
            }
        );
        assert_eq!(
            set.clone().with_margin_effect(MarginEffect::Repay),
            RequestOpen {
                margin_effect: Some(MarginEffect::Repay),
                ..set
            }
        );

        // And each sets its field from the default.
        assert_eq!(
            limit().with_position_id(PositionId::NETTING).position_id,
            Some(PositionId::NETTING)
        );
        assert_eq!(
            limit().with_reduce_only(ReduceOnly::Position).reduce_only,
            ReduceOnly::Position
        );
        assert_eq!(limit().with_market(market).market, Some(market));
        assert_eq!(
            limit()
                .with_margin_effect(MarginEffect::Repay)
                .margin_effect,
            Some(MarginEffect::Repay)
        );
    }

    fn cancel_on(exchange: ExchangeId) -> OrderRequestCancel<ExchangeId, InstrumentNameExchange> {
        OrderRequestCancel {
            key: OrderKey {
                exchange,
                instrument: InstrumentNameExchange::new("btc_usdt"),
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new("stop"),
            },
            state: RequestCancel { id: None },
        }
    }

    fn open_on(exchange: ExchangeId) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
        OrderRequestOpen {
            key: OrderKey {
                exchange,
                instrument: InstrumentNameExchange::new("btc_usdt"),
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new("exit"),
            },
            state: limit(),
        }
    }

    /// A group is valid with at least one cancel and one open, all on one exchange, whichever leg
    /// names another.
    #[test]
    fn cancel_then_open_exchange_validates_the_group() {
        use ExchangeId::{BinanceSpot as A, Kraken as B};

        let group = |cancels: Vec<ExchangeId>, opens: Vec<ExchangeId>| {
            CancelThenOpen::new(
                cancels.into_iter().map(cancel_on).collect(),
                opens.into_iter().map(open_on).collect(),
            )
        };
        assert_eq!(group(vec![A, A], vec![A, A]).exchange(), Ok(&A));
        assert_eq!(
            group(vec![], vec![A]).exchange(),
            Err(CancelThenOpenError::NoCancels)
        );
        assert_eq!(
            group(vec![A], vec![]).exchange(),
            Err(CancelThenOpenError::NoOpens)
        );
        for (cancels, opens) in [
            (vec![A, B], vec![A]),
            (vec![A], vec![A, B]),
            (vec![A], vec![B]),
        ] {
            assert_eq!(
                group(cancels.clone(), opens.clone()).exchange(),
                Err(CancelThenOpenError::MixedExchanges),
                "{cancels:?} then {opens:?}"
            );
        }
    }

    /// A group drops its opens on a failed cancel unless told otherwise, including one
    /// deserialised without the field.
    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn cancel_then_open_drops_opens_by_default() {
        let group = CancelThenOpen::new(
            vec![cancel_on(ExchangeId::BinanceSpot)],
            vec![open_on(ExchangeId::BinanceSpot)],
        );
        assert_eq!(group.on_cancel_failure, OnCancelFailure::DropOpens);
        assert_eq!(
            group
                .clone()
                .with_on_cancel_failure(OnCancelFailure::SendOpens)
                .on_cancel_failure,
            OnCancelFailure::SendOpens
        );

        let mut json = serde_json::to_value(&group).unwrap();
        json.as_object_mut().unwrap().remove("on_cancel_failure");
        let loaded: CancelThenOpen<ExchangeId, InstrumentNameExchange> =
            serde_json::from_value(json).unwrap();
        assert_eq!(loaded, group);
    }
}
