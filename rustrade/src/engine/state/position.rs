use derive_more::Constructor;
use jiff::Timestamp;
use rust_decimal::Decimal;
pub use rustrade_execution::order::id::PositionId;
use rustrade_execution::{
    order::id::OrderId,
    trade::{AssetFees, Trade, TradeId},
};
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, SameAsset, name::AssetNameInternal},
    corporate_action::SplitRatio,
    instrument::{InstrumentIndex, name::InstrumentNameInternal},
};
use rustrade_integration::collection::FnvIndexMap;
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use thiserror::Error;
use tracing::{error, warn};

mod checkpoint;
mod drift;
mod venue;
pub use checkpoint::{CheckpointMismatch, EngineCheckpoint, PositionCheckpoint};
pub use drift::PositionDrift;
pub use venue::{SkippedVenuePosition, VenuePositionSeeds, VenuePositionSkipReason};

/// Order Management System mode governing how positions are tracked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
pub enum OmsMode {
    /// At most one position per instrument. Trades that cross zero flip the
    /// position. This is the default and is backward-compatible with the
    /// original `PositionManager` behaviour.
    #[default]
    Netting,
    /// Multiple concurrent positions per instrument, each identified by a
    /// `PositionId` derived from the opening order's `ClientOrderId`.
    ///
    /// Enable via [`EngineStateBuilder::oms_mode`](crate::engine::state::builder::EngineStateBuilder::oms_mode).
    /// Note that `OmsMode` is applied uniformly to all instruments; per-instrument
    /// override is a future enhancement.
    Hedging,
}

/// How a broker rounds a share count a split leaves fractional. Defined in
/// [`rustrade_instrument::corporate_action`] so a simulated venue applies the same policy as the
/// engine; re-exported here, where the engine applies it. Under
/// [`Floor`](SplitRoundingPolicy::Floor), the disposed fraction of a [`Position`] is reported via
/// [`SplitResult::remainder`] for the caller to reconcile against the broker's cash in lieu.
pub use rustrade_instrument::corporate_action::SplitRoundingPolicy;

/// Outcome of [`Position::apply_split`].
///
/// A `struct` (rather than a bare `Decimal`) so the contract can grow without a breaking
/// signature change. `#[non_exhaustive]` enforces that promise — adding a field stays
/// non-breaking because downstream callers cannot construct or exhaustively destructure it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[non_exhaustive]
pub struct SplitResult {
    /// Post-split fractional shares disposed by `Floor` rounding.
    ///
    /// Defined as `(quantity_abs × ratio) − floor(quantity_abs × ratio)`, i.e. the fractional
    /// part of the scaled share count, expressed in **post-split share units**. Always `< 1`.
    /// It is `0` under [`SplitRoundingPolicy::Fractional`] and for any split that leaves a whole
    /// share count (including all forward splits applied to a whole-share position).
    ///
    /// Value it at the **post-split** `price_entry_average` (`= old_avg / ratio`, the position's
    /// `price_entry_average` *after* [`Position::apply_split`] returns) to obtain the cost basis
    /// of the disposed sliver.
    pub remainder: Decimal,

    /// `true` iff the eager post-split `pnl_unrealised` recompute overflowed `Decimal` and was
    /// set to `0` instead of panicking.
    ///
    /// The split itself (`quantity_abs` / `price_entry_average` / `quantity_abs_max`) is **always**
    /// applied — this flags only that the derived, already-approximate `pnl_unrealised` snapshot
    /// (see [`Position::apply_split`]'s `last_price` docs) could not be represented from an extreme
    /// `last_price` and was zeroed, exactly as when no `last_price` is available. It self-corrects
    /// on the next market tick. The caller (handler) should emit a `warn!`; it is **never** a reason
    /// to reject or retry the split. `#[serde(default)]` keeps this forward-compatible for any
    /// downstream consumer that persists a `SplitResult` directly (the engine itself does not
    /// persist it); default `false` = no overflow.
    #[serde(default)]
    pub pnl_unrealised_overflowed: bool,
}

/// Error from [`Position::apply_split`] / [`Position::validate_split`].
///
/// The ratio is a [`SplitRatio`] (always `> 0`), so a degenerate ratio is unconstructible — the
/// only remaining failure is `Decimal` **overflow** when an extreme ratio or quantity drives a
/// rescaled value past `Decimal::MAX`. [`Position::apply_split`] computes every rescaled field
/// *before* committing any, so an `Err` leaves the [`Position`] **unmutated** (all-or-nothing).
///
/// `#[non_exhaustive]`: further split-failure causes can be added without breaking downstream
/// exhaustive matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum SplitError {
    /// The split arithmetic overflowed `Decimal` — one of `quantity_abs × ratio`,
    /// `price_entry_average ÷ ratio`, or `quantity_abs_max × ratio` exceeded `Decimal::MAX`. The
    /// [`Position`] is left unmutated; the caller should surface this as an observable failure
    /// (the feed produced an unrepresentable ratio/quantity) rather than proceed.
    #[error("split arithmetic overflowed Decimal (ratio or quantity too large to represent)")]
    Overflow,
}

/// Outcome of [`Position::update_pnl_unrealised`]: whether the checked `pnl_unrealised` recompute
/// succeeded or overflowed `Decimal`.
///
/// `#[must_use]` so a caller cannot silently ignore an overflow (the per-tick market path warns on
/// it); `#[non_exhaustive]` per library convention, so a future outcome can be added without
/// breaking downstream exhaustive matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
#[non_exhaustive]
pub enum PnlUnrealisedUpdate {
    /// The checked recompute succeeded and `pnl_unrealised` was updated to the new value.
    Updated,
    /// The checked recompute overflowed `Decimal`; the previous `pnl_unrealised` was **held**
    /// unchanged (the basis is unaltered on a market tick, so the last-good value beats a
    /// fabricated `0`). See [`Position::update_pnl_unrealised`].
    Overflowed,
}

/// Outcome of [`Position::update_pnl_realised`]: whether the checked `pnl_realised` update
/// succeeded or overflowed `Decimal`.
///
/// `#[must_use]` so a caller cannot silently ignore an overflow (`update_pnl_realised` itself warns
/// on it); `#[non_exhaustive]` per library convention, so a future outcome can be added without
/// breaking downstream exhaustive matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
#[non_exhaustive]
pub enum PnlRealisedUpdate {
    /// The checked update succeeded and the cumulative `pnl_realised` was advanced.
    Updated,
    /// The checked update overflowed `Decimal`; the previous cumulative `pnl_realised` was **held**
    /// unchanged and this close's realised contribution was **not** applied. Unlike the unrealised
    /// path there is no safe fallback for a booked, monotonic ledger — `0` would erase real
    /// accumulated PnL and saturating would freeze a meaningless ceiling — so the last-good total
    /// is kept. See [`Position::update_pnl_realised`].
    Overflowed,
}

/// Which of a [`Position`]'s carry amounts a cash flow is added to. See [`AssetCarry`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CarrySlot<AssetKey> {
    /// The instrument's quote asset: [`Position::carry`].
    Quote,
    /// The instrument's base asset: [`AssetCarry::base`].
    Base,
    /// Any other asset: [`AssetCarry::other`].
    Other(AssetKey),
}

/// The carry a [`Position`] has accrued in assets other than its instrument's quote asset.
///
/// A margin short borrows the base asset and the venue charges interest in it, so the cost is a
/// quantity of base, not of quote. What it costs in quote is known only when the borrowed asset is
/// bought back: the quantity times the price it is bought back at. So the base amount is kept as
/// it was charged and valued at the exit price, by
/// [`Position::pnl_realised_net`] while the position is open and by [`PositionExited`] when it
/// closed. An amount in any other asset, such as BNB, has no price the engine knows: it is kept
/// apart and never converted.
///
/// The base slot assumes a linear instrument settled in its quote asset, whose PnL is
/// `price x quantity` in quote. A flow in a settlement asset that is neither the base nor the quote
/// asset lands in [`other`](Self::other).
///
/// Every amount is signed (positive = received), as [`Position::carry`] is.
///
/// A split does not rescale it: the base amount counts the borrowed asset itself. `other` is a
/// list rather than a map so the key needs no `Ord` or `Hash` and serialises as an array of pairs
/// whatever its type; the order is the order of first charge and takes part in equality and
/// hashing.
///
/// `#[non_exhaustive]`: construct with [`Default`] and set the fields, so a field can be added
/// without a breaking change.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AssetCarry<AssetKey> {
    /// Carry in the instrument's base asset, in units of that asset.
    pub base: Decimal,
    /// Carry in any other asset, by asset, in the order each asset was first charged. One entry
    /// per asset. Never converted to the quote asset, so it is in no PnL figure or tear sheet.
    pub other: Vec<(AssetKey, Decimal)>,
}

// Not derived: a derive would require `AssetKey: Default`.
impl<AssetKey> Default for AssetCarry<AssetKey> {
    fn default() -> Self {
        Self {
            base: Decimal::ZERO,
            other: Vec::new(),
        }
    }
}

impl<AssetKey> AssetCarry<AssetKey> {
    /// `base` valued at `price`, the price of one unit of the base asset in the quote asset.
    /// `None` if the product overflows `Decimal`.
    ///
    /// `price` is not multiplied by the instrument's contract size: the carry is a quantity of the
    /// borrowed asset itself, not of contracts.
    pub fn base_value_at(&self, price: Decimal) -> Option<Decimal> {
        self.base.checked_mul(price)
    }

    /// Whether no non-quote carry has accrued.
    pub fn is_empty(&self) -> bool {
        self.base.is_zero() && self.other.is_empty()
    }
}

/// Why a position's net PnL could not be worked out.
///
/// `#[non_exhaustive]`: a further reason can be added without breaking downstream exhaustive
/// matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum NetPnlError {
    /// A sum or product overflowed `Decimal`, which needs a value near `Decimal::MAX` (~7.9e28).
    #[error("net PnL overflowed Decimal")]
    Overflow,
    /// The position has base-asset carry but no exit price to value it at: it was removed without
    /// a closing trade, as a reverse split rounding it to zero does.
    #[error("base-asset carry cannot be valued: the position has no exit price")]
    BaseCarryUnpriced,
}

/// Outcome of applying a cash flow to a [`Position`]'s [`carry`](Position::carry), from
/// [`InstrumentState::update_from_cash_flow`](super::instrument::InstrumentState::update_from_cash_flow).
/// [`Position::apply_carry`] returns only [`Applied`](Self::Applied) or
/// [`Overflowed`](Self::Overflowed).
///
/// Every outcome but `Applied` leaves the positions unchanged. The flow stays on the account feed
/// either way, so a consumer can still attribute one the engine did not.
///
/// [`EngineState::update_from_account`](crate::engine::state::EngineState::update_from_account)
/// returns it in [`CashFlowRouted::Instrument`](super::instrument::CashFlowRouted::Instrument),
/// and the engine's audit carries it as
/// [`EngineOutput::CashFlowRouted`](crate::engine::EngineOutput::CashFlowRouted).
///
/// `#[must_use]` so a caller cannot silently ignore a flow that was not applied;
/// `#[non_exhaustive]` so a future outcome can be added without breaking downstream exhaustive
/// matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[must_use]
#[non_exhaustive]
pub enum CarryUpdate {
    /// The flow was added to the open position's carry.
    Applied,
    /// Adding the flow overflowed `Decimal`, so carry **held** its previous value. Needs a value
    /// near `Decimal::MAX` (~7.9e28), so effectively unreachable with real data.
    Overflowed,
    /// The instrument has no open position, as when funding posts just after a close.
    NoOpenPosition,
    /// The flow predates the open position's `time_enter`, so it belongs to an earlier position on
    /// the instrument, or to the carry seeded with this one.
    BeforeEntry,
    /// The flow is the charge on a new loan, stamped before the open position's `time_enter` in a
    /// period the position entered within, so it may be the position's. But the period began
    /// before [`PositionManager::time_history_start`] or the session start, so an earlier position
    /// on the instrument may have taken the loan, or the charge may be in carry seeded with this
    /// one. A position a flip opened is in this case for its entry period, unless the flip fell
    /// exactly at the period's start: the position the flip closed was open in it too.
    BeforeHistory,
    /// The flow names the loan it is the charge on
    /// ([`CashFlow::loan`](rustrade_execution::cash_flow::CashFlow::loan)), and the order that took
    /// the loan neither opened nor added to an open position (it is in no open position's
    /// [`Position::orders_enter`]): it has not traded yet, as an order resting on the book, or
    /// traded only into an earlier position, or only reduced an open one.
    ///
    /// The engine keeps no flow it leaves out. A caller that reads a venue's charge before the
    /// order that took the loan has traded, as for an order still resting on the book, can offer
    /// the flow again once that order's fill has opened or added to the position.
    LoanOfOtherOrder,
    /// Several positions are open on the instrument ([`OmsMode::Hedging`]) and the venue does not
    /// say which one the flow belongs to: the flow names no loan, or, unexpectedly, the order that
    /// took the loan it names opened or added to more than one of them.
    SeveralOpen,
}

/// The rescaled field values a split produces, pre-computed by [`Position::prepare_split`] without
/// mutating the position, then written by [`Position::commit_split`].
///
/// Carrying the pre-computed values lets the corporate-action handler run **all** fallible split
/// arithmetic up front (the engine's atomic pre-validation pass), then commit every affected
/// position infallibly — so a mid-commit `Decimal` overflow is impossible *by construction* rather
/// than merely caught by an `unreachable!`.
///
/// `pub(crate)`: the handler's pre-validation
/// ([`SplitEligibleTarget::prepare_corporate_action_split`]) carries a batch of these in its
/// [`SplitPlan`]; the fields stay private so only [`Position`] can read them back (via
/// [`Position::commit_split`]).
///
/// [`SplitEligibleTarget::prepare_corporate_action_split`]: super::instrument::SplitEligibleTarget::prepare_corporate_action_split
/// [`SplitPlan`]: super::instrument::SplitPlan
#[derive(Debug, Clone, Copy)]
pub(crate) struct PreparedSplit {
    quantity_abs: Decimal,
    price_entry_average: Decimal,
    quantity_abs_max: Decimal,
    remainder: Decimal,
}

/// What [`PositionManager::update_from_trade`] or
/// [`update_from_trade_with_id`](PositionManager::update_from_trade_with_id) did with a fill.
///
/// `#[must_use]`: an [`Unapplied`](Self::Unapplied) fill carries a fee that reached no PnL, and
/// only the caller can book it. `#[non_exhaustive]`: more outcomes may be told apart later.
#[must_use = "an unapplied fill carries a fee that reached no PnL; book it or drop it explicitly"]
#[non_exhaustive]
// A transient return value: handed to the caller by value, never stored, and not copied per tick,
// unlike `EngineOutput`. The larger variant costs a few hundred bytes of stack for the call, so
// boxing it would trade a public type change for no gain.
#[expect(
    clippy::large_enum_variant,
    reason = "a transient return value, never stored or copied per tick"
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TradeOutcome<AssetKey, InstrumentKey = InstrumentIndex> {
    /// The fill moved a position: it opened, changed, closed or flipped one, and its fees were
    /// charged to that position's PnL. `exited` is the position it closed, if any; a flip closes
    /// one and opens another.
    Applied {
        exited: Option<PositionExited<AssetKey, InstrumentKey>>,
    },
    /// The fill moves no holding, its quantity being zero, and its slot held no position, so it
    /// opened none. No position carries `fees`, the fill's fees as given, so they reached no PnL.
    ///
    /// The engine reaches this with a spot buy from flat whose base-asset fee takes all it
    /// bought, once the fee is netted from its quantity.
    /// [`InstrumentState::update_from_trade`](crate::engine::state::instrument::InstrumentState::update_from_trade)
    /// charges the fee's quote equivalent to its tear sheet's
    /// [`fees_unattributed`](crate::statistic::summary::instrument::TearSheet::fees_unattributed).
    Unapplied { fees: AssetFees<AssetKey> },
}

/// Manages open positions for a single instrument.
///
/// Supports two OMS modes (configurable at construction):
/// - `Netting` (default): at most one entry; same flip/close logic as before.
/// - `Hedging`: multiple concurrent entries, keyed by `PositionId`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct PositionManager<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    pub mode: OmsMode,
    /// All currently open positions keyed by `PositionId`.
    pub positions: FnvIndexMap<PositionId, Position<AssetKey, InstrumentKey>>,
    /// See [`Self::time_history_start`].
    ///
    /// `#[serde(default)]` so a manager serialised before this field existed still loads.
    #[serde(default)]
    time_history_start: Option<Timestamp>,
}

impl<AssetKey, InstrumentKey> Default for PositionManager<AssetKey, InstrumentKey> {
    fn default() -> Self {
        Self::new(OmsMode::Netting)
    }
}

impl<AssetKey, InstrumentKey> PositionManager<AssetKey, InstrumentKey> {
    /// Construct a new `PositionManager` with the given OMS mode and no open positions.
    pub fn new(mode: OmsMode) -> Self {
        // Pre-allocate capacity for 1 entry in Netting mode (the common case).
        // Hedging mode may grow beyond this, but starting at 1 avoids the
        // reallocation on the first fill for the majority of use cases.
        Self {
            mode,
            positions: FnvIndexMap::with_capacity_and_hasher(1, Default::default()),
            time_history_start: None,
        }
    }

    /// The latest time a position on the instrument ended in this manager's view: when a fill
    /// closed one, a split removed one, or a [`PositionSeed`] placed one (the engine does not
    /// know what was held before a seed's `time_enter`). `None` until any of these happens.
    ///
    /// From it on, the manager has seen every position on the instrument. Before it, a position
    /// other than the open one may have been held, so a charge for a period that began before it
    /// cannot be given to the open position without guessing. See
    /// [`InstrumentState::update_from_cash_flow`](super::instrument::InstrumentState::update_from_cash_flow).
    ///
    /// A position inserted into [`Self::positions`] directly, rather than by a fill or a seed, does
    /// not move it.
    pub fn time_history_start(&self) -> Option<Timestamp> {
        self.time_history_start
    }

    /// The size of the position at `position_id`, signed: positive for a long, negative for a
    /// short, zero when none is open.
    pub(crate) fn quantity_signed(&self, position_id: &PositionId) -> Decimal {
        self.positions
            .get(position_id)
            .map_or(Decimal::ZERO, |position| match position.side {
                Side::Buy => position.quantity_abs,
                Side::Sell => -position.quantity_abs,
            })
    }

    /// Move [`Self::time_history_start`] to `time` when that is later.
    pub(crate) fn record_position_end(&mut self, time: Timestamp) {
        self.time_history_start = Some(self.time_history_start.map_or(time, |t| t.max(time)));
    }

    /// Remove the position `position_id`, which ended at `time` other than by a fill, as a split
    /// that floors its quantity to zero ends it, and move [`Self::time_history_start`] to `time`.
    /// `None`, and nothing moved, when no such position is open.
    pub(crate) fn remove_ended(
        &mut self,
        position_id: &PositionId,
        time: Timestamp,
    ) -> Option<Position<AssetKey, InstrumentKey>> {
        let removed = self.positions.shift_remove(position_id)?;
        self.record_position_end(time);
        Some(removed)
    }
}

impl<AssetKey: Debug + Clone, InstrumentKey> PositionManager<AssetKey, InstrumentKey> {
    /// Updates the current position state based on a new trade.
    ///
    /// This method handles:
    /// - Opening a new position if none exists
    /// - Updating an existing position (increase/decrease/close)
    /// - Handling position flips (close existing & open new with any remaining trade quantity)
    ///
    /// In `Netting` mode the `PositionId` is derived deterministically as `"netting"`.
    /// In `Hedging` mode the `PositionId` is derived from `trade.order_id`.
    ///
    /// # Warning — Hedging mode callers
    ///
    /// In `OmsMode::Hedging`, this method derives the `PositionId` directly from
    /// `trade.order_id`. The engine's actual fill routing instead resolves the
    /// `PositionId` via a `ClientOrderId → PositionId` lookup table populated at
    /// order submission time (see `InstrumentState::update_from_trade`). Calling this
    /// method directly in Hedging mode bypasses that lookup and will open a spurious
    /// position slot under the exchange order ID rather than the caller's chosen
    /// `PositionId`. Prefer routing fills through `InstrumentState::update_from_trade`,
    /// or call `update_from_trade_with_id` with the already-resolved `PositionId`.
    ///
    /// # Arguments
    /// * `trade` - The trade to process
    /// * `contract_size` - Contract multiplier for derivatives (1 for spot, 100 for standard options)
    ///
    /// Returns what was done with the fill, as
    /// [`update_from_trade_with_id`](Self::update_from_trade_with_id) does.
    pub fn update_from_trade(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        contract_size: Decimal,
    ) -> TradeOutcome<AssetKey, InstrumentKey>
    where
        InstrumentKey: Debug + Clone + PartialEq,
    {
        let position_id = match self.mode {
            // Fixed key: there is at most one netting position per instrument.
            OmsMode::Netting => PositionId::NETTING,
            // Derive from the order that caused this fill.
            OmsMode::Hedging => PositionId::new(trade.order_id.0.clone()),
        };
        self.update_from_trade_with_id(trade, &position_id, contract_size)
    }

    /// Updates position state routing to a specific `PositionId`.
    ///
    /// Suitable for callers (e.g. expiry settlement) that have already resolved
    /// the correct `PositionId` and want to bypass the automatic derivation.
    ///
    /// # Arguments
    /// * `trade` - The trade to process
    /// * `position_id` - The resolved position ID to route the fill to
    /// * `contract_size` - Contract multiplier for derivatives (1 for spot, 100 for standard options)
    ///
    /// # Fee model
    ///
    /// This method does **not** apply a fee model — `trade.fees.fees` is used as-is.
    /// The caller is responsible for ensuring the fee value is correct before calling.
    /// For contract expiry settlement the caller must set fees to `Decimal::ZERO` (exchange
    /// settlement commission, if any, is not modelled and must be tracked separately).
    ///
    /// # Returns
    ///
    /// [`TradeOutcome::Applied`] for a fill that moved a position, with the position it closed, if
    /// any. A fill of zero quantity on an open position is applied like any other, so its fee is
    /// charged to that position's PnL. On an empty slot it opens no position, and the result is
    /// [`TradeOutcome::Unapplied`] with its fees, which reached no PnL: booking them is the
    /// caller's. Nothing is logged here.
    pub fn update_from_trade_with_id(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        position_id: &PositionId,
        contract_size: Decimal,
    ) -> TradeOutcome<AssetKey, InstrumentKey>
    where
        InstrumentKey: Debug + Clone + PartialEq,
    {
        // Use shift_remove (not swap_remove) to preserve relative order of positions
        // not touched by this update. Updated positions move to insertion-order tail.
        // swap_remove would reorder arbitrarily on every fill.
        let (updated, closed) = match self.positions.shift_remove(position_id) {
            Some(mut position) => {
                // Existing position already has contract_size set. Update it in case
                // the instrument definition changed (rare but possible with dynamic configs).
                position.contract_size = contract_size;
                position.update_from_trade(trade)
            }
            // A fill that moves nothing opens nothing: a spot fill whose base fee equals its
            // quantity, once the fee is netted. No position carries its fee, so it goes back to
            // the caller.
            None if trade.quantity.is_zero() => {
                return TradeOutcome::Unapplied {
                    fees: trade.fees.clone(),
                };
            }
            None => {
                // New position — set contract_size before any PnL calculations.
                let mut position = Position::from(trade);
                position.contract_size = contract_size;
                (Some(position), None)
            }
        };

        // In Hedging mode a fill that crosses zero causes a position flip: the
        // new opposite-side position is re-inserted under the same PositionId.
        // Subsequent fills routed to that ID will update the wrong-direction position.
        // Strategies must close positions explicitly rather than relying on flip semantics.
        if self.mode == OmsMode::Hedging
            && let (Some(new_pos), Some(exited)) = (&updated, &closed)
        {
            error!(
                %position_id,
                closed_side = ?exited.side,
                new_side = ?new_pos.side,
                "Hedging mode: fill crossed zero — position flipped under same PositionId. \
                 Subsequent fills routed to this ID will update the opposite-direction \
                 position silently, corrupting PnL. Strategies MUST close positions \
                 explicitly; never rely on flip semantics in Hedging mode.",
            );
        }

        // Set the PositionId on the closed PositionExited so upstream consumers
        // (e.g., StateReplicaManager) can target the correct position slot.
        let closed = closed.map(|mut e| {
            e.position_id = position_id.clone();
            e
        });
        if let Some(exited) = &closed {
            self.record_position_end(exited.time_exit);
        }

        if let Some(pos) = updated {
            self.positions.insert(position_id.clone(), pos);
        }

        TradeOutcome::Applied { exited: closed }
    }
}

/// An open [`Position`] to place in an [`EngineState`](crate::engine::state::EngineState)
/// before the engine starts, via
/// [`EngineStateBuilder::positions`](crate::engine::state::builder::EngineStateBuilder::positions).
///
/// The engine builds positions only from fills, so a position held across a process restart is
/// invisible to it until one is seeded: the strategy cannot close it, and risk checks do not see
/// it. A seed is also how a backtest starts from an existing portfolio.
///
/// The caller supplies the entry price, from its own records or the venue's trade history. The
/// engine cannot recover one: it is not in a balance, and many venues do not report it. Where a
/// venue does report positions with an entry price, [`VenuePositionSeeds::from_account_snapshot`]
/// builds seeds from its account snapshot.
///
/// # What the seeded position holds
/// - `contract_size` from the instrument, as a fill would set it.
/// - Entry fees from [`PositionSeed::with_fees_enter`], zero by default, in the instrument's
///   quote asset, and zero exit fees. As for a position opened by a fill, realised PnL starts at
///   minus the entry fees, and unrealised PnL deducts an exit-fee estimate scaled from them.
/// - Carry from [`PositionSeed::with_carry`] and [`PositionSeed::with_carry_base`], zero by
///   default, kept apart from realised PnL as for any position.
/// - Zero unrealised PnL until the first market price for the instrument arrives.
/// - `quantity_abs_max` equal to `quantity_abs`, and no [`TradeId`]s.
/// - The orders from [`PositionSeed::with_orders_enter`] as its
///   [`orders_enter`](Position::orders_enter), none by default, so a charge on a loan one of them
///   took is applied to it.
///
/// No [`Trade`] is generated, so nothing reaches the audit stream or the trading summary until the
/// position changes. When it closes, its realised PnL is measured from the seeded
/// `price_entry_average`, net of the seeded entry fees, so a session summary includes any PnL
/// accrued before the engine started, as it includes any seeded carry. Seed the current price, and
/// no fees or carry, instead if the summary should cover only this session.
///
/// A seed is not checked when it is constructed or deserialised. The checks listed on
/// [`PositionSeedError`] run when the state is built, by
/// [`EngineStateBuilder::try_build`](crate::engine::state::builder::EngineStateBuilder::try_build)
/// or [`SystemBuilder::build`](crate::system::builder::SystemBuilder::build).
///
/// `#[non_exhaustive]`: construct with [`PositionSeed::new`], so a field can be added without a
/// breaking change.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[non_exhaustive]
pub struct PositionSeed {
    /// Instrument the position is held on.
    pub instrument: InstrumentNameInternal,
    /// Position direction (`Side::Buy` => LONG, `Side::Sell` => SHORT).
    pub side: Side,
    /// Absolute position quantity. Must be greater than zero.
    pub quantity_abs: Decimal,
    /// Volume-weighted average entry price.
    ///
    /// Not checked, as a fill's price is not: a negative price is legal on some instruments, and
    /// zero is a genuine cost basis for an asset received without paying for it.
    pub price_entry_average: Decimal,
    /// When the position was entered. Not checked: a value later than the fill that closes the
    /// position gives its [`PositionExited`] a `time_enter` after its `time_exit`.
    pub time_enter: Timestamp,
    /// Slot the position occupies in its instrument's [`PositionManager`].
    ///
    /// - [`OmsMode::Netting`]: `None`, or [`PositionId::NETTING`], the only netting slot.
    /// - [`OmsMode::Hedging`]: required. A strategy reduces or closes the position by submitting
    ///   orders with this id as their
    ///   [`RequestOpen::position_id`](rustrade_execution::order::request::RequestOpen::position_id).
    pub position_id: Option<PositionId>,
    /// Fees paid to enter the position, in the instrument's quote asset. Negative for a net
    /// rebate, as on a fill. Zero by default, including when absent from a deserialised seed.
    #[serde(default)]
    pub fees_enter: Decimal,
    /// Carry the position has accrued since it opened, signed (positive = received), in the
    /// instrument's quote asset. Zero by default, including when absent from a deserialised seed.
    #[serde(default)]
    pub carry: Decimal,
    /// Carry the position has accrued in the instrument's base asset, signed, in units of that
    /// asset: the interest on a borrowed base asset. Zero by default, including when absent from a
    /// deserialised seed.
    #[serde(default)]
    pub carry_base: Decimal,
    /// The venue's ids of the orders that opened or added to the position. Empty by default,
    /// including when absent from a deserialised seed. An id held twice is kept once when the
    /// position is built. See [`PositionSeed::with_orders_enter`].
    #[serde(default)]
    pub orders_enter: Vec<OrderId>,
}

impl PositionSeed {
    /// Construct a seed for the netting slot. Add a slot for [`OmsMode::Hedging`] with
    /// [`Self::with_position_id`].
    pub fn new(
        instrument: impl Into<InstrumentNameInternal>,
        side: Side,
        quantity_abs: Decimal,
        price_entry_average: Decimal,
        time_enter: Timestamp,
    ) -> Self {
        Self {
            instrument: instrument.into(),
            side,
            quantity_abs,
            price_entry_average,
            time_enter,
            position_id: None,
            fees_enter: Decimal::ZERO,
            carry: Decimal::ZERO,
            carry_base: Decimal::ZERO,
            orders_enter: Vec::new(),
        }
    }

    /// Place the position in the given slot. Required under [`OmsMode::Hedging`].
    pub fn with_position_id(self, position_id: PositionId) -> Self {
        Self {
            position_id: Some(position_id),
            ..self
        }
    }

    /// Set the fees paid to enter the position, in the instrument's quote asset, so realised PnL
    /// at close is net of them. Without this the seed carries zero entry fees and realised PnL
    /// overstates the position's result by what they cost.
    ///
    /// Not checked, as a fill's fees are not: a negative amount is a net rebate on entry, and
    /// starts realised PnL above zero.
    pub fn with_fees_enter(self, fees_enter: Decimal) -> Self {
        Self { fees_enter, ..self }
    }

    /// Set the carry the position has accrued since it opened, such as funding, signed (positive =
    /// received), in the instrument's quote asset. It starts the position's
    /// [`carry`](Position::carry), so net PnL at close covers the whole holding period, as the
    /// seeded entry price makes realised PnL do.
    ///
    /// The carry must cover every flow up to the seed's `time_enter`, and none after it. The
    /// engine leaves out a flow older than `time_enter` as already counted, and adds any later
    /// one, including a flow a venue's stream replays when it opens. So seed `time_enter` with
    /// when the carry was read, not with an earlier true entry time. A venue position seeded by
    /// [`Self::from_venue_position`] does this, with the time the client read it; a client clock
    /// behind the venue's would let a replayed flow already in the carry be added again.
    ///
    /// One exception: a charge on a loan taken by an order given to
    /// [`Self::with_orders_enter`] is added whenever it is stamped, so the carry must leave it
    /// out. The same holds for [`Self::with_carry_base`].
    pub fn with_carry(self, carry: Decimal) -> Self {
        Self { carry, ..self }
    }

    /// Set the carry the position has accrued in the instrument's base asset, signed, in units of
    /// that asset, such as the interest on a borrowed base asset. It starts the position's
    /// [`AssetCarry::base`], valued at the exit price when the position closes. The timing rule of
    /// [`Self::with_carry`] applies, including its exception: a charge on a loan taken by an order
    /// given to [`Self::with_orders_enter`] is added whenever it is stamped, so leave it out. For a
    /// seeded short of a borrowed base asset, that is where the charge on its loan lands.
    ///
    /// There is no seed for carry in any other asset: [`AssetCarry::other`] starts empty.
    pub fn with_carry_base(self, carry_base: Decimal) -> Self {
        Self { carry_base, ..self }
    }

    /// Set the venue's ids of the orders that opened or added to the position, so a charge on a
    /// loan one of them took is applied to it, as for a position built from those orders' fills.
    /// The position keeps each id once, in the order first given. A later call replaces the
    /// orders an earlier one set. Without this the seed names no order, and such a charge is
    /// [`LoanOfOtherOrder`](CarryUpdate::LoanOfOtherOrder) and not applied.
    ///
    /// The charge names its loan
    /// ([`CashFlow::loan`](rustrade_execution::cash_flow::CashFlow::loan)), which links it to the
    /// order whenever it is stamped. A venue can stamp it before the seed's `time_enter`, as
    /// Binance stamps an `ON_BORROW` charge at the start of the hour the loan was taken in, and it
    /// is still applied. So, unlike other flows (see [`Self::with_carry`]), carry set with
    /// [`Self::with_carry`] or [`Self::with_carry_base`] must leave out the charges on these
    /// orders' loans, or they are counted twice. A charge in any other asset cannot be counted
    /// twice: [`AssetCarry::other`] starts empty, as no seed sets it.
    ///
    /// An order may open only one seeded position per instrument: naming it in two seeds on one
    /// instrument is refused as [`PositionSeedError::DuplicateOrder`], since a charge on its loan
    /// could then be applied to neither. The same order on two instruments is accepted.
    pub fn with_orders_enter(self, orders: impl IntoIterator<Item = OrderId>) -> Self {
        Self {
            orders_enter: orders.into_iter().collect(),
            ..self
        }
    }

    /// Validate this seed against `manager` and insert it as an open [`Position`].
    ///
    /// `quote` is the fee asset of the entry and exit fees, and `contract_size` the instrument's
    /// multiplier. On error `manager` is unchanged.
    ///
    /// An entering order that a position already in `manager` lists is refused as
    /// [`PositionSeedError::DuplicateOrder`], so `manager` must hold only earlier seeds: call it
    /// before any position is restored or built from fills, which may share an order.
    pub(crate) fn seed_into(
        self,
        manager: &mut PositionManager,
        instrument: InstrumentIndex,
        quote: AssetIndex,
        contract_size: Decimal,
    ) -> Result<(), PositionSeedError> {
        if self.quantity_abs <= Decimal::ZERO {
            return Err(PositionSeedError::NonPositiveQuantity {
                instrument: self.instrument,
                quantity_abs: self.quantity_abs,
            });
        }

        let position_id = match (manager.mode, self.position_id) {
            (OmsMode::Netting, None) => PositionId::NETTING,
            (OmsMode::Netting, Some(id)) if id == PositionId::NETTING => id,
            (OmsMode::Netting, Some(position_id)) => {
                return Err(PositionSeedError::PositionIdInNetting {
                    instrument: self.instrument,
                    position_id,
                });
            }
            (OmsMode::Hedging, Some(id)) => id,
            (OmsMode::Hedging, None) => {
                return Err(PositionSeedError::MissingPositionIdInHedging {
                    instrument: self.instrument,
                });
            }
        };

        if manager.positions.contains_key(&position_id) {
            return Err(PositionSeedError::DuplicateSlot {
                instrument: self.instrument,
                position_id,
            });
        }

        // Each id once, as `Position::update` keeps them: a deserialised seed is not checked.
        let mut orders_enter: Vec<OrderId> = Vec::with_capacity(self.orders_enter.len());
        for order in self.orders_enter {
            if !orders_enter.contains(&order) {
                orders_enter.push(order);
            }
        }

        // Seeds are placed before restored positions, so every position here is an earlier
        // seed's: this refuses an order two seeds share and leaves restore alone.
        for order in &orders_enter {
            let earlier = manager
                .positions
                .iter()
                .find(|(_, position)| position.orders_enter.contains(order));
            if let Some((other_position_id, _)) = earlier {
                return Err(PositionSeedError::DuplicateOrder {
                    instrument: self.instrument,
                    order_id: order.clone(),
                    position_id,
                    other_position_id: other_position_id.clone(),
                });
            }
        }

        let position = Position {
            instrument,
            side: self.side,
            price_entry_average: self.price_entry_average,
            quantity_abs: self.quantity_abs,
            quantity_abs_max: self.quantity_abs,
            pnl_unrealised: Decimal::ZERO,
            // As `Position::from(&Trade)` sets it: the entry fees are realised when paid.
            pnl_realised: -self.fees_enter,
            carry: self.carry,
            carry_assets: AssetCarry {
                base: self.carry_base,
                other: Vec::new(),
            },
            fees_enter: AssetFees::new(quote, self.fees_enter, Some(self.fees_enter)),
            fees_exit: AssetFees::new(quote, Decimal::ZERO, Some(Decimal::ZERO)),
            time_enter: self.time_enter,
            time_exchange_update: self.time_enter,
            trades: Vec::new(),
            orders_enter,
            contract_size,
        };
        manager.positions.insert(position_id, position);
        manager.record_position_end(self.time_enter);
        Ok(())
    }
}

/// Why a [`PositionSeed`] was rejected by
/// [`EngineStateBuilder::try_build`](crate::engine::state::builder::EngineStateBuilder::try_build),
/// which returns it inside
/// [`EngineStateBuildError::Position`](crate::engine::state::builder::EngineStateBuildError::Position).
///
/// A position restored from a checkpoint
/// ([`EngineStateBuilder::restored_positions`](crate::engine::state::builder::EngineStateBuilder::restored_positions))
/// is checked the same way and refused with the same variants, which then say "seed" of it, except
/// for [`DuplicateOrder`](Self::DuplicateOrder), which restore never returns.
///
/// `#[non_exhaustive]`: a further check can be added without breaking downstream exhaustive
/// matches.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
#[non_exhaustive]
pub enum PositionSeedError {
    /// The seed names an instrument the engine was not built with.
    #[error("position seed names unknown instrument {instrument}")]
    UnknownInstrument { instrument: InstrumentNameInternal },

    /// The seed's quantity is zero or negative. Direction belongs in the seed's `side`.
    #[error("position seed for {instrument} has non-positive quantity {quantity_abs}")]
    NonPositiveQuantity {
        instrument: InstrumentNameInternal,
        quantity_abs: Decimal,
    },

    /// Two seeds target the same slot on one instrument. Under [`OmsMode::Netting`] that is any
    /// two seeds for the instrument.
    #[error("position seeded more than once for {instrument} (slot {position_id})")]
    DuplicateSlot {
        instrument: InstrumentNameInternal,
        position_id: PositionId,
    },

    /// A seed under [`OmsMode::Netting`] names a slot other than [`PositionId::NETTING`], the only
    /// one netting has.
    #[error(
        "position seed for {instrument} names slot {position_id}, but OmsMode::Netting has only \
         the netting slot"
    )]
    PositionIdInNetting {
        instrument: InstrumentNameInternal,
        position_id: PositionId,
    },

    /// A seed under [`OmsMode::Hedging`] has no slot, so no order could later close it.
    #[error("position seed for {instrument} has no position_id, which OmsMode::Hedging requires")]
    MissingPositionIdInHedging { instrument: InstrumentNameInternal },

    /// Two seeds on one instrument name the same order in
    /// [`PositionSeed::with_orders_enter`]. A charge on that order's loan would then match two
    /// open positions and be applied to neither ([`SeveralOpen`](CarryUpdate::SeveralOpen)).
    /// Under [`OmsMode::Netting`] the instrument's second seed is refused as
    /// [`DuplicateSlot`](Self::DuplicateSlot) first.
    ///
    /// Only seeds are refused. A live hedging engine can itself list one order in two open
    /// positions: a late fill whose routing it no longer holds opens a position of its own under
    /// the order's id, while the position the order first added to keeps listing it. A checkpoint
    /// of that state is valid, so restoring it is accepted, and a charge on that order's loan is
    /// left out as it was before the checkpoint.
    #[error(
        "position seeds {other_position_id} and {position_id} for {instrument} both name order \
         {order_id}"
    )]
    DuplicateOrder {
        instrument: InstrumentNameInternal,
        order_id: OrderId,
        /// The seed refused.
        position_id: PositionId,
        /// The earlier seed that already names the order.
        other_position_id: PositionId,
    },

    /// A restored [`PositionCheckpoint`] names an asset its instrument's exchange does not have
    /// in the engine.
    #[error("restored position on {instrument} names unknown asset {asset}")]
    UnknownAsset {
        instrument: InstrumentNameInternal,
        asset: AssetNameInternal,
    },
}

/// Represents an open trading position for a specific instrument.
///
/// # What the PnL covers
/// `pnl_realised` and `pnl_unrealised` are computed from fills and their fees alone. They leave
/// out the costs of *holding* a position, which arrive as no [`Trade`]: perpetual funding, margin
/// interest and stock borrow fees. Those accumulate separately, in [`carry`](Position::carry) (the
/// quote asset) and [`carry_assets`](Position::carry_assets) (the base asset, and any other), and
/// [`pnl_realised_net`](Position::pnl_realised_net) adds them to realised PnL. Base-asset carry is
/// valued at a price, the exit price once the position closes; carry in any other asset has no
/// price, so it stays out of every PnL figure.
///
/// `carry` holds only what reaches the engine:
/// - Payments a venue reports as it posts them, which arrive on the account feed as an
///   [`AccountEventKind::CashFlow`](rustrade_execution::AccountEventKind::CashFlow) attributed to
///   the instrument. The engine adds one to the open position's carry when it can attribute it
///   without guessing; see
///   [`InstrumentState::update_from_cash_flow`](super::instrument::InstrumentState::update_from_cash_flow)
///   for the flows it leaves out. A flow for the account as a whole, such as margin interest, never
///   reaches a position.
/// - Carry seeded with the position (see [`PositionSeed::with_carry`] and
///   [`PositionSeed::with_carry_base`]).
///
/// So `carry` stays zero on a venue that reports no such payments, and PnL then overstates the
/// result of a position that pays carry (a short on borrowed stock, or a perpetual on the side
/// that pays funding) and understates that of one that receives it. A venue charges carry to the
/// account's cash or collateral, so its balances can include carry that no `Position` shows.
/// Each execution client's rustdoc says what its balances include, how fresh they are, and which
/// payments it reports. The simulated venue charges only the carry it is configured to, and none
/// by default (see [`SimulatedVenue`](rustrade_execution::exchange::mock::SimulatedVenue)).
///
/// A fill's fee reaches PnL only as its quote equivalent,
/// [`AssetFees::fees_quote`]. A fee in a third asset, such as BNB on a `BTCUSDT` fill, gets one
/// only when the engine prices that asset, see
/// [`EngineState::update_from_account`](super::EngineState::update_from_account). Without one it
/// is left out of both PnL figures, and its raw amount stays in
/// [`fees_enter`](Position::fees_enter) / [`fees_exit`](Position::fees_exit). So PnL overstates
/// the result of a position whose third-asset fees the engine could not price, by those fees. The
/// simulated venue charges fees in a third asset only when configured to (its
/// `MockExecutionConfig::fee_asset`), and then reports them as a live venue does, so a backtest
/// and a live run count them alike.
///
/// A position's quantity is the sum of its fills' quantities, as they reach it. A spot fill whose
/// fee is in the base asset reaches it with the fee already netted, by
/// [`InstrumentState::update_from_trade`](super::instrument::InstrumentState::update_from_trade),
/// so a spot position is what the account holds rather than what it traded.
///
/// # Type Parameters
/// - `AssetKey`: The type representing the asset used for fees (e.g. AssetIndex, QuoteAsset, etc.)
/// - `InstrumentKey`: The type identifying the traded instrument (e.g. InstrumentIndex, etc.)
///
/// # Examples
/// ## Partially Reduce LONG Position
/// ```rust
/// use rustrade::engine::state::position::Position;
/// use rustrade_execution::order::id::{OrderId, StrategyId};
/// use rustrade_execution::trade::{AssetFees, Trade, TradeId};
/// use rustrade_instrument::asset::QuoteAsset;
/// use rustrade_instrument::instrument::name::InstrumentNameInternal;
/// use rustrade_instrument::Side;
/// use jiff::Timestamp;
/// use std::str::FromStr;
/// use rust_decimal_macros::dec;
///
/// // Create a new LONG Position from an initial Buy trade
/// let position = Position::from(&Trade::new(
///     TradeId::new("trade_1"),
///     OrderId::new("order_1"),
///     InstrumentNameInternal::new("BTC-USD"),
///     StrategyId::new("strategy_1"),
///     Timestamp::from_str("2024-01-01T00:00:00Z").unwrap(),
///     Side::Buy,
///     dec!(50_000.0),
///     dec!(0.1),
///     None,
///     AssetFees::quote_fees(dec!(5.0)),
/// ));
/// assert_eq!(position.side, Side::Buy);
/// assert_eq!(position.quantity_abs, dec!(0.1));
///
/// // Partially reduce LONG Position from a new Sell Trade
/// let (updated_position, closed_position) = position.update_from_trade(&Trade::new(
///     TradeId::new("trade_2"),
///     OrderId::new("order_2"),
///     InstrumentNameInternal::new("BTC-USD"),
///     StrategyId::new("strategy_1"),
///     Timestamp::from_str("2024-01-01T01:00:00Z").unwrap(),
///     Side::Sell,
///     dec!(60_000.0),
///     dec!(0.05),
///     None,
///     AssetFees::quote_fees(dec!(2.5)),
/// ));
///
/// // LONG Position is still open, but with reduced size
/// let updated_position = updated_position.unwrap();
/// assert_eq!(updated_position.quantity_abs, dec!(0.05));
/// assert_eq!(updated_position.quantity_abs_max, dec!(0.1));
/// assert_eq!(updated_position.pnl_realised, dec!(492.5));
/// assert!(closed_position.is_none());
/// ```
///
/// ## Flip Position - Close SHORT and Open LONG
/// ```rust
/// use rustrade::engine::state::position::Position;
/// use rustrade_execution::order::id::{OrderId, StrategyId};
/// use rustrade_execution::trade::{AssetFees, Trade, TradeId};
/// use rustrade_instrument::asset::QuoteAsset;
/// use rustrade_instrument::instrument::name::InstrumentNameInternal;
/// use rustrade_instrument::Side;
/// use jiff::Timestamp;
/// use std::str::FromStr;
/// use rust_decimal_macros::dec;
///
/// // Create a new SHORT Position from an initial Sell trade
/// let position = Position::from(&Trade::new(
///     TradeId::new("trade_1"),
///     OrderId::new("order_1"),
///     InstrumentNameInternal::new("BTC-USD"),
///     StrategyId::new("strategy_1"),
///     Timestamp::from_str("2024-01-01T00:00:00Z").unwrap(),
///     Side::Sell,
///     dec!(50_000.0),
///     dec!(0.1),
///     None,
///     AssetFees::quote_fees(dec!(5.0)),
/// ));
/// assert_eq!(position.side, Side::Sell);
/// assert_eq!(position.quantity_abs, dec!(0.1));
///
/// // Close SHORT from a new Buy trade with larger quantity, flipping into a new LONG Position
/// let (new_position, closed_position) = position.update_from_trade(&Trade::new(
///     TradeId::new("trade_2"),
///     OrderId::new("order_2"),
///     InstrumentNameInternal::new("BTC-USD"),
///     StrategyId::new("strategy_1"),
///     Timestamp::from_str("2024-01-01T01:00:00Z").unwrap(),
///     Side::Buy,
///     dec!(40_000.0),
///     dec!(0.2),
///     None,
///     AssetFees::quote_fees(dec!(10.0)),
/// ));
///
/// // Original SHORT Position closed with profit
/// let closed = closed_position.unwrap();
/// assert_eq!(closed.side, Side::Sell);
/// assert_eq!(closed.quantity_abs_max, dec!(0.1));
/// assert_eq!(closed.pnl_realised, dec!(990.0));
///
/// // New LONG Position opened with remaining quantity & proportional fees
/// let new_position = new_position.unwrap();
/// assert_eq!(new_position.side, Side::Buy);
/// assert_eq!(new_position.quantity_abs, dec!(0.1));
/// assert_eq!(new_position.price_entry_average, dec!(40_000.0));
/// assert_eq!(new_position.pnl_realised, dec!(-5.0));
/// ```
///
/// `Ord` and `Hash` exist so a saved position can sit in an
/// [`EngineOutput`](crate::engine::EngineOutput), which requires them, and are not a meaningful
/// ranking: they compare field by field.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Constructor,
)]
pub struct Position<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// [`Position`] Instrument identifier (eg/ InstrumentIndex, InstrumentNameInternal, etc.).
    pub instrument: InstrumentKey,

    /// [`Position`] direction (Side::Buy => LONG, Side::Sell => SHORT).
    pub side: Side,

    /// Volume-weighted average entry price across all [`Position`] increasing [`Trade`]s.
    pub price_entry_average: Decimal,

    /// Current absolute [`Position`] quantity.
    pub quantity_abs: Decimal,

    /// Maximum absolute [`Position`] quantity reached by all entry/increase [`Trade`]s.
    pub quantity_abs_max: Decimal,

    /// Estimated unrealised PnL generated from closing the remaining [`Position`] `quantity_abs`.
    ///
    /// Note this includes estimated exit fees, and excludes funding, interest and borrow fees,
    /// which accumulate in `carry` (see [What the PnL covers](Position#what-the-pnl-covers)).
    pub pnl_unrealised: Decimal,

    /// Cumulative realised PnL from any partially closed [`Position`] `quantity_abs_max`.
    ///
    /// Note this includes fees, and excludes funding, interest and borrow fees (see
    /// [What the PnL covers](Position#what-the-pnl-covers)).
    pub pnl_realised: Decimal,

    /// Cumulative carry while the [`Position`] has been open: funding, interest and borrow fees
    /// the venue posted for it, signed (positive = received, negative = paid), in the
    /// instrument's quote asset. Carry in other assets is in [`Self::carry_assets`].
    ///
    /// Kept apart from `pnl_realised`, which stays fill-based; [`Self::pnl_realised_net`] adds
    /// the two. See [What the PnL covers](Position#what-the-pnl-covers) for what reaches it.
    ///
    /// `#[serde(default)]` so a position serialised before this field existed still loads.
    #[serde(default)]
    pub carry: Decimal,

    /// Cumulative carry in assets other than the quote asset, such as the interest on a borrowed
    /// base asset. See [`AssetCarry`] for how each is valued.
    ///
    /// `#[serde(default)]` so a position serialised before this field existed still loads.
    #[serde(default = "AssetCarry::default")]
    pub carry_assets: AssetCarry<AssetKey>,

    /// Cumulative fees paid when entering/increasing [`Position`] quantity.
    ///
    /// `fees` sums the raw amounts as the venue charged them, whatever their asset. `fees_quote`
    /// sums the quote equivalents of the fees that have one, which is what PnL charged; it is
    /// `None` only while no fee has had one.
    pub fees_enter: AssetFees<AssetKey>,

    /// Cumulative fees paid when exiting/reducing [`Position`] quantity, summed as
    /// [`fees_enter`](Self::fees_enter) is.
    pub fees_exit: AssetFees<AssetKey>,

    /// Timestamp of [`Trade`] that triggered the initial [`Position`] entry.
    pub time_enter: Timestamp,

    /// Timestamp of most recent [`Position`] update.
    ///
    /// Note this could be an update triggered by a [`Trade`], or a `pnl_unrealised` update by a
    /// new market price.
    pub time_exchange_update: Timestamp,

    /// [`TradeId`]s of all the [`Trade`]s associated with this [`Position`].
    ///
    /// # Memory consideration
    ///
    /// This vector grows unboundedly with each partial fill. For positions with
    /// hundreds of partial fills (e.g., algorithmic averaging into a position),
    /// this can accumulate megabytes of UUID strings. Consider the memory
    /// implications for long-lived positions with high fill counts.
    pub trades: Vec<TradeId>,

    /// The venue's [`OrderId`]s of the orders whose [`Trade`]s opened or added to this
    /// [`Position`], each once, in the order their first such trade arrived. An order whose trades
    /// only reduced it is not here. A seeded position starts with the orders given to
    /// [`PositionSeed::with_orders_enter`], none by default.
    ///
    /// Read by `InstrumentState::update_from_cash_flow`: a charge on a new loan that names the
    /// order which took the loan ([`CashFlow::loan`](rustrade_execution::cash_flow::CashFlow::loan))
    /// belongs to this position only if that order is here.
    ///
    /// Grows with each order that adds to the position, as [`trades`](Self::trades) grows with
    /// each fill.
    ///
    /// `#[serde(default)]` so a position serialised before this field existed still loads.
    #[serde(default)]
    pub orders_enter: Vec<OrderId>,

    /// Contract multiplier for derivatives (options, futures, perpetuals).
    ///
    /// For spot instruments this is always `1`. For standard equity options it's typically `100`
    /// (each contract represents 100 shares). PnL calculations multiply the price-based PnL
    /// by this value to get the true dollar amount.
    ///
    /// Set by `PositionManager::update_from_trade_with_id` when opening a new position,
    /// inherited from the closing position when flipping.
    #[serde(default = "default_contract_size")]
    pub contract_size: Decimal,
}

fn default_contract_size() -> Decimal {
    Decimal::ONE
}

impl<AssetKey, InstrumentKey> Position<AssetKey, InstrumentKey> {
    /// Updates the [`Position`] state based on a new [`Trade`].
    ///
    /// This method handles various scenarios:
    /// - Increasing an existing [`Position`] (same [`Side`] [`Trade`]).
    /// - Reducing an existing [`Position`] (opposite [`Side`], partially closing some quantity).
    /// - Closing a [`Position`] exactly (opposite [`Side`], fully closing quantity).
    /// - Flipping a [`Position`] - closing and opening a new [`Position`] on the opposite [`Side`].
    ///
    /// # Arguments
    /// * `trade` - The new trade to process
    ///
    /// # Returns
    /// A tuple containing:
    /// - `Option<Position>`: The updated [`Position`], unless it was exactly closed.
    /// - `Option<PositionExited>`: The closed [`PositionExited`], if the [`Position`] was closed.
    pub fn update_from_trade(
        mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
    ) -> (
        Option<Self>,
        Option<PositionExited<AssetKey, InstrumentKey>>,
    )
    where
        AssetKey: Debug + Clone,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        // Sanity check
        if self.instrument != trade.instrument {
            error!(
                position = ?self,
                trade = ?trade,
                "Position tried to be updated from a Trade for a different Instrument - ignoring"
            );
            return (Some(self), None);
        }

        // Add TradeId to current Position
        self.trades.push(trade.id.clone());

        use Side::*;
        match (self.side, trade.side) {
            // Increase LONG/SHORT Position
            (Buy, Buy) | (Sell, Sell) => {
                if !self.orders_enter.contains(&trade.order_id) {
                    self.orders_enter.push(trade.order_id.clone());
                }
                self.update_price_entry_average(trade);
                self.quantity_abs += trade.quantity.abs();
                if self.quantity_abs > self.quantity_abs_max {
                    self.quantity_abs_max = self.quantity_abs;
                }
                // Only the fee's quote equivalent reaches PnL (see `fee_in_quote`).
                //
                // Checked, hold-last-good on overflow (consistent with `update_pnl_realised`): a
                // deduction that can't be represented holds the prior cumulative value rather than
                // panicking. Unreachable without a `~Decimal::MAX` cumulative PnL.
                let entry_fee = fee_in_quote(&trade.fees);
                match self.pnl_realised.checked_sub(entry_fee) {
                    Some(new_total) => self.pnl_realised = new_total,
                    None => warn!(
                        %entry_fee,
                        pnl_realised_held = %self.pnl_realised,
                        "pnl_realised entry-fee deduction overflowed Decimal; holding last-good value"
                    ),
                }
                self.fees_enter.fees += trade.fees.fees;
                self.fees_enter.fees_quote =
                    sum_quote_fees(self.fees_enter.fees_quote, trade.fees.fees_quote);
                self.time_exchange_update = trade.time_exchange;
                self.update_pnl_unrealised_post_trade(trade.price);

                (Some(self), None)
            }
            // Reduce LONG/SHORT Position
            (Buy, Sell) | (Sell, Buy) if self.quantity_abs > trade.quantity.abs() => {
                // Only the fee's quote equivalent reaches PnL (see `fee_in_quote`).
                let closed_fee_quote = fee_in_quote(&trade.fees);
                // Overflow is held + warned inside `update_pnl_realised`; observed via logs here.
                let _ = self.update_pnl_realised(trade.quantity, trade.price, closed_fee_quote);

                // Update remaining Position state
                self.quantity_abs -= trade.quantity.abs();
                self.fees_exit.fees += trade.fees.fees;
                self.fees_exit.fees_quote =
                    sum_quote_fees(self.fees_exit.fees_quote, trade.fees.fees_quote);
                self.time_exchange_update = trade.time_exchange;

                // Update pnl_unrealised for remaining Position
                self.update_pnl_unrealised_post_trade(trade.price);

                (Some(self), None)
            }
            // Close LONG/SHORT Position (exactly)
            (Buy, Sell) | (Sell, Buy) if self.quantity_abs == trade.quantity.abs() => {
                self.quantity_abs -= trade.quantity.abs();
                self.fees_exit.fees += trade.fees.fees;
                self.fees_exit.fees_quote =
                    sum_quote_fees(self.fees_exit.fees_quote, trade.fees.fees_quote);
                self.time_exchange_update = trade.time_exchange;
                let closed_fee_quote = fee_in_quote(&trade.fees);
                // Overflow is held + warned inside `update_pnl_realised`; observed via logs here.
                let _ = self.update_pnl_realised(trade.quantity, trade.price, closed_fee_quote);
                self.update_pnl_unrealised_post_trade(trade.price);

                (None, Some(self.into_exited(Some(trade.price))))
            }

            // Close LONG/SHORT Position & open SHORT/LONG with remaining trade.quantity
            (Buy, Sell) | (Sell, Buy) if self.quantity_abs < trade.quantity.abs() => {
                // Trade flips Position, so generate theoretical initial Trade for next Position
                let next_position_quantity = trade.quantity.abs() - self.quantity_abs;
                let next_position_fee_enter =
                    trade.fees.fees * (next_position_quantity / trade.quantity.abs());
                // A copy of `trade`, so the slice keeps everything else it carries, its origin
                // included: a liquidation that flips a position opens the next one as a
                // liquidation too.
                let mut next_position_trade = trade.clone();
                next_position_trade.quantity = next_position_quantity;
                // Synthetic: this is a slice of `trade` opening the next position, not a second
                // execution the venue reported. Carrying the cumulative forward would apply the
                // same order advance twice.
                next_position_trade.order_filled_quantity = None;
                next_position_trade.fees.fees = next_position_fee_enter;
                next_position_trade.fees.fees_quote = trade
                    .fees
                    .fees_quote
                    .map(|fq| fq * (next_position_quantity / trade.quantity.abs()));

                // Update closing Position with appropriate ratio of fees for theoretical quantity
                let fee_exit = trade.fees.fees * (self.quantity_abs / trade.quantity.abs());
                let fee_exit_quote = trade
                    .fees
                    .fees_quote
                    .map(|fq| fq * (self.quantity_abs / trade.quantity.abs()));
                self.fees_exit.fees += fee_exit;
                self.fees_exit.fees_quote =
                    sum_quote_fees(self.fees_exit.fees_quote, fee_exit_quote);
                self.time_exchange_update = trade.time_exchange;
                // Overflow is held + warned inside `update_pnl_realised`; observed via logs here.
                let _ = self.update_pnl_realised(
                    self.quantity_abs,
                    trade.price,
                    // Only the fee's quote equivalent reaches PnL (see `fee_in_quote`).
                    fee_exit_quote.unwrap_or(Decimal::ZERO),
                );
                self.quantity_abs = Decimal::ZERO;
                self.update_pnl_unrealised_post_trade(trade.price);

                // Propagate contract_size from closing position to the new flipped position
                let mut next_position = Self::from(&next_position_trade);
                next_position.contract_size = self.contract_size;

                (
                    Some(next_position),
                    Some(self.into_exited(Some(trade.price))),
                )
            }
            _ => unreachable!("match expression guard statements cover all cases"),
        }
    }

    /// Close this [`Position`] into its [`PositionExited`] record, with `price_exit` the price of
    /// the trade that closed it.
    ///
    /// `price_exit` values the base-asset carry (see [`AssetCarry`]). Pass `None` only for a
    /// position removed with no closing trade, as a reverse split that rounds it to zero does:
    /// base carry is then unpriced, which [`PositionExited::pnl_realised_net`] reports as
    /// [`NetPnlError::BaseCarryUnpriced`]. The record has the default [`PositionId`] and a
    /// `time_exit` of the position's last update: set them if the caller knows better.
    pub fn into_exited(
        self,
        price_exit: Option<Decimal>,
    ) -> PositionExited<AssetKey, InstrumentKey> {
        PositionExited {
            position_id: PositionId::default(),
            instrument: self.instrument,
            side: self.side,
            price_entry_average: self.price_entry_average,
            quantity_abs_max: self.quantity_abs_max,
            pnl_realised: self.pnl_realised,
            carry: self.carry,
            carry_assets: self.carry_assets,
            price_exit,
            fees_enter: self.fees_enter,
            fees_exit: self.fees_exit,
            time_enter: self.time_enter,
            time_exit: self.time_exchange_update,
            trades: self.trades,
        }
    }

    /// Realised PnL net of carry: `pnl_realised`, plus [`carry`](Self::carry), plus the base-asset
    /// carry valued at `price`. Carry in other assets is left out, as it has no price.
    ///
    /// `price` is the price one unit of the base asset is bought back at: the mark price while the
    /// position is open. A closed position values it at its exit price, see
    /// [`PositionExited::pnl_realised_net`].
    ///
    /// [`pnl_unrealised`](Self::pnl_unrealised) does not include the base-asset carry: add this
    /// figure's carry terms to it separately, not the whole of it.
    ///
    /// `None` if a sum or product overflows `Decimal`, which needs a value near `Decimal::MAX`
    /// (~7.9e28).
    pub fn pnl_realised_net(&self, price: Decimal) -> Option<Decimal> {
        self.pnl_realised
            .checked_add(self.carry)?
            .checked_add(self.carry_assets.base_value_at(price)?)
    }

    /// Add a cash flow the venue posted for this [`Position`] to the carry in `slot`.
    ///
    /// `amount` is signed, positive when the account received it, and in the asset `slot` names.
    /// `time_exchange_update` moves forward to `time_exchange`, never back, since a flow can
    /// arrive after later updates.
    ///
    /// Nothing else is checked: whether the flow belongs to this position, and which slot its asset
    /// is, is the caller's decision, as
    /// [`InstrumentState::update_from_cash_flow`](super::instrument::InstrumentState::update_from_cash_flow)
    /// makes it. On `Decimal` overflow nothing is mutated, a `warn!` is emitted and
    /// [`CarryUpdate::Overflowed`] is returned; otherwise [`CarryUpdate::Applied`].
    pub fn apply_carry(
        &mut self,
        slot: CarrySlot<AssetKey>,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> CarryUpdate
    where
        AssetKey: SameAsset + Debug,
    {
        let held = match &slot {
            CarrySlot::Quote => self.carry,
            CarrySlot::Base => self.carry_assets.base,
            CarrySlot::Other(asset) => self
                .carry_assets
                .other
                .iter()
                .find_map(|(held_asset, held)| held_asset.is_same_asset(asset).then_some(*held))
                .unwrap_or(Decimal::ZERO),
        };
        let Some(sum) = held.checked_add(amount) else {
            warn!(
                ?slot,
                %amount,
                carry_held = %held,
                "carry accumulation overflowed Decimal; holding last-good value"
            );
            return CarryUpdate::Overflowed;
        };
        match slot {
            CarrySlot::Quote => self.carry = sum,
            CarrySlot::Base => self.carry_assets.base = sum,
            CarrySlot::Other(asset) => {
                match self
                    .carry_assets
                    .other
                    .iter_mut()
                    .find(|(held_asset, _)| held_asset.is_same_asset(&asset))
                {
                    Some((_, held)) => *held = sum,
                    None => self.carry_assets.other.push((asset, sum)),
                }
            }
        }
        self.time_exchange_update = self.time_exchange_update.max(time_exchange);
        CarryUpdate::Applied
    }

    /// Updates the volume-weighted average entry price of the [`Position`].
    ///
    /// Internally uses the logic defined in [`calculate_price_entry_average`].
    fn update_price_entry_average(&mut self, trade: &Trade<AssetKey, InstrumentKey>) {
        self.price_entry_average = calculate_price_entry_average(
            self.price_entry_average,
            self.quantity_abs,
            trade.price,
            trade.quantity.abs(),
        );
    }

    /// Recompute [`Position::pnl_unrealised`](Position) — the estimated PnL from closing the
    /// [`Position`] at `price` — using **checked** `Decimal` arithmetic.
    ///
    /// This is the per-market-tick path: it is called for every open position on every price
    /// update (via [`InstrumentState::update_from_market`](super::instrument::InstrumentState::update_from_market)),
    /// so it must never panic on an extreme feed `price`. On success the new value is stored and
    /// [`PnlUnrealisedUpdate::Updated`] is returned; on `Decimal` overflow **nothing is mutated**
    /// (the previous `pnl_unrealised` is held) and [`PnlUnrealisedUpdate::Overflowed`] is returned.
    ///
    /// Hold-last-good is deliberate: a market tick does not change the position's cost basis, so
    /// the prior value remains a valid (if marginally stale) estimate and beats a fabricated `0`
    /// that would misreport a real open loss as flat. This differs from the post-trade and split
    /// paths, where the basis has *just* changed and so overflow degrades to `0` instead (see
    /// `update_pnl_unrealised_post_trade` and [`apply_split`](Self::apply_split)).
    ///
    /// The price may be a recent [`Trade`] price or one derived from a model over public market
    /// data. The `#[must_use]` return lets the caller observe overflow (the market caller emits a
    /// `warn!`).
    pub fn update_pnl_unrealised(&mut self, price: Decimal) -> PnlUnrealisedUpdate {
        match self.checked_pnl_unrealised(price) {
            Some(pnl) => {
                self.pnl_unrealised = pnl;
                PnlUnrealisedUpdate::Updated
            }
            None => PnlUnrealisedUpdate::Overflowed,
        }
    }

    /// Recompute [`Position::pnl_unrealised`](Position) after a trade fill has just changed the
    /// position's cost basis, degrading to `0` on `Decimal` overflow.
    ///
    /// Unlike the per-tick [`update_pnl_unrealised`](Self::update_pnl_unrealised) (which holds the
    /// last-good value), the basis has *just* been rewritten here, so there is no valid prior value
    /// to hold — an overflow degrades to `0`, mirroring the split path
    /// ([`apply_split`](Self::apply_split)). The value self-corrects on the next market tick.
    ///
    /// Overflow is provably unreachable at 2 of the 4 trade call sites — the exact-close and
    /// position-flip paths zero `quantity_abs` before calling, so the checked value terms are `0`
    /// regardless of `price` — and needs a `price ≈ Decimal::MAX` at the other two (the increase
    /// and partial-reduce paths), so degrade-to-`0` is a defensive floor rather than an expected
    /// path.
    fn update_pnl_unrealised_post_trade(&mut self, price: Decimal) {
        self.pnl_unrealised = self.checked_pnl_unrealised(price).unwrap_or(Decimal::ZERO);
    }

    /// Checked, non-mutating core shared by every `pnl_unrealised` recompute: computes the
    /// unrealised PnL at `price`, returning `None` if the `Decimal` arithmetic overflows instead
    /// of panicking.
    ///
    /// Callers pick the overflow fallback that fits their basis state:
    /// - [`update_pnl_unrealised`](Self::update_pnl_unrealised) (per market tick) — *holds* the
    ///   last-good value (basis unchanged).
    /// - [`update_pnl_unrealised_post_trade`](Self::update_pnl_unrealised_post_trade) and
    ///   [`apply_split`](Self::apply_split) — degrade to `0` (basis just changed).
    ///
    /// See [`calculate_pnl_unrealised`].
    fn checked_pnl_unrealised(&self, price: Decimal) -> Option<Decimal> {
        calculate_pnl_unrealised(
            self.side,
            self.price_entry_average,
            self.quantity_abs,
            self.quantity_abs_max,
            // Quote-equivalent entry fee (see `update_pnl_unrealised`), for dimensional
            // consistency with the quote-denominated PnL terms: the entry fees that have a quote
            // equivalent, as realised PnL charged them (see `sum_quote_fees`).
            fee_in_quote(&self.fees_enter),
            price,
            self.contract_size,
        )
    }

    /// Update the [`Position`] `pnl_realised` from a closed portion of the [`Position`] quantity,
    /// using **checked** `Decimal` arithmetic on both the closed-quantity PnL and the running-total
    /// accumulation.
    ///
    /// On success the cumulative `pnl_realised` is advanced and [`PnlRealisedUpdate::Updated`] is
    /// returned. On `Decimal` overflow of *either* step **nothing is mutated** — the last-good
    /// cumulative value is **held**, a `warn!` is emitted, and [`PnlRealisedUpdate::Overflowed`] is
    /// returned. Holding is the only sound fallback for a booked, monotonic ledger (`0` would erase
    /// real accumulated PnL; saturating would freeze a meaningless ceiling). The one documented
    /// cost is that the failing close's realised contribution is dropped rather than retried — this
    /// needs a `> Decimal::MAX` (~7.9e28) notional and is effectively unreachable with real data.
    pub fn update_pnl_realised(
        &mut self,
        closed_quantity: Decimal,
        closed_price: Decimal,
        closed_fee: Decimal,
    ) -> PnlRealisedUpdate {
        // Check both the closed-quantity delta AND its accumulation into the running total; a small
        // delta could still overflow a `pnl_realised` already near `Decimal::MAX`.
        let updated = calculate_pnl_realised(
            self.side,
            self.price_entry_average,
            closed_quantity,
            closed_price,
            closed_fee,
            self.contract_size,
        )
        .and_then(|delta| self.pnl_realised.checked_add(delta));

        match updated {
            Some(new_total) => {
                self.pnl_realised = new_total;
                PnlRealisedUpdate::Updated
            }
            None => {
                warn!(
                    side = ?self.side,
                    price_entry_average = %self.price_entry_average,
                    %closed_quantity,
                    %closed_price,
                    %closed_fee,
                    pnl_realised_held = %self.pnl_realised,
                    "pnl_realised recompute/accumulation overflowed Decimal; holding last-good \
                     cumulative value (this close's realised contribution was not applied)"
                );
                PnlRealisedUpdate::Overflowed
            }
        }
    }

    /// Apply a stock split / reverse split to this [`Position`] in place, returning the
    /// fractional share quantity disposed by rounding (cash-in-lieu).
    ///
    /// `ratio = split_to / split_from`: `> 1` for a forward split (2:1 ⇒ `2.0`), `< 1` for a
    /// reverse split (1:10 ⇒ `0.1`). The library is sign-agnostic — shorts use identical
    /// arithmetic, with direction carried by [`Position::side`].
    ///
    /// # What is rescaled
    /// - `quantity_abs ×= ratio`, then floored under [`SplitRoundingPolicy::Floor`] only.
    /// - `price_entry_average = old_avg / ratio` — the true split-adjusted per-share basis.
    ///   This is **notional-preserving** (`new_qty_unfloored × new_avg ≈ old_qty × old_avg`, exact
    ///   up to `Decimal`'s 28-significant-digit precision — bit-exact for terminating quotients,
    ///   within rounding for non-terminating ones such as any 1-for-3 or 1-for-7 reverse split) and
    ///   is deliberately **not** `notional / floored_qty`, which would spread the disposed
    ///   fraction's value back into the surviving shares and inflate cost basis.
    /// - `quantity_abs_max ×= ratio`, **unfloored even under `Floor`**. It is the high-water
    ///   mark used solely as the denominator of the exit-fee proportion
    ///   (`quantity_abs / quantity_abs_max`) and the return denominator
    ///   (`price_entry_average × quantity_abs_max`); flooring it would drift those ratios for
    ///   inexact splits. A non-integer max is correct here — it is a proportion reference, not
    ///   a tradeable share lot.
    ///
    /// # `last_price` — eager unrealised-PnL recompute
    /// Pass the instrument's most recent price (the same source the caller uses elsewhere,
    /// e.g. `InstrumentState::data.price()`). After rescaling, `pnl_unrealised` is recomputed
    /// from it. If `None` (no market data yet) `pnl_unrealised` is set to `0` and the caller
    /// should emit a warning; it is corrected on the next market tick. This closes the window
    /// in which a risk check between the split and the next tick would read a stale pre-split
    /// value. `pnl_unrealised` is **never** scaled by `ratio` (that would assume the price moved
    /// exactly as the split predicted).
    ///
    /// An extreme `last_price` whose recompute would overflow `Decimal` is treated the **same** as
    /// `None`: `pnl_unrealised` is set to `0`, [`SplitResult::pnl_unrealised_overflowed`] is set,
    /// and the split still applies atomically. It is **never** turned into an `Err` or a panic — the
    /// quantity/basis rescale is already committed and must stay whole (a panic here would defeat
    /// the whole-action atomicity the engine's pre-validation guarantees; a caught panic on retry
    /// could double-apply a partially-split hedging book). Only the ratio-driven fields can fail the
    /// call (see `# Errors`); the derived `pnl_unrealised` degrades gracefully.
    ///
    /// ## The immediate post-split `pnl_unrealised` is approximate — do not use it for risk checks
    /// The recompute pairs `last_price` with the **post-split** basis. In live trading a split is
    /// typically injected at split-open *before* the first post-split print, so `last_price` is
    /// still a **pre-split** price valued against a post-split basis — transiently **overstating**
    /// `pnl_unrealised` for a forward split (and understating it for a reverse split) by roughly the
    /// split ratio. It self-corrects on the next market tick. The arithmetic is correct given its
    /// inputs; it is the price/basis era mismatch that makes the value unreliable. Treat the
    /// post-split snapshot's `pnl_unrealised` as approximate and **do not** drive hard risk decisions
    /// off it until a post-split price has arrived. (In backtests this window does not arise: the
    /// split is injected at its own simulated timestamp, ordered before same-instant prints.)
    ///
    /// # What is left untouched
    /// `pnl_realised`, `fees_enter`, `fees_exit` (all `$`-denominated and already realised),
    /// `side`, `instrument`, `trades`, `contract_size`. Also `time_exchange_update`: a split is a
    /// corporate-action fact, not a market print, so it deliberately does not bump the
    /// last-market-update timestamp — that field can therefore read months stale after a reverse
    /// split until the next real tick arrives.
    ///
    /// # Return value & caller obligations
    /// Returns `Ok(`[`SplitResult`]`)` whose `remainder` is the post-split fractional shares
    /// disposed — `0` under [`Fractional`](SplitRoundingPolicy::Fractional), and for any split that
    /// leaves a whole share count (e.g. every forward split applied to a *whole-share* position). It
    /// can be **non-zero** for a forward split under [`Floor`](SplitRoundingPolicy::Floor) when the
    /// starting `quantity_abs` is itself fractional (e.g. 10.3 shares, 2-for-1 → 20.6, floored to
    /// 20, remainder 0.6). The caller (handler) should emit it as an observable cash-in-lieu output;
    /// **this method writes no balances** (crediting CIL from inside the engine would double-count
    /// in live and bypass the mock exchange in backtest).
    ///
    /// **Floor whole-position disposal:** under `Floor` a reverse split can round `quantity_abs`
    /// to `0` (e.g. 1 share, 1:10). When that happens this method still only rescales `self` and
    /// returns the `SplitResult` (with `remainder` == the full scaled fraction); it does **not**
    /// remove the position. The caller **must** detect `quantity_abs == 0` after the call, remove
    /// the position slot, and emit a closing `PositionExit` — otherwise a zero-quantity zombie
    /// position strands its `pnl_realised` (which would later leak into a fresh post-split buy via
    /// VWAP-from-zero) and pollutes snapshots.
    ///
    /// **Reads of the post-split basis:** this method **overwrites** `price_entry_average`. A
    /// caller needing the post-split per-share basis (e.g. to value `remainder`) should read
    /// `price_entry_average` *after* this call returns.
    ///
    /// # Known limitation — Floor reverse-split ledger gap
    /// Under `Floor` the disposed fraction leaves the position with no `pnl_realised` entry (CIL
    /// is the wrapper's responsibility via the balance path). So `quantity_abs × price_entry_average
    /// + pnl_realised` is not a faithful internal ledger across a `Floor` reverse split — only the
    /// wrapper, reconciling `remainder` against broker cash, closes that gap.
    ///
    /// # Ratio validity — a type-level guarantee, not a runtime check
    /// `ratio` is a [`SplitRatio`], so it is strictly positive (`> 0`) *by construction* — the
    /// degenerate-ratio failure mode is eliminated through the type system, not re-checked here.
    /// (A validated `SplitRatio` is what `CorporateActionKind::stock_split` and the
    /// `EngineEvent::CorporateAction` handler already thread through, so callers always hold one.)
    ///
    /// # Errors
    /// Returns [`SplitError::Overflow`] if the split arithmetic overflows `Decimal` — an extreme
    /// ratio or quantity driving `quantity_abs × ratio`, `price_entry_average ÷ ratio`, or
    /// `quantity_abs_max × ratio` past `Decimal::MAX`. All three are computed **before** any field
    /// is written, so on `Err` the [`Position`] is left **unmutated** and the caller can reject the
    /// action atomically (see [`Position::validate_split`] to pre-check a single position without
    /// mutating it).
    pub fn apply_split(
        &mut self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        last_price: Option<Decimal>,
    ) -> Result<SplitResult, SplitError> {
        // Two-phase: prepare (fallible arithmetic, no mutation) then commit (infallible). Kept as a
        // single call for callers that apply one position in isolation; the corporate-action handler
        // instead batches `prepare_split` across every affected position (atomic pre-validation) via
        // `SplitEligibleTarget::prepare_corporate_action_split`, then commits each with
        // `commit_split`, so a mid-batch overflow can never leave a subset of positions rescaled.
        let prepared = self.prepare_split(ratio, policy)?;
        Ok(self.commit_split(prepared, last_price))
    }

    /// Write a [`PreparedSplit`] (from [`prepare_split`](Self::prepare_split)) to this position,
    /// **infallibly**. The fallible split arithmetic already ran in `prepare_split`, so this only
    /// commits the pre-computed rescaled fields and performs the eager, self-correcting
    /// `pnl_unrealised` recompute.
    ///
    /// Splitting apply into prepare + commit lets the engine pre-validate a whole batch of positions
    /// *before* mutating any (see [`apply_split`](Self::apply_split)); a partial-commit-then-overflow
    /// is then impossible by construction.
    ///
    /// `last_price` drives the eager unrealised-PnL recompute exactly as in
    /// [`apply_split`](Self::apply_split): `None` ⇒ `pnl_unrealised = 0`; an extreme price whose
    /// recompute overflows `Decimal` ALSO ⇒ `0` with [`SplitResult::pnl_unrealised_overflowed`] set —
    /// never a panic (the quantity/basis rescale is already committed and must stay atomic). The
    /// value self-corrects on the next market tick.
    pub(crate) fn commit_split(
        &mut self,
        prepared: PreparedSplit,
        last_price: Option<Decimal>,
    ) -> SplitResult {
        // All arithmetic already succeeded in `prepare_split` — commit atomically.
        self.price_entry_average = prepared.price_entry_average;
        self.quantity_abs = prepared.quantity_abs;
        // High-water mark scales UNFLOORED even under Floor (see `prepare_split`).
        self.quantity_abs_max = prepared.quantity_abs_max;

        // Eagerly recompute unrealised PnL from the supplied price so a risk check between the
        // split and the next market tick never reads a stale pre-split value. `None` (no market
        // data yet) ⇒ 0. An extreme `last_price` whose recompute overflows `Decimal` ALSO ⇒ 0
        // (flagged on the result) rather than a panic: the split (quantity/basis) is already
        // committed and must stay atomic, and `pnl_unrealised` is a derived, self-correcting
        // display value — panicking here would defeat the whole-action atomicity the engine's
        // pre-validation guarantees (a mid-loop panic could leave a hedging book half-split and
        // double-apply on retry). It self-corrects on the next market tick.
        let pnl_unrealised_overflowed = match last_price {
            Some(price) => match self.checked_pnl_unrealised(price) {
                Some(pnl) => {
                    self.pnl_unrealised = pnl;
                    false
                }
                None => {
                    self.pnl_unrealised = Decimal::ZERO;
                    true
                }
            },
            None => {
                self.pnl_unrealised = Decimal::ZERO;
                false
            }
        };

        SplitResult {
            remainder: prepared.remainder,
            pnl_unrealised_overflowed,
        }
    }

    /// Validate that [`apply_split`](Self::apply_split) would succeed for this position **without
    /// mutating it**, returning [`SplitError::Overflow`] iff the split arithmetic would overflow
    /// `Decimal`.
    ///
    /// A standalone, single-position convenience: it runs the same checked split arithmetic and
    /// discards the result. The engine's own corporate-action path does **not** call this — it
    /// pre-computes the whole action atomically across every affected position (and every option
    /// strike) *before* mutating any, so an overflowing feed can never leave a subset of positions
    /// rescaled.
    pub fn validate_split(
        &self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
    ) -> Result<(), SplitError> {
        self.prepare_split(ratio, policy).map(drop)
    }

    /// Pre-compute a split's rescaled fields with **checked** `Decimal` arithmetic, **without
    /// mutating** the position — the single source of the rescaling math, shared by
    /// [`apply_split`](Self::apply_split) / [`commit_split`](Self::commit_split) (which write it) and
    /// [`validate_split`](Self::validate_split) (which discards it). Returns [`SplitError::Overflow`]
    /// if any product/quotient exceeds `Decimal::MAX`, leaving nothing to commit.
    ///
    /// `pub(crate)` so the engine's atomic pre-validation
    /// ([`SplitEligibleTarget::prepare_corporate_action_split`](super::instrument::SplitEligibleTarget::prepare_corporate_action_split))
    /// can pre-compute every affected position *before* [`commit_split`](Self::commit_split) mutates
    /// any.
    pub(crate) fn prepare_split(
        &self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
    ) -> Result<PreparedSplit, SplitError> {
        // `ratio` is a `SplitRatio` (`> 0` by construction), so no runtime sign check is needed.
        let ratio = ratio.get();

        // Scaled (unrounded) quantity on the new share scale.
        let scaled_quantity = self
            .quantity_abs
            .checked_mul(ratio)
            .ok_or(SplitError::Overflow)?;
        let quantity_abs = policy.round_shares(scaled_quantity);

        // Post-split fractional shares disposed, in POST-split units (scaled minus rounded).
        // `round_shares` rounds toward zero, so `scaled_quantity >= quantity_abs` (equal under
        // `Fractional`), and this subtraction is a value in `[0, 1)` and cannot overflow.
        let remainder = scaled_quantity - quantity_abs;

        // Notional-preserving per-share basis: old_avg / ratio, independent of rounding.
        let price_entry_average = self
            .price_entry_average
            .checked_div(ratio)
            .ok_or(SplitError::Overflow)?;
        // High-water mark scales UNFLOORED even under Floor — a proportion denominator
        // (exit fees, returns), not a share lot.
        let quantity_abs_max = self
            .quantity_abs_max
            .checked_mul(ratio)
            .ok_or(SplitError::Overflow)?;

        Ok(PreparedSplit {
            quantity_abs,
            price_entry_average,
            quantity_abs_max,
            remainder,
        })
    }
}

impl<AssetKey, InstrumentKey> From<&Trade<AssetKey, InstrumentKey>>
    for Position<AssetKey, InstrumentKey>
where
    AssetKey: Clone,
    InstrumentKey: Clone,
{
    fn from(trade: &Trade<AssetKey, InstrumentKey>) -> Self {
        let mut trades = Vec::with_capacity(2);
        trades.push(trade.id.clone());
        Self {
            instrument: trade.instrument.clone(),
            side: trade.side,
            price_entry_average: trade.price,
            quantity_abs: trade.quantity.abs(),
            quantity_abs_max: trade.quantity.abs(),
            pnl_unrealised: Decimal::ZERO,
            pnl_realised: -fee_in_quote(&trade.fees),
            carry: Decimal::ZERO,
            carry_assets: AssetCarry::default(),
            fees_enter: trade.fees.clone(),
            fees_exit: AssetFees::new(trade.fees.asset.clone(), Decimal::ZERO, Some(Decimal::ZERO)),
            time_enter: trade.time_exchange,
            time_exchange_update: trade.time_exchange,
            trades,
            orders_enter: vec![trade.order_id.clone()],
            // Default to 1; PositionManager::update_from_trade_with_id assigns the
            // correct value via direct field assignment after creation.
            contract_size: Decimal::ONE,
        }
    }
}

/// Represents a fully closed trading [`Position`] for a specific instrument.
///
/// Contains the final state and history of a [`Position`] that has been completely closed.
///
/// # Type Parameters
/// - `AssetKey`: The type representing the asset used for fees (e.g. AssetIndex, QuoteAsset, etc.)
/// - `InstrumentKey`: The type identifying the traded instrument (e.g. InstrumentIndex, etc.)
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct PositionExited<AssetKey, InstrumentKey = InstrumentIndex> {
    /// The `PositionId` that identified this position in the `PositionManager`.
    ///
    /// In `OmsMode::Netting` this is always [`PositionId::NETTING`].
    /// In `OmsMode::Hedging` this matches the `PositionId` from the opening order's
    /// `RequestOpen::position_id`, enabling the `StateReplicaManager` to do targeted
    /// per-position removal rather than clearing all positions at once.
    #[serde(default)]
    pub position_id: PositionId,

    /// Closed [`Position`] Instrument identifier (eg/ InstrumentIndex, InstrumentNameInternal, etc.).
    pub instrument: InstrumentKey,

    /// Closed [`Position`] direction (Side::Buy => LONG, Side::Sell => SHORT).
    pub side: Side,

    /// Volume-weighted average entry price across all [`Position`] increasing [`Trade`]s.
    pub price_entry_average: Decimal,

    /// Maximum absolute [`Position`] quantity reached by all entry/increase [`Trade`]s.
    pub quantity_abs_max: Decimal,

    /// Cumulative realised PnL from closing the full [`Position`] `quantity_abs_max`.
    ///
    /// Note this includes fees, and excludes funding, interest and borrow fees (see
    /// [What the PnL covers](Position#what-the-pnl-covers)).
    pub pnl_realised: Decimal,

    /// Cumulative carry while the [`Position`] was open, as [`Position::carry`]: signed
    /// (positive = received), in the instrument's quote asset. [`Self::pnl_realised_net`] adds it
    /// to `pnl_realised`.
    ///
    /// `#[serde(default)]` so a record serialised before this field existed still loads.
    #[serde(default)]
    pub carry: Decimal,

    /// Cumulative carry in assets other than the quote asset, as [`Position::carry_assets`].
    /// [`Self::carry_assets`]`.base` is valued at [`Self::price_exit`]; `other` is never converted.
    ///
    /// `#[serde(default)]` so a record serialised before this field existed still loads.
    #[serde(default = "AssetCarry::default")]
    pub carry_assets: AssetCarry<AssetKey>,

    /// The price of the trade that closed the [`Position`], which values the base-asset carry.
    /// `None` when no trade closed it (a reverse split that rounds it to zero removes it), and for
    /// a record serialised before this field existed.
    #[serde(default)]
    pub price_exit: Option<Decimal>,

    /// Cumulative fees paid when entering the [`Position`].
    pub fees_enter: AssetFees<AssetKey>,

    /// Cumulative fees paid when exiting the [`Position`].
    pub fees_exit: AssetFees<AssetKey>,

    /// Timestamp of [`Trade`] that triggered the initial [`Position`] entry.
    pub time_enter: Timestamp,

    /// Timestamp of [`Trade`] that triggered the closing of the [`Position`].
    pub time_exit: Timestamp,

    /// [`TradeId`]s of all the [`Trade`]s associated with the closed [`Position`].
    pub trades: Vec<TradeId>,
}

impl<AssetKey, InstrumentKey> PositionExited<AssetKey, InstrumentKey> {
    /// The carry in the quote asset: [`carry`](Self::carry) plus the base-asset carry valued at
    /// [`price_exit`](Self::price_exit). Carry in other assets is left out, as it has no price.
    ///
    /// # Errors
    /// - [`NetPnlError::BaseCarryUnpriced`] if there is base-asset carry and no exit price. A zero
    ///   base carry needs none.
    /// - [`NetPnlError::Overflow`] if a sum or product overflows `Decimal`.
    pub fn carry_valued(&self) -> Result<Decimal, NetPnlError> {
        let base = if self.carry_assets.base.is_zero() {
            Decimal::ZERO
        } else {
            let price = self.price_exit.ok_or(NetPnlError::BaseCarryUnpriced)?;
            self.carry_assets
                .base_value_at(price)
                .ok_or(NetPnlError::Overflow)?
        };
        self.carry.checked_add(base).ok_or(NetPnlError::Overflow)
    }

    /// Realised PnL net of carry: `pnl_realised` plus [`carry_valued`](Self::carry_valued).
    ///
    /// # Errors
    /// As [`carry_valued`](Self::carry_valued).
    pub fn pnl_realised_net(&self) -> Result<Decimal, NetPnlError> {
        self.pnl_realised
            .checked_add(self.carry_valued()?)
            .ok_or(NetPnlError::Overflow)
    }
}

/// Calculates the volume-weighted average entry price when adding a [`Trade`] data to existing
/// [`Position`] data.
///
/// This function uses the formula: <br>
/// (current_value + trade_value) / (current_quantity + trade_quantity)
///
/// # Arguments
/// * `current_price_entry_average` - The current average entry price of the position
/// * `current_quantity_abs` - The current absolute quantity of the position
/// * `trade_price` - The price of the new trade
/// * `trade_quantity_abs` - The absolute quantity of the new trade
fn calculate_price_entry_average(
    current_price_entry_average: Decimal,
    current_quantity_abs: Decimal,
    trade_price: Decimal,
    trade_quantity_abs: Decimal,
) -> Decimal {
    if current_quantity_abs.is_zero() && trade_quantity_abs.is_zero() {
        return Decimal::ZERO;
    }

    let current_value = current_price_entry_average * current_quantity_abs;
    let trade_value = trade_price * trade_quantity_abs;

    (current_value + trade_value) / (current_quantity_abs + trade_quantity_abs)
}

/// Calculate the estimated unrealised PnL from closing a [`Position`] `quantity_abs` at the
/// provided `price`, using **checked** `Decimal` arithmetic — returning `None` on overflow
/// instead of panicking.
///
/// This is the single arithmetic core behind every `pnl_unrealised` recompute reached through the
/// engine — the per-market-tick path ([`Position::update_pnl_unrealised`]), the post-trade path
/// (`update_pnl_unrealised_post_trade`) and the corporate-action split path
/// ([`Position::apply_split`]) all route through `Position::checked_pnl_unrealised` into here.
/// Each caller chooses its own overflow fallback (hold-last-good on a tick, degrade-to-`0` once the
/// basis has changed).
///
/// The `contract_size` multiplier converts price-based PnL to actual dollar PnL for derivatives.
/// For spot instruments, pass `Decimal::ONE`.
///
/// The exit-fee approximation reuses `approximate_remaining_exit_fees` **unchecked**, by design:
/// the only unbounded, feed-controlled input is `price` (covered by the checked value terms below).
/// The fee term is `(quantity_abs / quantity_abs_max) × fees_enter`, whose ratio stays `≤ 1` under
/// the `quantity_abs ≤ quantity_abs_max` invariant that `prepare_split` preserves (both scale by the
/// same `ratio`; `Floor` only lowers `quantity_abs`), times a realised, bounded `fees_enter` — so it
/// has no *reachable* overflow, and guarding it would be over-engineering.
pub fn calculate_pnl_unrealised(
    position_side: Side,
    price_entry_average: Decimal,
    quantity_abs: Decimal,
    quantity_abs_max: Decimal,
    fees_enter: Decimal,
    price: Decimal,
    contract_size: Decimal,
) -> Option<Decimal> {
    let approx_exit_fees =
        approximate_remaining_exit_fees(quantity_abs, quantity_abs_max, fees_enter);

    let value_quote_current = quantity_abs
        .checked_mul(price)?
        .checked_mul(contract_size)?;
    let value_quote_entry = quantity_abs
        .checked_mul(price_entry_average)?
        .checked_mul(contract_size)?;

    match position_side {
        Side::Buy => value_quote_current
            .checked_sub(value_quote_entry)?
            .checked_sub(approx_exit_fees),
        Side::Sell => value_quote_entry
            .checked_sub(value_quote_current)?
            .checked_sub(approx_exit_fees),
    }
}

/// The part of a fee that a [`Position`]'s PnL counts: its quote equivalent,
/// [`AssetFees::fees_quote`].
///
/// A fee with no quote equivalent (`None`) is left out. That is a fee in a third asset, such as
/// BNB on a `BTCUSDT` fill, that the engine could not price, or one the indexer zeroed because its
/// asset was not in the map. Its raw amount is in another asset, so subtracting it from
/// quote-denominated PnL would mix units. The position has no price to convert it with; the
/// engine converts it before the fill reaches the position when it has one.
pub(crate) fn fee_in_quote<AssetKey>(fees: &AssetFees<AssetKey>) -> Decimal {
    fees.fees_quote.unwrap_or(Decimal::ZERO)
}

/// Add a fee's quote equivalent to a [`Position`]'s running total of them, as
/// [`fees_enter`](Position::fees_enter) and [`fees_exit`](Position::fees_exit) keep it.
///
/// The total is the sum of the quote equivalents the fees have, which is what PnL charged (see
/// [`fee_in_quote`]). A fee with none adds nothing, so one fee in a third asset does not erase
/// the others. The total is `None` only while no fee has had one.
fn sum_quote_fees(total: Option<Decimal>, fee: Option<Decimal>) -> Option<Decimal> {
    match (total, fee) {
        (None, None) => None,
        (total, fee) => Some(total.unwrap_or(Decimal::ZERO) + fee.unwrap_or(Decimal::ZERO)),
    }
}

/// Approximate the exit fees from closing a [`Position`] with `quantity_abs`.
///
/// The `fees_enter` value was the fee cost to enter a [`Position`] of `quantity_abs_max`,
/// therefore this 'fee per quantity' ratio can be used to approximate the exit fees required to
/// close a `quantity_abs` [`Position`].
fn approximate_remaining_exit_fees(
    quantity_abs: Decimal,
    quantity_abs_max: Decimal,
    fees_enter: Decimal,
) -> Decimal {
    if quantity_abs_max.is_zero() {
        return Decimal::ZERO;
    }
    (quantity_abs / quantity_abs_max) * fees_enter
}

/// Calculate the realised PnL generated from closing the provided [`Position`] quantity, at the
/// specified price and closing fee, using **checked** `Decimal` arithmetic — returning `None` on
/// overflow instead of panicking.
///
/// The `contract_size` multiplier converts price-based PnL to actual dollar PnL for derivatives.
/// For spot instruments, pass `Decimal::ONE`. For standard equity options (100 shares/contract),
/// pass `Decimal::from(100)`.
pub fn calculate_pnl_realised(
    position_side: Side,
    price_entry_average: Decimal,
    closed_quantity: Decimal,
    closed_price: Decimal,
    closed_fee: Decimal,
    contract_size: Decimal,
) -> Option<Decimal> {
    let close_quantity = closed_quantity.abs();
    let value_quote_closed = close_quantity
        .checked_mul(closed_price)?
        .checked_mul(contract_size)?;
    let value_quote_entry = close_quantity
        .checked_mul(price_entry_average)?
        .checked_mul(contract_size)?;

    match position_side {
        Side::Buy => value_quote_closed
            .checked_sub(value_quote_entry)?
            .checked_sub(closed_fee),
        Side::Sell => value_quote_entry
            .checked_sub(value_quote_closed)?
            .checked_sub(closed_fee),
    }
}

/// Calculate the PnL returns, using **checked** `Decimal` arithmetic — returning `None` on overflow
/// instead of panicking.
///
/// Returns = pnl_realised / cost_of_investment
///
/// A zero cost-of-investment basis (zero entry price or zero max quantity) is a legitimate,
/// non-error case and yields `Some(Decimal::ZERO)`; `None` signals an arithmetic result that cannot
/// be represented as a `Decimal` (overflow of the `price_entry_average × quantity_abs_max` basis, or
/// of the division).
///
/// See docs: <https://www.investopedia.com/articles/basics/10/guide-to-calculating-roi.asp>
pub fn calculate_pnl_return(
    pnl_realised: Decimal,
    price_entry_average: Decimal,
    quantity_abs_max: Decimal,
) -> Option<Decimal> {
    if price_entry_average.is_zero() || quantity_abs_max.is_zero() {
        return Some(Decimal::ZERO);
    }
    let cost_of_investment = price_entry_average.checked_mul(quantity_abs_max)?;
    pnl_realised.checked_div(cost_of_investment)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // test code: panics acceptable
mod tests {
    use super::*;
    use crate::test_utils::{time_plus_days, trade};
    use rust_decimal_macros::dec;
    use rustrade_instrument::{asset::QuoteAsset, instrument::name::InstrumentNameInternal};

    /// Independent, unchecked re-implementation of the `pnl_unrealised` formula, kept solely as a
    /// cross-check oracle: the production **checked** [`calculate_pnl_unrealised`] (reached via the
    /// split path) must match this separately-written naive formula bit-for-bit on non-overflowing
    /// inputs. Deliberately not sharing code with the production function so the two can disagree.
    fn naive_calculate_pnl_unrealised(
        position_side: Side,
        price_entry_average: Decimal,
        quantity_abs: Decimal,
        quantity_abs_max: Decimal,
        fees_enter: Decimal,
        price: Decimal,
        contract_size: Decimal,
    ) -> Decimal {
        let approx_exit_fees =
            approximate_remaining_exit_fees(quantity_abs, quantity_abs_max, fees_enter);
        let value_quote_current = quantity_abs * price * contract_size;
        let value_quote_entry = quantity_abs * price_entry_average * contract_size;
        match position_side {
            Side::Buy => value_quote_current - value_quote_entry - approx_exit_fees,
            Side::Sell => value_quote_entry - value_quote_current - approx_exit_fees,
        }
    }

    /// A position names each order that opened or added to it, once, in the order its first such
    /// fill came; an order that only reduced it is not named. A flip's order opens the next
    /// position, which names only it.
    #[test]
    fn a_position_names_the_orders_that_opened_or_added_to_it() {
        let base_time = Timestamp::MIN;
        let fill = |order: &str, side: Side, quantity: f64, day: u64| {
            let mut fill = trade(time_plus_days(base_time, day), side, 100.0, quantity, 0.0);
            fill.order_id = OrderId::new(order);
            fill
        };
        let position = Position::from(&fill("open", Side::Buy, 1.0, 0));
        let mut position = Some(position);
        for fill in [
            fill("add", Side::Buy, 1.0, 1),
            fill("open", Side::Buy, 1.0, 2),
            fill("reduce", Side::Sell, 1.0, 3),
        ] {
            let (next, exited) = position.take().unwrap().update_from_trade(&fill);
            assert!(exited.is_none());
            position = next;
        }
        let position = position.unwrap();
        assert_eq!(
            position.orders_enter,
            vec![OrderId::new("open"), OrderId::new("add")]
        );

        let (flipped, exited) = position.update_from_trade(&fill("flip", Side::Sell, 3.0, 4));
        assert!(exited.is_some());
        assert_eq!(flipped.unwrap().orders_enter, vec![OrderId::new("flip")]);
    }

    #[test]
    fn test_position_update_from_trade() {
        struct TestCase {
            initial_trade: Trade<QuoteAsset, InstrumentNameInternal>,
            update_trade: Trade<QuoteAsset, InstrumentNameInternal>,
            expected_position: Option<Position<QuoteAsset, InstrumentNameInternal>>,
            expected_position_exited: Option<PositionExited<QuoteAsset, InstrumentNameInternal>>,
        }

        let base_time = Timestamp::MIN;

        let cases = vec![
            // TC0: Increase long position
            TestCase {
                initial_trade: trade(base_time, Side::Buy, 100.0, 1.0, 10.0),
                update_trade: trade(time_plus_days(base_time, 1), Side::Buy, 120.0, 1.0, 10.0),
                expected_position: Some(Position {
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Buy,
                    price_entry_average: dec!(110.0),
                    quantity_abs: dec!(2.0),
                    quantity_abs_max: dec!(2.0),
                    pnl_unrealised: dec!(0.0),
                    pnl_realised: dec!(-20.0), // Sum of fees
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(20.0),
                        fees_quote: Some(dec!(20.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(0.0),
                        fees_quote: Some(dec!(0.0)),
                    },
                    time_enter: base_time,
                    time_exchange_update: time_plus_days(base_time, 1),
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                    orders_enter: vec![OrderId::new("order_id")],
                    contract_size: Decimal::ONE,
                }),
                expected_position_exited: None,
            },
            // TC1: Partial reduce long position
            TestCase {
                initial_trade: trade(base_time, Side::Buy, 100.0, 2.0, 10.0),
                update_trade: trade(time_plus_days(base_time, 1), Side::Sell, 150.0, 0.5, 5.0),
                expected_position: Some(Position {
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Buy,
                    price_entry_average: dec!(100.0), // update_trade is Sell, so unchanged
                    quantity_abs: dec!(1.5),
                    quantity_abs_max: dec!(2.0),
                    pnl_unrealised: dec!(67.5), // (150-100)*(2.0-0.5) - approx_exit_fees (1.5/2 * 10)
                    pnl_realised: dec!(10.0),   // (150-100)*0.5 - 15_fees
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(5.0),
                        fees_quote: Some(dec!(5.0)),
                    },
                    time_enter: base_time,
                    time_exchange_update: time_plus_days(base_time, 1),
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                    orders_enter: vec![OrderId::new("order_id")],
                    contract_size: Decimal::ONE,
                }),
                expected_position_exited: None,
            },
            // TC2: Exact position close, in profit
            TestCase {
                initial_trade: trade(base_time, Side::Buy, 100.0, 1.0, 10.0),
                update_trade: trade(time_plus_days(base_time, 1), Side::Sell, 150.0, 1.0, 10.0),
                expected_position: None,
                expected_position_exited: Some(PositionExited {
                    position_id: PositionId::NETTING,
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Buy,
                    price_entry_average: dec!(100.0),
                    quantity_abs_max: dec!(1.0),
                    pnl_realised: dec!(30.0), // (150-100)*1 - 20 (total fees)
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    price_exit: Some(dec!(150.0)),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    time_enter: base_time,
                    time_exit: time_plus_days(base_time, 1),
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                }),
            },
            // TC3: Position flip (close and open new)
            TestCase {
                initial_trade: trade(base_time, Side::Buy, 100.0, 1.0, 10.0),
                update_trade: trade(time_plus_days(base_time, 1), Side::Sell, 150.0, 2.0, 20.0),
                expected_position: Some(Position {
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Sell,
                    price_entry_average: dec!(150.0),
                    quantity_abs: dec!(1.0),
                    quantity_abs_max: dec!(1.0),
                    pnl_unrealised: dec!(0.0),
                    pnl_realised: dec!(-10.0), // Entry fees for new position (2-1)*(1/2)*20
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(0.0),
                        fees_quote: Some(dec!(0.0)),
                    },
                    time_enter: time_plus_days(base_time, 1),
                    time_exchange_update: time_plus_days(base_time, 1),
                    trades: vec![TradeId::new("trade_id")],
                    orders_enter: vec![OrderId::new("order_id")],
                    contract_size: Decimal::ONE,
                }),
                expected_position_exited: Some(PositionExited {
                    position_id: PositionId::NETTING,
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Buy,
                    price_entry_average: dec!(100.0),
                    quantity_abs_max: dec!(1.0),
                    pnl_realised: dec!(30.0), // (150-100)*1 - 20 (total fees)
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    price_exit: Some(dec!(150.0)),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    time_enter: base_time,
                    time_exit: time_plus_days(base_time, 1),
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                }),
            },
            // TC4: Increase short position
            TestCase {
                initial_trade: trade(base_time, Side::Sell, 100.0, 1.0, 10.0),
                update_trade: trade(base_time, Side::Sell, 80.0, 1.0, 10.0),
                expected_position: Some(Position {
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Sell,
                    price_entry_average: dec!(90.0), // (100*1 + 80*1)/(1 + 1)
                    quantity_abs: dec!(2.0),
                    quantity_abs_max: dec!(2.0),
                    pnl_unrealised: dec!(0.0), // (90-80)*2 - approx_exit_fees(2/2 * 20)
                    pnl_realised: dec!(-20.0), // Sum of entry fees
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(20.0),
                        fees_quote: Some(dec!(20.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(0.0),
                        fees_quote: Some(dec!(0.0)),
                    },
                    time_enter: base_time,
                    time_exchange_update: base_time,
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                    orders_enter: vec![OrderId::new("order_id")],
                    contract_size: Decimal::ONE,
                }),
                expected_position_exited: None,
            },
            // TC5: Partial reduce short position
            TestCase {
                initial_trade: trade(base_time, Side::Sell, 100.0, 2.0, 10.0),
                update_trade: trade(base_time, Side::Buy, 80.0, 0.5, 5.0),
                expected_position: Some(Position {
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Sell,
                    price_entry_average: dec!(100.0), // update_trade is Buy, so unchanged
                    quantity_abs: dec!(1.5),
                    quantity_abs_max: dec!(2.0),
                    pnl_unrealised: dec!(22.5), // (100-80)*1.5 - approx_exit_fees(1.5/2 * 10)
                    pnl_realised: dec!(-5.0),   // 10_fee_entry - (100-80)*0.5 - 5_fee_exit
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(5.0),
                        fees_quote: Some(dec!(5.0)),
                    },
                    time_enter: base_time,
                    time_exchange_update: base_time,
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                    orders_enter: vec![OrderId::new("order_id")],
                    contract_size: Decimal::ONE,
                }),
                expected_position_exited: None,
            },
            // TC6: Exact short position close
            TestCase {
                initial_trade: trade(base_time, Side::Sell, 100.0, 1.0, 10.0),
                update_trade: trade(base_time, Side::Buy, 80.0, 1.0, 10.0),
                expected_position: None,
                expected_position_exited: Some(PositionExited {
                    position_id: PositionId::NETTING,
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Sell,
                    price_entry_average: dec!(100.0),
                    quantity_abs_max: dec!(1.0),
                    pnl_realised: dec!(0.0), // (100-80)*1 - 20 (total fees)
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    price_exit: Some(dec!(80.0)),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    time_enter: base_time,
                    time_exit: base_time,
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                }),
            },
            // TC7: Short position flip (close and open long)
            TestCase {
                initial_trade: trade(base_time, Side::Sell, 100.0, 1.0, 10.0),
                update_trade: trade(base_time, Side::Buy, 80.0, 2.0, 20.0),
                expected_position: Some(Position {
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Buy,
                    price_entry_average: dec!(80.0),
                    quantity_abs: dec!(1.0),
                    quantity_abs_max: dec!(1.0),
                    pnl_unrealised: dec!(0.0),
                    pnl_realised: dec!(-10.0), // Entry fees for new position
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(0.0),
                        fees_quote: Some(dec!(0.0)),
                    },
                    time_enter: base_time,
                    time_exchange_update: base_time,
                    trades: vec![TradeId::new("trade_id")],
                    orders_enter: vec![OrderId::new("order_id")],
                    contract_size: Decimal::ONE,
                }),
                expected_position_exited: Some(PositionExited {
                    position_id: PositionId::NETTING,
                    instrument: InstrumentNameInternal::new("instrument"),
                    side: Side::Sell,
                    price_entry_average: dec!(100.0),
                    quantity_abs_max: dec!(1.0),
                    pnl_realised: dec!(0.0), // (100-80)*1 - 20 (total fees)
                    carry: Decimal::ZERO,
                    carry_assets: AssetCarry::default(),
                    price_exit: Some(dec!(80.0)),
                    fees_enter: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    fees_exit: AssetFees {
                        asset: QuoteAsset,
                        fees: dec!(10.0),
                        fees_quote: Some(dec!(10.0)),
                    },
                    time_enter: base_time,
                    time_exit: base_time,
                    trades: vec![TradeId::new("trade_id"), TradeId::new("trade_id")],
                }),
            },
        ];

        for (index, test) in cases.into_iter().enumerate() {
            let position = Position::from(&test.initial_trade);
            let (updated_position, exited_position) =
                position.update_from_trade(&test.update_trade);

            assert_eq!(updated_position, test.expected_position, "TC{index} failed");
            assert_eq!(
                exited_position, test.expected_position_exited,
                "TC{index} failed"
            );
        }
    }

    #[test]
    fn test_calculate_price_entry_average() {
        struct TestCase {
            current_price_entry_average: Decimal,
            current_quantity_abs: Decimal,
            trade_price: Decimal,
            trade_quantity_abs: Decimal,
            expected: Decimal,
        }

        let cases = vec![
            // TC0: equal contribution
            TestCase {
                current_price_entry_average: dec!(100.0),
                current_quantity_abs: dec!(2.0),
                trade_price: dec!(200.0),
                trade_quantity_abs: dec!(2.0),
                expected: dec!(150.0),
            },
            // TC1: trade larger contribution
            TestCase {
                current_price_entry_average: dec!(100.0),
                current_quantity_abs: dec!(2.0),
                trade_price: dec!(200.0),
                trade_quantity_abs: dec!(4.0),
                expected: dec!(166.66666666666666666666666667),
            },
            // TC2: current larger contribution
            TestCase {
                current_price_entry_average: dec!(100.0),
                current_quantity_abs: dec!(20.0),
                trade_price: dec!(200.0),
                trade_quantity_abs: dec!(1.0),
                expected: dec!(104.76190476190476190476190476),
            },
            // TC3: zero current quantity, so expect trade price
            TestCase {
                current_price_entry_average: dec!(100.0),
                current_quantity_abs: dec!(0.0),
                trade_price: dec!(200.0),
                trade_quantity_abs: dec!(4.0),
                expected: dec!(200.0),
            },
            // TC4: zero trade quantity, so expect current price
            TestCase {
                current_price_entry_average: dec!(100.0),
                current_quantity_abs: dec!(10.0),
                trade_price: dec!(0.0),
                trade_quantity_abs: dec!(0.0),
                expected: dec!(100.0),
            },
            // TC5: both zero quantities
            TestCase {
                current_price_entry_average: dec!(100.0),
                current_quantity_abs: dec!(0.0),
                trade_price: dec!(200.0),
                trade_quantity_abs: dec!(0.0),
                expected: dec!(0.0),
            },
        ];

        for (index, test) in cases.into_iter().enumerate() {
            let actual = calculate_price_entry_average(
                test.current_price_entry_average,
                test.current_quantity_abs,
                test.trade_price,
                test.trade_quantity_abs,
            );

            assert_eq!(actual, test.expected, "TC{} failed", index)
        }
    }

    #[test]
    fn test_calculate_pnl_unrealised() {
        struct TestCase {
            position_side: Side,
            price_entry_average: Decimal,
            quantity_abs: Decimal,
            quantity_abs_max: Decimal,
            fees_enter: Decimal,
            price: Decimal,
            expected: Decimal,
        }

        let cases = vec![
            // TC0: LONG position in profit
            TestCase {
                position_side: Side::Buy,
                price_entry_average: dec!(100.0),
                quantity_abs: dec!(1.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                price: dec!(150.0),
                expected: dec!(40.0), // (150-100)*1 - 10
            },
            // TC1: LONG position at loss
            TestCase {
                position_side: Side::Buy,
                price_entry_average: dec!(100.0),
                quantity_abs: dec!(1.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                price: dec!(80.0),
                expected: dec!(-30.0), // (80-100)*1 - 10
            },
            // TC2: SHORT position in profit
            TestCase {
                position_side: Side::Sell,
                price_entry_average: dec!(100.0),
                quantity_abs: dec!(1.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                price: dec!(80.0),
                expected: dec!(10.0), // (100-80)*1 - 10
            },
            // TC3: SHORT position at loss
            TestCase {
                position_side: Side::Sell,
                price_entry_average: dec!(100.0),
                quantity_abs: dec!(1.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                price: dec!(150.0),
                expected: dec!(-60.0), // (100-150)*1 - 10
            },
            // TC4: Partial position remaining (half closed)
            TestCase {
                position_side: Side::Buy,
                price_entry_average: dec!(100.0),
                quantity_abs: dec!(0.5),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                price: dec!(150.0),
                expected: dec!(20.0), // (150-100)*0.5 - (0.5/1.0)*10
            },
            // TC5: Zero quantity position
            TestCase {
                position_side: Side::Buy,
                price_entry_average: dec!(100.0),
                quantity_abs: dec!(0.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                price: dec!(150.0),
                expected: dec!(0.0),
            },
        ];

        for (index, test) in cases.into_iter().enumerate() {
            // Spot instrument: contract_size = 1
            let actual = calculate_pnl_unrealised(
                test.position_side,
                test.price_entry_average,
                test.quantity_abs,
                test.quantity_abs_max,
                test.fees_enter,
                test.price,
                Decimal::ONE,
            );

            assert_eq!(actual, Some(test.expected), "TC{} failed", index);
        }
    }

    #[test]
    fn test_calculate_pnl_unrealised_with_contract_size() {
        // Standard equity option: contract_size = 100
        // Long 1 call bought at $10/share, current price $15/share, $1 entry fee
        // Unrealised PnL = (15 - 10) * 1 * 100 - 1 = 499
        let pnl = calculate_pnl_unrealised(
            Side::Buy,
            dec!(10.0),  // entry price per share
            dec!(1.0),   // 1 contract
            dec!(1.0),   // max quantity (for fee approximation)
            dec!(1.0),   // $1 entry fee
            dec!(15.0),  // current price per share
            dec!(100.0), // 100 shares per contract
        );
        assert_eq!(pnl, Some(dec!(499.0)));

        // Short 2 puts sold at $5/share, current price $3/share, $2 entry fee
        // Unrealised PnL = (5 - 3) * 2 * 100 - 2 = 398
        let pnl = calculate_pnl_unrealised(
            Side::Sell,
            dec!(5.0),   // entry price per share
            dec!(2.0),   // 2 contracts
            dec!(2.0),   // max quantity
            dec!(2.0),   // $2 entry fee
            dec!(3.0),   // current price per share
            dec!(100.0), // 100 shares per contract
        );
        assert_eq!(pnl, Some(dec!(398.0)));
    }

    #[test]
    fn test_update_pnl_unrealised_uses_quote_equivalent_entry_fee() {
        // Regression for the fee-units bug (#165): the per-tick `pnl_unrealised` exit-fee
        // estimate must use the QUOTE-equivalent entry fee (`fees_quote`), not the raw
        // fee-asset units (`fees`), so it is dimensionally consistent with the
        // quote-denominated PnL terms — mirroring the realised-PnL paths.
        //
        // Base-asset fee: 0.001 BTC paid to enter 1 BTC @ $50,000, i.e. fees_quote = $50.
        let mut position = Position {
            instrument: InstrumentNameInternal::new("btc_usdt"),
            side: Side::Buy,
            price_entry_average: dec!(50_000.0),
            quantity_abs: dec!(1.0),
            quantity_abs_max: dec!(1.0),
            pnl_unrealised: dec!(0.0),
            pnl_realised: dec!(0.0),
            carry: Decimal::ZERO,
            carry_assets: AssetCarry::default(),
            fees_enter: AssetFees {
                asset: QuoteAsset,
                fees: dec!(0.001),            // raw fee in BASE asset units (BTC)
                fees_quote: Some(dec!(50.0)), // quote-equivalent (0.001 BTC × $50,000)
            },
            fees_exit: AssetFees {
                asset: QuoteAsset,
                fees: dec!(0.0),
                fees_quote: Some(dec!(0.0)),
            },
            time_enter: Timestamp::MIN,
            time_exchange_update: Timestamp::MIN,
            trades: vec![TradeId::new("t")],
            orders_enter: Vec::new(),
            contract_size: Decimal::ONE,
        };

        assert_eq!(
            position.update_pnl_unrealised(dec!(51_000.0)),
            PnlUnrealisedUpdate::Updated
        );

        // (51_000 − 50_000) × 1 − exit_fee, with exit_fee = (1/1) × fees_quote = $50.
        //   correct (quote fee):   1_000 − 50    = 950.0
        //   buggy  (raw base fee): 1_000 − 0.001 = 999.999
        assert_eq!(position.pnl_unrealised, dec!(950.0));
    }

    #[test]
    fn test_update_pnl_unrealised_leaves_out_a_fee_with_no_quote_equivalent() {
        // A third-party fee (`fees_quote == None`, e.g. 2 BNB on a BTCUSDT fill) is left out of
        // PnL on both the realised and unrealised paths: its raw amount is in another asset, and
        // converting it needs a price the position does not have.
        let mut position = Position {
            instrument: InstrumentNameInternal::new("btc_usdt"),
            side: Side::Buy,
            price_entry_average: dec!(50_000.0),
            quantity_abs: dec!(1.0),
            quantity_abs_max: dec!(1.0),
            pnl_unrealised: dec!(0.0),
            pnl_realised: dec!(0.0),
            carry: Decimal::ZERO,
            carry_assets: AssetCarry::default(),
            fees_enter: AssetFees {
                asset: QuoteAsset,
                fees: dec!(2.0),
                fees_quote: None, // no quote-equivalent derivable
            },
            fees_exit: AssetFees {
                asset: QuoteAsset,
                fees: dec!(0.0),
                fees_quote: Some(dec!(0.0)),
            },
            time_enter: Timestamp::MIN,
            time_exchange_update: Timestamp::MIN,
            trades: vec![TradeId::new("t")],
            orders_enter: Vec::new(),
            contract_size: Decimal::ONE,
        };

        assert_eq!(
            position.update_pnl_unrealised(dec!(51_000.0)),
            PnlUnrealisedUpdate::Updated
        );

        // fees_quote is None ⇒ the 2 BNB are left out, not subtracted as 2 USDT: 1_000.
        assert_eq!(position.pnl_unrealised, dec!(1000.0));
    }

    /// A fill of zero quantity on an empty slot opens nothing and hands its fees back, since no
    /// position carries them. On an open position it is applied, and its fee charged there.
    #[test]
    fn a_zero_quantity_fill_on_an_empty_slot_is_unapplied() {
        let base_time = Timestamp::MIN;
        let mut manager =
            PositionManager::<QuoteAsset, InstrumentNameInternal>::new(OmsMode::Netting);

        let empty = trade(base_time, Side::Buy, 100.0, 0.0, 2.0);
        assert_eq!(
            manager.update_from_trade(&empty, Decimal::ONE),
            TradeOutcome::Unapplied {
                fees: empty.fees.clone()
            }
        );
        assert!(manager.positions.is_empty());

        let open = trade(base_time, Side::Buy, 100.0, 1.0, 0.0);
        assert_eq!(
            manager.update_from_trade(&open, Decimal::ONE),
            TradeOutcome::Applied { exited: None }
        );
        assert_eq!(
            manager.update_from_trade(&empty, Decimal::ONE),
            TradeOutcome::Applied { exited: None }
        );
        let position = &manager.positions[&PositionId::NETTING];
        assert_eq!(position.quantity_abs, dec!(1));
        assert_eq!(position.pnl_realised, dec!(-2));

        let close = trade(base_time, Side::Sell, 110.0, 1.0, 0.0);
        let TradeOutcome::Applied {
            exited: Some(exited),
        } = manager.update_from_trade(&close, Decimal::ONE)
        else {
            panic!("the sell closes the position");
        };
        assert_eq!(exited.pnl_realised, dec!(8));
    }

    #[test]
    fn realised_pnl_leaves_out_a_fee_with_no_quote_equivalent() {
        let base_time = Timestamp::MIN;
        let no_quote_equivalent = |mut trade: Trade<QuoteAsset, InstrumentNameInternal>| {
            trade.fees.fees_quote = None;
            trade
        };

        // Enter 1 @ 100 paying a third-party fee of 3 (no quote equivalent): nothing reaches PnL.
        let mut position = Position::from(&no_quote_equivalent(trade(
            base_time,
            Side::Buy,
            100.0,
            1.0,
            3.0,
        )));
        assert_eq!(position.pnl_realised, Decimal::ZERO);

        // Reduce 0.5 @ 110 paying a third-party fee of 2: only the price move is realised.
        let (Some(reduced), None) = position.update_from_trade(&no_quote_equivalent(trade(
            time_plus_days(base_time, 1),
            Side::Sell,
            110.0,
            0.5,
            2.0,
        ))) else {
            panic!("a partial reduce keeps the position open");
        };
        position = reduced;
        assert_eq!(position.pnl_realised, dec!(5.0));

        // Close 0.5 @ 120 paying a quote fee of 1: that fee is counted.
        let (None, Some(exited)) = position.update_from_trade(&trade(
            time_plus_days(base_time, 2),
            Side::Sell,
            120.0,
            0.5,
            1.0,
        )) else {
            panic!("an exact close exits the position");
        };
        assert_eq!(exited.pnl_realised, dec!(14.0), "5 + 10 − the 1 quote fee");
        assert_eq!(
            exited.fees_enter.fees,
            dec!(3.0),
            "the raw fee is still recorded"
        );
        assert_eq!(
            exited.fees_exit.fees_quote,
            Some(dec!(1.0)),
            "the exit fee total keeps the quote fee the other exit fee had no equivalent for"
        );
    }

    #[test]
    fn increase_and_flip_leave_out_a_fee_with_no_quote_equivalent() {
        let base_time = Timestamp::MIN;
        let no_quote_equivalent = |mut trade: Trade<QuoteAsset, InstrumentNameInternal>| {
            trade.fees.fees_quote = None;
            trade
        };

        // Enter 1 @ 100 with a quote fee of 1, then increase by 1 @ 100 with a third-party fee
        // of 4: only the quote fee is charged.
        let position = Position::from(&trade(base_time, Side::Buy, 100.0, 1.0, 1.0));
        let (Some(position), None) = position.update_from_trade(&no_quote_equivalent(trade(
            time_plus_days(base_time, 1),
            Side::Buy,
            100.0,
            1.0,
            4.0,
        ))) else {
            panic!("an increase keeps the position open");
        };
        assert_eq!(position.pnl_realised, dec!(-1.0));
        assert_eq!(
            position.fees_enter.fees_quote,
            Some(dec!(1.0)),
            "the third-party fee does not erase the quote fee from the total"
        );
        // The unrealised exit-fee estimate uses that total: 0 price move − (2/2) × 1.
        assert_eq!(position.pnl_unrealised, dec!(-1.0));

        // Flip with a sell of 4 @ 110 and a third-party fee of 8: the 2 closed realise
        // (110 − 100) × 2 = 20 with no fee, and the new short of 2 opens with no fee charged.
        let (Some(next), Some(exited)) = position.update_from_trade(&no_quote_equivalent(trade(
            time_plus_days(base_time, 2),
            Side::Sell,
            110.0,
            4.0,
            8.0,
        ))) else {
            panic!("a flip exits the position and opens the next");
        };
        assert_eq!(
            exited.pnl_realised,
            dec!(19.0),
            "20 − the 1 quote entry fee"
        );
        assert_eq!(next.side, Side::Sell);
        assert_eq!(next.quantity_abs, dec!(2.0));
        assert_eq!(next.pnl_realised, Decimal::ZERO);
        assert_eq!(
            next.fees_enter.fees,
            dec!(4.0),
            "half of the raw fee is recorded"
        );
        assert_eq!(
            next.fees_enter.fees_quote, None,
            "no fee of the new position had one"
        );
        assert_eq!(
            exited.fees_exit.fees_quote,
            Some(Decimal::ZERO),
            "the closed position's exit fee had no quote equivalent to add"
        );
    }

    #[test]
    fn test_update_pnl_unrealised_holds_last_good_on_overflow() {
        // Regression for the overflow-safety contract (#177): on the per-market-tick path an
        // extreme feed `price` that overflows `Decimal` must NOT panic, must report
        // `PnlUnrealisedUpdate::Overflowed`, and must leave the prior `pnl_unrealised`
        // byte-for-byte unchanged (hold-last-good — a market tick does not change the cost basis,
        // so the last good value beats a fabricated `0` that would misreport a real open loss as
        // flat). This exercises the novel `Overflowed` branch the other unit tests never reach.
        let sentinel = dec!(-123.45); // a real held open loss carried from the last good tick
        let mut position = Position {
            instrument: InstrumentNameInternal::new("btc_usdt"),
            side: Side::Buy,
            price_entry_average: dec!(100.0),
            // quantity_abs > 1 so `quantity_abs × price` overflows at `price ≈ Decimal::MAX`
            // (with quantity_abs == 1 the first checked multiply cannot exceed `Decimal::MAX`).
            quantity_abs: dec!(2.0),
            quantity_abs_max: dec!(2.0),
            pnl_unrealised: sentinel,
            pnl_realised: dec!(0.0),
            carry: Decimal::ZERO,
            carry_assets: AssetCarry::default(),
            fees_enter: AssetFees {
                asset: QuoteAsset,
                fees: dec!(0.0),
                fees_quote: Some(dec!(0.0)),
            },
            fees_exit: AssetFees {
                asset: QuoteAsset,
                fees: dec!(0.0),
                fees_quote: Some(dec!(0.0)),
            },
            time_enter: Timestamp::MIN,
            time_exchange_update: Timestamp::MIN,
            trades: vec![TradeId::new("t")],
            orders_enter: Vec::new(),
            contract_size: Decimal::ONE,
        };

        // `2 × Decimal::MAX` overflows the first checked multiply ⇒ no panic, `Overflowed`.
        assert_eq!(
            position.update_pnl_unrealised(Decimal::MAX),
            PnlUnrealisedUpdate::Overflowed
        );
        // Hold-last-good: the previous value is untouched, not zeroed.
        assert_eq!(position.pnl_unrealised, sentinel);
    }

    #[test]
    fn test_approximate_remaining_exit_fees() {
        struct TestCase {
            quantity_abs: Decimal,
            quantity_abs_max: Decimal,
            fees_enter: Decimal,
            expected: Decimal,
        }

        let cases = vec![
            // TC0: Full position - expect full fees
            TestCase {
                quantity_abs: dec!(1.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                expected: dec!(10.0),
            },
            // TC1: Half position - expect half fees
            TestCase {
                quantity_abs: dec!(0.5),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                expected: dec!(5.0),
            },
            // TC2: Zero position - expect zero fees
            TestCase {
                quantity_abs: dec!(0.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                expected: dec!(0.0),
            },
            // TC3: Larger current quantity than max (edge case)
            TestCase {
                quantity_abs: dec!(2.0),
                quantity_abs_max: dec!(1.0),
                fees_enter: dec!(10.0),
                expected: dec!(20.0),
            },
            // TC4: Zero max quantity — guard against divide-by-zero
            TestCase {
                quantity_abs: dec!(1.0),
                quantity_abs_max: dec!(0.0),
                fees_enter: dec!(10.0),
                expected: dec!(0.0),
            },
        ];

        for (index, test) in cases.into_iter().enumerate() {
            let actual = approximate_remaining_exit_fees(
                test.quantity_abs,
                test.quantity_abs_max,
                test.fees_enter,
            );

            assert_eq!(actual, test.expected, "TC{} failed", index);
        }
    }

    #[test]
    fn test_calculate_pnl_realised() {
        struct TestCase {
            side: Side,
            price_entry_average: Decimal,
            closed_quantity: Decimal,
            closed_price: Decimal,
            closed_fee: Decimal,
            expected: Decimal,
        }

        let cases = vec![
            // TC0: LONG in profit w/ fee deduction
            TestCase {
                side: Side::Buy,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(150.0),
                closed_fee: dec!(5.0),
                expected: dec!(495.0),
            },
            // TC1: LONG in profit w/o fee deduction
            TestCase {
                side: Side::Buy,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(150.0),
                closed_fee: dec!(0.0),
                expected: dec!(500.0),
            },
            // TC2: LONG in profit w/ fee rebate
            TestCase {
                side: Side::Buy,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(150.0),
                closed_fee: dec!(-5.0),
                expected: dec!(505.0),
            },
            // TC3: LONG in loss w/ fee deduction
            TestCase {
                side: Side::Buy,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(50.0),
                closed_fee: dec!(5.0),
                expected: dec!(-505.0),
            },
            // TC4: LONG in loss w/o fee deduction
            TestCase {
                side: Side::Buy,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(50.0),
                closed_fee: dec!(0.0),
                expected: dec!(-500.0),
            },
            // TC5: LONG in loss w/ fee rebate
            TestCase {
                side: Side::Buy,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(50.0),
                closed_fee: dec!(-5.0),
                expected: dec!(-495.0),
            },
            // TC6: SHORT in profit w/ fee deduction
            TestCase {
                side: Side::Sell,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(50.0),
                closed_fee: dec!(5.0),
                expected: dec!(495.0),
            },
            // TC7: SHORT in profit w/o fee deduction
            TestCase {
                side: Side::Sell,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(50.0),
                closed_fee: dec!(0.0),
                expected: dec!(500.0),
            },
            // TC8: SHORT in profit w/ fee rebate
            TestCase {
                side: Side::Sell,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(50.0),
                closed_fee: dec!(-5.0),
                expected: dec!(505.0),
            },
            // TC9: SHORT in loss w/ fee deduction
            TestCase {
                side: Side::Sell,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(150.0),
                closed_fee: dec!(5.0),
                expected: dec!(-505.0),
            },
            // TC10: SHORT in loss w/o fee deduction
            TestCase {
                side: Side::Sell,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(150.0),
                closed_fee: dec!(0.0),
                expected: dec!(-500.0),
            },
            // TC10: SHORT in loss w/ fee rebate
            TestCase {
                side: Side::Sell,
                price_entry_average: dec!(100.0),
                closed_quantity: dec!(10.0),
                closed_price: dec!(150.0),
                closed_fee: dec!(-5.0),
                expected: dec!(-495.0),
            },
        ];

        for (index, test) in cases.into_iter().enumerate() {
            // Spot instrument: contract_size = 1
            let actual = calculate_pnl_realised(
                test.side,
                test.price_entry_average,
                test.closed_quantity,
                test.closed_price,
                test.closed_fee,
                Decimal::ONE,
            );

            assert_eq!(actual, Some(test.expected), "TC{} failed", index);
        }
    }

    #[test]
    fn test_calculate_pnl_realised_with_contract_size() {
        // Standard equity option: contract_size = 100
        // Buy 1 call at $10/share, sell at $15/share, $1 fee
        // PnL = (15 - 10) * 1 * 100 - 1 = 499
        let pnl = calculate_pnl_realised(
            Side::Buy,
            dec!(10.0),  // entry price per share
            dec!(1.0),   // 1 contract
            dec!(15.0),  // exit price per share
            dec!(1.0),   // $1 fee
            dec!(100.0), // 100 shares per contract
        );
        assert_eq!(pnl, Some(dec!(499.0)));

        // SHORT option scenario: sell 2 puts at $5/share, buy back at $3/share, $2 fee
        // PnL = (5 - 3) * 2 * 100 - 2 = 398
        let pnl = calculate_pnl_realised(
            Side::Sell,
            dec!(5.0),   // entry price per share
            dec!(2.0),   // 2 contracts
            dec!(3.0),   // exit price per share
            dec!(2.0),   // $2 fee
            dec!(100.0), // 100 shares per contract
        );
        assert_eq!(pnl, Some(dec!(398.0)));
    }

    #[test]
    fn test_carry_stays_with_the_closed_position_and_a_flip_starts_at_zero() {
        let base_time = Timestamp::MIN;
        let open = || {
            let mut position = Position::from(&trade(base_time, Side::Buy, 100.0, 2.0, 0.0));
            assert_eq!(
                position.apply_carry(CarrySlot::Quote, dec!(-3), time_plus_days(base_time, 1)),
                CarryUpdate::Applied
            );
            position
        };

        // A partial close keeps the carry on the remaining position.
        let (reduced, exited) = open().update_from_trade(&trade(
            time_plus_days(base_time, 2),
            Side::Sell,
            110.0,
            1.0,
            0.0,
        ));
        assert!(exited.is_none());
        assert_eq!(reduced.map(|p| p.carry), Some(dec!(-3)));

        // An exact close reports it on the exit.
        let (closed, exited) = open().update_from_trade(&trade(
            time_plus_days(base_time, 2),
            Side::Sell,
            110.0,
            2.0,
            0.0,
        ));
        assert!(closed.is_none());
        let exited = exited.unwrap();
        assert_eq!(exited.carry, dec!(-3));
        assert_eq!(exited.pnl_realised, dec!(20));
        assert_eq!(exited.pnl_realised_net(), Ok(dec!(17)));

        // A flip reports it on the exit and starts the new position at zero.
        let (next, exited) = open().update_from_trade(&trade(
            time_plus_days(base_time, 2),
            Side::Sell,
            110.0,
            3.0,
            0.0,
        ));
        assert_eq!(exited.map(|e| e.carry), Some(dec!(-3)));
        let next = next.unwrap();
        assert_eq!(next.side, Side::Sell);
        assert_eq!(next.carry, Decimal::ZERO);
    }

    #[test]
    fn test_base_carry_is_valued_at_the_price_it_is_asked_at() {
        let base_time = Timestamp::MIN;
        let mut position = Position::from(&trade(base_time, Side::Sell, 100.0, 2.0, 0.0));
        assert_eq!(
            position.apply_carry(CarrySlot::Base, dec!(-0.01), time_plus_days(base_time, 1)),
            CarryUpdate::Applied
        );
        assert_eq!(
            position.apply_carry(CarrySlot::Base, dec!(-0.02), time_plus_days(base_time, 2)),
            CarryUpdate::Applied
        );
        assert_eq!(
            position.apply_carry(CarrySlot::Quote, dec!(-5), time_plus_days(base_time, 3)),
            CarryUpdate::Applied
        );

        assert_eq!(position.carry_assets.base, dec!(-0.03));
        assert!(!position.carry_assets.is_empty());
        assert!(AssetCarry::<QuoteAsset>::default().is_empty());
        assert!(
            !AssetCarry {
                base: Decimal::ZERO,
                other: vec![(QuoteAsset, dec!(1))],
            }
            .is_empty()
        );
        assert_eq!(position.carry, dec!(-5));
        assert_eq!(position.time_exchange_update, time_plus_days(base_time, 3));
        // 0 realised, -5 quote carry, -0.03 base at the asked price.
        assert_eq!(position.pnl_realised_net(dec!(100)), Some(dec!(-8)));
        assert_eq!(position.pnl_realised_net(dec!(200)), Some(dec!(-11)));
        position.carry_assets.base = Decimal::MAX;
        assert_eq!(position.pnl_realised_net(dec!(2)), None, "overflow");
    }

    #[test]
    fn test_exit_price_is_the_closing_trade_s_on_a_close_and_a_flip() {
        let base_time = Timestamp::MIN;
        let open = || {
            let mut position = Position::from(&trade(base_time, Side::Sell, 100.0, 2.0, 0.0));
            assert_eq!(
                position.apply_carry(CarrySlot::Base, dec!(-0.01), time_plus_days(base_time, 1)),
                CarryUpdate::Applied
            );
            position
        };

        // A partial close keeps the base carry on the remaining position.
        let (reduced, exited) = open().update_from_trade(&trade(
            time_plus_days(base_time, 2),
            Side::Buy,
            90.0,
            1.0,
            0.0,
        ));
        assert!(exited.is_none());
        assert_eq!(reduced.unwrap().carry_assets.base, dec!(-0.01));

        // An exact close and a flip value it at the closing trade's price.
        for quantity in [2.0, 3.0] {
            let (next, exited) = open().update_from_trade(&trade(
                time_plus_days(base_time, 2),
                Side::Buy,
                90.0,
                quantity,
                0.0,
            ));
            let exited = exited.unwrap();
            assert_eq!(exited.price_exit, Some(dec!(90)), "quantity {quantity}");
            assert_eq!(exited.carry_valued(), Ok(dec!(-0.9)));
            assert_eq!(exited.pnl_realised_net(), Ok(dec!(20) - dec!(0.9)));
            if quantity > 2.0 {
                let next = next.expect("a larger trade flips the position");
                assert!(next.carry_assets.is_empty(), "a flip starts at zero");
                assert_eq!(next.carry, Decimal::ZERO);
            } else {
                assert!(next.is_none(), "an exact close leaves no position");
            }
        }
    }

    #[test]
    fn test_base_carry_without_an_exit_price_is_unpriced_not_zero() {
        let base_time = Timestamp::MIN;
        let mut position = Position::from(&trade(base_time, Side::Sell, 100.0, 1.0, 0.0));
        assert_eq!(
            position.apply_carry(CarrySlot::Quote, dec!(-2), time_plus_days(base_time, 1)),
            CarryUpdate::Applied
        );
        let mut exited = position.into_exited(None);
        assert_eq!(exited.price_exit, None);
        // No base carry needs no price.
        assert_eq!(exited.carry_valued(), Ok(dec!(-2)));

        exited.carry_assets.base = dec!(-0.01);
        assert_eq!(exited.carry_valued(), Err(NetPnlError::BaseCarryUnpriced));
        assert_eq!(
            exited.pnl_realised_net(),
            Err(NetPnlError::BaseCarryUnpriced)
        );

        exited.carry_assets.base = Decimal::MAX;
        exited.price_exit = Some(dec!(2));
        assert_eq!(exited.carry_valued(), Err(NetPnlError::Overflow));
    }

    #[test]
    fn test_seed_carries_base_asset_carry() {
        let seed = PositionSeed::new(
            "x",
            Side::Sell,
            dec!(1),
            dec!(100),
            time_plus_days(Timestamp::MIN, 1),
        )
        .with_carry_base(dec!(-0.02));
        assert_eq!(seed.carry_base, dec!(-0.02));
        assert_eq!(seed.carry, Decimal::ZERO);
    }

    #[test]
    fn test_asset_carry_serde_round_trips_and_old_records_load() {
        use rustrade_instrument::asset::{AssetIndex, name::AssetNameInternal};

        let by_index = AssetCarry {
            base: dec!(-0.5),
            other: vec![(AssetIndex(3), dec!(-2)), (AssetIndex(7), dec!(1))],
        };
        let json = serde_json::to_string(&by_index).unwrap();
        assert_eq!(
            serde_json::from_str::<AssetCarry<AssetIndex>>(&json).unwrap(),
            by_index
        );

        let by_name = AssetCarry {
            base: dec!(-0.5),
            other: vec![(AssetNameInternal::new("bnb"), dec!(-2))],
        };
        let json = serde_json::to_string(&by_name).unwrap();
        assert_eq!(
            serde_json::from_str::<AssetCarry<AssetNameInternal>>(&json).unwrap(),
            by_name
        );

        // A record from before the fields existed loads with none.
        let base_time = Timestamp::MIN;
        let position = Position::from(&trade(base_time, Side::Buy, 100.0, 1.0, 0.0));
        let exited = position.into_exited(None);
        let mut value = serde_json::to_value(&exited).unwrap();
        let record = value.as_object_mut().unwrap();
        record.remove("carry_assets");
        record.remove("price_exit");
        let loaded: PositionExited<QuoteAsset, InstrumentNameInternal> =
            serde_json::from_value(value).unwrap();
        assert!(loaded.carry_assets.is_empty());
        assert_eq!(loaded.price_exit, None);
    }

    /// On unindexed keys a third asset spelled in another ASCII case (`BNB` and `bnb`) is one
    /// asset, so its flows add up in one slot.
    #[test]
    fn test_apply_carry_adds_a_third_asset_in_any_ascii_case_to_one_slot() {
        use rustrade_instrument::asset::name::AssetNameExchange;

        let base_time = Timestamp::MIN;
        let opening = trade(base_time, Side::Buy, 100.0, 2.0, 0.0);
        let opening = Trade::new(
            opening.id,
            opening.order_id,
            opening.instrument,
            opening.strategy,
            opening.time_exchange,
            opening.side,
            opening.price,
            opening.quantity,
            None,
            AssetFees::new(AssetNameExchange::new("usdt"), Decimal::ZERO, None),
        );
        let mut position = Position::from(&opening);

        for (asset, amount, day) in [("BNB", dec!(-1), 1), ("bnb", dec!(-2), 2)] {
            assert_eq!(
                position.apply_carry(
                    CarrySlot::Other(AssetNameExchange::new(asset)),
                    amount,
                    time_plus_days(base_time, day)
                ),
                CarryUpdate::Applied,
                "{asset}"
            );
        }
        assert_eq!(
            position.carry_assets.other,
            vec![(AssetNameExchange::new("BNB"), dec!(-3))]
        );
    }

    #[test]
    fn test_apply_carry_holds_last_good_on_overflow() {
        let base_time = Timestamp::MIN;
        let mut position = Position::from(&trade(base_time, Side::Buy, 100.0, 1.0, 0.0));
        assert_eq!(
            position.apply_carry(CarrySlot::Quote, dec!(1), time_plus_days(base_time, 1)),
            CarryUpdate::Applied
        );

        assert_eq!(
            position.apply_carry(CarrySlot::Quote, Decimal::MAX, time_plus_days(base_time, 2)),
            CarryUpdate::Overflowed
        );
        assert_eq!(position.carry, dec!(1));
        assert_eq!(position.time_exchange_update, time_plus_days(base_time, 1));
    }

    #[test]
    fn test_update_pnl_realised_holds_last_good_on_overflow() {
        // Regression for the realised overflow-safety contract: realised PnL is a booked,
        // cumulative ledger value, so on `Decimal` overflow of either the close-delta computation
        // or the running-total accumulation, `update_pnl_realised` must NOT panic, must report
        // `PnlRealisedUpdate::Overflowed`, and must hold the prior cumulative `pnl_realised`
        // unchanged (0 would erase real booked PnL; saturating would freeze a meaningless ceiling).
        // Requires a `~Decimal::MAX` notional — unreachable with real data.
        let sentinel = dec!(1_234.56); // real booked PnL accumulated from prior closes
        let mut position = Position {
            instrument: InstrumentNameInternal::new("btc_usdt"),
            side: Side::Buy,
            price_entry_average: dec!(100.0),
            quantity_abs: dec!(5.0),
            quantity_abs_max: dec!(5.0),
            pnl_unrealised: dec!(0.0),
            pnl_realised: sentinel,
            carry: Decimal::ZERO,
            carry_assets: AssetCarry::default(),
            fees_enter: AssetFees {
                asset: QuoteAsset,
                fees: dec!(0.0),
                fees_quote: Some(dec!(0.0)),
            },
            fees_exit: AssetFees {
                asset: QuoteAsset,
                fees: dec!(0.0),
                fees_quote: Some(dec!(0.0)),
            },
            time_enter: Timestamp::MIN,
            time_exchange_update: Timestamp::MIN,
            trades: vec![TradeId::new("t")],
            orders_enter: Vec::new(),
            contract_size: Decimal::ONE,
        };

        // closed_quantity 2 × closed_price Decimal::MAX overflows the delta's first checked multiply.
        assert_eq!(
            position.update_pnl_realised(dec!(2.0), Decimal::MAX, dec!(0.0)),
            PnlRealisedUpdate::Overflowed
        );
        // Hold-last-good: the booked cumulative value is untouched.
        assert_eq!(position.pnl_realised, sentinel);
    }

    #[test]
    fn test_calculate_pnl_return() {
        struct TestCase {
            pnl_realised: Decimal,
            price_entry_average: Decimal,
            quantity_abs_max: Decimal,
            expected: Decimal,
        }

        let cases = vec![
            // TC0: Break even (0% return)
            TestCase {
                pnl_realised: dec!(0.0),
                price_entry_average: dec!(100.0),
                quantity_abs_max: dec!(1.0),
                expected: dec!(0.0),
            },
            // TC1: 100% return
            TestCase {
                pnl_realised: dec!(100.0),
                price_entry_average: dec!(100.0),
                quantity_abs_max: dec!(1.0),
                expected: dec!(1.0),
            },
            // TC2: -50% return
            TestCase {
                pnl_realised: dec!(-50.0),
                price_entry_average: dec!(100.0),
                quantity_abs_max: dec!(1.0),
                expected: dec!(-0.5),
            },
            // TC3: Complex case with larger position
            TestCase {
                pnl_realised: dec!(500.0),
                price_entry_average: dec!(100.0),
                quantity_abs_max: dec!(10.0),
                expected: dec!(0.5), // 500/(100*10)
            },
            // TC4: Zero entry price — guard against divide-by-zero
            TestCase {
                pnl_realised: dec!(100.0),
                price_entry_average: dec!(0.0),
                quantity_abs_max: dec!(1.0),
                expected: dec!(0.0),
            },
            // TC5: Zero max quantity — guard against divide-by-zero
            TestCase {
                pnl_realised: dec!(100.0),
                price_entry_average: dec!(100.0),
                quantity_abs_max: dec!(0.0),
                expected: dec!(0.0),
            },
        ];

        for (index, test) in cases.into_iter().enumerate() {
            let actual = calculate_pnl_return(
                test.pnl_realised,
                test.price_entry_average,
                test.quantity_abs_max,
            );

            assert_eq!(actual, Some(test.expected), "TC{} failed", index);
        }
    }

    /// Build a `Position` with explicit core fields and sentinel values for the rest, so
    /// `apply_split` tests can assert exactly which fields move and which are left untouched.
    fn split_position(
        side: Side,
        price_entry_average: Decimal,
        quantity_abs: Decimal,
        quantity_abs_max: Decimal,
        fees_enter: Decimal,
    ) -> Position<QuoteAsset, InstrumentNameInternal> {
        Position {
            instrument: InstrumentNameInternal::new("instrument"),
            side,
            price_entry_average,
            quantity_abs,
            quantity_abs_max,
            pnl_unrealised: dec!(999.0), // sentinel: apply_split must overwrite this
            pnl_realised: dec!(-12.5),   // sentinel: apply_split must NOT touch this
            carry: Decimal::ZERO,
            carry_assets: AssetCarry::default(),
            fees_enter: AssetFees {
                asset: QuoteAsset,
                fees: fees_enter,
                fees_quote: Some(fees_enter),
            },
            fees_exit: AssetFees {
                asset: QuoteAsset,
                fees: dec!(3.0),
                fees_quote: Some(dec!(3.0)),
            },
            time_enter: Timestamp::MIN,
            time_exchange_update: Timestamp::MIN,
            trades: vec![TradeId::new("t")],
            orders_enter: Vec::new(),
            contract_size: Decimal::ONE,
        }
    }

    /// Build a validated [`SplitRatio`] from a raw `Decimal` for test call sites (panics on a
    /// non-positive ratio, which is fine in test code — and unconstructible in real code).
    fn sr(ratio: Decimal) -> SplitRatio {
        SplitRatio::new(ratio).unwrap()
    }

    #[test]
    fn test_apply_split() {
        use SplitRoundingPolicy::{Floor, Fractional};

        struct TestCase {
            name: &'static str,
            side: Side,
            avg: Decimal,
            qty: Decimal,
            qty_max: Decimal,
            fees_enter: Decimal,
            ratio: Decimal,
            policy: SplitRoundingPolicy,
            last_price: Decimal,
            expected_qty: Decimal,
            expected_qty_max: Decimal,
            expected_avg: Decimal,
            expected_remainder: Decimal,
        }

        // forward (2:1) & reverse (1:10) & an inexact ratio (3:2) × long & short × Floor & Fractional,
        // including a partially-closed position (quantity_abs < quantity_abs_max).
        let cases = vec![
            // Forward 2:1, long, Floor — q*r=20 is integer ⇒ floor no-op, remainder 0.
            TestCase {
                name: "fwd 2:1 long floor",
                side: Side::Buy,
                avg: dec!(100),
                qty: dec!(10),
                qty_max: dec!(10),
                fees_enter: dec!(8),
                ratio: dec!(2),
                policy: Floor,
                last_price: dec!(120),
                expected_qty: dec!(20),
                expected_qty_max: dec!(20),
                expected_avg: dec!(50),
                expected_remainder: dec!(0),
            },
            // Forward 2:1, short, Fractional.
            TestCase {
                name: "fwd 2:1 short frac",
                side: Side::Sell,
                avg: dec!(100),
                qty: dec!(10),
                qty_max: dec!(10),
                fees_enter: dec!(8),
                ratio: dec!(2),
                policy: Fractional,
                last_price: dec!(90),
                expected_qty: dec!(20),
                expected_qty_max: dec!(20),
                expected_avg: dec!(50),
                expected_remainder: dec!(0),
            },
            // Reverse 1:10, long, Floor — 101 → 10.1 floor 10, remainder 0.1, qty_max unfloored 10.1.
            TestCase {
                name: "rev 1:10 long floor",
                side: Side::Buy,
                avg: dec!(10),
                qty: dec!(101),
                qty_max: dec!(101),
                fees_enter: dec!(20),
                ratio: dec!(0.1),
                policy: Floor,
                last_price: dec!(110),
                expected_qty: dec!(10),
                expected_qty_max: dec!(10.1),
                expected_avg: dec!(100),
                expected_remainder: dec!(0.1),
            },
            // Reverse 1:10, short, Fractional — 101 → 10.1, remainder 0.
            TestCase {
                name: "rev 1:10 short frac",
                side: Side::Sell,
                avg: dec!(10),
                qty: dec!(101),
                qty_max: dec!(101),
                fees_enter: dec!(20),
                ratio: dec!(0.1),
                policy: Fractional,
                last_price: dec!(90),
                expected_qty: dec!(10.1),
                expected_qty_max: dec!(10.1),
                expected_avg: dec!(100),
                expected_remainder: dec!(0),
            },
            // Inexact 3:2 (1.5), short, Floor, partially closed (qty 5 < max 7) — 5 → 7.5 floor 7, remainder 0.5.
            TestCase {
                name: "3:2 short floor partial",
                side: Side::Sell,
                avg: dec!(90),
                qty: dec!(5),
                qty_max: dec!(7),
                fees_enter: dec!(14),
                ratio: dec!(1.5),
                policy: Floor,
                last_price: dec!(60),
                expected_qty: dec!(7),
                expected_qty_max: dec!(10.5),
                expected_avg: dec!(60),
                expected_remainder: dec!(0.5),
            },
            // Inexact 3:2 (1.5), long, Fractional, partially closed — 5 → 7.5, remainder 0.
            TestCase {
                name: "3:2 long frac partial",
                side: Side::Buy,
                avg: dec!(90),
                qty: dec!(5),
                qty_max: dec!(7),
                fees_enter: dec!(14),
                ratio: dec!(1.5),
                policy: Fractional,
                last_price: dec!(120),
                expected_qty: dec!(7.5),
                expected_qty_max: dec!(10.5),
                expected_avg: dec!(60),
                expected_remainder: dec!(0),
            },
        ];

        for tc in cases {
            let mut p = split_position(tc.side, tc.avg, tc.qty, tc.qty_max, tc.fees_enter);
            let pnl_realised_before = p.pnl_realised;
            let fees_enter_before = p.fees_enter.clone();
            let fees_exit_before = p.fees_exit.clone();
            let time_update_before = p.time_exchange_update;

            let result = p
                .apply_split(sr(tc.ratio), tc.policy, Some(tc.last_price))
                .unwrap();

            assert_eq!(p.quantity_abs, tc.expected_qty, "{}: quantity_abs", tc.name);
            assert_eq!(
                p.quantity_abs_max, tc.expected_qty_max,
                "{}: quantity_abs_max (unfloored)",
                tc.name
            );
            assert_eq!(
                p.price_entry_average, tc.expected_avg,
                "{}: price_entry_average",
                tc.name
            );
            assert_eq!(
                result.remainder, tc.expected_remainder,
                "{}: remainder",
                tc.name
            );

            // pnl_unrealised eagerly recomputed from last_price using the POST-split fields.
            let expected_pnl = naive_calculate_pnl_unrealised(
                tc.side,
                tc.expected_avg,
                tc.expected_qty,
                tc.expected_qty_max,
                tc.fees_enter,
                tc.last_price,
                Decimal::ONE,
            );
            assert_eq!(
                p.pnl_unrealised, expected_pnl,
                "{}: pnl_unrealised",
                tc.name
            );
            // The checked split-path recompute must match the independent naive re-implementation
            // above bit-for-bit on a normal price, and never spuriously flag an overflow.
            assert!(
                !result.pnl_unrealised_overflowed,
                "{}: pnl did not overflow on a normal price",
                tc.name
            );
            assert_ne!(
                p.pnl_unrealised,
                dec!(999.0),
                "{}: sentinel overwritten",
                tc.name
            );

            // Untouched fields.
            assert_eq!(
                p.pnl_realised, pnl_realised_before,
                "{}: pnl_realised untouched",
                tc.name
            );
            assert_eq!(
                p.fees_enter, fees_enter_before,
                "{}: fees_enter untouched",
                tc.name
            );
            assert_eq!(
                p.fees_exit, fees_exit_before,
                "{}: fees_exit untouched",
                tc.name
            );
            assert_eq!(p.side, tc.side, "{}: side untouched", tc.name);
            assert_eq!(
                p.contract_size,
                Decimal::ONE,
                "{}: contract_size untouched",
                tc.name
            );
            assert_eq!(
                p.time_exchange_update, time_update_before,
                "{}: time_exchange_update untouched (primitive carries no time)",
                tc.name
            );
        }
    }

    #[test]
    fn a_position_manager_serialised_without_a_history_start_loads_with_none() {
        let mut manager = PositionManager::<AssetIndex, InstrumentIndex>::new(OmsMode::Netting);
        manager.record_position_end(Timestamp::MIN);
        let mut value = serde_json::to_value(&manager).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("time_history_start")
            .expect("the field serialises under its name");

        let loaded: PositionManager<AssetIndex, InstrumentIndex> =
            serde_json::from_value(value).unwrap();

        assert_eq!(loaded.time_history_start(), None);
        assert_eq!(loaded, PositionManager::new(OmsMode::Netting));
    }

    #[test]
    fn test_apply_split_floor_to_zero() {
        // 1 share, reverse 1:10, Floor: floors to 0. remainder is the full scaled fraction 0.1
        // (post-split units) — NOT 1.0. apply_split only rescales self; the slot
        // removal + PositionExit is the handler's job (asserted at the handler/replica level).
        let mut p = split_position(Side::Buy, dec!(50), dec!(1), dec!(1), dec!(2));
        let result = p
            .apply_split(sr(dec!(0.1)), SplitRoundingPolicy::Floor, Some(dec!(500)))
            .unwrap();

        assert_eq!(p.quantity_abs, dec!(0), "position floors to zero");
        assert_eq!(
            result.remainder,
            dec!(0.1),
            "remainder is post-split fractional shares, not pre-split 1.0"
        );
        assert_eq!(
            p.price_entry_average,
            dec!(500),
            "post-split avg = old_avg / ratio"
        );
        // CIL value = remainder valued at the post-split avg = original notional (1 × 50).
        assert_eq!(
            result.remainder * p.price_entry_average,
            dec!(50),
            "disposed sliver value equals original notional"
        );
    }

    #[test]
    fn test_apply_split_invariants() {
        // --- Notional preservation under Fractional: new_qty × new_avg ≈ old_qty × old_avg
        //     within a bounded tolerance (rust_decimal rounds non-terminating quotients at 28
        //     digits — 100/1.5 does not terminate), NOT bit-exact. ---
        let mut p = split_position(Side::Buy, dec!(100), dec!(7), dec!(7), dec!(5));
        let old_notional = dec!(7) * dec!(100);
        p.apply_split(sr(dec!(1.5)), SplitRoundingPolicy::Fractional, None)
            .unwrap();
        let new_notional = p.quantity_abs * p.price_entry_average;
        let tolerance = Decimal::new(1, 20); // 1e-20
        assert!(
            (new_notional - old_notional).abs() < tolerance,
            "Fractional notional preserved within tolerance: {new_notional} vs {old_notional}"
        );

        // --- Notional reconstruction under Floor: floored_qty×adj_avg + remainder×adj_avg ==
        //     old_notional, exactly (avg/ratio terminates: 10/0.5 = 20). ---
        let mut p = split_position(Side::Buy, dec!(10), dec!(101), dec!(101), dec!(5));
        let old_notional = dec!(101) * dec!(10);
        let result = p
            .apply_split(sr(dec!(0.5)), SplitRoundingPolicy::Floor, None)
            .unwrap();
        let reconstructed =
            p.quantity_abs * p.price_entry_average + result.remainder * p.price_entry_average;
        assert_eq!(
            reconstructed, old_notional,
            "Floor notional fully reconstructed including the disposed remainder"
        );

        // --- Fee-ratio invariant: quantity_abs / quantity_abs_max preserved EXACTLY for a
        //     partially-closed position because quantity_abs_max is unfloored. Constructed so
        //     the quantity floor is a no-op (4×1.5 = 6, integer) while qmax×1.5 = 7.5 is
        //     non-integer — flooring qmax (the regression) would drift the ratio. ---
        let mut p = split_position(Side::Buy, dec!(90), dec!(4), dec!(5), dec!(10));
        let fee_ratio_before = p.quantity_abs / p.quantity_abs_max; // 4/5 = 0.8
        let exit_fees_before =
            approximate_remaining_exit_fees(p.quantity_abs, p.quantity_abs_max, p.fees_enter.fees);
        p.apply_split(sr(dec!(1.5)), SplitRoundingPolicy::Floor, None)
            .unwrap();
        assert_eq!(
            p.quantity_abs,
            dec!(6),
            "quantity floor is a no-op (4×1.5 = 6)"
        );
        assert_eq!(
            p.quantity_abs_max,
            dec!(7.5),
            "quantity_abs_max stays unfloored"
        );
        assert_eq!(
            p.quantity_abs / p.quantity_abs_max,
            fee_ratio_before,
            "fee-ratio preserved exactly (would drift to 6/7 if qmax were floored)"
        );
        let exit_fees_after =
            approximate_remaining_exit_fees(p.quantity_abs, p.quantity_abs_max, p.fees_enter.fees);
        assert_eq!(
            exit_fees_after, exit_fees_before,
            "approximate_remaining_exit_fees survives the split"
        );

        // --- Return-denominator invariance: price_entry_average × quantity_abs_max preserved
        //     (avg ÷ r cancels max × r), so tear-sheet returns survive the split unchanged. ---
        let mut p = split_position(Side::Buy, dec!(90), dec!(4), dec!(5), dec!(10));
        let denom_before = p.price_entry_average * p.quantity_abs_max; // 90 × 5 = 450
        p.apply_split(sr(dec!(1.5)), SplitRoundingPolicy::Floor, None)
            .unwrap();
        let denom_after = p.price_entry_average * p.quantity_abs_max; // 60 × 7.5 = 450
        assert_eq!(
            denom_after, denom_before,
            "calculate_pnl_return denominator preserved"
        );
    }

    #[test]
    fn test_apply_split_none_price_zeroes_pnl_unrealised() {
        // None last_price ⇒ pnl_unrealised = 0 (corrected on the next market tick); NOT scaled.
        let mut p = split_position(Side::Buy, dec!(100), dec!(10), dec!(10), dec!(5));
        p.pnl_unrealised = dec!(123.45);
        let result = p
            .apply_split(sr(dec!(2)), SplitRoundingPolicy::Floor, None)
            .unwrap();
        assert_eq!(
            p.pnl_unrealised,
            Decimal::ZERO,
            "None last_price ⇒ pnl_unrealised = 0"
        );
        // A *missing* price is not an *overflow* — the flag distinguishes the two zero causes.
        assert!(
            !result.pnl_unrealised_overflowed,
            "None last_price zeroes pnl but does NOT flag an overflow"
        );
    }

    #[test]
    fn test_apply_split_ratio_one_is_a_no_op() {
        // ratio == 1 (a valid `SplitRatio`) leaves quantity/basis/high-water mark unchanged under
        // both policies — the identity split. `pnl_unrealised` is still recomputed from last_price.
        for policy in [SplitRoundingPolicy::Floor, SplitRoundingPolicy::Fractional] {
            let mut p = split_position(Side::Buy, dec!(100), dec!(10), dec!(12), dec!(5));
            let result = p.apply_split(sr(dec!(1)), policy, None).unwrap();
            assert_eq!(
                p.quantity_abs,
                dec!(10),
                "{policy:?}: quantity_abs unchanged"
            );
            assert_eq!(
                p.quantity_abs_max,
                dec!(12),
                "{policy:?}: quantity_abs_max unchanged"
            );
            assert_eq!(
                p.price_entry_average,
                dec!(100),
                "{policy:?}: price_entry_average unchanged"
            );
            assert_eq!(result.remainder, dec!(0), "{policy:?}: no remainder");
        }
    }

    #[test]
    fn test_apply_split_zero_quantity_position() {
        // A zero-quantity position (e.g. a fully-closed slot awaiting cleanup) splits to a still-zero
        // quantity with no remainder — the arithmetic must not panic or fabricate a fractional sliver.
        let mut p = split_position(Side::Buy, dec!(100), dec!(0), dec!(0), dec!(0));
        let result = p
            .apply_split(sr(dec!(2)), SplitRoundingPolicy::Floor, None)
            .unwrap();
        assert_eq!(p.quantity_abs, dec!(0), "zero quantity stays zero");
        assert_eq!(
            p.quantity_abs_max,
            dec!(0),
            "zero high-water mark stays zero"
        );
        assert_eq!(
            result.remainder,
            dec!(0),
            "no remainder from a zero position"
        );
    }

    #[test]
    fn test_apply_split_forward_floor_fractional_start_disposes_remainder() {
        // L1 guard: a FORWARD split under `Floor` does NOT always leave remainder 0 — a fractional
        // starting quantity_abs (reachable via a prior `Fractional`-policy split, or a fractional-
        // share broker) floors to a non-zero remainder. 10.3 shares, 2-for-1 → 20.6, floor → 20,
        // remainder 0.6. quantity_abs_max scales UNFLOORED (10.3 × 2 = 20.6).
        let mut p = split_position(Side::Buy, dec!(100), dec!(10.3), dec!(10.3), dec!(5));
        let result = p
            .apply_split(sr(dec!(2)), SplitRoundingPolicy::Floor, None)
            .unwrap();
        assert_eq!(p.quantity_abs, dec!(20), "20.6 floored to 20");
        assert_eq!(
            result.remainder,
            dec!(0.6),
            "forward split under Floor disposes a non-zero remainder from a fractional start"
        );
        assert_eq!(
            p.quantity_abs_max,
            dec!(20.6),
            "high-water mark scales unfloored"
        );
    }

    #[test]
    fn test_apply_split_ratio_overflow_is_err_and_leaves_position_unmutated() {
        // A ratio-driven rescale that overflows `Decimal` (quantity_abs × ratio > Decimal::MAX)
        // must return `Err(SplitError::Overflow)` with EVERY field left byte-for-byte unmutated —
        // the all-or-nothing contract the engine's pre-validation relies on. `prepare_split` runs
        // before any commit, so not even `pnl_unrealised` (the sentinel 999) is touched.
        let mut p = split_position(Side::Buy, dec!(100), Decimal::MAX, Decimal::MAX, dec!(5));
        let before = p.clone();

        let err = p
            .apply_split(sr(dec!(2)), SplitRoundingPolicy::Floor, Some(dec!(120)))
            .unwrap_err();

        assert_eq!(
            err,
            SplitError::Overflow,
            "overflow surfaces as Err, not panic"
        );
        assert_eq!(
            p, before,
            "position left fully unmutated on Err (all-or-nothing)"
        );

        // `validate_split` mirrors the same decision without mutating — the engine's pre-validation
        // pass uses it to reject the whole action atomically.
        assert_eq!(
            p.validate_split(sr(dec!(2)), SplitRoundingPolicy::Floor),
            Err(SplitError::Overflow),
        );
        assert_eq!(p, before, "validate_split never mutates");
    }

    #[test]
    fn test_apply_split_extreme_last_price_degrades_pnl_to_zero_atomically() {
        // (d) fail-soft: an extreme `last_price` whose pnl recompute overflows `Decimal` must NOT
        // panic or fail the split. The ratio-driven rescale (10→20, 100→50, qmax 10→20) still
        // applies atomically; only the derived `pnl_unrealised` degrades to 0 with the overflow
        // flagged on the result, exactly like a `None` last_price. This is the M-A guarantee: a
        // corrupt feed price can never leave a hedging book half-split mid-loop.
        let mut p = split_position(Side::Buy, dec!(100), dec!(10), dec!(10), dec!(5));
        p.pnl_unrealised = dec!(123.45); // sentinel that must be overwritten to 0

        // quantity_abs × ratio = 20 (fine); 20 × Decimal::MAX overflows the pnl value term.
        let result = p
            .apply_split(sr(dec!(2)), SplitRoundingPolicy::Floor, Some(Decimal::MAX))
            .unwrap();

        assert!(
            result.pnl_unrealised_overflowed,
            "pnl overflow is flagged on the result for the caller to warn on"
        );
        assert_eq!(
            result.remainder,
            dec!(0),
            "forward 2:1 on whole shares leaves no remainder"
        );
        assert_eq!(
            p.pnl_unrealised,
            Decimal::ZERO,
            "overflowing pnl recompute ⇒ 0"
        );
        // The split itself still applied — atomic, not rejected.
        assert_eq!(p.quantity_abs, dec!(20), "quantity still rescaled");
        assert_eq!(p.price_entry_average, dec!(50), "basis still rescaled");
        assert_eq!(
            p.quantity_abs_max,
            dec!(20),
            "high-water mark still rescaled"
        );
    }
}
