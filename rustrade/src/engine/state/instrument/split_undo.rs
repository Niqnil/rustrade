//! Undoing the last split applied to an instrument.
//!
//! A split is recorded as it is applied, with what it changed as it was before: see [`LastSplit`].
//! The action [`CorporateActionKind::UndoStockSplit`] then puts that back rather than working it
//! out, because dividing a strike by 3 and multiplying it by 3 again need not give the strike. The
//! held market is put back by the instrument's own data state, from a copy of itself taken before
//! the split: see [`InstrumentDataState::undo_split`].
//!
//! [`CorporateActionKind::UndoStockSplit`]:
//! rustrade_instrument::corporate_action::CorporateActionKind::UndoStockSplit
//!
//! Undoing is exact only while nothing has traded since. A fill after the split is on the scale the
//! market really trades at, which is not the one the split gave the position, so the two cannot be
//! told apart in the position they make, nor in the PnL it realised.

use crate::engine::{
    OpenOrderAtSplit, SplitCommitContext, UnsupportedCorporateActionReason,
    split_plan_position_mut,
    state::{
        instrument::{
            InstrumentState, InstrumentStates, SplitEligibleTarget, data::InstrumentDataState,
        },
        order::split::{OrderBeforeSplit, PreparedOrdersSplit, SplitSource},
        position::{Position, PreparedSplit, SplitError},
    },
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_execution::order::id::PositionId;
use rustrade_instrument::{
    Side,
    corporate_action::SplitRatio,
    exchange::ExchangeIndex,
    instrument::{InstrumentIndex, kind::InstrumentKind},
};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

mod checkpoint;
pub use checkpoint::{CorporateActionsCheckpoint, CorporateActionsRestoreError};

/// The last split applied to an instrument, and what it changed as it was before.
///
/// Kept on the split equity and on each option the split adjusted, so that an
/// [`UndoStockSplit`](rustrade_instrument::corporate_action::CorporateActionKind::UndoStockSplit)
/// can put it back. The next split replaces it, so only the last one can be undone.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct LastSplit<InstrumentData> {
    id: SmolStr,
    ratio: SplitRatio,
    effective_time: Timestamp,
    /// Whether a fill of the instrument arrived since.
    traded: bool,
    /// Whether the split rounded a fraction of a share off a position.
    fraction_disposed: bool,
    /// An option's strike before the split. `None` on the equity.
    strike: Option<Decimal>,
    /// The positions held through the split, in position-map order.
    positions: Vec<HeldThroughSplit>,
    /// The orders tracked through the split, as they were before it, by client order id.
    orders: Vec<OrderBeforeSplit>,
    /// The instrument's data state before the split, or `None` in an engine restored since from a
    /// checkpoint, which holds none.
    data: Option<InstrumentData>,
}

/// A position a split rescaled.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct HeldThroughSplit {
    id: PositionId,
    side: Side,
    quantity_before: Decimal,
    quantity_max_before: Decimal,
    price_entry_before: Decimal,
    quantity_after: Decimal,
    price_entry_after: Decimal,
}

impl<InstrumentData> LastSplit<InstrumentData> {
    /// The record of the split `id` on `state`, whose positions `positions` rescales, taken before
    /// it is applied.
    pub(super) fn new(
        id: SmolStr,
        ratio: SplitRatio,
        effective_time: Timestamp,
        state: &InstrumentState<InstrumentData>,
        positions: &[(PositionId, PreparedSplit)],
        source: SplitSource,
    ) -> Self
    where
        InstrumentData: Clone,
    {
        let held = |(id, prepared): &(PositionId, PreparedSplit)| {
            let Some(position) = state.position.positions.get(id) else {
                unreachable!(
                    "a split prepared position {id:?}, which its instrument does not hold"
                );
            };
            HeldThroughSplit {
                id: id.clone(),
                side: position.side,
                quantity_before: position.quantity_abs,
                quantity_max_before: position.quantity_abs_max,
                price_entry_before: position.price_entry_average,
                quantity_after: prepared.quantity_abs(),
                price_entry_after: prepared.price_entry_average(),
            }
        };
        Self {
            id,
            ratio,
            effective_time,
            traded: false,
            fraction_disposed: positions
                .iter()
                .any(|(_, prepared)| !prepared.remainder().is_zero()),
            strike: match &state.instrument.kind {
                InstrumentKind::Option(contract) => Some(contract.strike),
                _ => None,
            },
            positions: positions.iter().map(held).collect(),
            orders: state.orders.before_split(source),
            data: Some(state.data.clone()),
        }
    }

    /// The id the split was applied under.
    pub fn id(&self) -> &SmolStr {
        &self.id
    }

    /// The split's ratio.
    pub fn ratio(&self) -> SplitRatio {
        self.ratio
    }

    /// Whether a fill of the instrument arrived since the split, which can then no longer be
    /// undone.
    pub fn traded(&self) -> bool {
        self.traded
    }

    /// Records that a fill of the instrument arrived.
    pub(super) fn note_fill(&mut self) {
        self.traded = true;
    }

    /// Whether `state` still holds the positions the split left, as it left them.
    ///
    /// [`traded`](Self::traded) misses what moves a position other than by a fill, such as an
    /// expiry the engine settles, or a correction by the state's owner.
    fn still_held(&self, state: &InstrumentState<InstrumentData>) -> bool {
        let held = &state.position.positions;
        held.len() == self.positions.len()
            && self.positions.iter().all(|before| {
                held.get(&before.id).is_some_and(|position| {
                    position.side == before.side
                        && position.quantity_abs == before.quantity_after
                        && position.price_entry_average == before.price_entry_after
                })
            })
    }
}

/// Everything undoing a split changes, worked out by [`SplitEligibleTarget::prepare_split_undo`]
/// with no mutation, and written by [`InstrumentStates::commit_split_undo`].
pub(crate) struct SplitUndoPlan {
    /// The id of the split undone.
    pub(crate) undone: SmolStr,
    /// The ratio it was applied with.
    pub(crate) ratio: SplitRatio,
    /// The equity, then each option the split adjusted.
    legs: Vec<SplitUndoLeg>,
}

/// What undoing a split changes on one instrument.
struct SplitUndoLeg {
    key: InstrumentIndex,
    strike: Option<Decimal>,
    positions: Vec<(PositionId, PreparedSplit)>,
    orders: PreparedOrdersSplit<ExchangeIndex, InstrumentIndex>,
}

/// What undoing a split did to one instrument, for the live engine to report.
pub(crate) struct UndoneLeg {
    pub(crate) instrument: InstrumentIndex,
    /// The orders put back, each with its terms before and after.
    pub(crate) orders: Vec<OpenOrderAtSplit>,
    /// The positions whose unrealised PnL overflowed at the held price, and was set to zero.
    pub(crate) pnl_overflowed: Vec<PositionId>,
}

impl<InstrumentData> SplitEligibleTarget<'_, InstrumentData> {
    /// Works out how to undo the split applied to this equity under the id `undone`, changing
    /// nothing.
    ///
    /// Shared by the live handler and the audit replica, as
    /// [`prepare_corporate_action_split`](Self::prepare_corporate_action_split) is, so that both
    /// reach the same decision.
    ///
    /// # Errors
    /// Why the split cannot be undone: see [`UnsupportedCorporateActionReason`].
    pub(crate) fn prepare_split_undo(
        &self,
        undone: &SmolStr,
        source: SplitSource,
    ) -> Result<SplitUndoPlan, UnsupportedCorporateActionReason> {
        let equity = self.target;
        if !equity.corporate_actions_processed.contains(undone) {
            return Err(UnsupportedCorporateActionReason::SplitNotApplied);
        }
        let last = undoable(equity, undone)?;

        let underlying = &equity.instrument.underlying;
        let options = self.states.0.values().filter(|state| {
            state.is_option_on_underlying(
                &underlying.base,
                &underlying.quote,
                &equity.instrument.exchange,
            ) && state.corporate_actions_processed.contains(undone)
        });
        let legs = std::iter::once(equity)
            .chain(options)
            .map(|state| undo_leg(state, undoable(state, undone)?, source))
            .collect::<Result<_, _>>()?;
        Ok(SplitUndoPlan {
            undone: undone.clone(),
            ratio: last.ratio,
            legs,
        })
    }
}

/// The record of the split `undone` on `state`, if it can still be undone there.
fn undoable<'a, InstrumentData>(
    state: &'a InstrumentState<InstrumentData>,
    undone: &SmolStr,
) -> Result<&'a LastSplit<InstrumentData>, UnsupportedCorporateActionReason> {
    let last = state
        .last_split
        .as_deref()
        .filter(|last| last.id == *undone)
        .ok_or(UnsupportedCorporateActionReason::SplitNotLast)?;
    if last.fraction_disposed {
        return Err(UnsupportedCorporateActionReason::SplitDisposedFraction);
    }
    if last.traded || !last.still_held(state) {
        return Err(UnsupportedCorporateActionReason::TradedSinceSplit);
    }
    Ok(last)
}

fn undo_leg<InstrumentData>(
    state: &InstrumentState<InstrumentData>,
    last: &LastSplit<InstrumentData>,
    source: SplitSource,
) -> Result<SplitUndoLeg, UnsupportedCorporateActionReason> {
    let orders = state
        .orders
        .prepare_split_undo(last.ratio, &last.orders, source)
        .map_err(|SplitError::Overflow| UnsupportedCorporateActionReason::ArithmeticOverflow)?;
    let restored = |before: &HeldThroughSplit| {
        let prepared = PreparedSplit::restoring(
            before.quantity_before,
            before.price_entry_before,
            before.quantity_max_before,
        );
        (before.id.clone(), prepared)
    };
    Ok(SplitUndoLeg {
        key: state.key,
        strike: last.strike,
        positions: last.positions.iter().map(restored).collect(),
        orders,
    })
}

impl<InstrumentData> InstrumentStates<InstrumentData>
where
    InstrumentData: InstrumentDataState,
{
    /// Puts back what the split `plan` undoes changed, and records `id`, the undo's own, as
    /// applied. Cannot fail: everything that can was worked out in `plan`.
    ///
    /// The id of the split stays recorded, so that a second delivery of it is still skipped.
    pub(crate) fn commit_split_undo(
        &mut self,
        id: &SmolStr,
        plan: SplitUndoPlan,
    ) -> Vec<UndoneLeg> {
        let SplitUndoPlan {
            undone: _,
            ratio,
            legs,
        } = plan;
        legs.into_iter()
            .map(|leg| {
                let state = self.instrument_index_mut(&leg.key);
                let Some(last) = state.last_split.take() else {
                    unreachable!(
                        "the plan undoes the split recorded on {:?}, which records none (id={id})",
                        leg.key
                    );
                };
                match (&mut state.instrument.kind, leg.strike) {
                    (InstrumentKind::Option(contract), Some(strike)) => contract.strike = strike,
                    (InstrumentKind::Option(_), None) | (_, Some(_)) => unreachable!(
                        "a split records a strike for an option and for nothing else, unlike on \
                         {:?} (id={id}, ratio={ratio})",
                        leg.key
                    ),
                    (_, None) => {}
                }
                let orders = state.orders.commit_split(leg.orders);
                state
                    .data
                    .undo_split(last.data, last.ratio, last.effective_time);
                let price = state.data.price();
                let mut pnl_overflowed = Vec::new();
                for (position_id, prepared) in leg.positions {
                    let position: &mut Position = split_plan_position_mut(
                        &mut state.position.positions,
                        &position_id,
                        SplitCommitContext {
                            leg: "undone split",
                            instrument: &leg.key,
                            id,
                            ratio,
                        },
                    );
                    if position
                        .commit_split(prepared, price)
                        .pnl_unrealised_overflowed
                    {
                        pnl_overflowed.push(position_id);
                    }
                }
                state.corporate_actions_processed.insert(id.clone());
                UndoneLeg {
                    instrument: leg.key,
                    orders,
                    pnl_overflowed,
                }
            })
            .collect()
    }
}
