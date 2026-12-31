//! The corporate actions the engine applied, saved with its positions in an
//! [`EngineCheckpoint`](crate::engine::state::position::EngineCheckpoint).

use super::{HeldThroughSplit, LastSplit};
use crate::engine::state::{EngineState, instrument::InstrumentState};
use itertools::Itertools;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    corporate_action::SplitRatio,
    exchange::ExchangeIndex,
    instrument::{kind::InstrumentKind, name::InstrumentNameInternal},
};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use thiserror::Error;

/// The corporate actions the engine applied to one instrument, as an
/// [`EngineCheckpoint`](crate::engine::state::position::EngineCheckpoint) saves them: their ids,
/// what the last split changed, and an option's strike as they left it.
///
/// Made by [`EngineState::corporate_action_checkpoints`], and put back by
/// [`EngineStateBuilder::restored_corporate_actions`](crate::engine::state::builder::EngineStateBuilder::restored_corporate_actions).
///
/// The record of the last split leaves out what the state's own [`LastSplit`] also holds:
/// - the instrument's data before the split, as a restored engine starts with none from then;
/// - the orders before it, as a restored engine takes its orders from the venue's report of them,
///   which an undo leaves as the venue states them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct CorporateActionsCheckpoint {
    instrument: InstrumentNameInternal,
    /// The ids applied, sorted.
    applied: Vec<SmolStr>,
    /// An option's strike, as the actions left it. `None` for any other instrument.
    strike: Option<Decimal>,
    /// The last split, or `None` if there was none, or it has been undone.
    last_split: Option<LastSplitCheckpoint>,
}

/// A [`LastSplit`] without the instrument's data and orders.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct LastSplitCheckpoint {
    id: SmolStr,
    ratio: SplitRatio,
    effective_time: Timestamp,
    traded: bool,
    fraction_disposed: bool,
    strike: Option<Decimal>,
    positions: Vec<HeldThroughSplit>,
}

/// Why a [`CorporateActionsCheckpoint`] was refused by
/// [`EngineStateBuilder::try_build`](crate::engine::state::builder::EngineStateBuilder::try_build).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Error)]
#[non_exhaustive]
pub enum CorporateActionsRestoreError {
    /// It names an instrument the builder was not given.
    #[error("restored corporate actions name {0}, which the indexed instruments do not include")]
    UnknownInstrument(InstrumentNameInternal),
    /// Two of them name one instrument.
    #[error("the corporate actions of {0} are restored twice")]
    DuplicateInstrument(InstrumentNameInternal),
    /// It holds a strike for an instrument that is not an option, or none for an option. The
    /// instrument was listed as another kind when the checkpoint was taken.
    #[error(
        "restored corporate actions of {0} hold a strike and it is not an option, or it is an \
         option and they hold none"
    )]
    StrikeMismatch(InstrumentNameInternal),
}

impl CorporateActionsCheckpoint {
    /// The instrument the actions were applied to.
    pub fn instrument(&self) -> &InstrumentNameInternal {
        &self.instrument
    }

    /// The ids of the actions, sorted.
    pub fn applied(&self) -> &[SmolStr] {
        &self.applied
    }

    /// The option's strike as the actions left it, or `None` for any other instrument.
    pub fn strike(&self) -> Option<Decimal> {
        self.strike
    }

    /// The actions applied to `state`'s instrument, or `None` if there were none.
    fn of<InstrumentData>(state: &InstrumentState<InstrumentData>) -> Option<Self> {
        if state.corporate_actions_processed.is_empty() {
            return None;
        }
        Some(Self {
            instrument: state.instrument.name_internal.clone(),
            applied: state
                .corporate_actions_processed
                .iter()
                .cloned()
                .sorted_unstable()
                .collect(),
            strike: match &state.instrument.kind {
                InstrumentKind::Option(contract) => Some(contract.strike),
                _ => None,
            },
            last_split: state.last_split.as_deref().map(LastSplitCheckpoint::of),
        })
    }

    /// Puts the actions back on `state`, a new engine's state of the instrument. `data` gives the
    /// instrument's data to a new engine, which stands for that from before the last split.
    pub(crate) fn restore_into<InstrumentData>(
        self,
        state: &mut InstrumentState<InstrumentData>,
        data: impl FnOnce() -> InstrumentData,
    ) -> Result<(), CorporateActionsRestoreError> {
        let Self {
            instrument,
            applied,
            strike,
            last_split,
        } = self;
        if !state.corporate_actions_processed.is_empty() {
            return Err(CorporateActionsRestoreError::DuplicateInstrument(
                instrument,
            ));
        }
        // Undoing a split relies on its record holding a strike for an option and for nothing else.
        let is_option = matches!(state.instrument.kind, InstrumentKind::Option(_));
        let last_split_strike = last_split.as_ref().map(|split| split.strike.is_some());
        if strike.is_some() != is_option || last_split_strike.is_some_and(|held| held != is_option)
        {
            return Err(CorporateActionsRestoreError::StrikeMismatch(instrument));
        }
        if let (InstrumentKind::Option(contract), Some(strike)) =
            (&mut state.instrument.kind, strike)
        {
            contract.strike = strike;
        }
        state.corporate_actions_processed = applied.into_iter().collect();
        state.last_split = last_split.map(|split| Box::new(split.with_data(data())));
        Ok(())
    }
}

impl LastSplitCheckpoint {
    // Destructures every field, as `with_data` names each, so a field added to `LastSplit` fails to
    // compile here until it is saved or left out on purpose.
    fn of<InstrumentData>(split: &LastSplit<InstrumentData>) -> Self {
        let LastSplit {
            id,
            ratio,
            effective_time,
            traded,
            fraction_disposed,
            strike,
            positions,
            orders: _,
            data: _,
        } = split;
        Self {
            id: id.clone(),
            ratio: *ratio,
            effective_time: *effective_time,
            traded: *traded,
            fraction_disposed: *fraction_disposed,
            strike: *strike,
            positions: positions.clone(),
        }
    }

    /// The record, with `data` as the instrument's data from before the split.
    fn with_data<InstrumentData>(self, data: InstrumentData) -> LastSplit<InstrumentData> {
        let Self {
            id,
            ratio,
            effective_time,
            traded,
            fraction_disposed,
            strike,
            positions,
        } = self;
        LastSplit {
            id,
            ratio,
            effective_time,
            traded,
            fraction_disposed,
            strike,
            positions,
            orders: Vec::new(),
            data,
        }
    }
}

impl<GlobalData, InstrumentData> EngineState<GlobalData, InstrumentData> {
    /// The corporate actions applied to each of `exchange`'s instruments that has any, as an
    /// [`EngineCheckpoint`](crate::engine::state::position::EngineCheckpoint) saves them, in
    /// instrument order.
    pub fn corporate_action_checkpoints(
        &self,
        exchange: ExchangeIndex,
    ) -> Vec<CorporateActionsCheckpoint> {
        self.instruments
            .0
            .values()
            .filter(|state| state.instrument.exchange == exchange)
            .filter_map(CorporateActionsCheckpoint::of)
            .collect()
    }
}
