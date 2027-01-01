use jiff::Timestamp;
use rustrade_instrument::{
    corporate_action::{CorporateActionKind, SplitRoundingPolicy},
    instrument::InstrumentIndex,
};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

/// A corporate action the venue has applied to the account's instrument.
///
/// Sent on the account stream as
/// [`AccountEventKind::CorporateAction`](crate::AccountEventKind::CorporateAction) by a simulated
/// venue, as it applies the action. Its place in the stream says which reports are on which scale:
/// each one before it was made before a split and is on the old scale, and each one after it is on
/// the new. That includes the orders the venue cancelled or adjusted for the split.
///
/// No live client sends one.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct VenueCorporateAction<InstrumentKey = InstrumentIndex> {
    /// The id the action was given to the venue under. A consumer applies an id to an instrument
    /// once: a venue given an action again sends this again.
    pub id: SmolStr,
    /// The instrument it was applied to: for a split, the equity. A split changes the options on
    /// it too.
    pub instrument: InstrumentKey,
    /// What the action is.
    pub kind: CorporateActionKind,
    /// How the venue rounded a share count the action left fractional.
    pub policy: SplitRoundingPolicy,
    /// The first instant the instrument trades at the new scale, as given to the venue. It can be
    /// earlier than when the venue applied the action.
    pub effective_time: Timestamp,
}

impl<InstrumentKey> VenueCorporateAction<InstrumentKey> {
    pub fn new(
        id: SmolStr,
        instrument: InstrumentKey,
        kind: CorporateActionKind,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) -> Self {
        Self {
            id,
            instrument,
            kind,
            policy,
            effective_time,
        }
    }
}
