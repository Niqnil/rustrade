use crate::{
    engine::{
        UnsupportedCorporateActionReason,
        state::{
            fee::FeeConversion,
            instrument::{data::InstrumentDataState, filter::InstrumentFilter},
            order::{
                Orders,
                applied::OrderReportsApplied,
                manager::OrderManager,
                reported_assigned_id,
                split::{PreparedOrdersSplit, SplitSource},
            },
            position::{
                CarrySlot, CarryUpdate, OmsMode, PnlUnrealisedUpdate, PositionExited,
                PositionManager, PreparedSplit, SplitError, SplitRoundingPolicy, TradeOutcome,
                fee_in_quote,
            },
        },
    },
    statistic::summary::instrument::TearSheetGenerator,
};
use fnv::{FnvHashMap, FnvHashSet};
use itertools::Either;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_data::event::MarketEvent;
use rustrade_execution::{
    FeeInput, FeeModel, FeeModelConfig, InstrumentAccountSnapshot, Liquidity,
    cash_flow::{CashFlow, CashFlowKind, CashFlowPeriod, InterestTiming},
    order::{
        Order, OrderKey,
        id::{ClientOrderId, OrderId, PositionId, VenueOrderId},
        report::OrderReport,
        request::{OrderResponseAmend, OrderResponseCancel, ReduceOnly},
        state::{ActiveOrderState, InactiveOrderState, OrderState},
    },
    position::PositionReport,
    reduce_only::{BookedOrder, ReduceOnlyBook},
    trade::{AssetFees, Trade, TradeId, TradeOrigin},
};
use rustrade_instrument::{
    Keyed, Side,
    asset::{AssetIndex, SameAsset, name::AssetNameExchange},
    corporate_action::SplitRatio,
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        kind::InstrumentKind,
        name::{InstrumentNameExchange, InstrumentNameInternal},
    },
};
use rustrade_integration::collection::{FnvIndexMap, FnvIndexSet, snapshot::Snapshot};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{IgnoredAny, MapAccess, Visitor},
};
use smol_str::SmolStr;
use std::fmt::Debug;
use tracing::{debug, error, info, warn};

/// Defines the state interface [`InstrumentDataState`] that can be implemented for custom
/// instrument level data state.
pub mod data;

/// Defines an `InstrumentFilter`, used to filter instrument-centric data structures.
pub mod filter;

mod split_undo;
pub(crate) use split_undo::SplitUndoPlan;
pub use split_undo::{CorporateActionsCheckpoint, CorporateActionsRestoreError, LastSplit};

/// Collection of [`InstrumentState`]s indexed by [`InstrumentIndex`].
///
/// Note that the same instruments with the same [`InstrumentNameExchange`] (eg/ "btc_usdt") but
/// on different exchanges will have their own [`InstrumentState`].
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct InstrumentStates<
    InstrumentData,
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
>(
    pub  FnvIndexMap<
        InstrumentNameInternal,
        InstrumentState<InstrumentData, ExchangeKey, AssetKey, InstrumentKey>,
    >,
);

/// The full, pre-computed mutation a stock split applies — produced by
/// [`SplitEligibleTarget::prepare_corporate_action_split`] with **no** mutation, then committed by
/// the corporate-action handler (and its audit replica).
///
/// Splitting *prepare* (fallible arithmetic) from *commit* (infallible writes) makes the whole
/// action atomic by construction: every `Decimal` overflow — including the option **strike**
/// division and every tracked order's rescale — and every corrupted option-contract count is caught
/// while building this plan, before any position, strike or order is touched, so a
/// partially-applied split is impossible. Both the live
/// handler and the audit replica build the plan from the same single-sourced pass, so they reach the
/// identical accept/reject decision and identical committed values.
pub(crate) struct SplitPlan<InstrumentData> {
    /// Pre-computed rescale for every open position on the splitting equity, in position-map order.
    pub(crate) equity_positions: Vec<(PositionId, PreparedSplit)>,
    /// Every order the splitting equity tracks, rescaled (see "After a split" on
    /// [`TrackedOrder`](crate::engine::state::order::TrackedOrder)).
    pub(crate) equity_orders: PreparedOrdersSplit<ExchangeIndex, InstrumentIndex>,
    /// What the splitting equity records of the split, for it to be undone.
    pub(crate) equity_record: LastSplit<InstrumentData>,
    /// One entry per registered option on the underlying (held OR unheld) for a **standard** split;
    /// empty for a non-standard split (which touches no option state).
    pub(crate) options: Vec<OptionSplitPlan<InstrumentData>>,
    /// Registered options on the underlying that already carry this action's `id` in their own
    /// `corporate_actions_processed` set, and are therefore **excluded** from `options` — this
    /// action already adjusted them, so re-adjusting would double-divide the strike.
    ///
    /// Carried (rather than dropped) purely so the live handler can surface each suppression as an
    /// observable; the audit replica mirrors state, not outputs, and ignores it.
    pub(crate) options_already_adjusted: Vec<InstrumentIndex>,
}

/// The pre-computed standard-split adjustment for a single option instrument on the splitting
/// underlying: its checked post-split strike plus a [`PreparedSplit`] for each held position.
pub(crate) struct OptionSplitPlan<InstrumentData> {
    /// The option instrument to adjust in place.
    pub(crate) key: InstrumentIndex,
    /// `strike ÷ ratio`, pre-checked for `Decimal` overflow. Applied to the option whether it is
    /// held OR unheld, so the registry stays consistent for positions opened later.
    pub(crate) strike_post_split: Decimal,
    /// Pre-computed rescale for each held position on this option, in position-map order. Empty for
    /// an unheld option (the strike correction is its whole adjustment).
    pub(crate) positions: Vec<(PositionId, PreparedSplit)>,
    /// Every order this option tracks, rescaled: contracts × ratio, premium ÷ ratio.
    pub(crate) orders: PreparedOrdersSplit<ExchangeIndex, InstrumentIndex>,
    /// What this option records of the split, for it to be undone.
    pub(crate) record: LastSplit<InstrumentData>,
}

impl<InstrumentData> InstrumentStates<InstrumentData> {
    /// Return a reference to the `InstrumentState` associated with an `InstrumentIndex`, or
    /// `None` if these `InstrumentStates` hold no instrument at that index.
    ///
    /// An index is only meaningful for the `IndexedInstruments` it was taken from: one from
    /// another set can resolve here to a different instrument, which no lookup can detect.
    pub fn get_index(&self, key: &InstrumentIndex) -> Option<&InstrumentState<InstrumentData>> {
        self.0.get_index(key.index()).map(|(_key, state)| state)
    }

    /// Return a mutable reference to the `InstrumentState` associated with an `InstrumentIndex`,
    /// or `None` if these `InstrumentStates` hold no instrument at that index.
    ///
    /// See [`Self::get_index`] for what the index identifies.
    pub fn get_index_mut(
        &mut self,
        key: &InstrumentIndex,
    ) -> Option<&mut InstrumentState<InstrumentData>> {
        self.0.get_index_mut(key.index()).map(|(_key, state)| state)
    }

    /// Return a reference to the `InstrumentState` associated with an `InstrumentIndex`.
    ///
    /// Panics if `InstrumentState` associated with the `InstrumentIndex` does not exist; see
    /// [`Self::get_index`] for the non-panicking form.
    pub fn instrument_index(&self, key: &InstrumentIndex) -> &InstrumentState<InstrumentData> {
        self.get_index(key)
            .unwrap_or_else(|| panic!("InstrumentStates does not contain: {key}"))
    }

    /// Return a mutable reference to the `InstrumentState` associated with an `InstrumentIndex`.
    ///
    /// Panics if `InstrumentState` associated with the `InstrumentIndex` does not exist; see
    /// [`Self::get_index_mut`] for the non-panicking form.
    pub fn instrument_index_mut(
        &mut self,
        key: &InstrumentIndex,
    ) -> &mut InstrumentState<InstrumentData> {
        self.get_index_mut(key)
            .unwrap_or_else(|| panic!("InstrumentStates does not contain: {key}"))
    }

    /// Return a reference to the `InstrumentState` associated with an `InstrumentNameInternal`.
    ///
    /// Panics if `InstrumentState` associated with the `InstrumentNameInternal` does not exist.
    pub fn instrument(&self, key: &InstrumentNameInternal) -> &InstrumentState<InstrumentData> {
        self.0
            .get(key)
            .unwrap_or_else(|| panic!("InstrumentStates does not contain: {key}"))
    }

    /// Return a mutable reference to the `InstrumentState` associated with an
    /// `InstrumentNameInternal`.
    ///
    /// Panics if `InstrumentState` associated with the `InstrumentNameInternal` does not exist.
    pub fn instrument_mut(
        &mut self,
        key: &InstrumentNameInternal,
    ) -> &mut InstrumentState<InstrumentData> {
        self.0
            .get_mut(key)
            .unwrap_or_else(|| panic!("InstrumentStates does not contain: {key}"))
    }

    /// Return `key` as a [`SplitEligibleTarget`] if its instrument is split-eligible (the
    /// deliverable equity — see [`InstrumentKind::is_split_eligible`]), or `None` if a corporate
    /// action must be rejected for targeting it.
    ///
    /// The single place that check is made for a split: both the live handler and the audit replica
    /// call this, and the split pass is reachable only through the returned target.
    ///
    /// Panics if `InstrumentState` associated with the `InstrumentIndex` does not exist.
    ///
    /// [`InstrumentKind::is_split_eligible`]: rustrade_instrument::instrument::kind::InstrumentKind::is_split_eligible
    pub(crate) fn split_eligible_target(
        &self,
        key: &InstrumentIndex,
    ) -> Option<SplitEligibleTarget<'_, InstrumentData>> {
        let target = self.instrument_index(key);
        target
            .instrument
            .kind
            .is_split_eligible()
            .then_some(SplitEligibleTarget {
                states: self,
                target,
            })
    }
}

/// A corporate-action target proven **split-eligible** — the deliverable equity, see
/// [`InstrumentKind::is_split_eligible`] — obtainable only from
/// [`InstrumentStates::split_eligible_target`], and the only way to reach
/// [`prepare_corporate_action_split`](Self::prepare_corporate_action_split).
///
/// The fields are private, and `split_eligible_target` is the only constructor, so outside this
/// module holding one is proof that the eligibility check ran: the precondition the split pass
/// relies on is discharged by the type system in every build, instead of by an assertion that
/// compiles out in release. That constructor takes `target` from `states` itself, so the plan is
/// built from the same registry the check read.
///
/// [`InstrumentKind::is_split_eligible`]: rustrade_instrument::instrument::kind::InstrumentKind::is_split_eligible
pub(crate) struct SplitEligibleTarget<'a, InstrumentData> {
    states: &'a InstrumentStates<InstrumentData>,
    target: &'a InstrumentState<InstrumentData>,
}

impl<InstrumentData> SplitEligibleTarget<'_, InstrumentData> {
    /// Pre-compute a stock split against **every** position and option it would mutate, **without
    /// mutating anything**, returning the full [`SplitPlan`] the handler will commit — so
    /// `process_corporate_action` (and its audit replica) can reject an un-applicable action
    /// *atomically*: no partial rescaling on an overflowing feed, a corrupted option contract count,
    /// or an option strike that would overflow on division.
    ///
    /// Single-sourced so the live handler and the audit replica reach the identical decision — and
    /// the identical pre-computed values — by construction, not by hand-mirrored vigilance. Checks,
    /// in the same order the handler commits:
    /// - the target is the **unique** split-eligible instrument on its `(base, quote, exchange)`
    ///   underlying identity ⇒ otherwise [`UnsupportedCorporateActionReason::AmbiguousSplitTarget`]
    ///   (see that variant for why a second eligible instrument makes the option scan unsound);
    /// - every open position on the target rescales without `Decimal` overflow (equity quantities
    ///   may legitimately be fractional, so there is no integer check here);
    /// - iff `adjust_options_in_place` (a standard, whole-number forward split), for every registered
    ///   option on the same underlying (held **or** unheld): its **strike** divides by `ratio`
    ///   without `Decimal` overflow, and — for each **held** position — the contract count is an
    ///   **integer** (a non-integer count is state corruption) and rescales without overflow.
    ///
    /// # Per-option idempotency
    /// An option that already carries `id` in its **own** `corporate_actions_processed` set was
    /// already adjusted by this action, so it is excluded from [`SplitPlan::options`] (and listed in
    /// [`SplitPlan::options_already_adjusted`] for the caller to surface) rather than having its
    /// strike divided a second time. The target's own set is *not* consulted here — the caller
    /// guards that before calling.
    ///
    /// The strike check is why unheld options are pre-computed here at all: the handler divides the
    /// strike of *every* registered option in place (so a position opened later settles against the
    /// correct strike), and that division is otherwise unchecked. A non-standard split touches no
    /// option state, so only the equity positions are pre-computed for it.
    ///
    /// # Eligibility is a type, not a check
    /// The target is split-eligible ([`InstrumentKind::is_split_eligible`]) by construction:
    /// `self` can only be obtained from [`InstrumentStates::split_eligible_target`]. That matters
    /// because an ineligible target is not inert here — the underlying identity every scan below resolves
    /// against is derived FROM the target, so a derivative reaching this pass would have its own
    /// positions rescaled through the equity leg (bypassing the option path's integer-contract
    /// check), and an option target would then match its own scan and be adjusted a second time.
    ///
    /// Eligibility is not a returned
    /// [`UnsupportedCorporateActionReason::InstrumentKindNotSupported`] from this pass because both
    /// callers must reject an ineligible target *before* the action kind is matched, so that a
    /// split delivered against an option is attributed to the instrument rather than to the action
    /// — an ordering this pass runs too late to produce. Each caller obtains the target where it
    /// performs that rejection.
    ///
    /// Returns the [`UnsupportedCorporateActionReason`] the caller should surface on the first
    /// failure, or the [`SplitPlan`] to commit when the whole action can be applied.
    ///
    /// [`InstrumentKind::is_split_eligible`]: rustrade_instrument::instrument::kind::InstrumentKind::is_split_eligible
    pub(crate) fn prepare_corporate_action_split(
        &self,
        id: &SmolStr,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
        adjust_options_in_place: bool,
        source: SplitSource,
    ) -> Result<SplitPlan<InstrumentData>, UnsupportedCorporateActionReason>
    where
        InstrumentData: Clone,
    {
        let equity_state = self.target;

        // The underlying identity every option scan below (and the handler's non-standard signal)
        // resolves against. Derived from the TARGET, so it is only a sound proxy for "this option
        // chain" while the target is the sole split-eligible instrument carrying it — which is
        // exactly what the next guard establishes.
        let base = equity_state.instrument.underlying.base;
        let quote = equity_state.instrument.underlying.quote;
        let exchange = equity_state.instrument.exchange;

        // Guard: the target must be the UNIQUE split-eligible instrument on that identity. A second
        // one is an equally valid trigger for adjusting the whole option chain, so the same chain
        // could be adjusted once per eligible instrument — each pass silent for unheld options and
        // recorded only against its own trigger. Reject the ambiguity instead of picking a winner:
        // nothing here can tell which instrument the chain is actually written on. Runs FIRST so an
        // ambiguous target is reported as such even when the arithmetic below would also fail.
        if self.states.0.values().any(|state| {
            state.key != equity_state.key
                && state.is_split_eligible_on_underlying(&base, &quote, &exchange)
        }) {
            return Err(UnsupportedCorporateActionReason::AmbiguousSplitTarget);
        }

        // Equity positions: overflow only. A fractional equity quantity is legitimate (fractional-
        // share brokers), so there is no integer invariant to check here — unlike option contracts.
        let mut equity_positions = Vec::with_capacity(equity_state.position.positions.len());
        for (pos_id, position) in &equity_state.position.positions {
            // Match the variant explicitly (not `|_|`): the irrefutable `|SplitError::Overflow|`
            // closure pattern stops compiling (E0005) if a future non-overflow variant is added, so a
            // new cause surfaces here as a compile error rather than being silently mislabelled
            // `ArithmeticOverflow`. (Ordinary intra-crate exhaustiveness — `#[non_exhaustive]` only
            // governs downstream crates.)
            let prepared =
                position
                    .prepare_split(ratio, policy)
                    .map_err(|SplitError::Overflow| {
                        UnsupportedCorporateActionReason::ArithmeticOverflow
                    })?;
            equity_positions.push((pos_id.clone(), prepared));
        }

        // Equity orders: the engine's view of each is rescaled exactly, on every split.
        let equity_orders = equity_state
            .orders
            .prepare_split(ratio, source)
            .map_err(|SplitError::Overflow| UnsupportedCorporateActionReason::ArithmeticOverflow)?;

        let equity_record = LastSplit::new(
            id.clone(),
            ratio,
            effective_time,
            equity_state,
            &equity_positions,
            source,
        );

        // Non-standard splits leave all option state untouched (the handler only emits a signal),
        // so there is nothing further to pre-compute.
        if !adjust_options_in_place {
            return Ok(SplitPlan {
                equity_positions,
                equity_orders,
                equity_record,
                options: Vec::new(),
                options_already_adjusted: Vec::new(),
            });
        }

        // Standard split: mirror the handler's option scan (base + quote + exchange identity) and
        // pre-compute, for EVERY registered option on the underlying (held OR unheld), the checked
        // post-split strike (`strike ÷ ratio`) plus the integer-contract invariant + overflow-safe
        // rescale of every HELD option position — all BEFORE the handler mutates any of them.
        let ratio_decimal = ratio.get();
        let mut options = Vec::new();
        let mut options_already_adjusted = Vec::new();
        for option_state in self
            .states
            .0
            .values()
            .filter(|state| state.is_option_on_underlying(&base, &quote, &exchange))
        {
            // Per-option idempotency: this action already adjusted this option (strike, and any
            // held positions), so re-running it would divide the strike a second time. Exclude it
            // from the plan and hand the key back for the caller to surface — a deliberate
            // no-op, not a failure, so it does not reject the action.
            if option_state.corporate_actions_processed.contains(id) {
                options_already_adjusted.push(option_state.key);
                continue;
            }

            // Strike overflow: pre-check the `strike ÷ ratio` the handler applies in place to every
            // registered option, held OR unheld — the fix for the previously unchecked strike
            // `DivAssign` (which could panic on a degenerate-but-positive ratio and was never
            // validated: the old pass checked only positions, skipping unheld options entirely).
            // `is_option_on_underlying` matched only Option instruments, so the `else` is a
            // structural invariant, mirroring the handler's loud arm.
            let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
                unreachable!(
                    "is_option_on_underlying matched a non-Option instrument {:?} (ratio={ratio})",
                    option_state.key
                );
            };
            let strike_post_split = contract
                .strike
                .checked_div(ratio_decimal)
                .ok_or(UnsupportedCorporateActionReason::ArithmeticOverflow)?;

            let mut positions = Vec::with_capacity(option_state.position.positions.len());
            for (pos_id, position) in &option_state.position.positions {
                // Option contract counts are whole; a non-integer count is corruption the handler
                // must not silently floor/carry. Surfaced as an observable rejection, not a panic.
                if !position.quantity_abs.fract().is_zero() {
                    return Err(UnsupportedCorporateActionReason::PositionStateInvalid);
                }
                // Held option legs rescale with `Fractional` (the integer invariant above makes the
                // equity `policy` a no-op), matching the handler's per-option commit. Variant match
                // (not `|_|`) so a future `SplitError` variant is a compile error here, not a silent
                // `ArithmeticOverflow` mislabel — same intra-crate exhaustiveness as the equity leg above.
                let prepared = position
                    .prepare_split(ratio, SplitRoundingPolicy::Fractional)
                    .map_err(|SplitError::Overflow| {
                        UnsupportedCorporateActionReason::ArithmeticOverflow
                    })?;
                positions.push((pos_id.clone(), prepared));
            }

            // The option's orders rescale as its positions do: contracts × ratio, premium ÷ ratio.
            let orders = option_state.orders.prepare_split(ratio, source).map_err(
                |SplitError::Overflow| UnsupportedCorporateActionReason::ArithmeticOverflow,
            )?;

            options.push(OptionSplitPlan {
                key: option_state.key,
                strike_post_split,
                record: LastSplit::new(
                    id.clone(),
                    ratio,
                    effective_time,
                    option_state,
                    &positions,
                    source,
                ),
                positions,
                orders,
            });
        }

        Ok(SplitPlan {
            equity_positions,
            equity_orders,
            equity_record,
            options,
            options_already_adjusted,
        })
    }
}

impl<InstrumentData> InstrumentStates<InstrumentData> {
    /// Return an `Iterator` of references to `InstrumentState`s being tracked, optionally filtered
    /// by the provided `InstrumentFilter`.
    pub fn instruments<'a>(
        &'a self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a InstrumentState<InstrumentData>> {
        self.filtered(filter)
    }

    /// Return an `Iterator` of mutable references to `InstrumentState`s being tracked, optionally
    /// filtered by the provided `InstrumentFilter`.
    pub fn instruments_mut<'a>(
        &'a mut self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a mut InstrumentState<InstrumentData>> {
        self.filtered_mut(filter)
    }

    /// Return an `Iterator` of references to instrument `TearSheetGenerator`s, optionally
    /// filtered by the provided `InstrumentFilter`.
    pub fn tear_sheets<'a>(
        &'a self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a TearSheetGenerator>
    where
        InstrumentData: 'a,
    {
        self.filtered(filter).map(|state| &state.tear_sheet)
    }

    /// Return an `Iterator` of references to instrument `PositionManager`s, optionally
    /// filtered by the provided `InstrumentFilter`.
    pub fn positions<'a>(
        &'a self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a PositionManager>
    where
        InstrumentData: 'a,
    {
        self.filtered(filter).map(|state| &state.position)
    }

    /// Return an `Iterator` of references to instrument `Orders`, optionally filtered by the
    /// provided `InstrumentFilter`.
    pub fn orders<'a>(&'a self, filter: &'a InstrumentFilter) -> impl Iterator<Item = &'a Orders>
    where
        InstrumentData: 'a,
    {
        self.filtered(filter).map(|state| &state.orders)
    }

    /// Return an `Iterator` of references to custom instrument level data state, optionally
    /// filtered by the provided `InstrumentFilter`.
    pub fn instrument_datas<'a>(
        &'a self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a InstrumentData>
    where
        InstrumentData: 'a,
    {
        self.filtered(filter).map(|state| &state.data)
    }

    /// Return an `Iterator` of mutable references to custom instrument level data state,
    /// optionally filtered by the provided `InstrumentFilter`.
    pub fn instrument_datas_mut<'a>(
        &'a mut self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a mut InstrumentData>
    where
        InstrumentData: 'a,
    {
        self.filtered_mut(filter).map(|state| &mut state.data)
    }

    /// Return a filtered `Iterator` of `InstrumentState`s based on the provided `InstrumentFilter`.
    fn filtered<'a>(
        &'a self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a InstrumentState<InstrumentData>>
    where
        InstrumentData: 'a,
    {
        use filter::InstrumentFilter::*;
        match filter {
            None => Either::Left(Either::Left(self.0.values())),
            Exchanges(exchanges) => Either::Left(Either::Right(
                self.0
                    .values()
                    .filter(|state| exchanges.contains(&state.instrument.exchange)),
            )),
            Instruments(instruments) => Either::Right(Either::Right(
                self.0
                    .values()
                    .filter(|state| instruments.contains(&state.key)),
            )),
            Underlyings(underlying) => Either::Right(Either::Left(
                self.0
                    .values()
                    .filter(|state| underlying.contains(&state.instrument.underlying)),
            )),
        }
    }

    /// Return a filtered `Iterator` of mutable `InstrumentState`s based on the
    /// provided `InstrumentFilter`.
    fn filtered_mut<'a>(
        &'a mut self,
        filter: &'a InstrumentFilter,
    ) -> impl Iterator<Item = &'a mut InstrumentState<InstrumentData>>
    where
        InstrumentData: 'a,
    {
        use filter::InstrumentFilter::*;
        match filter {
            None => Either::Left(Either::Left(self.0.values_mut())),
            Exchanges(exchanges) => Either::Left(Either::Right(
                self.0
                    .values_mut()
                    .filter(|state| exchanges.contains(&state.instrument.exchange)),
            )),
            Instruments(instruments) => Either::Right(Either::Right(
                self.0
                    .values_mut()
                    .filter(|state| instruments.contains(&state.key)),
            )),
            Underlyings(underlying) => Either::Right(Either::Left(
                self.0
                    .values_mut()
                    .filter(|state| underlying.contains(&state.instrument.underlying)),
            )),
        }
    }
}

/// Maximum number of venue order ids of retired orders for which
/// [`InstrumentState::retired_routing`] keeps fill routing, per instrument. A retired order takes
/// one per venue order id it held: one, or, for an order replaced at the venue, one for its last
/// id and one for each id it was replaced from. Also the bound of
/// [`InstrumentState::retired_client_routing`], which takes one per order retired with no venue
/// order id indexed, and of [`InstrumentState::retired_without_position`].
///
/// The map exists to cover the gap between a venue reporting an order finished and reporting its
/// last fill, so the bound only has to span the orders that retire *within* that gap. Sixty-four
/// is generous for that and costs a few kilobytes per instrument at worst.
///
/// Eviction is oldest-retirement-first. A fill for an order evicted before it arrived routes by
/// the same fallback as before, and is counted by
/// [`TearSheet::fills_unmatched`](crate::statistic::summary::instrument::TearSheet::fills_unmatched).
pub const MAX_RETIRED_ROUTING: usize = 64;

/// Who settles an expiring instrument's positions when the engine processes a
/// [`ContractExpiry`](crate::EngineEvent::ContractExpiry), and, when the engine does, how a long
/// option settles.
///
/// Set per instrument on [`InstrumentState::expiry_handling`], usually for every instrument of one
/// exchange through
/// [`EngineStateBuilder::expiry_handling`](crate::engine::state::builder::EngineStateBuilder::expiry_handling).
///
/// Defaults to `Engine(LongOptionExpiry::Exercise)`.
///
/// # Serialisation
///
/// `Engine` serialises with its [`LongOptionExpiry`], as `{"Engine": "Exercise"}` in JSON. In a
/// human-readable format such as JSON, the bare `"Engine"` written before `Engine` carried one
/// still deserialises, as `Engine(LongOptionExpiry::Exercise)`, the behaviour it named. A binary
/// format reads only the current form.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum ExpiryHandling {
    /// The engine settles. It closes every open position with a trade it synthesises at the
    /// settlement price, so expiry is cash-settled. The right choice for a backtest, or for a
    /// venue that reports no trade at expiry.
    ///
    /// A future settles at its own last price. A short option settles at its intrinsic value,
    /// standing in for assignment. A long option settles as the [`LongOptionExpiry`] says, for
    /// every long on the exchange alike: the engine does not see a lapse instruction sent to a
    /// venue for one position. To lapse some positions and exercise others, leave expiry to a
    /// venue that honours the instruction, with [`Venue`](Self::Venue).
    Engine(LongOptionExpiry),
    /// The venue settles. It reports its own trades for the expiry, exercise or assignment, and
    /// those trades move the positions. On `ContractExpiry` the engine cancels the instrument's
    /// orders and marks it processed, but synthesises no trade, so a position is not closed twice.
    /// In `OmsMode::Netting` the venue's trades move the one position; in `OmsMode::Hedging`, see
    /// the settlement fills section of [`InstrumentState::update_from_trade`].
    ///
    /// The positions stay open until the venue's trades arrive. A caller that never feeds them to
    /// the engine is left holding positions on an expired instrument.
    Venue,
}

impl Default for ExpiryHandling {
    fn default() -> Self {
        Self::Engine(LongOptionExpiry::default())
    }
}

/// How [`ExpiryHandling::Engine`] settles a long option position at expiry: in cash, at the
/// intrinsic value when exercised. Defined in `rustrade-execution`, so that the simulated venue
/// settles by the same choice.
pub use rustrade_execution::expiry::LongOptionExpiry;

/// [`ExpiryHandling`]'s own serialised form, read as derived by a binary format.
#[derive(Deserialize)]
#[serde(rename = "ExpiryHandling")]
enum ExpiryHandlingVariant {
    Engine(LongOptionExpiry),
    Venue,
}

impl From<ExpiryHandlingVariant> for ExpiryHandling {
    fn from(variant: ExpiryHandlingVariant) -> Self {
        match variant {
            ExpiryHandlingVariant::Engine(long_options) => Self::Engine(long_options),
            ExpiryHandlingVariant::Venue => Self::Venue,
        }
    }
}

impl<'de> Deserialize<'de> for ExpiryHandling {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        const VARIANTS: &[&str] = &["Engine", "Venue"];

        struct ExpiryHandlingVisitor;

        impl<'de> Visitor<'de> for ExpiryHandlingVisitor {
            type Value = ExpiryHandling;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(r#"{"Engine": <LongOptionExpiry>}, "Venue", or "Engine""#)
            }

            // The bare `"Engine"`, written before `Engine` carried a `LongOptionExpiry`, and the
            // unit `"Venue"`.
            fn visit_str<E: serde::de::Error>(self, name: &str) -> Result<Self::Value, E> {
                match name {
                    "Engine" => Ok(ExpiryHandling::Engine(LongOptionExpiry::Exercise)),
                    "Venue" => Ok(ExpiryHandling::Venue),
                    _ => Err(E::unknown_variant(name, VARIANTS)),
                }
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let Some(name) = map.next_key::<String>()? else {
                    return Err(serde::de::Error::invalid_length(0, &self));
                };
                let handling = match name.as_str() {
                    "Engine" => ExpiryHandling::Engine(map.next_value()?),
                    "Venue" => {
                        map.next_value::<()>()?;
                        ExpiryHandling::Venue
                    }
                    _ => return Err(serde::de::Error::unknown_variant(&name, VARIANTS)),
                };
                if map.next_key::<IgnoredAny>()?.is_some() {
                    return Err(serde::de::Error::invalid_length(2, &self));
                }
                Ok(handling)
            }
        }

        // Only a self-describing format can say whether it holds a bare name or a variant with
        // its value. A binary format reads the derived form, which is all it was ever written in
        // since `Engine` carried a `LongOptionExpiry`.
        if deserializer.is_human_readable() {
            deserializer.deserialize_any(ExpiryHandlingVisitor)
        } else {
            ExpiryHandlingVariant::deserialize(deserializer).map(Self::from)
        }
    }
}

/// A reduce-only order's fill the engine cut so it would not grow or flip the position it
/// reduces, or applied none of, because the position was flat or on the fill's side: by mistake,
/// or, when [`Self::trades_free_base`], to trade free base as the order was sized to. See the
/// reduce-only fills section of [`InstrumentState::update_from_trade`].
///
/// A handler that treats a cut as a fault checks [`Self::trades_free_base`] first.
///
/// Carried by [`EngineOutput::ReduceOnlyCapped`](crate::engine::EngineOutput::ReduceOnlyCapped).
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct ReduceOnlyCapped<InstrumentKey = InstrumentIndex> {
    /// The instrument the fill is on.
    pub instrument: InstrumentKey,
    /// The fill, as the venue identified it.
    pub trade_id: TradeId,
    /// The venue's id of the fill's order.
    pub order_id: OrderId,
    /// The client order id the engine matched the fill's order by, when it matched one. A replica
    /// told the fill is reduce-only, rather than finding its order, may have none.
    pub client_order_id: Option<ClientOrderId>,
    /// The position the fill was routed to.
    pub position_id: PositionId,
    /// The position before the fill, signed: positive for a long, negative for a short, zero for
    /// none.
    pub held: Decimal,
    /// The part of the fill's move no position took, signed as a move is: positive for a buy.
    /// See [`HoldingMove::excess`](rustrade_execution::trade::HoldingMove::excess).
    pub excess: Decimal,
    /// The excess valued at the fill's price, in quote. Reported, not charged to PnL.
    pub excess_value: Decimal,
    /// The quote equivalent of the excess's share of the fill's fees, charged to the tear sheet's
    /// [`fees_unattributed`](crate::statistic::summary::instrument::TearSheet::fees_unattributed).
    pub fees_unattributed: Decimal,
    /// What the fill's order was sent as: never [`ReduceOnly::No`].
    ///
    /// `#[serde(default)]` so outputs serialised before this field existed still load, as
    /// [`ReduceOnly::Position`], the only reduce-only value there was.
    #[serde(default = "reduce_only_position")]
    pub reduce_only: ReduceOnly,
    /// Whether the excess is free base the order was sized to trade: an order sent
    /// [`ReduceOnly::PositionAndFreeBase`] on a spot instrument, whose fill moved against the
    /// position or found it flat. A fill that only grows the position trades none. Logged at INFO
    /// and counted on [`TearSheet::fills_free_base_traded`] if so, and otherwise at WARN and on
    /// [`TearSheet::fills_reduce_only_capped`].
    ///
    /// It follows from [`Self::reduce_only`], the instrument's kind, and the signs of
    /// [`Self::held`] and [`Self::excess`], and is carried because a consumer of the output has
    /// no instrument to read the kind from.
    ///
    /// `#[serde(default)]` so outputs serialised before this field existed still load, as
    /// `false`.
    ///
    /// [`TearSheet::fills_free_base_traded`]:
    ///     crate::statistic::summary::instrument::TearSheet::fills_free_base_traded
    /// [`TearSheet::fills_reduce_only_capped`]:
    ///     crate::statistic::summary::instrument::TearSheet::fills_reduce_only_capped
    #[serde(default)]
    pub trades_free_base: bool,
}

/// A fill as the engine booked it: the trade its position took, and that position's size before and
/// after it.
///
/// The trade a venue reports ([`AccountEventKind::Trade`]) and the one booked can differ, and
/// PnL follows the one booked. [`Self::trade`] is the reported fill, changed as follows, where each
/// applies:
/// - the instrument's own [`FeeModelConfig`] fee, if it has one, is added to the venue's. It is a
///   quote amount, so where the venue charged another asset, [`AssetFees::fees`] mixes the two;
/// - a fee in a third asset has its quote equivalent, if the engine could value it (see
///   [`FeeConversion`]);
/// - the quantity of a spot fill charged in the base asset is net of that fee, and lands the
///   position on the instrument's quantity step. A fee larger than a buy turns it into a sell;
/// - a reduce-only fill is cut so it neither grows nor flips the position, and keeps the share of
///   the fees that the quantity booked is of the whole. The rest of them is on
///   [`ReduceOnlyCapped::fees_unattributed`];
/// - in [`OmsMode::Hedging`], a venue settlement that matches no order and is larger than the
///   position it reduces is cut to that position, its fees in proportion.
///
/// See [`InstrumentState::update_from_trade`] for each. The IDs, the times and the price are the
/// venue's. The fee PnL charges is [`AssetFees::fees_quote`], and a fee with none is not charged.
/// The quantity is never negative.
///
/// One per fill booked, on the event that booked it, which is not always the event that reported
/// it: in [`OmsMode::Hedging`] a fill that arrives before its order is acknowledged waits for the
/// report that names the order. [`Trade::time_exchange`] is when it happened. An expiry the engine
/// settles itself books a fill of its own making for each position
/// ([`TradeOrigin::Expiry`]).
///
/// Not every change of a position is a fill: a split changes its size and entry price and books
/// none, not even when it leaves nothing of the position and so closes it.
///
/// Not every fill reported is booked:
/// - In [`OmsMode::Hedging`], a venue settlement that matches no order and fits no position, or the
///   part of one larger than its position, is counted on
///   [`TearSheet::fills_unallocated`](crate::statistic::summary::instrument::TearSheet::fills_unallocated).
/// - In [`OmsMode::Hedging`], a fill still waiting for the report that names its order is counted
///   nowhere yet. It is booked once a report names its order, or once no answer still to come can,
///   unless it, or another fill on its venue order id, names a working order with a `PositionId`.
///   One still waiting when its instrument expires is counted on
///   [`TearSheet::fills_unallocated`](crate::statistic::summary::instrument::TearSheet::fills_unallocated).
///
/// Carried by [`EngineOutput::FillBooked`](crate::engine::EngineOutput::FillBooked).
///
/// [`AccountEventKind::Trade`]: rustrade_execution::AccountEventKind::Trade
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct FillBooked<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// The fill as booked. Its quantity is zero when nothing was left to move a position: after a
    /// reduce-only cut, a base-asset fee as large as a buy, or rounding to the quantity step.
    pub trade: Trade<AssetKey, InstrumentKey>,
    /// The position the fill was booked to.
    pub position_id: PositionId,
    /// The position before the fill, signed: positive for a long, negative for a short, zero for
    /// none.
    pub quantity_before: Decimal,
    /// The position after the fill, signed as [`Self::quantity_before`] is. Of the opposite sign
    /// when the fill flipped the position: it closed the old one and opened a new one.
    pub quantity_after: Decimal,
}

/// [`ReduceOnly::Position`], for a [`ReduceOnlyCapped`] serialised before it named what its order
/// was sent as.
fn reduce_only_position() -> ReduceOnly {
    ReduceOnly::Position
}

/// Whether no report has yet named the venue order id of an order in `state`: its open is
/// unanswered, or the engine cancelled it before that answer. A fill parked meanwhile may be its,
/// and the next answer naming the id replays it.
///
/// These are the states with no working order reported, so this asks
/// [`ActiveOrderState::open_meta`], whose exhaustive match places any new state.
fn awaits_venue_id(state: &ActiveOrderState) -> bool {
    state.open_meta().is_none()
}

/// Whether an answer still to come may name a new venue order id for an order in `state`: its
/// open's, its amend's, or that of a cancel sent before the open's. A fill parked meanwhile may be
/// its.
///
/// Not an order the venue accepted without assigning an id
/// ([`VenueOrderId::ClientAssigned`]), being cancelled or not. Only a report can name its id, and
/// it may rest for days first, so waiting for one would keep an external order's fill unbooked and
/// uncounted as long. A fill naming its client order id needs no wait.
fn may_claim_fill(state: &ActiveOrderState) -> bool {
    awaits_venue_id(state) || is_amending(state)
}

/// Whether an amend of an order in `state` is unanswered, so that the venue may already know the
/// order under a new venue order id.
///
/// That includes an order cancelled behind its unanswered amend.
fn is_amending(state: &ActiveOrderState) -> bool {
    match state {
        ActiveOrderState::AmendInFlight(_) => true,
        ActiveOrderState::CancelInFlight(cancel) => cancel.amend.is_some(),
        ActiveOrderState::OpenInFlight(_) | ActiveOrderState::Open(_) => false,
    }
}

/// What applying one account event did to an instrument: to its positions, through the fills it
/// applied, and to its orders; or, for a cash flow, where the flow went and what it did to carry.
///
/// Returned by [`InstrumentState::update_from_trade`] for one fill, by
/// [`InstrumentState::update_from_order_snapshot`] for the fills it replays and what the snapshot
/// did to its order, by [`InstrumentState::update_from_account_snapshot`] for the same of every
/// order it lists, and by [`InstrumentState::update_from_cancel_response`] and
/// [`InstrumentState::update_from_amend_response`] for the fills they replay.
/// [`EngineState::update_from_account`](crate::engine::state::EngineState::update_from_account)
/// returns one for every account event, and sets [`cash_flow`](Self::cash_flow) for a cash flow.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct AccountEventApplied<
    AssetKey,
    InstrumentKey = InstrumentIndex,
    ExchangeKey = ExchangeIndex,
> {
    /// The position a fill closed, if any. Of fills replayed together, only the last one's: see
    /// [`InstrumentState::update_from_order_snapshot`].
    pub exited: Option<PositionExited<AssetKey, InstrumentKey>>,
    /// Each reduce-only fill the engine cut or applied none of, in the order applied.
    pub capped: Vec<ReduceOnlyCapped<InstrumentKey>>,
    /// How the engine valued the fee of a fill charged in a third asset, when the event was such a
    /// fill. Set only by [`EngineState::update_from_account`](crate::engine::state::EngineState::update_from_account),
    /// which does the valuing, never by this type's own methods.
    pub fee_conversion: Option<FeeConversion<AssetKey, InstrumentKey>>,
    /// What the event's order report did to its order: the replace it followed, the terms it
    /// changed, or stated and the engine did not adopt, and the order adopted or refused when it
    /// was untracked. See [`OrderManager::update_from_order_snapshot`].
    ///
    /// `#[serde(default)]` so outputs serialised before this field existed still load.
    #[serde(default = "OrderReportsApplied::default")]
    pub orders: OrderReportsApplied<ExchangeKey, InstrumentKey>,
    /// Where a cash flow went, when the event was one: to an instrument, with what applying it to
    /// carry did, or to the account as a whole. `None` for every other event. Set only by
    /// [`EngineState::update_from_account`](crate::engine::state::EngineState::update_from_account)
    /// and [`EngineState::replay_account`](crate::engine::state::EngineState::replay_account),
    /// which `update_from_account` calls, never by this type's own methods.
    ///
    /// `#[serde(default)]` so outputs serialised before this field existed still load. Named
    /// `Option::default`, as `orders` names its default, so serde adds no `InstrumentKey: Default`
    /// bound.
    #[serde(default = "Option::default")]
    pub cash_flow: Option<CashFlowRouted<InstrumentKey>>,
    /// Each fill the engine booked, in the order booked: see [`FillBooked`].
    ///
    /// `#[serde(default)]` so outputs serialised before this field existed still load, and last so
    /// that formats that store fields by position, but record how many, load them too. Named
    /// `Vec::new`, as `orders` names its default, so serde adds no `Default` bound.
    #[serde(default = "Vec::new")]
    pub fills: Vec<FillBooked<AssetKey, InstrumentKey>>,
}

/// Where the engine routed a [`CashFlow`] account event, and, for one routed to an instrument,
/// what applying it to that instrument's carry did.
///
/// Set in [`AccountEventApplied::cash_flow`] by
/// [`EngineState::update_from_account`](crate::engine::state::EngineState::update_from_account)
/// and [`EngineState::replay_account`](crate::engine::state::EngineState::replay_account),
/// and carried by the engine's audit as
/// [`EngineOutput::CashFlowRouted`](crate::engine::EngineOutput::CashFlowRouted), one per cash
/// flow, whatever happened to it. It names neither the flow nor its exchange: the account event it
/// answers carries both.
///
/// `#[non_exhaustive]` so a future destination can be added without breaking downstream
/// exhaustive matches.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum CashFlowRouted<InstrumentKey = InstrumentIndex> {
    /// The flow named an instrument, or the strategy attributed it to one, and it went to that
    /// instrument's carry. `carry` says whether it was applied, and if not, why not: see
    /// [`InstrumentState::update_from_cash_flow`].
    Instrument {
        /// The instrument the flow went to.
        instrument: InstrumentKey,
        /// What applying the flow to the instrument's open position's carry did.
        carry: CarryUpdate,
    },
    /// The flow named no instrument and was attributed to none, so it stayed on the account and
    /// was applied to no position.
    ///
    /// A flow the [`Engine`](crate::engine::Engine) was driven past without
    /// [`Engine::attribute_cash_flow`](crate::engine::Engine::attribute_cash_flow) lands here,
    /// even when the strategy would have attributed it.
    Account,
}

impl<AssetKey, InstrumentKey, ExchangeKey> Default
    for AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
{
    fn default() -> Self {
        Self {
            exited: None,
            fills: Vec::new(),
            capped: Vec::new(),
            fee_conversion: None,
            orders: OrderReportsApplied::default(),
            cash_flow: None,
        }
    }
}

impl<AssetKey, InstrumentKey, ExchangeKey>
    AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
{
    /// `true` if no fill was booked, closed a position or was capped, no third-asset fee was
    /// valued, no order's terms were changed or left diverged, no untracked order was adopted or
    /// refused, and the event was not a cash flow.
    pub fn is_empty(&self) -> bool {
        self.exited.is_none()
            && self.fills.is_empty()
            && self.capped.is_empty()
            && self.fee_conversion.is_none()
            && self.orders.is_empty()
            && self.cash_flow.is_none()
    }

    /// Nothing applied but `orders`.
    pub(crate) fn with_orders(orders: OrderReportsApplied<ExchangeKey, InstrumentKey>) -> Self {
        Self {
            orders,
            ..Self::default()
        }
    }

    /// Append what `other` applied, after what this holds: one more fill of a batch applied
    /// together, or one more instrument of an account snapshot.
    ///
    /// Known limitation: only the last [`PositionExited`] is kept. When several fills each close a
    /// position, the earlier exits are applied to the tear sheet but not returned, and a warning
    /// says so. Every fill is in [`Self::fills`].
    pub(crate) fn extend(&mut self, other: Self)
    where
        InstrumentKey: Debug,
    {
        let Self {
            exited,
            fills,
            capped,
            fee_conversion,
            orders,
            cash_flow,
        } = other;

        self.keep_last_exit(exited);
        self.fills.extend(fills);
        self.capped.extend(capped);
        self.orders.extend(orders);
        self.fee_conversion = fee_conversion.or(self.fee_conversion.take());
        self.cash_flow = cash_flow.or(self.cash_flow.take());
    }

    /// Append what one fill did, after what this holds.
    fn push_fill(
        &mut self,
        fill: FillBooked<AssetKey, InstrumentKey>,
        capped: Option<ReduceOnlyCapped<InstrumentKey>>,
        exited: Option<PositionExited<AssetKey, InstrumentKey>>,
    ) where
        InstrumentKey: Debug,
    {
        self.keep_last_exit(exited);
        // Nearly every event books one fill, so room for that one and no more.
        self.fills.reserve_exact(1);
        self.fills.push(fill);
        self.capped.extend(capped);
    }

    /// Hold `exited`, if there is one, in place of any earlier exit, warning that it is dropped.
    fn keep_last_exit(&mut self, exited: Option<PositionExited<AssetKey, InstrumentKey>>)
    where
        InstrumentKey: Debug,
    {
        if let Some(exited) = exited
            && let Some(dropped) = self.exited.replace(exited)
        {
            warn!(
                instrument = ?dropped.instrument,
                position_id = %dropped.position_id,
                time_exit = %dropped.time_exit,
                "fills applied together: dropping an earlier PositionExited — only the final \
                 exit event will be returned to the caller"
            );
        }
    }
}

/// Represents the current state of an instrument, including its [`Position`](super::position::Position), [`Orders`], and
/// user provided instrument data.
///
/// This aggregates all the state and data for a single instrument, providing a comprehensive
/// view of the instrument.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct InstrumentState<
    InstrumentData,
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> {
    /// Unique `InstrumentKey` identifier for the instrument this state is associated with.
    pub key: InstrumentKey,

    /// Complete instrument definition.
    pub instrument: Instrument<ExchangeKey, AssetKey>,

    /// TearSheet generator for summarising the trading performance associated with an Instrument.
    pub tear_sheet: TearSheetGenerator,

    /// Current `PositionManager`.
    pub position: PositionManager<AssetKey, InstrumentKey>,

    /// Active orders and associated order management.
    pub orders: Orders<ExchangeKey, InstrumentKey>,

    /// User provided instrument level data state. This can include market data, strategy data,
    /// risk data, option pricing data, or any other instrument-specific information.
    pub data: InstrumentData,

    /// Commission model applied to each fill before it reaches the `PositionManager`.
    ///
    /// The computed fee is added to `Trade.fees.fees` on a cloned trade so that
    /// `Position` PnL calculations include exchange commissions. Defaults to
    /// [`FeeModelConfig::Zero`] (no commission). Override with
    /// [`FeeModelConfig::PerContract`] for options brokers that charge per-contract.
    ///
    /// Each fill is priced as taker, since a `Trade` does not say which side of the book it was
    /// on. What its order had filled before it is read from
    /// [`Trade::order_filled_quantity`](rustrade_execution::trade::Trade::order_filled_quantity);
    /// a fill that does not report it is priced as its order's first, so a fee charged once per
    /// order (see [`FeeModelConfig::Composite`]) is charged on each such fill. Its order's whole
    /// quantity, for a fee charged only from an order size, is read from the order this state
    /// tracks; a fill of an order it does not track, or no longer tracks because the order's
    /// terminal update arrived first, is charged such a fee. Each fill is priced at its
    /// [`time_exchange`](rustrade_execution::trade::Trade::time_exchange), which selects the
    /// schedule in effect under [`FeeModelConfig::Dated`].
    ///
    /// Only enable [`FeeModelConfig::PerContract`] when the `ExecutionClient` reports
    /// `Trade.fees.fees = 0` (i.e., commission is not already embedded in fill reports).
    /// If the client already includes commission and `PerContract` is also active,
    /// fees will be double-counted.
    #[serde(default)]
    pub fee_model: FeeModelConfig,

    /// Who settles this instrument's positions at expiry. See [`ExpiryHandling`]. Defaults to
    /// [`ExpiryHandling::Engine`] with [`LongOptionExpiry::Exercise`].
    #[serde(default)]
    pub expiry_handling: ExpiryHandling,

    /// Set to `true` once a `ContractExpiry` event has been fully processed for this instrument.
    ///
    /// Subsequent `ContractExpiry` events are ignored (idempotent). Callers should treat
    /// an instrument with this flag set as settled and remove it from their active instrument
    /// set when appropriate.
    #[serde(default)]
    pub expiration_processed: bool,

    /// Set of corporate-action `id`s already applied to this instrument (idempotency key).
    ///
    /// A `CorporateAction` event carries a caller-assigned unique `id`; the handler records it
    /// here once applied and skips (with a warning) any `id` already present. Scope is
    /// per-instrument — naturally bounded by the number of corporate actions an instrument sees,
    /// so no global store / LRU is required.
    ///
    /// # Recorded on every instrument the action mutated, not only its target
    /// A stock split names one target instrument but also adjusts the strike of every registered
    /// option on that underlying, so the `id` is recorded on the target **and** on each option it
    /// adjusted. Each option's set is consulted independently before adjusting it, which is what
    /// makes a second trigger for the same `id` a no-op on the chain rather than a second strike
    /// division. Two consequences worth knowing:
    /// - an option carrying an `id` is evidence *that option* was adjusted — not that it was the
    ///   action's target;
    /// - a (nonsensical) action re-using that `id` and targeting the option directly is reported as
    ///   an idempotent skip rather than an unsupported instrument kind, because the option genuinely
    ///   did process that action.
    ///
    /// Revisit for future multi-instrument actions (e.g. spin-offs), which may need to record
    /// participation more richly than a flat `id` set.
    ///
    /// Rejected actions (unsupported instrument/action kind, ambiguous target, failed
    /// pre-validation) are deliberately **not** recorded, so they remain retryable once the
    /// blocking condition is resolved.
    ///
    /// A hash set (insertion order is never read — only `contains`/`insert`), consistent with the
    /// sibling `FnvHashMap` routing fields below.
    ///
    /// # Schema migration
    ///
    /// `#[serde(default)]` lets snapshots taken before this field existed deserialize with an empty
    /// set. Consequence: a consumer that snapshots an `InstrumentState` **after** applying a
    /// corporate action, then reloads it and re-injects the **same** action `id`, finds the set
    /// empty and applies the action again. Idempotency holds within a live session; deduping replay
    /// across a pre-field snapshot is the consumer's responsibility (e.g. pre-populate this set
    /// with already-applied ids on upgrade).
    ///
    /// What applies again depends on which record is missing, because each record guards only its
    /// own instrument. The **target's** set is the only guard on the equity leg: with it missing,
    /// every position on the target is split again (quantity multiplied and basis divided a second
    /// time). For a standard split, which adjusts the options in place, an **option** that still
    /// carries the `id` is skipped and reported with
    /// `EngineOutput::CorporateActionAlreadyProcessed`, so the equity and its option chain can
    /// then disagree about whether the action was applied.
    /// A non-standard split records nothing on the options, and signals the identity change again
    /// for every option that still holds a position. Restore or pre-populate the target's record;
    /// an option's record does not stand in for it.
    #[serde(default)]
    pub corporate_actions_processed: FnvHashSet<SmolStr>,

    /// The last split applied to this instrument, kept for it to be undone, or `None` if there was
    /// none, or it has been undone. See
    /// [`EngineEvent::CorporateAction`](crate::EngineEvent::CorporateAction)'s
    /// `# Correcting a split`.
    ///
    /// `None` too in a state restored from a snapshot taken before this field existed, so a split
    /// applied before that cannot be undone, though it is still not applied twice.
    ///
    /// Boxed, as most instruments never split.
    // Named, as a bare `default` would require `InstrumentData: Default` to deserialise this
    // struct.
    #[serde(default = "Option::default")]
    pub last_split: Option<Box<LastSplit<InstrumentData>>>,

    /// Maps `ClientOrderId` → `PositionId` for hedging-mode fill routing.
    ///
    /// Populated by `InFlightRequestRecorder::record_in_flight_open` when an order carrying
    /// a [`RequestOpen::position_id`](rustrade_execution::order::request::RequestOpen::position_id)
    /// is submitted. Used by [`Self::update_from_trade`] to resolve the correct position slot
    /// for a fill in `OmsMode::Hedging`.
    #[serde(default)]
    pub position_ids: FnvHashMap<ClientOrderId, PositionId>,

    /// Pending fills that arrived before the order ack (`OpenInFlight` state, or `CancelInFlight`
    /// for an order cancelled before its ack) in `OmsMode::Hedging`. Keyed by exchange `OrderId`
    /// (filled when ack arrives). A fill naming the client order id of such an order is routed by
    /// it instead, and never parked (see the routing by client order id section of
    /// [`Self::update_from_trade`]).
    ///
    /// # Fill-before-ack race
    ///
    /// In a REST-submit + WebSocket-fill architecture (e.g., Alpaca), the WebSocket fill
    /// notification for a fast-filling market order can arrive before the REST ack response
    /// that contains the exchange `OrderId`. Without queuing, the first fill would open a
    /// spurious position under the raw exchange `OrderId` instead of the strategy's chosen
    /// `PositionId`, splitting PnL permanently across two position slots.
    ///
    /// When a fill arrives and no order reported working matches the exchange `OrderId`, but at
    /// least one order awaits its exchange `OrderId` (its open unanswered, or cancelled before that
    /// answer), the fill is buffered here. When a report names an exchange `OrderId` not yet
    /// indexed to its order -- the order's ack, reporting it `Open`, fully filled, cancelled or
    /// expired; a later report of an order the venue accepted without one; or one moving the order
    /// to a new `OrderId` (a replace followed, or an order adopted) -- or the answer to an amend,
    /// or to a cancel sent before the ack, names it, fills with that `OrderId` are replayed in
    /// order through the normal routing path.
    ///
    /// A fill none of these name is booked once no answer still to come can name it, unless it
    /// names a tracked order itself (see the unroutable fills section of
    /// [`Self::update_from_trade`]).
    ///
    /// In `OmsMode::Netting` this field is always empty (netting positions use a fixed key;
    /// fill-before-ack does not cause split slots).
    #[serde(default = "Vec::new")]
    pub pending_fills: Vec<Trade<AssetKey, InstrumentKey>>,

    /// Reverse index: exchange `OrderId` → `ClientOrderId` for O(1) fill routing in
    /// `OmsMode::Hedging`.
    ///
    /// Populated when a report names an order's exchange `OrderId` not yet indexed to it (see
    /// [`Self::pending_fills`]), by an amend or cancel answer naming one, and by a fill routed by
    /// its client order id. Cleaned up by
    /// `cleanup_routing_tables` when orders leave `self.orders`.
    ///
    /// Without this index, `update_from_trade` must scan all active orders on every fill
    /// to find the order whose exchange `OrderId` matches `trade.order_id` — O(active orders)
    /// per fill. This index reduces that to two O(1) hash-map lookups.
    #[serde(default = "FnvHashMap::default")]
    pub exchange_id_to_cid: FnvHashMap<OrderId, ClientOrderId>,

    /// Fill routing for orders that have already left [`Self::orders`], so a fill arriving *after*
    /// its order's terminal snapshot still reaches the `PositionId` the strategy chose.
    ///
    /// # Why this is separate from the live maps
    ///
    /// [`Self::position_ids`] and [`Self::exchange_id_to_cid`] are keyed by orders still tracked in
    /// [`Self::orders`], and `cleanup_routing_tables` prunes them to exactly that set. Retiring an
    /// order therefore destroys the routing a late fill for it needs, so the prune keeps it here.
    /// An order whose exchange `OrderId` the report retiring it is the first to name, such as one
    /// filled on its ack, has no entry to keep at that moment: `update_from_order_snapshot` then
    /// indexes it in the live maps, and the next prune moves it here.
    ///
    /// # Population
    ///
    /// By demotion, not by a second write path: `cleanup_routing_tables` joins each
    /// `exchange_id_to_cid` entry it is about to drop against `position_ids`, and moves the
    /// successful joins here. A join that fails contributes nothing here (its id goes to
    /// [`Self::retired_without_position`]), which is what keeps the
    /// corporate-action case out — that path prunes `position_ids` **by value** while leaving the
    /// order and its `exchange_id_to_cid` entry in place, so the join has no `PositionId` to find
    /// and the resting order's fills keep falling through to the fallback, as they must.
    ///
    /// Only populated under [`OmsMode::Hedging`], where a fill
    /// has more than one position slot it could belong to. Always empty under `Netting`.
    ///
    /// # Lookup order and precedence
    ///
    /// [`Self::update_from_trade`] consults this map only once both live lookups have missed, so a
    /// live order always wins over a retired one — relevant because exchange `OrderId` uniqueness
    /// is a venue guarantee this library does not enforce. It is consulted **before** the
    /// `OpenInFlight` check that buffers a fill into [`Self::pending_fills`], because a fill for an
    /// order that has already retired can never be released by a later ack.
    ///
    /// # Bound
    ///
    /// Insertion-ordered and capped at [`MAX_RETIRED_ROUTING`]; inserting at capacity evicts the
    /// oldest entry. Insertion order is retirement order, which is the order in which entries stop
    /// being worth keeping. There is deliberately no time-based reap: a fill belongs to its order's
    /// position however late it arrives, so retaining an entry on a quiet instrument costs only
    /// memory, and memory is what the cap already bounds.
    ///
    /// # Schema migration
    ///
    /// `#[serde(default)]` lets snapshots taken before this field existed deserialize with an empty
    /// map. A fill for an order retired before such a snapshot then routes by the fallback, exactly
    /// as it did before this field existed.
    #[serde(default = "FnvIndexMap::default")]
    pub retired_routing: FnvIndexMap<OrderId, PositionId>,

    /// Fill routing, by client order id, for orders that left [`Self::orders`] with no venue order
    /// id ever indexed to them, so a fill naming the order's client order id
    /// ([`Trade::client_order_id`]) still reaches the `PositionId` the strategy chose.
    ///
    /// Such an order has nothing for [`Self::retired_routing`] to key: one the venue accepted
    /// without assigning an id ([`VenueOrderId::ClientAssigned`]) and that ended before any report
    /// named one, or one whose cancel, sent before its open was answered, was answered by an error
    /// proving it ended. Its fills carry the venue's id, which no lookup by venue id finds.
    ///
    /// # Population
    ///
    /// By `cleanup_routing_tables`, like [`Self::retired_routing`]: an order leaving
    /// [`Self::orders`] with a `PositionId` and no venue order id indexed to it keeps its
    /// `PositionId` here. An order whose venue order id is indexed is kept in
    /// [`Self::retired_routing`] instead, so an order that ever had its venue order id indexed
    /// costs nothing here. A fill routed by this map indexes its venue order id in
    /// [`Self::retired_routing`], so a later fill naming only that id routes too.
    ///
    /// Only populated under [`OmsMode::Hedging`].
    ///
    /// # Lookup order
    ///
    /// Consulted by [`Self::update_from_trade`] last, after every lookup by venue order id and
    /// after a tracked order of the same client order id. See the routing by client order id
    /// section there.
    ///
    /// # Bound
    ///
    /// Insertion-ordered and capped at [`MAX_RETIRED_ROUTING`], oldest evicted first, as
    /// [`Self::retired_routing`].
    ///
    /// `#[serde(default)]` lets snapshots taken before this field existed deserialize with an
    /// empty map.
    #[serde(default = "FnvIndexMap::default")]
    pub retired_client_routing: FnvIndexMap<ClientOrderId, PositionId>,

    /// The venue order ids of orders that left [`Self::orders`] with no `PositionId`, so a fill
    /// arriving after its order ended is known to be one of these orders'.
    ///
    /// Such a fill has no position of the strategy's to join. It is booked as it arrives, under its
    /// raw `OrderId`, and counted on
    /// [`TearSheet::fills_routed_by_fallback`](crate::statistic::summary::instrument::TearSheet::fills_routed_by_fallback),
    /// as a fill of the order was while it worked. Not known, it would be taken for a fill of
    /// another order that awaits its venue order id, and held in [`Self::pending_fills`].
    ///
    /// Populated by `cleanup_routing_tables` with the ids it cannot keep in
    /// [`Self::retired_routing`]: those of an order sent without a `PositionId`, adopted from a
    /// venue's report, or whose `PositionId` a corporate action dropped. Consulted after
    /// [`Self::retired_routing`], and bounded like it by [`MAX_RETIRED_ROUTING`], oldest evicted
    /// first. Only populated under [`OmsMode::Hedging`].
    ///
    /// `#[serde(default)]` lets snapshots taken before this field existed deserialize with an
    /// empty set, in a self-describing format such as JSON.
    #[serde(default = "FnvIndexSet::default")]
    pub retired_without_position: FnvIndexSet<OrderId>,

    /// Which of the orders sent were sent with
    /// [`RequestOpen::reduce_only`](rustrade_execution::order::request::RequestOpen::reduce_only)
    /// set, whose fills [`Self::update_from_trade`] never lets grow or flip a position.
    ///
    /// Recorded by `InFlightRequestRecorder::record_in_flight_open`, since neither an [`Order`]
    /// nor a venue's report of one carries the flag. `cleanup_routing_tables` retires an order
    /// that leaves [`Self::orders`], and the book keeps the last
    /// [`ReduceOnlyBook::RETIRED_CAPACITY`] retired reduce-only orders, oldest evicted first, so
    /// a fill arriving after its order's terminal snapshot is still cut, whether it names its
    /// client order id or only the venue's. A late fill of an order evicted from it is applied in
    /// full. An order this state did not send, such as one restored from a venue snapshot after a
    /// restart, is never in it.
    ///
    /// Kept under both OMS modes, unlike [`Self::retired_routing`]: a netting position can be
    /// flipped too. A new order sent under a client order id in it replaces what an earlier order
    /// left, so the flag of an earlier order does not outlive its id's reuse.
    #[serde(default)]
    pub reduce_only: ReduceOnlyBook,

    /// The orders that were `Open` when this instrument's account stream last began to
    /// resynchronise, each with the venue order it was: the only orders the next account snapshot
    /// may retire by leaving them out.
    ///
    /// Recorded by [`Self::begin_account_resync`] and consumed by
    /// [`Self::update_from_account_snapshot`]. Empty until the first resync, so the snapshot that
    /// starts a run retires nothing. A snapshot that does not cover this instrument never reaches
    /// it, so the record then waits for the next resync, which replaces it. That is safe: every
    /// order in it was accepted before any later re-read of the venue.
    ///
    /// The venue order is kept so that a client id reused for a new order before the snapshot
    /// arrives does not retire the new order in the old one's place. Only a venue identifier can
    /// prove the tracked order is the one recorded, so an order the venue never named
    /// ([`VenueOrderId::ClientAssigned`]) is never retired this way.
    ///
    /// # Why only these
    ///
    /// A snapshot is read from the venue while order requests are still being answered, so an
    /// order the venue accepts just after the read can have its `Open` response reach the engine
    /// before the snapshot does. That order is live, yet the snapshot cannot list it. An order
    /// that was already `Open` when the resync began was accepted before the read began, so a
    /// complete snapshot that leaves it out is evidence that it is gone. The comparison needs no
    /// clock, only the order in which the engine received events.
    ///
    /// That rests on the account stream delivering its reconnect notice before it starts
    /// re-reading the venue, which `ExecutionManager` does. A consumer feeding the engine account
    /// events some other way must do the same.
    #[serde(default)]
    pub orders_open_at_resync: FnvHashMap<ClientOrderId, VenueOrderId>,
}

impl<InstrumentData, ExchangeKey, AssetKey, InstrumentKey>
    InstrumentState<InstrumentData, ExchangeKey, AssetKey, InstrumentKey>
{
    /// `true` if this is an **option** written on the underlying `(base, quote)` traded on
    /// `exchange` — held or not. A standard (whole-number forward) split must divide the strike of
    /// **every** such registered option, not only those currently holding a position: the
    /// instrument set is fixed at construction, so an option that is unheld at split time can still
    /// have a position opened later and then settle at expiry against its strike. Leaving an unheld
    /// option on its pre-split strike would mis-settle that future position.
    ///
    /// Single-sources the option scan shared by the live engine handler
    /// (`process_corporate_action`) and the audit replica, so the predicate cannot drift between
    /// them. [`Self::is_affected_option_on_underlying`] layers the holds-a-position gate on top.
    pub(crate) fn is_option_on_underlying(
        &self,
        base: &AssetKey,
        quote: &AssetKey,
        exchange: &ExchangeKey,
    ) -> bool
    where
        AssetKey: SameAsset,
        ExchangeKey: PartialEq,
    {
        matches!(&self.instrument.kind, InstrumentKind::Option(_))
            && self.is_on_underlying(base, quote, exchange)
    }

    /// `true` if this instrument is itself **split-eligible** (the deliverable equity — see
    /// [`InstrumentKind::is_split_eligible`]) on the underlying `(base, quote)` traded on
    /// `exchange`.
    ///
    /// Used to establish that a corporate action's target is the **only** such instrument on that
    /// identity. It has to be, because the option chain is resolved by that identity alone: a
    /// second eligible instrument carrying it would be an equally valid trigger for adjusting the
    /// same options, with nothing in the state able to say which of the two the chain is written
    /// on. Shared by the live handler and the audit replica via
    /// [`SplitEligibleTarget::prepare_corporate_action_split`].
    pub(crate) fn is_split_eligible_on_underlying(
        &self,
        base: &AssetKey,
        quote: &AssetKey,
        exchange: &ExchangeKey,
    ) -> bool
    where
        AssetKey: SameAsset,
        ExchangeKey: PartialEq,
    {
        self.instrument.kind.is_split_eligible() && self.is_on_underlying(base, quote, exchange)
    }

    /// `true` if this instrument's underlying pair is `(base, quote)` **and** it trades on
    /// `exchange` — the identity match shared by the kind-specific predicates above, with no
    /// [`InstrumentKind`] constraint of its own.
    ///
    /// Both `base` AND `quote` are matched: [`Underlying`](rustrade_instrument::Underlying)
    /// is a full pair identity, so without the quote filter a BTC/USDT action would also reach
    /// BTC/USDC instruments.
    fn is_on_underlying(&self, base: &AssetKey, quote: &AssetKey, exchange: &ExchangeKey) -> bool
    where
        AssetKey: SameAsset,
        ExchangeKey: PartialEq,
    {
        self.instrument.underlying.base.is_same_asset(base)
            && self.instrument.underlying.quote.is_same_asset(quote)
            && self.instrument.exchange == *exchange
    }

    /// `true` if this is an **option** on the underlying `(base, quote)` traded on `exchange` that
    /// currently **holds at least one open position** — i.e. the options whose held positions a
    /// corporate action must event-adjust (per-position rescale + observables) or, on a
    /// non-standard split, flag for a wrapper-side identity change.
    ///
    /// This is [`Self::is_option_on_underlying`] plus the non-empty-position gate. The strike
    /// correction on a standard split uses the broader [`Self::is_option_on_underlying`] (it must
    /// also reach unheld options); this narrower predicate selects the options that carry a
    /// position event.
    pub(crate) fn is_affected_option_on_underlying(
        &self,
        base: &AssetKey,
        quote: &AssetKey,
        exchange: &ExchangeKey,
    ) -> bool
    where
        AssetKey: SameAsset,
        ExchangeKey: PartialEq,
    {
        self.is_option_on_underlying(base, quote, exchange) && !self.position.positions.is_empty()
    }

    /// Updates the instrument state using an account snapshot from the exchange.
    ///
    /// Each order the snapshot lists is applied as an order snapshot, using timestamps where
    /// relevant so the most recent order state wins. Returns what those reports did to the
    /// orders (the terms changed or left diverged, the untracked orders adopted or refused), and
    /// what the fills they replayed did, as [`Self::update_from_order_snapshot`] does for one
    /// report. When replayed fills close more than one position, only the last exit is returned.
    ///
    /// # Orders the snapshot leaves out
    ///
    /// When the snapshot declares its order list complete
    /// ([`InstrumentAccountSnapshot::orders_complete`]), an order it does not list is no longer
    /// open at the venue: it filled, was cancelled or expired while the account stream was down.
    /// Such an order is retired, with a `warn!` naming it, provided it is in
    /// [`Self::orders_open_at_resync`] and is still `Open` as the venue order recorded there
    /// ([`Orders::remove_open`]). An `Open` order that fails only the last test is kept with a
    /// `warn!` of its own, since it may be a new order or may be gone. Absence cannot say how the order ended,
    /// so its `filled_quantity` is not touched; fills reach the position through the fill path,
    /// and a late one still routes through [`Self::retired_routing`].
    ///
    /// Left alone whatever the snapshot says:
    /// - an order in flight (`OpenInFlight`, `CancelInFlight`): its request is still being
    ///   answered, and the answer settles it;
    /// - an order that became `Open` after the resync began, which the snapshot may predate;
    /// - every order, when the list is not declared complete.
    ///
    /// The resync record is consumed either way, so each resync gives one snapshot the chance to
    /// retire orders. (A snapshot that does not cover the instrument does not call this; see
    /// [`Self::orders_open_at_resync`].)
    ///
    /// Once every order listed is applied, fills still parked that no answer still to come can
    /// claim are booked, as for a cancel's answer (see [`Self::update_from_cancel_response`]).
    pub fn update_from_account_snapshot(
        &mut self,
        snapshot: &InstrumentAccountSnapshot<ExchangeKey, AssetKey, InstrumentKey>,
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        InstrumentKey: Debug + Clone + PartialEq,
        AssetKey: Debug + Clone + SameAsset,
    {
        self.replay_account_snapshot(snapshot, &[])
    }

    /// [`Self::update_from_account_snapshot`], with the fills in `reduce_only_fills` taken as sent
    /// as each says when it replays them. See [`Self::replay_trade`].
    pub(crate) fn replay_account_snapshot(
        &mut self,
        snapshot: &InstrumentAccountSnapshot<ExchangeKey, AssetKey, InstrumentKey>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        InstrumentKey: Debug + Clone + PartialEq,
        AssetKey: Debug + Clone + SameAsset,
    {
        let mut applied = AccountEventApplied::default();
        for report in &snapshot.orders {
            applied.extend(self.apply_order_report(Snapshot(report), reduce_only_fills));
        }

        let open_at_resync = std::mem::take(&mut self.orders_open_at_resync);
        if snapshot.orders_complete && !open_at_resync.is_empty() {
            let listed = snapshot
                .orders
                .iter()
                .map(|order| &order.order.key.cid)
                .collect::<FnvHashSet<_>>();

            for (cid, id) in open_at_resync
                .iter()
                .filter(|(cid, _)| !listed.contains(cid))
            {
                if let Some(order) = self.orders.remove_open(cid, id) {
                    warn!(
                        instrument = ?order.key.instrument,
                        strategy = %order.key.strategy,
                        %cid,
                        state = ?order.state,
                        "InstrumentState retiring an Open order that a complete account snapshot \
                         no longer lists - it filled, was cancelled or expired while the account \
                         stream was down"
                    );
                } else if let Some(order) = self
                    .orders
                    .get(cid)
                    .filter(|order| matches!(order.state, ActiveOrderState::Open(_)))
                {
                    // Kept, but possibly gone: say so rather than leave a stale order unremarked.
                    warn!(
                        instrument = ?order.key.instrument,
                        strategy = %order.key.strategy,
                        %cid,
                        recorded = %id,
                        state = ?order.state,
                        "InstrumentState keeping an Open order that a complete account snapshot \
                         does not list - its venue order id does not prove it is the order \
                         recorded when the account stream reconnected (a reused client id, or an \
                         order the venue never named)"
                    );
                }
            }
        }

        self.cleanup_routing_tables();
        // Once every report is applied: a later one may name the id a waiting fill is on.
        self.book_unclaimed_fills(&mut applied, reduce_only_fills);
        applied
    }

    /// Records the orders that are `Open` as the account stream begins to resynchronise, making
    /// them the ones the next complete account snapshot may retire by leaving them out.
    ///
    /// Call it when the account stream reports that it is reconnecting, before the snapshot that
    /// the reconnect produces is applied. [`EngineState::update_from_account_reconnecting`] does
    /// this for each instrument on the exchange. See [`Self::orders_open_at_resync`] for why only
    /// these orders.
    ///
    /// A second call before a snapshot replaces the record: every order `Open` at the later call
    /// was accepted before any re-read that follows it.
    ///
    /// [`EngineState::update_from_account_reconnecting`]: crate::engine::state::EngineState::update_from_account_reconnecting
    pub fn begin_account_resync(&mut self) {
        self.orders_open_at_resync = self
            .orders
            .iter()
            .filter_map(|(cid, order)| match &order.state {
                ActiveOrderState::Open(open) => Some((cid.clone(), open.id.clone())),
                _ => None,
            })
            .collect();
    }

    /// Drop stale entries from `position_ids` and `exchange_id_to_cid` whose
    /// `ClientOrderId` is no longer present in `self.orders`. Called after every
    /// mutation that may transition an order to a terminal state — prevents both
    /// maps from growing unboundedly across the lifetime of a long-running engine
    /// in Hedging mode.
    ///
    /// # Terminal-state late fills (Hedging mode)
    ///
    /// Routing-table lifetime is coupled to membership of `self.orders`, so retiring an order
    /// would drop the `exchange_id → CID → PositionId` chain that a fill arriving *after* its
    /// terminal snapshot needs. Rather than dropping it, this method **demotes** it into
    /// [`Self::retired_routing`], which is not keyed by `self.orders` and therefore survives
    /// later retirements. [`Self::update_from_trade`] consults it once both live lookups miss.
    ///
    /// Only a chain that resolves end to end is demoted, and that is what keeps the
    /// corporate-action case out. That path prunes `position_ids` **by value** while leaving the
    /// order and its `exchange_id_to_cid` entry in place, so the join finds no `PositionId` and
    /// keeps no route — deliberately, because routing a late fill there would reopen a position a
    /// reverse split floored to zero. The venue `OrderId` alone is kept, in
    /// [`Self::retired_without_position`], as for any order retiring with no `PositionId`.
    ///
    /// [`Self::update_from_order_snapshot`] writes *live* entries for an order it has just retired
    /// only when the retiring report is the first to name the order's venue `OrderId`, as for an
    /// order that fills fully on its ack. Such an order has no `exchange_id_to_cid` entry at the
    /// moment this method runs -- it is written afterwards -- so there is nothing here to demote,
    /// and those entries are what the *next* retirement's demotion finds. An order whose id was
    /// already indexed is demoted here, and the report re-indexes nothing.
    ///
    /// The window is bounded at [`MAX_RETIRED_ROUTING`] venue order ids per instrument (one per id
    /// a retired order held), oldest evicted first. A fill for an order retired beyond that bound still opens a position under
    /// the raw `OrderId`.
    ///
    /// An order leaving with a `PositionId` but no venue `OrderId` indexed to it keeps its routing
    /// by client order id instead, in [`Self::retired_client_routing`].
    ///
    /// Additional mitigation: `AlpacaClient`'s dedup LRU cache filters fills whose
    /// `{order_id}:{filled_qty}` key was already processed, covering the most
    /// common duplicate-fill scenario.
    fn cleanup_routing_tables(&mut self) {
        self.prune_routing(None);
    }

    /// [`Self::cleanup_routing_tables`], keeping nothing by client order id for the order
    /// `unrouted`, if it leaves: one whose venue order id the update indexes after this prune, which
    /// keeps its routing by that id, or an open the venue refused, which has no fill to route.
    fn prune_routing(&mut self, unrouted: Option<&ClientOrderId>) {
        // Demote before pruning. An entry about to be dropped is precisely the routing a fill
        // arriving after its order's terminal snapshot would need, so it moves to
        // `retired_routing` instead of being discarded.
        //
        // The join is what keeps this honest. Only an entry that still resolves all the way to a
        // `PositionId` is kept; the corporate-action split path prunes `position_ids` by value
        // while leaving the order and its `exchange_id_to_cid` entry in place, so its join fails
        // here and a late fill on that resting order still reaches the fallback, which is the
        // behaviour that stops a floored-out position being silently reopened. Its id is kept
        // without a position, so that fill is known to be of a retired order.
        //
        // Hedging only: under `Netting` every fill keys to one slot, so there is no routing
        // decision to preserve.
        if matches!(self.position.mode, OmsMode::Hedging) && !self.exchange_id_to_cid.is_empty() {
            for (exchange_id, cid) in &self.exchange_id_to_cid {
                if self.orders.0.contains_key(cid) {
                    continue;
                }
                match self.position_ids.get(cid) {
                    Some(position_id) => insert_bounded(
                        &mut self.retired_routing,
                        exchange_id.clone(),
                        position_id.clone(),
                    ),
                    None => {
                        insert_id_bounded(&mut self.retired_without_position, exchange_id.clone());
                    }
                }
            }
        }

        // Both modes: a reduce-only fill can flip a netting position too. Retired in the order
        // sent, so which retirement is evicted first does not depend on hashing.
        self.reduce_only
            .retire_untracked(|cid| self.orders.0.contains_key(cid));

        if !self.position_ids.is_empty() {
            // An order leaving with no venue order id indexed has nothing the demotion above could
            // key, so its routing is kept by its client order id. Run before the index is pruned
            // below, which is what says whether the order had one. Only on a retirement: a tracked
            // order returns before the index is read.
            let hedging = matches!(self.position.mode, OmsMode::Hedging);
            let (orders, indexed, retired) = (
                &self.orders.0,
                &self.exchange_id_to_cid,
                &mut self.retired_client_routing,
            );
            self.position_ids.retain(|cid, position_id| {
                if orders.contains_key(cid) {
                    return true;
                }
                if hedging && unrouted != Some(cid) && !indexed.values().any(|held| held == cid) {
                    insert_bounded(retired, cid.clone(), position_id.clone());
                }
                false
            });
        }
        if !self.exchange_id_to_cid.is_empty() {
            self.exchange_id_to_cid
                .retain(|_, cid| self.orders.0.contains_key(cid));
        }
    }

    /// The reduce-only order `trade` is a fill of, if it is one: found by the fill's
    /// [`Trade::client_order_id`], or failing that by its venue order id, among the tracked orders
    /// first and then the retired reduce-only ones.
    fn reduce_only_order<'a>(
        &'a self,
        trade: &'a Trade<AssetKey, InstrumentKey>,
    ) -> Option<BookedOrder<'a>> {
        if !self.reduce_only.has_reduce_only() {
            return None;
        }
        // A tracked order outranks a retired one under the same venue order id, and the book
        // does not hold an order this state did not send, so the tracked order is asked for first.
        let cid = trade
            .client_order_id
            .as_ref()
            .or_else(|| self.tracked_order_cid(&trade.order_id));
        self.reduce_only
            .lookup_ids(cid, &trade.order_id)
            .filter(|order| order.reduce_only.is_reduce_only())
    }

    /// The fee [`fee_model`](Self::fee_model) charges `trade`, of `contract_size`.
    fn engine_fee(
        &self,
        trade: &Trade<AssetKey, InstrumentKey>,
        contract_size: Decimal,
    ) -> Decimal {
        // Taker, because a `Trade` does not say which side of the book it was on. Every execution
        // client reports fills without a maker/taker flag, so there is nothing here to read one
        // from, and guessing taker is the conservative direction: it overstates cost rather than
        // inventing profit. A venue that reports its own fees is the accurate path — see the
        // double-counting warning on `FeeModelConfig`.
        //
        // What the order had filled before this trade comes from the order's cumulative fill
        // quantity, where the venue reports it. Where it does not, the trade is priced as its
        // order's first fill, so a fee charged once per order is charged on every such fill: an
        // overstatement again, never an understatement.
        let prior_filled = trade.order_filled_quantity.map_or(Decimal::ZERO, |filled| {
            (filled - trade.quantity.abs()).max(Decimal::ZERO)
        });
        // At the trade's exchange time, so a fee schedule that changes over time charges the
        // schedule in effect when the trade filled.
        let mut input = FeeInput::new(
            trade.side,
            trade.price,
            trade.quantity,
            contract_size,
            trade.time_exchange,
        )
        .with_liquidity(Liquidity::Taker)
        .with_prior_filled(prior_filled);
        // The order's whole quantity, for a fee charged only from an order size, comes from the
        // order this state tracks. One it no longer tracks, such as an order whose terminal
        // update arrived before this fill, or one it never sent, leaves the size unknown, and
        // such a fee is then charged: an overstatement once more.
        input.order_quantity = self.tracked_order_quantity(trade);
        self.fee_model.compute_fee(&input)
    }

    /// The whole quantity of the tracked order `trade` is a fill of, found by the fill's
    /// [`Trade::client_order_id`], or failing that by its venue order id, or `None` if this state
    /// does not track it.
    fn tracked_order_quantity(&self, trade: &Trade<AssetKey, InstrumentKey>) -> Option<Decimal> {
        let cid = trade
            .client_order_id
            .as_ref()
            .or_else(|| self.tracked_order_cid(&trade.order_id))?;
        self.orders.get(cid).map(|order| order.quantity)
    }

    /// The client order id of the tracked order the venue knows as `order_id`: O(1) through the
    /// reverse index, which is maintained in both OMS modes, or failing that by a scan of the
    /// `Open` orders, for one acknowledged but not yet indexed, or whose index entry a prune
    /// removed.
    fn tracked_order_cid(&self, order_id: &OrderId) -> Option<&ClientOrderId> {
        self.exchange_id_to_cid.get(order_id).or_else(|| {
            self.orders
                .iter()
                .find_map(|(cid, order)| match &order.state {
                    ActiveOrderState::Open(open) if open.id.assigned() == Some(order_id) => {
                        Some(cid)
                    }
                    _ => None,
                })
        })
    }

    /// Move the routing of the order tracked under `from` to `to`: its position, the venue order
    /// ids that reach it, and what it was sent as. For an order the venue replaced under a new
    /// client order id, which `self.orders` has already moved.
    fn rekey_order_routing(&mut self, from: &ClientOrderId, to: &ClientOrderId) {
        if let Some(position_id) = self.position_ids.remove(from) {
            self.position_ids.insert(to.clone(), position_id);
        }
        for cid in self.exchange_id_to_cid.values_mut() {
            if cid == from {
                *cid = to.clone();
            }
        }
        self.reduce_only.rekey(from, to);
    }

    /// Drop all order routing: what lets a fill find its order's position and what the order was
    /// sent as, and the fills waiting on an ack. For when the orders it routes for are dropped
    /// wholesale, as at expiry.
    ///
    /// A fill still waiting is then applied to no position: logged at ERROR and counted on
    /// [`TearSheet::fills_unallocated`](crate::statistic::summary::instrument::TearSheet::fills_unallocated).
    pub(crate) fn clear_order_routing(&mut self) {
        self.exchange_id_to_cid.clear();
        self.retired_routing.clear();
        self.retired_client_routing.clear();
        self.retired_without_position.clear();
        self.position_ids.clear();
        for fill in self.pending_fills.drain(..) {
            error!(
                order_id = %fill.order_id,
                side = %fill.side,
                quantity = %fill.quantity,
                "Hedging fill still waiting for its order's venue id as the instrument's orders \
                 are dropped — applied to no position; reconcile positions"
            );
            self.tear_sheet.record_fill_unallocated();
        }
        self.reduce_only.clear();
    }

    /// Updates the instrument state from an [`Order`] snapshot.
    ///
    /// Returns what the snapshot did to its order and, when a deferred fill (queued during a
    /// fill-before-ack race in `OmsMode::Hedging`) is replayed on this ack transition, what the
    /// fills it replays did: each fill booked, the [`PositionExited`] one closes, and each
    /// reduce-only fill capped.
    /// Callers must propagate these to the engine's output path.
    ///
    /// # Known limitation — single exit per deferred replay
    ///
    /// At most one `PositionExited` is returned per call. In normal `OmsMode::Hedging`
    /// usage (no position flips), a single order's fills can produce at most one close
    /// event, so this is sufficient.
    ///
    /// **Edge case (not supported):** If a deferred replay batch contains fills that
    /// flip positions (quantity crossing zero) multiple times, only the last
    /// `PositionExited` is returned; earlier exits are silently dropped. This edge
    /// case requires position flips, which are documented as undefined behaviour in
    /// `OmsMode::Hedging`, so [`AccountEventApplied::exited`] stays a single value rather than
    /// a list that only that unsupported case could fill.
    ///
    /// # Late fills in `OmsMode::Hedging`
    ///
    /// A terminal update untracks the order, which would otherwise drop the routing entry that a
    /// fill arriving *after* it needs, so the common ordering -- venue reports the order
    /// finished, then reports the fill -- still routes to the `PositionId` the caller supplied on
    /// the open request:
    /// - an order whose venue `OrderId` was already indexed keeps its routing in
    ///   [`Self::retired_routing`];
    /// - an order whose venue `OrderId` this update is the first to name, such as one filled on
    ///   its ack, has its routing indexed in the maps keyed by `self.orders`, and the *next*
    ///   retirement moves it to [`Self::retired_routing`].
    ///
    /// So routing survives up to [`MAX_RETIRED_ROUTING`] retirements per instrument. Beyond that
    /// bound, or where a corporate action deliberately dropped the order's `PositionId` mapping, a
    /// fill opens a position under `PositionId::new(trade.order_id)`; see
    /// [`Self::update_from_trade`] for which tear-sheet counter records it and why they are
    /// counted apart.
    ///
    /// Fills still parked once no answer still to come can claim them are booked too, with the same
    /// exception as for a cancel's answer (see [`Self::update_from_cancel_response`]).
    pub fn update_from_order_snapshot(
        &mut self,
        report: Snapshot<&OrderReport<ExchangeKey, AssetKey, InstrumentKey>>,
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        self.replay_order_snapshot(report, &[])
    }

    /// [`Self::update_from_order_snapshot`] for a snapshot stating none of its terms, as most
    /// producers send: only its state is applied.
    #[cfg(test)]
    pub(crate) fn update_from_state_only_snapshot(
        &mut self,
        order: Snapshot<&Order<ExchangeKey, InstrumentKey, OrderState<AssetKey, InstrumentKey>>>,
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        self.update_from_order_snapshot(Snapshot(&OrderReport::state_only(order.0.clone())))
    }

    /// [`Self::update_from_order_snapshot`], with the fills in `reduce_only_fills` taken as sent
    /// as each says when it replays them. See [`Self::replay_trade`].
    pub(crate) fn replay_order_snapshot(
        &mut self,
        report: Snapshot<&OrderReport<ExchangeKey, AssetKey, InstrumentKey>>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        let mut applied = self.apply_order_report(report, reduce_only_fills);
        self.book_unclaimed_fills(&mut applied, reduce_only_fills);
        applied
    }

    /// [`Self::replay_order_snapshot`] without booking the fills it leaves nothing to claim: for
    /// one report of several, after which the caller books them.
    fn apply_order_report(
        &mut self,
        report: Snapshot<&OrderReport<ExchangeKey, AssetKey, InstrumentKey>>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        let order = Snapshot(&report.0.order);

        // Count a rejected open before anything downstream consumes the snapshot. This is the
        // difference between "the strategy chose not to trade" and "this session could not
        // trade", and once the snapshot is dropped nothing can tell the two apart. Debug rather
        // than Display for the reason: `OrderError`'s Display needs `AssetKey: Display` and
        // `InstrumentKey: Display`, and requiring those here would narrow this method's callers.
        //
        // An open whose outcome is unknown is not counted: it may be live. If the venue never
        // placed it, the `ExecutionManager`'s lookup reports that later, and that is counted,
        // unless the venue has meanwhile reported the order working, which `Orders` keeps.
        if let OrderState::Inactive(InactiveOrderState::OpenFailed(error)) = &order.0.state
            && !error.is_outcome_unknown()
            && !self.orders.is_contradicted_never_placed(order.0)
        {
            self.tear_sheet.record_open_rejected(format!("{error:?}"));
        }

        let cid = &order.0.key.cid;
        let applied = self.orders.update_from_order_snapshot(report);
        // An order moved to a new client order id takes its routing with it, before the prune
        // below takes that routing for a retired order's.
        for replaced in &applied.orders.replaced {
            if let Some(old) = &replaced.replaced.cid {
                self.rekey_order_routing(old, &replaced.key.cid);
            }
        }

        // The venue order id this report settles for its order: one the report names that is not
        // yet indexed to the order. That is how the mapping is learned, and it is the same rule
        // whatever state the report carries:
        // - the answer to an open, or a report of an order the engine cancelled before that
        //   answer: no report had named the id. A venue answering a marketable open names it
        //   first on an already-ended order (`FullyFilled`, or `Expired` / `Cancelled` with part
        //   filled for an immediate-or-cancel order), and the fill, faster over the websocket,
        //   is parked in `pending_fills` waiting on exactly this;
        // - an order the venue accepted without assigning an id (`VenueOrderId::ClientAssigned`),
        //   whose id first appears on a later report, including the one ending it;
        // - an order moved to a new venue order id, followed across a replace at the venue or
        //   adopted from its report. Fills on that id may have been parked while an open of
        //   another order was in flight. The ids it was replaced from stay indexed to it, so a
        //   late fill on one still routes.
        //
        // An id already indexed to the order settles nothing: a steady-state `Open` -> `Open`
        // update, or the report ending an acknowledged order, whose routing
        // `cleanup_routing_tables` moves to `retired_routing` for a fill arriving after it.
        //
        // Only an id the update applied (see `venue_id_applied`): a report `Orders` refused, such
        // as one naming a venue order other than the one held, or one of an order already
        // retired, would index an id this order does not hold.
        let settles = match reported_assigned_id(&order.0.state) {
            Some(id)
                if self.exchange_id_to_cid.get(id) != Some(cid)
                    && self.venue_id_applied(cid, id, applied.retired) =>
            {
                // The order's position, read before `cleanup_routing_tables` prunes it from a
                // retired order. Only here, so a report that settles nothing clones nothing.
                Some((id.clone(), self.position_ids.get(cid).cloned()))
            }
            _ => None,
        };
        // Nothing is kept by client order id for a retired order whose id is settled below, which
        // keeps its routing by that id, nor for an open the venue refused or never placed, which
        // has no fill to route. (An open of unknown outcome leaves its order tracked.)
        let refused_open = matches!(
            &order.0.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(_))
        );
        self.prune_routing((settles.is_some() || refused_open).then_some(cid));

        // Mapping settled: index the id the report first names, and replay any fills that were
        // waiting on it.
        let mut reports = AccountEventApplied::with_orders(applied.orders);
        if let Some((exchange_id, position_id)) = settles {
            self.settle_venue_id(
                cid.clone(),
                exchange_id,
                position_id,
                &mut reports,
                reduce_only_fills,
            );
        }
        reports
    }

    /// Whether the update just applied left the order `cid` addressed by the venue order id `id`:
    /// a tracked order holding it, or, when `retired` says the update ended the order, the id
    /// that ended it. An order `Orders` kept under another id refused the id.
    fn venue_id_applied(&self, cid: &ClientOrderId, id: &OrderId, retired: bool) -> bool {
        match self.orders.get(cid) {
            Some(order) => order
                .state
                .open_meta()
                .is_some_and(|open| open.id.assigned() == Some(id)),
            None => retired,
        }
    }

    /// Index `id` as the venue order id of `cid`, for fill routing and in the reduce-only book,
    /// whether the order is still live or was just retired. Every index write goes through here,
    /// so an indexed id is always one the book was told of.
    fn index_venue_id(&mut self, cid: &ClientOrderId, id: &OrderId) {
        self.exchange_id_to_cid.insert(id.clone(), cid.clone());
        self.reduce_only.acknowledge(cid, id);
    }

    /// Index `exchange_id` as the venue order id of `cid`, the order an update, or a fill naming
    /// the order by its client order id, just settled it for, and replay the fills parked under it
    /// into the order's position, adding what they did to `applied`.
    ///
    /// `position_id` is the order's `PositionId` as it was before `cleanup_routing_tables` ran,
    /// for an update: it may have retired the order, and the prune then dropped it. `None` when
    /// the order's entry is still in place, as for a fill or an amend's answer.
    fn settle_venue_id(
        &mut self,
        cid: ClientOrderId,
        exchange_id: OrderId,
        position_id: Option<PositionId>,
        applied: &mut AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) where
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        // (a) PERF-1: O(1) reverse index for subsequent fill routing.
        self.index_venue_id(&cid, &exchange_id);

        // C1 fix: restore the CID → PositionId entry that cleanup_routing_tables removed
        // because this update retired the order (removed it from orders.0). Needed both by
        // the deferred replay below and by a fill still to come: without it
        // `update_from_trade` resolves the exchange OrderId to a CID that has no PositionId,
        // and falls back to opening a position under the raw OrderId.
        if let Some(pos_id) = position_id {
            self.position_ids.entry(cid).or_insert(pos_id);
        }

        // (b) OPEN-1: Replay fills that arrived before this ack, taken out first: replaying needs
        // `&mut self`.
        let deferred: Vec<Trade<AssetKey, InstrumentKey>> = self
            .pending_fills
            .extract_if(.., |f| f.order_id == exchange_id)
            .collect();
        // Fills parked for other orders only: nothing replays, so nothing below can retire the
        // order, and nothing is left to prune here: a report or a cancel's answer has pruned, an
        // amend's answer prunes on return, and the order a fill named is still tracked.
        if deferred.is_empty() {
            return;
        }

        for fill in deferred {
            debug!(
                order_id = %fill.order_id,
                "Replaying deferred fill, its venue order id now known"
            );
            applied.extend(self.replay_trade(&fill, reduce_only_fills));
        }

        // BUG-3 fix: after deferred replay the order may have been fully consumed (removed from
        // orders.0 by the fill). The exchange_id entry inserted above would then become stale:
        // its CID is no longer in orders.0, so cleanup_routing_tables cannot remove it via the
        // normal post-ack path. Prune it explicitly here.
        self.cleanup_routing_tables();
    }

    /// Updates the instrument state from an
    /// [`OrderRequestCancel`](rustrade_execution::order::request::OrderRequestCancel) response.
    ///
    /// # Returns
    ///
    /// What the fills this answer replays did (see below): each fill booked, the position one
    /// closed, and any it capped. Empty when it replays none, and its `orders` is always empty.
    ///
    /// # Late-fill race after cancel ack
    ///
    /// When the cancel ack retires an order whose venue `OrderId` is indexed,
    /// `cleanup_routing_tables` prunes its live routing and keeps it in [`Self::retired_routing`],
    /// so a fill of the order arriving after the ack (an exchange race) still reaches the order's
    /// position. An order retired with no venue `OrderId` indexed keeps its routing by client
    /// order id instead ([`Self::retired_client_routing`]), which a fill naming that id reaches.
    /// Beyond those maps' bound, or for a fill naming neither, such a fill opens a position keyed
    /// by the raw `OrderId`, logged and counted by `update_from_trade`.
    ///
    /// # Cancel-before-ack and `pending_fills`
    ///
    /// In `OmsMode::Hedging`, a fill that arrives before the order's open is answered, naming no
    /// client order id that routes it, is parked in `pending_fills` and replayed once a report
    /// names the order's venue `OrderId`. A cancel sent before that answer leaves it parked: the
    /// open's answer can still name the id, and so can this one.
    /// - **`Ok`**, for an order whose venue id is not yet known (its open unanswered, whether or
    ///   not its cancel was recorded): the id it names is indexed and the fills parked under it
    ///   are replayed into the order's position, as the open's answer would have. A later fill of
    ///   the order then routes there too. That relies on the answer naming the venue's own order
    ///   id: an answer naming a stand-in replays nothing here.
    /// - **Refused**: the order awaits its open's answer again, which replays them. A client that
    ///   cannot cancel an order whose venue id it has not seen refuses the cancel (the Hyperliquid
    ///   clients do).
    /// - **Proving the order ended**: the order retires with no venue id known, so its routing is
    ///   kept by client order id. Its fills naming that id route there; the ones parked, which
    ///   name none, cannot.
    /// - **Outcome unknown**: the cancel stays in flight, and so do the parked fills.
    ///
    /// Once no answer still to come can claim the fills still parked, they are booked as fills
    /// arriving now, except those on a venue `OrderId` one of them names a working order with a
    /// `PositionId` for (see the unroutable fills section of [`Self::update_from_trade`]). Those
    /// booked are of an order this engine did not send, one that ended before anything could claim
    /// them, or one the venue accepted without assigning an id, which a later report would have
    /// named.
    pub fn update_from_cancel_response(
        &mut self,
        response: &OrderResponseCancel<ExchangeKey, AssetKey, InstrumentKey>,
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        self.replay_cancel_response(response, &[])
    }

    /// [`Self::update_from_cancel_response`], with the fills in `reduce_only_fills` taken as sent
    /// as each says when it replays them. See [`Self::replay_trade`].
    pub(crate) fn replay_cancel_response(
        &mut self,
        response: &OrderResponseCancel<ExchangeKey, AssetKey, InstrumentKey>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        let cid = &response.key.cid;
        // The venue order this answer ended, when no report had named it yet: the answer settles
        // the order's mapping. Its position is read before the update retires the order.
        let settles = match &response.state {
            Ok(cancelled)
                if self
                    .orders
                    .get(cid)
                    .is_some_and(|order| awaits_venue_id(&order.state)) =>
            {
                Some((cancelled.id.clone(), self.position_ids.get(cid).cloned()))
            }
            _ => None,
        };

        self.orders
            .update_from_cancel_response::<AssetKey>(response);
        self.prune_routing(settles.as_ref().map(|_| cid));

        let mut applied = AccountEventApplied::default();
        if let Some((exchange_id, position_id)) = settles {
            self.settle_venue_id(
                cid.clone(),
                exchange_id,
                position_id,
                &mut applied,
                reduce_only_fills,
            );
        }

        self.book_unclaimed_fills(&mut applied, reduce_only_fills);
        applied
    }

    /// Book the parked fills once no tracked order may claim them (see [`may_claim_fill`]), adding
    /// what they did to `applied`.
    ///
    /// Each is routed afresh, as a fill arriving now: an order of its own may have retired since it
    /// was parked. One no order matches is booked under its raw `OrderId` and counted, as an
    /// external order's fill is when nothing awaits an id. None is parked again, since an order
    /// that awaits its id may claim a fill.
    ///
    /// A fill naming the client order id of a tracked order with a `PositionId` stays parked, with
    /// every other fill on its venue `OrderId`: the venue may have moved that order to an id no
    /// report has named yet, and the report naming it places them. They are booked here once the
    /// order retires or loses its `PositionId`. Until then, a fill of an earlier order under the
    /// same client order id, whose routing was not kept, waits too: nothing tells the two apart.
    fn book_unclaimed_fills(
        &mut self,
        applied: &mut AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) where
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        if self.pending_fills.is_empty()
            || self
                .orders
                .values()
                .any(|order| may_claim_fill(&order.state))
        {
            return;
        }
        let kept: Vec<OrderId> = self
            .pending_fills
            .iter()
            .filter(|fill| {
                fill.client_order_id.as_ref().is_some_and(|cid| {
                    self.orders.0.contains_key(cid) && self.position_ids.contains_key(cid)
                })
            })
            .map(|fill| fill.order_id.clone())
            .collect();
        let unclaimed: Vec<_> = self
            .pending_fills
            .extract_if(.., |fill| !kept.contains(&fill.order_id))
            .collect();
        if unclaimed.is_empty() {
            return;
        }
        warn!(
            count = unclaimed.len(),
            "Booking fills that waited for an order's venue id: no order can claim them any more"
        );
        for fill in unclaimed {
            applied.extend(self.replay_trade(&fill, reduce_only_fills));
        }
    }

    /// Updates the instrument state from the answer to an
    /// [`OrderRequestAmend`](rustrade_execution::order::request::OrderRequestAmend): see
    /// [`OrderManager::update_from_amend_response`].
    ///
    /// An answer applied under a new venue order id indexes it for fill routing, keeping the old
    /// one, so a fill on either reaches the order's position, and, after an amend that left the
    /// order nothing to fill, the retired-order routing (see [`Self::retired_routing`]).
    ///
    /// # Fills before the answer
    /// A venue that amends by replacing the order can report a fill of the replacement before it
    /// answers. In [`OmsMode::Hedging`], such a fill is routed at once if it names the order's
    /// client order id (see the routing by client order id section of
    /// [`Self::update_from_trade`]). If it names none and was parked in
    /// [`Self::pending_fills`], because another order awaited its venue order id, this answer
    /// replays it. If it names none and nothing awaited an id, it has opened a position keyed by
    /// its raw `OrderId` (see the unroutable fills section there).
    ///
    /// Fills still parked once no answer still to come can claim them are booked, as after a
    /// cancel's answer (see [`Self::update_from_cancel_response`]).
    ///
    /// # Returns
    /// What the fills this answer replays did: each fill booked, the position one closed, and any
    /// reduce-only fill it cut. Empty when it replays none, and its `orders` is always empty.
    pub fn update_from_amend_response(
        &mut self,
        response: &OrderResponseAmend<ExchangeKey, AssetKey, InstrumentKey>,
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        self.replay_amend_response(response, &[])
    }

    /// [`Self::update_from_amend_response`], with the fills in `reduce_only_fills` taken as sent
    /// as each says when it replays them. See [`Self::replay_trade`].
    pub(crate) fn replay_amend_response(
        &mut self,
        response: &OrderResponseAmend<ExchangeKey, AssetKey, InstrumentKey>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        ExchangeKey: Debug + Clone,
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        let cid = &response.key.cid;
        let tracked = self.orders.get(cid).is_some();
        self.orders.update_from_amend_response::<AssetKey>(response);

        let mut applied = AccountEventApplied::default();
        // An amend answered with a new venue order id moves the order to it: indexed, so a fill
        // on it routes, and demoted with the order's other ids if the amend retired it. The id
        // the order had stays indexed, for a fill on it still to come.
        if let Ok(amended) = &response.state
            && let Some(id) = amended.open.id.assigned()
            // An order no longer tracked was retired by this answer: one that leaves nothing to
            // fill.
            && self.venue_id_applied(cid, id, tracked)
        {
            // Nothing has pruned the routing since the update, so the order's position is still
            // in place, also for an order it retired.
            self.settle_venue_id(
                cid.clone(),
                id.clone(),
                None,
                &mut applied,
                reduce_only_fills,
            );
        }
        // An amend that left nothing to fill retires the order.
        self.cleanup_routing_tables();
        self.book_unclaimed_fills(&mut applied, reduce_only_fills);
        applied
    }

    /// Add a cash flow the venue attributed to this instrument, such as a funding payment, to the
    /// [`carry`](super::position::Position::carry) of its open position.
    ///
    /// The flow is applied only when it can be attributed without guessing. Otherwise it is
    /// logged, the positions are unchanged, and the flow stays on the account feed for the
    /// consumer. Checked in order, the returned [`CarryUpdate`] says which case applied:
    /// - [`NoOpenPosition`](CarryUpdate::NoOpenPosition), as when funding posts just after a
    ///   close. Logged at WARN when the flow is no older than the session start
    ///   ([`TearSheetGenerator::time_engine_start`]), and at DEBUG when it is older: a venue whose
    ///   stream opens by replaying recent flows, as Hyperliquid's does, sends ones that predate the
    ///   session. The session start is the `time_engine_start` given to the
    ///   [`EngineStateBuilder`](crate::engine::state::builder::EngineStateBuilder),
    ///   `Timestamp::now` by default; a run over historical flows should set it, or its flows all
    ///   log at DEBUG.
    /// - A flow that names the loan it is the charge on ([`CashFlow::loan`]), whenever it is
    ///   stamped: applied, as below, to the open position that the order that took the loan opened
    ///   or added to (it is in
    ///   [`Position::orders_enter`](super::position::Position::orders_enter)).
    ///   The order picks the position, so under [`OmsMode::Hedging`] the flow is applied with
    ///   several open; in the unexpected case that the order is in more than one, it is
    ///   [`SeveralOpen`](CarryUpdate::SeveralOpen), logged at WARN.
    ///   Otherwise it is [`LoanOfOtherOrder`](CarryUpdate::LoanOfOtherOrder): the order has not
    ///   traded yet, as one resting on the book, or traded only into an earlier position, or only
    ///   reduced this one. Logged at WARN when the flow is no older than the session start, and
    ///   at DEBUG when it is older, as for [`NoOpenPosition`](CarryUpdate::NoOpenPosition). A
    ///   position seeded with [`PositionSeed`](super::position::PositionSeed) names only the
    ///   orders given to
    ///   [`PositionSeed::with_orders_enter`](super::position::PositionSeed::with_orders_enter),
    ///   and its seeded carry ([`with_carry`](super::position::PositionSeed::with_carry),
    ///   [`with_carry_base`](super::position::PositionSeed::with_carry_base)) must leave out the
    ///   charges on their loans, which are applied whenever stamped.
    /// - [`SeveralOpen`](CarryUpdate::SeveralOpen) for a flow that names no loan under
    ///   [`OmsMode::Hedging`]: the venue charges the instrument, not a slot, so which position the
    ///   flow belongs to is unknown. WARN.
    /// - A flow stamped before the position's `time_enter`, naming no loan:
    ///   - When it is the charge on a new loan ([`InterestTiming::OnBorrow`]) with a
    ///     [`period`](CashFlow::period), and the position entered within that period, the
    ///     position may have taken the loan: a venue can stamp the charge at the start of the
    ///     period the loan was taken in, as Binance does. It is applied, as below, when no other
    ///     position can have been held on the instrument in the period: the period starts at or
    ///     after both the session start ([`TearSheetGenerator::time_engine_start`]) and the
    ///     instrument's [`PositionManager::time_history_start`](super::position::PositionManager::time_history_start),
    ///     its last close or seed. Otherwise it is
    ///     [`BeforeHistory`](CarryUpdate::BeforeHistory): which position took the loan is
    ///     unknown, or the charge may already be in carry seeded with this position. Logged at
    ///     WARN when the position entered in the session, and at DEBUG when it entered before,
    ///     as a seed placed before the session start does, whose carry the charge belongs to.
    ///
    ///     A position a flip opened is not given such a charge, unless the flip fell exactly at
    ///     the period's start: the fill that opened it closed the opposite position, which was
    ///     open in the same period, and either side may have taken the loan.
    ///   - Any other is [`BeforeEntry`](CarryUpdate::BeforeEntry): it belongs to an earlier
    ///     position, or to carry seeded with this one (see
    ///     [`PositionSeed::with_carry`](super::position::PositionSeed::with_carry)). Logged at WARN
    ///     when the flow is no older than the session start, and at DEBUG when it is older, as for
    ///     [`NoOpenPosition`](CarryUpdate::NoOpenPosition).
    /// - Otherwise the flow is added to the carry for its asset: the quote asset's
    ///   [`Position::carry`](super::position::Position::carry), the base asset's
    ///   [`AssetCarry::base`](super::position::AssetCarry::base), or any other asset's entry in
    ///   [`AssetCarry::other`](super::position::AssetCarry::other). It is added by
    ///   [`Position::apply_carry`](super::position::Position::apply_carry), which returns
    ///   [`Applied`](CarryUpdate::Applied), or [`Overflowed`](CarryUpdate::Overflowed) if the sum
    ///   does not fit a `Decimal`.
    ///
    /// The base slot assumes a linear instrument settled in its quote asset. A flow in the base
    /// asset of an inverse or base-settled instrument also lands there, and is valued at the exit
    /// price like any other: the engine's PnL is not modelled for such an instrument, so check it
    /// before relying on the figure.
    ///
    /// The flow's own [`instrument`](CashFlow::instrument) is not checked; the caller routes it
    /// here.
    ///
    /// # Caller obligation: each flow once
    /// A flow is a delta, and nothing here recognises one already applied. An execution client
    /// deduplicates the flows of one account stream, including the replay each reconnect brings,
    /// but a second stream opened while the engine runs replays recent flows again, as it replays
    /// recent fills. Those that postdate an open position's entry would be added twice, so a
    /// consumer that opens a new stream must drop the flows it has already passed on.
    pub fn update_from_cash_flow(&mut self, flow: &CashFlow<AssetKey, InstrumentKey>) -> CarryUpdate
    where
        AssetKey: Debug + SameAsset + Clone,
        InstrumentKey: Debug,
    {
        let history_start = self.position.time_history_start();
        let open = self.position.positions.len();
        if open == 0 {
            if flow.time_exchange >= self.tear_sheet.time_engine_start {
                warn!(
                    instrument = ?self.key,
                    kind = ?flow.kind,
                    amount = %flow.amount,
                    time_exchange = %flow.time_exchange,
                    "cash flow for an instrument with no open position — not applied to carry",
                );
            } else {
                debug!(
                    instrument = ?self.key,
                    kind = ?flow.kind,
                    amount = %flow.amount,
                    time_exchange = %flow.time_exchange,
                    "cash flow from before the session for an instrument with no open position \
                     — not applied to carry",
                );
            }
            return CarryUpdate::NoOpenPosition;
        }

        let position = if let Some(loan) = &flow.loan {
            // The order that took the loan picks the position, so several open positions need no
            // guess.
            let mut entered = self
                .position
                .positions
                .values_mut()
                .filter(|position| position.orders_enter.contains(&loan.order_id));
            match (entered.next(), entered.next()) {
                (Some(position), None) => position,
                (None, _) => {
                    if flow.time_exchange >= self.tear_sheet.time_engine_start {
                        warn!(
                            instrument = ?self.key,
                            kind = ?flow.kind,
                            amount = %flow.amount,
                            time_exchange = %flow.time_exchange,
                            order_id = %loan.order_id,
                            cid = %loan.cid,
                            time_loan = %loan.time,
                            "charge on a loan whose order neither opened nor added to an open \
                             position — not applied to carry",
                        );
                    } else {
                        debug!(
                            instrument = ?self.key,
                            kind = ?flow.kind,
                            amount = %flow.amount,
                            time_exchange = %flow.time_exchange,
                            order_id = %loan.order_id,
                            cid = %loan.cid,
                            time_loan = %loan.time,
                            "charge from before the session on a loan whose order neither opened \
                             nor added to an open position — not applied to carry",
                        );
                    }
                    return CarryUpdate::LoanOfOtherOrder;
                }
                (Some(_), Some(_)) => {
                    warn!(
                        instrument = ?self.key,
                        open,
                        kind = ?flow.kind,
                        amount = %flow.amount,
                        time_exchange = %flow.time_exchange,
                        order_id = %loan.order_id,
                        cid = %loan.cid,
                        "charge on a loan whose order opened or added to several open positions \
                         — which one took the loan is unknown, so it is not applied to carry",
                    );
                    return CarryUpdate::SeveralOpen;
                }
            }
        } else {
            let mut positions = self.position.positions.values_mut();
            let (Some(position), None) = (positions.next(), positions.next()) else {
                warn!(
                    instrument = ?self.key,
                    open,
                    kind = ?flow.kind,
                    amount = %flow.amount,
                    time_exchange = %flow.time_exchange,
                    "cash flow for an instrument with several open positions — the venue does \
                     not say which it belongs to, so it is not applied to carry",
                );
                return CarryUpdate::SeveralOpen;
            };
            position
        };

        if flow.loan.is_none() && flow.time_exchange < position.time_enter {
            match on_borrow_period(flow) {
                Some(period) if period.contains(position.time_enter) => {
                    let session_start = self.tear_sheet.time_engine_start;
                    let known_from =
                        history_start.map_or(session_start, |time| time.max(session_start));
                    if period.start() < known_from {
                        if position.time_enter < session_start {
                            debug!(
                                instrument = ?self.key,
                                amount = %flow.amount,
                                asset = ?flow.asset,
                                time_exchange = %flow.time_exchange,
                                period_start = %period.start(),
                                time_enter = %position.time_enter,
                                "charge on a new loan, in the period a position from before the \
                                 session entered in — not applied to carry",
                            );
                            return CarryUpdate::BeforeHistory;
                        }
                        warn!(
                            instrument = ?self.key,
                            amount = %flow.amount,
                            asset = ?flow.asset,
                            time_exchange = %flow.time_exchange,
                            period_start = %period.start(),
                            period_end = %period.end(),
                            time_enter = %position.time_enter,
                            %known_from,
                            "charge on a new loan, in a period the open position entered in, \
                             began before the engine knows every position on the instrument — \
                             an earlier position may have taken the loan, so it is not applied \
                             to carry",
                        );
                        return CarryUpdate::BeforeHistory;
                    }
                }
                _ => {
                    if flow.time_exchange >= self.tear_sheet.time_engine_start {
                        warn!(
                            instrument = ?self.key,
                            kind = ?flow.kind,
                            amount = %flow.amount,
                            time_exchange = %flow.time_exchange,
                            time_enter = %position.time_enter,
                            "cash flow predates the open position — not applied to carry",
                        );
                    } else {
                        debug!(
                            instrument = ?self.key,
                            kind = ?flow.kind,
                            amount = %flow.amount,
                            time_exchange = %flow.time_exchange,
                            time_enter = %position.time_enter,
                            "cash flow from before the session predates the open position — not \
                             applied to carry",
                        );
                    }
                    return CarryUpdate::BeforeEntry;
                }
            }
        }

        let slot = if flow.asset.is_same_asset(&self.instrument.underlying.quote) {
            CarrySlot::Quote
        } else if flow.asset.is_same_asset(&self.instrument.underlying.base) {
            CarrySlot::Base
        } else {
            CarrySlot::Other(flow.asset.clone())
        };

        position.apply_carry(slot, flow.amount, flow.time_exchange)
    }

    /// Log a fill the venue forced, and count it. See [`Self::update_from_trade`].
    fn note_forced_fill(&mut self, trade: &Trade<AssetKey, InstrumentKey>)
    where
        AssetKey: Debug,
        InstrumentKey: Debug,
    {
        warn!(
            instrument = ?trade.instrument,
            order_id = %trade.order_id,
            origin = %trade.origin,
            side = %trade.side,
            price = %trade.price,
            quantity = %trade.quantity,
            "venue forced a fill on this instrument's position"
        );
        self.tear_sheet.record_fill_forced();
    }

    /// Log a fill that applied to no position, and charge its fees' quote equivalent to the tear
    /// sheet's unattributed fees. See the base-asset fee section of [`Self::update_from_trade`].
    fn record_fee_unattributed(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        position_id: &PositionId,
        fees: &AssetFees<AssetKey>,
    ) where
        InstrumentKey: Debug,
    {
        let fee = fee_in_quote(fees);
        warn!(
            instrument = ?trade.instrument,
            order_id = %trade.order_id,
            %position_id,
            fees = %fees.fees,
            fee_quote = %fee,
            "fill moves no holding and opens no position; any fee is charged to the tear sheet's \
             unattributed fees"
        );
        // A fill with nothing to charge changes no PnL, so it adds no drawdown sample.
        if !fee.is_zero() {
            self.tear_sheet
                .record_fee_unattributed(fee, trade.time_exchange);
        }
    }

    /// `effective`, moved as [`Trade::holding_move`] says for the position at `position_id`, whose
    /// signed size before the fill is `held`, with the cut it reports if a reduce-only fill is cut.
    /// `None` for a fill that moves the position by its own side and quantity. See the base-asset
    /// fee and reduce-only sections of [`Self::update_from_trade`].
    ///
    /// Two copies of one fill, because the move nets only the fee the venue reported, read from
    /// `trade`, while the fill booked keeps everything else of `effective`, the fee this state's
    /// fee model added included.
    ///
    /// When the move rounds the position to the quantity step, it logs the fill at DEBUG and
    /// counts it and its remainder on the tear sheet. When it cuts a reduce-only fill, it keeps
    /// on the fill the share of its fees that the move is of the netted move, charges the rest to
    /// the tear sheet, logs the fill and counts it.
    fn move_holding(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        effective: &Trade<AssetKey, InstrumentKey>,
        position_id: &PositionId,
        held: Decimal,
        reduce_only: ReduceOnly,
    ) -> Option<(
        Trade<AssetKey, InstrumentKey>,
        Option<ReduceOnlyCapped<InstrumentKey>>,
    )>
    where
        AssetKey: Clone + SameAsset,
        InstrumentKey: Clone + Debug,
    {
        let moved = trade.holding_move(&self.instrument, held, reduce_only)?;

        let mut netted = effective.clone();
        netted.side = moved.side;
        netted.quantity = moved.quantity;

        if !moved.excess.is_zero() {
            let capped = self.book_reduce_only_cut(
                trade,
                &mut netted,
                position_id,
                held,
                moved.excess,
                reduce_only,
            );
            return Some((netted, Some(capped)));
        }
        if moved.dust.is_zero() {
            return Some((netted, None));
        }

        // The remainder is held, not a cost: base the account holds that a long does not count,
        // or base still owed on a short's loan that the short does not count. The position books
        // neither the remainder nor the quote it cost, so its PnL agrees with the account at the
        // fill's price, and the remainder's value moves with the price outside it.
        let value = moved.dust * netted.price;
        debug!(
            instrument = ?netted.instrument,
            order_id = %netted.order_id,
            %position_id,
            // Dust is only ever rounded off to a step, so there is one here.
            step = %self.instrument.quantity_step().unwrap_or_default(),
            remainder = %moved.dust,
            remainder_value = %value,
            "base-asset fee left the holding off the quantity step: position rounded toward zero, \
             the remainder held in the balance"
        );
        self.tear_sheet.record_fill_dust(moved.dust, value);
        Some((netted, None))
    }

    /// Book a reduce-only fill that [`Trade::holding_move`] cut by `excess`: keep on `netted`,
    /// already moved, the share of its fees that its move is of the netted move, charge the rest
    /// to the tear sheet's unattributed fees, and log and count the cut, as free base traded or
    /// as a mistake by what its order was sent as, `reduce_only`.
    fn book_reduce_only_cut(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        netted: &mut Trade<AssetKey, InstrumentKey>,
        position_id: &PositionId,
        held: Decimal,
        excess: Decimal,
        reduce_only: ReduceOnly,
    ) -> ReduceOnlyCapped<InstrumentKey>
    where
        AssetKey: Clone,
        InstrumentKey: Clone + Debug,
    {
        // The move and the excess together are the netted move, which is not zero when cut.
        // Multiplied before dividing, so a share that is exact comes out exact.
        let whole = netted.quantity + excess.abs();
        let kept = |fee: Decimal| fee * netted.quantity / whole;
        let charged = fee_in_quote(&netted.fees);
        netted.fees.fees = kept(netted.fees.fees);
        netted.fees.fees_quote = netted.fees.fees_quote.map(kept);
        // The rest of what PnL is charged, by subtraction, so the two shares add up to it exactly.
        let fees_unattributed = charged - fee_in_quote(&netted.fees);
        if !fees_unattributed.is_zero() {
            self.tear_sheet
                .record_fee_unattributed(fees_unattributed, trade.time_exchange);
        }

        let excess_value = excess.abs() * trade.price * self.instrument.kind.contract_size();
        let client_order_id = self
            .reduce_only_order(trade)
            .map(|order| order.cid)
            .or(trade.client_order_id.as_ref())
            .cloned();
        // Free base exists only on spot: a derivative's excess is a mistake whatever was sent. A
        // fill on the position's own side reduced nothing, so its excess is a mistake too.
        let trades_free_base = reduce_only == ReduceOnly::PositionAndFreeBase
            && matches!(self.instrument.kind, InstrumentKind::Spot)
            && (held.is_zero() || held.is_sign_negative() != excess.is_sign_negative());
        if trades_free_base {
            debug!(
                instrument = ?trade.instrument,
                order_id = %trade.order_id,
                cid = ?client_order_id,
                %position_id,
                side = %trade.side,
                quantity = %trade.quantity,
                %held,
                applied = %netted.quantity,
                %excess,
                %excess_value,
                fee_quote_unattributed = %fees_unattributed,
                "fill sized to trade free base past the position it reduces: the position lands \
                 flat, or is left as it was; the excess is free base, applied to no position"
            );
            self.tear_sheet.record_fill_free_base_traded(excess_value);
        } else {
            warn!(
                instrument = ?trade.instrument,
                order_id = %trade.order_id,
                cid = ?client_order_id,
                %position_id,
                side = %trade.side,
                quantity = %trade.quantity,
                %held,
                applied = %netted.quantity,
                %excess,
                %excess_value,
                fee_quote_unattributed = %fees_unattributed,
                "reduce-only fill would grow or flip the position it reduces: cut to land the \
                 position flat, or applied to none; the excess is applied to no position"
            );
            self.tear_sheet.record_fill_reduce_only_capped(excess_value);
        }

        ReduceOnlyCapped {
            instrument: trade.instrument.clone(),
            trade_id: trade.id.clone(),
            order_id: trade.order_id.clone(),
            client_order_id,
            position_id: position_id.clone(),
            held,
            excess,
            excess_value,
            fees_unattributed,
            reduce_only,
            trades_free_base,
        }
    }

    /// Apply `trade`, as booked, to the position at `position_id`, and fold the position it
    /// closes, if any, into the tear sheet. A fill that moves no holding on an empty slot opens no
    /// position, so its fees are charged to the tear sheet instead.
    fn apply_to_position(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        position_id: &PositionId,
        contract_size: Decimal,
    ) -> Option<PositionExited<AssetKey, InstrumentKey>>
    where
        AssetKey: Debug + Clone,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        match self
            .position
            .update_from_trade_with_id(trade, position_id, contract_size)
        {
            TradeOutcome::Applied { exited } => {
                exited.inspect(|closed| self.tear_sheet.update_from_position(closed))
            }
            TradeOutcome::Unapplied { fees } => {
                self.record_fee_unattributed(trade, position_id, &fees);
                None
            }
        }
    }

    /// Which leg of a venue settlement an orderless `origin` is on this instrument, or `None` for
    /// a fill of an order. See the settlement fills section of [`Self::update_from_trade`].
    fn settlement_leg(&self, origin: TradeOrigin) -> Option<SettlementLeg> {
        match origin {
            TradeOrigin::Order | TradeOrigin::External => None,
            TradeOrigin::Liquidation | TradeOrigin::Adl | TradeOrigin::Expiry => {
                Some(SettlementLeg::Contract)
            }
            // Only the contract expires: the same origin on an instrument that never expires is
            // the shares the exercise or assignment delivered.
            TradeOrigin::Assignment | TradeOrigin::Exercise => {
                Some(if self.instrument.kind.expiry().is_some() {
                    SettlementLeg::Contract
                } else {
                    SettlementLeg::Delivery
                })
            }
            // An origin added later is treated as one that only reduces: applied to no position,
            // loudly, rather than opening one the venue may not hold.
            _ => Some(SettlementLeg::Contract),
        }
    }

    /// The hedged position a settlement fill that matched no order reduces, and what that
    /// position holds: the one open position on the side opposite the fill's. See the settlement
    /// fills section of [`Self::update_from_trade`].
    fn settlement_fill_position(
        &self,
        trade: &Trade<AssetKey, InstrumentKey>,
    ) -> Result<(PositionId, Decimal), SettlementFillUnplaced> {
        let reduces = match trade.side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        if trade.position_side.is_some_and(|named| named != reduces) {
            return Err(SettlementFillUnplaced::NamesTheSideItWouldGrow);
        }
        let mut on_side = self
            .position
            .positions
            .iter()
            .filter(|(_, position)| position.side == reduces);
        match (on_side.next(), on_side.next()) {
            (Some((position_id, position)), None) => {
                Ok((position_id.clone(), position.quantity_abs))
            }
            (None, _) => Err(SettlementFillUnplaced::PositionsOnSide(0)),
            (Some(_), Some(_)) => Err(SettlementFillUnplaced::PositionsOnSide(2 + on_side.count())),
        }
    }

    /// Updates the instrument state based on a new trade.
    ///
    /// This method handles:
    /// - Computing and applying the configured fee model to the trade.
    /// - Opening/updating the current position state based on a new trade.
    /// - Updating the internal [`TearSheetGenerator`] if a position is exited.
    ///
    /// # Hedging mode caveat
    ///
    /// In `OmsMode::Hedging`, position flips (a fill that crosses zero) are
    /// **undefined**. The current implementation re-inserts the flipped
    /// opposite-direction position under the same `PositionId`, after which
    /// subsequent fills routed to that ID will update the wrong-direction
    /// position. Strategies running in Hedging mode must close existing
    /// positions explicitly rather than rely on flip semantics.
    ///
    /// # Routing by client order id in Hedging mode
    ///
    /// A fill is routed to its order's `PositionId` by its venue `OrderId` first: the index of
    /// venue order ids reports have named, a scan of the tracked orders, then
    /// [`Self::retired_routing`]. When those miss and the fill names a client order id
    /// ([`Trade::client_order_id`]), it is routed by that id:
    /// - to the tracked order of that id whose venue order id no report has named yet: one whose
    ///   open is unanswered, or which the venue accepted without assigning an id
    ///   ([`VenueOrderId::ClientAssigned`]), such as a Hyperliquid trigger order whose fill comes
    ///   before any order update naming its id. The fill's venue `OrderId` is then indexed to the
    ///   order, as a report naming it would, and the fills parked under it replay first;
    /// - to the tracked order of that id whose amend is unanswered, in the same way: a venue that
    ///   amends by replacing the order, as Hyperliquid does, can report a fill of the replacement
    ///   before anything else names its venue `OrderId`;
    /// - otherwise, to an order that retired with no venue `OrderId` indexed
    ///   ([`Self::retired_client_routing`]), whose venue `OrderId` the fill then adds to
    ///   [`Self::retired_routing`].
    ///
    /// The venue `OrderId` wins wherever the two disagree, so that a client order id a venue
    /// reuses (IBKR) does not pull an earlier order's late fill into a later order:
    /// - a fill whose venue `OrderId` is indexed to another order is not routed by its client order
    ///   id, and is logged at `warn!`;
    /// - a tracked order whose venue `OrderId` is known, from a report or an earlier fill, and
    ///   differs from the fill's does not take it, unless its amend is unanswered; the fill goes to
    ///   an earlier order retired under that client order id, if one is kept.
    ///
    /// Known limitation: while the later order's venue `OrderId` is not known at all, or an amend
    /// that may change it is unanswered, nothing tells its fill from an earlier order's late fill
    /// under the same client order id, if that earlier order's routing by venue `OrderId` was never
    /// kept or has been evicted. Such a fill goes to the later order, and its venue `OrderId` is
    /// indexed to it. Outside an amend, once a fill has taught a tracked
    /// order a venue `OrderId`, a fill naming a second, different venue `OrderId` for it is not
    /// routed by client order id: it is parked until a report names that id.
    ///
    /// A fill whose order has no `PositionId` chosen is not routed by client order id, and nothing
    /// is kept by client order id for an open the venue refused or never placed.
    ///
    /// # Unroutable fills in Hedging mode
    ///
    /// A fill whose `PositionId` cannot be resolved opens a position keyed by its raw exchange
    /// `OrderId`. That **splits the order's PnL across two position slots** — the fill starts a
    /// second position rather than joining the one its own order opened — and no later event
    /// rejoins them.
    ///
    /// Four things reach it:
    ///
    /// - The **late-fill window** documented on `cleanup_routing_tables`. Routing for a retired
    ///   order is demoted into [`Self::retired_routing`] rather than dropped, and this method
    ///   consults it once both live lookups have missed, so the window spans
    ///   [`MAX_RETIRED_ROUTING`] retirements per instrument instead of one. A fill for an order
    ///   retired beyond that bound still reaches the fallback.
    /// - The **corporate-action split path**, which deliberately drops a resting order's
    ///   `PositionId` mapping because retaining it would let a late fill reopen a position the
    ///   split floored to zero. This one is reachable by design, so the fallback is load-bearing
    ///   and no lifetime change removes it. Demotion cannot mask it either: demoting requires a
    ///   `PositionId` to join against, which is exactly what that path removed.
    /// - A fill of an order that retired with **no venue `OrderId` indexed**, when the fill names
    ///   no client order id, or names it beyond [`MAX_RETIRED_ROUTING`] such retirements (see the
    ///   routing by client order id, above).
    /// - A fill on the **new venue `OrderId` of an order whose amend is unanswered**, when the fill
    ///   names no client order id. Until the answer, it cannot be told from an external order's.
    ///
    /// The last two reach it only while no other order awaits its venue `OrderId`. While one does,
    /// the fill is parked in [`Self::pending_fills`] instead. The amend's answer then books it,
    /// unless the order retired first. A parked fill that nothing claims is booked, and counted
    /// below, once no answer still to come can claim it: when a report, or the answer to a cancel
    /// or an amend, leaves no order whose open or amend is unanswered, or that was cancelled
    /// before its open's answer. So it is booked late, by as long as such requests overlap on the
    /// instrument.
    ///
    /// Two limits of that rule:
    /// - An order the venue accepted without assigning an id does not keep a fill waiting. A fill
    ///   of it that names no client order id is booked under its raw `OrderId`, though a later
    ///   report may name that id.
    /// - A fill that names a tracked order with a `PositionId`, on a venue `OrderId` no report has
    ///   named for it, stays parked until a report names that id. Once the order has retired, the
    ///   next report or answer that leaves nothing to claim it books it. A late fill of an earlier
    ///   order under the same client order id, whose routing was not kept, waits as long.
    ///
    /// A fill on the venue `OrderId` of a parked one that nothing else routes is parked with it, so
    /// the two are booked together and in the order they came.
    ///
    /// A fill of an order that retired with no `PositionId` is not parked while its venue
    /// `OrderId` is among those kept in [`Self::retired_without_position`]: one a report had
    /// named, of the last [`MAX_RETIRED_ROUTING`].
    ///
    /// What the caller is owed meanwhile is that it be visible, so each occurrence increments a
    /// counter on the [`TearSheetGenerator`] rather than only emitting a `warn!`:
    ///
    /// - [`TearSheet::fills_routed_by_fallback`](crate::statistic::summary::instrument::TearSheet::fills_routed_by_fallback)
    ///   — an order was found, but nothing said where its fills belong. This is the split.
    /// - [`TearSheet::fills_unmatched`](crate::statistic::summary::instrument::TearSheet::fills_unmatched)
    ///   — no order matched at all, so the fill is external or was reconciled away. One position
    ///   per external order is a defensible reading rather than a split.
    ///
    /// Both are `0` in `OmsMode::Netting`, where every fill keys to a single slot and no routing
    /// failure is possible. A consumer that reconciles positions should treat the first as an
    /// error signal and the second as expected only if it knows the account is traded elsewhere.
    /// The positions themselves are listed on
    /// [`TearSheet::fallback_positions`](crate::statistic::summary::instrument::TearSheet::fallback_positions),
    /// and both counters are summed onto
    /// [`TradingSummary`](crate::statistic::summary::TradingSummary) for the session.
    ///
    /// # A spot fee in the base asset
    ///
    /// On an [`InstrumentKind::Spot`] instrument, spot margin included, a fee the venue charged in
    /// the instrument's base asset leaves the account in base, so the position moves by the
    /// fill's signed quantity less the fee: a buy of `q` with a base fee `f` holds `q − f`, and a
    /// sell delivers `q + f`. A negative fee, a rebate, adds to the holding. PnL is still charged
    /// the fee's quote equivalent, its `fees_quote`, so a round trip's realised PnL is what the
    /// account made. Binance spot charges a buy's fee in base unless BNB pays it, so without this
    /// a long would be overstated by its fee, and a full-size close would ask to sell more than
    /// the account holds.
    ///
    /// - **The position is rounded toward zero to the quantity step.** A venue sells only whole
    ///   multiples of its step, so a position off the step could never be closed to flat. When
    ///   [`Instrument::quantity_step`] gives a step, the position the fill leaves is rounded toward
    ///   zero to it, and the remainder, less than one step, is left out of the position, in the
    ///   account's balance. A buy of 1 with a 0.1 % fee and a step of 0.01 holds 0.999, and the
    ///   position books 0.99. The fill is logged at DEBUG and counted on
    ///   [`TearSheet::fills_dust`](crate::statistic::summary::instrument::TearSheet::fills_dust).
    ///   - The remainder is held, not a cost. A long's is base the account holds, a short's base
    ///     still owed on the loan. The position books neither it nor the quote it cost, and PnL is
    ///     charged the venue's fee alone, so the position agrees with the account at the fill's
    ///     price. What the remainder gains or loses after that is the account's, not the
    ///     position's. Its quantity and its value at the fill's price are summed on
    ///     [`TearSheet::dust_quantity`](crate::statistic::summary::instrument::TearSheet::dust_quantity)
    ///     and
    ///     [`TearSheet::dust_value`](crate::statistic::summary::instrument::TearSheet::dust_value).
    ///   - A remainder this fill's fee did not create, as from a position already off the step, is
    ///     held the same way.
    ///   - Without a step, the position holds the exact quantity, 0.999 above, and a full-size
    ///     close can leave a remainder the venue will not sell.
    ///   - Each fill's remainder is rounded away on its own, so the balance can gather more than
    ///     one step of them over many fills, which no position holds. How much there is, and how
    ///     to sell it, is in
    ///     [`EngineState::free_base`](crate::engine::state::EngineState::free_base).
    /// - **A spot-margin short closed by a buy** keeps the fee as a residual short, since the fee
    ///   came out of the base that was to repay the loan. With a step, a residual below one step
    ///   is rounded away, as above, and the position closes. Buying more than the debt to cover
    ///   the fee leaves a long of the excess less the fee, once the excess is the larger, unless
    ///   the buy is reduce-only (below).
    /// - **A fee larger than the fill's quantity** moves the holding the other way: a buy whose
    ///   base fee exceeds its quantity sells the difference. A fee equal to it moves nothing: it is
    ///   charged to the open position's PnL. From flat it opens no position, so its quote
    ///   equivalent is charged to the instrument's tear sheet instead, as
    ///   [`TearSheet::fees_unattributed`](crate::statistic::summary::instrument::TearSheet::fees_unattributed),
    ///   which its PnL includes, and logged at `warn!`. Any other fill that moves no holding on an
    ///   empty position slot is booked the same way.
    /// - **Not a derivative.** A derivative's position is counted in contracts, and an inverse
    ///   contract pays its fees in the settlement coin, so a fee there never changes the quantity.
    ///   Nor is a fee in quote or a third asset, such as BNB.
    /// - **Only the fee the venue reported.** A fee from this state's own fee model is in quote,
    ///   so it reaches PnL alone.
    /// - **Not a capped settlement fill** (see below), which closes the whole position it reduces.
    ///
    /// [`Trade::holding_move`] is this rule, as a function a component mirroring positions
    /// outside the engine can call to agree with it.
    ///
    /// # Reduce-only fills
    ///
    /// A fill of an order sent with
    /// [`RequestOpen::reduce_only`](rustrade_execution::order::request::RequestOpen::reduce_only)
    /// never grows or flips the position it is routed to, whatever the venue did with the flag.
    /// After any base fee is netted, as above, a fill larger than the opposite position is cut so
    /// the position lands flat, and a fill against a flat position or one on its own side is
    /// applied to none. A margin repayment sized to cover interest, for one, is larger than the short it
    /// closes.
    /// - The part cut off, the excess, is applied to no position. Its value at the fill's price is
    ///   reported, not charged to PnL: the account still holds it, or the venue spent it.
    /// - The fill's fees are split in proportion. The position is charged the share of the move it
    ///   took, and the tear sheet's
    ///   [`fees_unattributed`](crate::statistic::summary::instrument::TearSheet::fees_unattributed)
    ///   the excess's share.
    /// - A cut position is not rounded to the quantity step: flat is on any step.
    /// - The fill is returned in [`AccountEventApplied::capped`], which the `Engine` emits as
    ///   [`EngineOutput::ReduceOnlyCapped`](crate::engine::EngineOutput::ReduceOnlyCapped), and
    ///   logged and counted by what its order was sent as:
    ///   - [`ReduceOnly::PositionAndFreeBase`] on a spot instrument, when the fill moved against
    ///     the position or found it flat: the excess is free base the order was sized to trade.
    ///     A sell's is base the account holds outside the position, such as the base-fee
    ///     remainder above; a buy's is base it owes outside a short, such as the loan's interest.
    ///     The size is the order's: the engine does not check it against the balance. Logged at
    ///     INFO, counted on
    ///     [`TearSheet::fills_free_base_traded`](crate::statistic::summary::instrument::TearSheet::fills_free_base_traded),
    ///     with its excess's value summed on
    ///     [`TearSheet::free_base_traded`](crate::statistic::summary::instrument::TearSheet::free_base_traded).
    ///   - Otherwise, [`ReduceOnly::Position`], a derivative, or a fill that only grows the
    ///     position it is routed to: the excess is a mistake, or a repayment sized above its
    ///     loan. Logged at WARN, counted on
    ///     [`TearSheet::fills_reduce_only_capped`](crate::statistic::summary::instrument::TearSheet::fills_reduce_only_capped),
    ///     with its excess's value summed on
    ///     [`TearSheet::reduce_only_excess`](crate::statistic::summary::instrument::TearSheet::reduce_only_excess).
    ///
    /// What the order was sent as comes from the request recorded in flight (see
    /// [`Self::reduce_only`]). A
    /// fill finds its order by [`Trade::client_order_id`], or failing that by the venue's order
    /// id, while the order is tracked or after it retired (see
    /// [`ReduceOnlyBook`]). A fill that reaches neither is applied in full: one
    /// whose venue names no client order id and that arrives before the order is acknowledged.
    /// So is a fill of an order this state did not send, such as one restored from a venue
    /// snapshot after a restart, and a late fill of a reduce-only order more than
    /// [`ReduceOnlyBook::RETIRED_CAPACITY`] retirements old.
    ///
    /// [`Trade::holding_move`] is this rule too.
    ///
    /// # Forced fills
    ///
    /// A fill of any [`TradeOrigin`] is applied the same way: the position really changed. One the
    /// venue forced ([`TradeOrigin::is_forced`]) is also logged at `warn!` and counted on
    /// [`TearSheet::fills_forced`](crate::statistic::summary::instrument::TearSheet::fills_forced).
    ///
    /// # Fills of orders this engine did not place
    ///
    /// A venue's account stream reports every fill on the account, whoever placed the order, and
    /// most venues cannot say which client did (see [`TradeOrigin`]). In `OmsMode::Netting` such a
    /// fill moves the netting position like any other: nothing logs or counts it, as the engine
    /// cannot tell it from a fill of its own whose order it no longer tracks. A consumer that
    /// trades the account outside this engine, by hand or from another program, must keep those
    /// fills from it, or the engine holds a position the consumer never asked it to. A fill's
    /// [`Trade::client_order_id`] names the order it belongs to where the venue reports one.
    ///
    /// # Settlement fills
    ///
    /// In `OmsMode::Hedging`, a fill of any origin but [`Order`](TradeOrigin::Order) and
    /// [`External`](TradeOrigin::External) that matches none of this engine's orders is a venue
    /// settlement: a liquidation, auto-deleveraging, or an expiry, exercise or assignment. It
    /// moves a position the venue chose, so it is not given a position of its own. It reduces the
    /// position on the side opposite the fill's own: a sell reduces a long. When the venue names
    /// the position's side, in [`Trade::position_side`], it must be that side.
    /// - With exactly one open position on that side, the fill reduces it, by no more than the
    ///   position holds.
    /// - With none or several, the engine cannot tell which position the venue closed, so it
    ///   opens nothing rather than guess. Likewise when the venue names the side the fill would
    ///   grow, and for the part of a fill larger than the position it reduces.
    ///
    /// One exception: the share leg of an exercise or assignment, which is an
    /// [`Exercise`](TradeOrigin::Exercise) or [`Assignment`](TradeOrigin::Assignment) fill on an
    /// instrument that never expires, can open a position as well as reduce one. A put
    /// assignment buys shares the account may not hold. With no open position on the side it
    /// reduces, or when the venue names the side it grows, it opens a position of its own under
    /// its order id, logged at INFO. With several, it is applied to no position, as above.
    ///
    /// What is applied to no position is logged at ERROR and counted on
    /// [`TearSheet::fills_unallocated`](crate::statistic::summary::instrument::TearSheet::fills_unallocated):
    /// the engine's positions no longer match the venue's, so reconcile them.
    pub fn update_from_trade(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        self.replay_trade(trade, &[])
    }

    /// [`Self::update_from_trade`], with `trade` taken as sent as `reduce_only_fills` says, if it
    /// names it, whether or not this state finds its order. For a replica of the engine's state,
    /// which records no requests in flight and so cannot find the order's [`ReduceOnly`]: it passes
    /// the fills the engine's
    /// [`EngineOutput::ReduceOnlyCapped`](crate::engine::EngineOutput::ReduceOnlyCapped) outputs
    /// named for the event, each with its [`ReduceOnlyCapped::reduce_only`]. A fill the engine
    /// applied whole moves the position the same whether taken as reduce-only or not, so naming
    /// only the capped ones is enough.
    pub(crate) fn replay_trade(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) -> AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>
    where
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        if let Some(split) = &mut self.last_split {
            split.note_fill();
        }

        // Before routing, which can return early. Only a fill of origin `Order` is ever queued for
        // replay, so this counts each forced fill once.
        if trade.origin.is_forced() {
            self.note_forced_fill(trade);
        } else if trade.origin != TradeOrigin::Order {
            info!(
                instrument = ?trade.instrument,
                order_id = %trade.order_id,
                origin = %trade.origin,
                "fill of origin other than this engine's orders"
            );
        }

        // A settlement fill larger than the hedged position it reduces, capped at that position's
        // size.
        let mut capped_settlement = None;
        // What the fills parked for this fill's order did, when this fill taught the engine the
        // order's venue order id and they replayed before it.
        let mut replayed = AccountEventApplied::default();

        // Step 1: Resolve PositionId.
        //
        // Done BEFORE fee computation so we can return early (queue the fill) without
        // cloning the trade unnecessarily.
        //
        // In Netting mode the ID is always NETTING. In Hedging mode we use a two-level
        // lookup: first an O(1) reverse index (exchange_id → CID → PositionId), then a
        // fallback O(n) scan for orders not indexed.
        let position_id: PositionId = match self.position.mode {
            OmsMode::Netting => PositionId::NETTING,
            OmsMode::Hedging => {
                // Fast path: O(1) via the reverse index built in update_from_order_snapshot.
                let fast_cid = self.exchange_id_to_cid.get(&trade.order_id);
                let fast_pos_id = fast_cid.and_then(|cid| self.position_ids.get(cid)).cloned();

                if let Some(pos_id) = fast_pos_id {
                    pos_id
                } else {
                    // Slow path: O(active_orders) scan via find_map with early exit.
                    // Needed for any order not in the index (e.g., pre-existing at startup, or
                    // external orders). Covers every order reported working, whatever request of
                    // it is in flight: a fill on the id such an order holds is its fill, and one
                    // parked instead would wait for a report that has nothing to settle.
                    //
                    // Returns Option<Option<PositionId>>:
                    //   - None: no matching order found
                    //   - Some(None): match found but no position_id mapping
                    //   - Some(Some(pos_id)): match found with position_id
                    let matched = self.orders.iter().find_map(|(cid, order)| {
                        let open = order.state.open_meta()?;
                        (open.id.assigned() == Some(&trade.order_id))
                            .then(|| self.position_ids.get(cid).cloned())
                    });

                    match matched {
                        Some(Some(pos_id)) => pos_id,
                        Some(None) => {
                            // Found matching order but no position_id mapping. This occurs
                            // for external orders (placed outside this engine) or orders
                            // restored from exchange snapshot after restart. Route to a
                            // position keyed by the raw OrderId.
                            self.route_by_raw_order_id(trade)
                        }
                        None => {
                            // A fill of an order the lookups above did not find: one already
                            // retired, or one it names by client order id (see
                            // `route_unindexed`). Checked before the `OpenInFlight` buffer below,
                            // and that order matters: a buffered fill is only ever released by an
                            // ack for an order still tracked in `orders`, so a fill buffered for
                            // an already-retired order would never be replayed and never dropped.
                            if let Some(pos_id) =
                                self.route_unindexed(trade, &mut replayed, reduce_only_fills)
                            {
                                pos_id
                            } else {
                                // No working order matched. Two cases:
                                //
                                // (a) Fill-before-ack race: fill arrived before the REST ack
                                //     that maps its exchange OrderId to this order's ClientOrderId.
                                //     The order still awaits that ack (`OpenInFlight`, or
                                //     cancelled before it). Queue for replay after ack.
                                //
                                // (b) Truly external order (not submitted through this engine,
                                //     or removed by snapshot reconciliation). Fall back to raw
                                //     OrderId as a best-effort position key.
                                //
                                // Check for such an order only in this no-match case (avoids
                                // unnecessary scan when match is found in the common case).
                                //
                                // A fill the venue reports as anything but an order fill, such as
                                // a liquidation, is not for an order of this engine's, so it is
                                // never (a). Queued, it would wait for an ack that cannot come.
                                //
                                // Nor is a fill on an id already indexed: its order is known, with
                                // no `PositionId`, and has retired or moved to another id. No
                                // report settles that id again, so none would replay the fill.
                                //
                                // A fill on the id of one already parked waits with it, whatever
                                // is still unanswered: booked now, it would go to another position
                                // than the parked one the answer places.
                                let indexed = self.exchange_id_to_cid.contains_key(&trade.order_id);
                                let awaits_ack = trade.origin == TradeOrigin::Order
                                    && !indexed
                                    && (self
                                        .orders
                                        .values()
                                        .any(|order| awaits_venue_id(&order.state))
                                        || self
                                            .pending_fills
                                            .iter()
                                            .any(|parked| parked.order_id == trade.order_id));
                                if awaits_ack {
                                    debug!(
                                        order_id = %trade.order_id,
                                        "Hedging fill arrived before order ack — queuing for \
                                         replay after ack"
                                    );
                                    self.pending_fills.push(trade.clone());
                                    return AccountEventApplied::default();
                                }

                                let placed = self
                                    .settlement_leg(trade.origin)
                                    .map(|leg| (leg, self.settlement_fill_position(trade)));
                                if let Some((leg, placed)) = placed {
                                    let (pos_id, held) = match (leg, placed) {
                                        (_, Ok(placed)) => placed,
                                        (
                                            SettlementLeg::Delivery,
                                            Err(
                                                SettlementFillUnplaced::PositionsOnSide(0)
                                                | SettlementFillUnplaced::NamesTheSideItWouldGrow,
                                            ),
                                        ) => {
                                            let pos_id = PositionId::new(trade.order_id.0.clone());
                                            info!(
                                                instrument = ?trade.instrument,
                                                order_id = %trade.order_id,
                                                origin = %trade.origin,
                                                position_id = %pos_id,
                                                "share leg of a venue settlement reduces no \
                                                 position — opening one under its order id"
                                            );
                                            // Nothing to reduce, so no cap applies.
                                            (pos_id, trade.quantity.abs())
                                        }
                                        (_, Err(reason)) => {
                                            error!(
                                                instrument = ?trade.instrument,
                                                order_id = %trade.order_id,
                                                origin = %trade.origin,
                                                side = %trade.side,
                                                position_side = ?trade.position_side,
                                                quantity = %trade.quantity,
                                                %reason,
                                                "venue settlement fill matched no order and \
                                                 reduces no single position — applied to no \
                                                 position; reconcile positions"
                                            );
                                            self.tear_sheet.record_fill_unallocated();
                                            return AccountEventApplied::default();
                                        }
                                    };
                                    if trade.quantity.abs() > held {
                                        error!(
                                            instrument = ?trade.instrument,
                                            order_id = %trade.order_id,
                                            origin = %trade.origin,
                                            position_id = %pos_id,
                                            quantity = %trade.quantity,
                                            %held,
                                            "venue settlement fill is larger than the position \
                                             it reduces — the excess is applied to no position; \
                                             reconcile positions"
                                        );
                                        self.tear_sheet.record_fill_unallocated();
                                        capped_settlement = Some(capped_to(trade, held));
                                    }
                                    pos_id
                                } else if indexed {
                                    self.route_by_raw_order_id(trade)
                                } else {
                                    let pos_id = PositionId::new(trade.order_id.0.clone());
                                    warn!(
                                        order_id = %trade.order_id,
                                        position_id = %pos_id,
                                        "Hedging fill routing: no order match — opening new \
                                         position under raw order ID. Occurs for externally-placed \
                                         orders or orders removed by snapshot reconciliation."
                                    );
                                    // Counted separately from the case above: the cause is a fill this
                                    // engine has no order for, not a mapping it lost, and one position per
                                    // external order is a defensible outcome rather than a split.
                                    self.tear_sheet.record_fill_unmatched(&pos_id, || {
                                        format!("no order matched {}", trade.order_id)
                                    });
                                    pos_id
                                }
                            }
                        }
                    }
                }
            }
        };

        // From here, `trade` is the capped copy of a settlement fill larger than its position.
        let trade = capped_settlement.as_ref().unwrap_or(trade);

        // Step 2: Extract contract_size and apply fee model to the trade.
        //
        // contract_size is the multiplier for derivatives (options, futures, perpetuals).
        // For spot instruments this is 1. Used for both fee computation and PnL calculation.
        let contract_size = self.instrument.kind.contract_size();
        let quantity_before = self.position.quantity_signed(&position_id);

        let computed_fee = self.engine_fee(trade, contract_size);

        let augmented = (!computed_fee.is_zero()).then(|| {
            let mut with_fee = trade.clone();
            with_fee.fees.fees += computed_fee;
            // computed_fee is in quote terms, so it adds to the quote equivalent PnL charges even
            // when the venue's own fee has none (a fee in a third asset, or one the indexer zeroed).
            with_fee.fees.fees_quote =
                Some(trade.fees.fees_quote.unwrap_or(Decimal::ZERO) + computed_fee);
            with_fee
        });
        let effective_trade = augmented.as_ref().unwrap_or(trade);

        // Step 2b: Net a fee paid in the base asset from a spot fill's quantity, so the position
        // is what the account holds. Not for a capped settlement fill, which already closes the
        // whole position it reduces: netting would flip it by the fee, and its excess is reported
        // as unallocated.
        //
        // Only the fee the venue reported is netted, read from `trade`. What the engine's fee model
        // added in step 2 is a quote amount, summed into the same field whatever its asset.
        //
        // A reduce-only fill is also cut here so it neither grows nor flips the position. A
        // settlement fill is of no order of this engine's, so it is never reduce-only.
        let moved = match capped_settlement {
            None => {
                let reduce_only = reduce_only_fills
                    .iter()
                    .find(|(instrument, id, _)| *id == trade.id && *instrument == trade.instrument)
                    .map(|(_, _, reduce_only)| *reduce_only)
                    .or_else(|| self.reduce_only_order(trade).map(|order| order.reduce_only))
                    .unwrap_or_default();
                self.move_holding(
                    trade,
                    effective_trade,
                    &position_id,
                    quantity_before,
                    reduce_only,
                )
            }
            Some(_) => None,
        };
        let (netted, capped) = match moved {
            Some((netted, capped)) => (Some(netted), capped),
            None => (None, None),
        };
        // The fill as booked. Owned, for the `FillBooked` returned: the venue's own is copied only
        // when nothing above changed it.
        let mut booked = netted.or(augmented).unwrap_or_else(|| trade.clone());
        // A size, as a netted or cut quantity already is: the side gives the direction.
        booked.quantity = booked.quantity.abs();

        // Step 3: Update the position.
        //
        // Pass &position_id (not owned) so callers avoid one SmolStr heap-allocation
        // per fill in Hedging mode with UUID-length PositionIds (PERF-3).
        // Pass contract_size so PnL is computed with the correct multiplier.
        //
        // A fill that moves no holding on an empty slot opens no position, so no position can
        // carry its fee: the tear sheet does.
        //
        // A reduce-only fill cut to nothing touches no position: its fees are already charged to
        // the tear sheet.
        let applies_nothing = capped.is_some() && booked.quantity.is_zero();
        let exited = if applies_nothing {
            None
        } else {
            self.apply_to_position(&booked, &position_id, contract_size)
        };
        let quantity_after = self.position.quantity_signed(&position_id);

        // Step 4: Cleanup — remove CID→PositionId entries for the closed position,
        // but only for CIDs no longer tracked in orders.0.
        //
        // Multiple CIDs may reference the same position_id in Hedging mode (e.g., an
        // opening order and one or more closing orders all routing to the same PositionId).
        // Removing all matching entries indiscriminately would prune routing for still-active
        // closing orders; their subsequent fills would fall through to the raw-OrderId
        // fallback and open spurious positions. Preserving entries for CIDs still in
        // orders.0 ensures correct routing for any pending fills on those orders.
        if exited.is_some() {
            self.position_ids
                .retain(|cid, v| *v != position_id || self.orders.0.contains_key(cid));
        }

        // Step 5: Advance the order this fill was against.
        //
        // Deliberately last. Advancing may retire the order, and every step above needs it still
        // tracked: the routing resolved in step 1 reads it, and step 4's join asks whether its CID
        // is still present. The same ordering an execution and its order snapshot are emitted in --
        // the execution first -- for the same reason.
        //
        // Only a venue that reports the order's cumulative alongside the execution reaches this;
        // `None` means the venue does not, and the order's state must still be learned from a
        // snapshot or a reconciliation fetch.
        if let Some(reported) = trade.order_filled_quantity {
            let cid = self.tracked_order_cid(&trade.order_id).cloned();

            if let Some(cid) = cid
                && self
                    .orders
                    .update_from_fill(&cid, &trade.order_id, reported)
            {
                // The order was untracked, so the routing that pointed at it is now stale. This is
                // the same obligation a terminal order snapshot discharges.
                self.cleanup_routing_tables();
            }
        }

        let fill = FillBooked {
            trade: booked,
            position_id,
            quantity_before,
            quantity_after,
        };
        replayed.push_fill(fill, capped, exited);
        replayed
    }

    /// Where a Hedging fill that no lookup by venue order id placed is routed by the client order
    /// id it names, if anywhere. See the routing by client order id section of
    /// [`Self::update_from_trade`].
    fn client_id_route(&self, trade: &Trade<AssetKey, InstrumentKey>) -> Option<ClientIdRoute> {
        let cid = trade.client_order_id.as_ref()?;
        // Venue order id first: an id indexed to an order is that order's, whatever client order
        // id the fill names. The lookups by it have already said where it goes.
        if let Some(indexed) = self.exchange_id_to_cid.get(&trade.order_id) {
            if indexed != cid {
                warn!(
                    order_id = %trade.order_id,
                    %cid,
                    %indexed,
                    "Hedging fill names a client order id other than the order its venue order id \
                     is indexed to — not routed by client order id"
                );
            }
            return None;
        }
        let Some(tracked_order) = self.orders.tracked(cid) else {
            return self.retired_client(cid);
        };
        let order = &tracked_order.order;
        let tracked = || {
            self.position_ids
                .get(cid)
                .map(|position_id| ClientIdRoute::Tracked(cid.clone(), position_id.clone()))
        };
        // Not the fill's own venue order id: a tracked order holding that was found before this.
        match order.state.open_meta().and_then(|open| open.id.assigned()) {
            // The venue may have moved the order to a new id and filled it there before answering
            // the amend.
            _ if is_amending(&order.state) => tracked(),
            // An earlier fill already taught the order a venue order id, and not this fill's, which
            // the check above found unindexed: the fill is of an earlier order under the same
            // client order id.
            //
            // The ids the order was replaced from are indexed too, and say nothing of the one it
            // has now, as after an amend whose answer named none. Only the latest of them are
            // remembered: one forgotten reads as taught, and the fill is not routed here.
            None if self
                .exchange_id_to_cid
                .iter()
                .any(|(id, held)| held == cid && !tracked_order.superseded_ids().contains(id)) =>
            {
                self.retired_client(cid)
            }
            // No report has named the tracked order's venue order id: the fill names the order.
            None => tracked(),
            // The tracked order is another venue order: the fill is of an earlier order under the
            // same client order id, as a venue reusing client order ids reports it.
            Some(_) => self.retired_client(cid),
        }
    }

    /// The position of a Hedging fill whose venue order id neither the index nor the scan of
    /// tracked orders found, if it can be routed without waiting for a report: by
    /// [`Self::retired_routing`], to its raw `OrderId` when it is one of
    /// [`Self::retired_without_position`], or else by the client order id it names
    /// ([`Self::client_id_route`]), learning its venue order id. That id is indexed to a tracked
    /// order, the fills parked under it replaying into `replayed` first, or added to
    /// [`Self::retired_routing`] for a retired one.
    fn route_unindexed(
        &mut self,
        trade: &Trade<AssetKey, InstrumentKey>,
        replayed: &mut AccountEventApplied<AssetKey, InstrumentKey, ExchangeKey>,
        reduce_only_fills: &[(InstrumentKey, TradeId, ReduceOnly)],
    ) -> Option<PositionId>
    where
        AssetKey: Debug + Clone + SameAsset,
        InstrumentKey: Debug + Clone + PartialEq,
    {
        // A fill for an order this engine has already retired. Its live routing was pruned when
        // the order left `orders`, but `cleanup_routing_tables` demoted it rather than dropping
        // it, so the `PositionId` the strategy chose is still recoverable and the order's PnL
        // stays in one slot.
        if let Some(position_id) = self.retired_routing.get(&trade.order_id).cloned() {
            debug!(
                order_id = %trade.order_id,
                %position_id,
                "Hedging fill arrived after its order retired — routed by retired-order routing"
            );
            return Some(position_id);
        }
        // A retired order's too, but one that had no `PositionId`: nothing to join, and no answer to
        // wait for.
        if self.retired_without_position.contains(&trade.order_id) {
            return Some(self.route_by_raw_order_id(trade));
        }
        // A fill naming its order needs no answer to say whose it is.
        let position_id = match self.client_id_route(trade)? {
            ClientIdRoute::Tracked(cid, position_id) => {
                debug!(
                    order_id = %trade.order_id,
                    %cid,
                    %position_id,
                    "Hedging fill names its order's client order id before any report named the \
                     fill's venue order id — routed by client order id, and the venue order id \
                     indexed"
                );
                // Learned as a report naming the id would teach it. Fills parked under it came
                // first, so they replay first.
                self.settle_venue_id(
                    cid,
                    trade.order_id.clone(),
                    None,
                    replayed,
                    reduce_only_fills,
                );
                position_id
            }
            ClientIdRoute::Retired(position_id) => {
                debug!(
                    order_id = %trade.order_id,
                    %position_id,
                    "Hedging fill of an order retired with no venue order id known — routed by \
                     client order id"
                );
                // So a later fill naming only the venue order id routes.
                insert_bounded(
                    &mut self.retired_routing,
                    trade.order_id.clone(),
                    position_id.clone(),
                );
                position_id
            }
        };
        Some(position_id)
    }

    /// The position keyed by the raw `OrderId` of `trade`, for a fill whose order is known but has
    /// no `PositionId`.
    ///
    /// Counted, not just logged: this splits the order's PnL across two position slots, and a log
    /// line is not something a consumer can reconcile against after the fact.
    fn route_by_raw_order_id(&mut self, trade: &Trade<AssetKey, InstrumentKey>) -> PositionId {
        let position_id = PositionId::new(trade.order_id.0.clone());
        warn!(
            order_id = %trade.order_id,
            %position_id,
            "Hedging fill: order found but no position_id mapping — using raw OrderId as position \
             key"
        );
        self.tear_sheet
            .record_fill_routed_by_fallback(&position_id, || {
                format!("no PositionId mapping for order {}", trade.order_id)
            });
        position_id
    }

    /// The route [`Self::retired_client_routing`] keeps for `cid`, if any.
    fn retired_client(&self, cid: &ClientOrderId) -> Option<ClientIdRoute> {
        self.retired_client_routing
            .get(cid)
            .cloned()
            .map(ClientIdRoute::Retired)
    }

    /// Updates the instrument state based on a new market event.
    ///
    /// If the market event has a price associated with it (eg/ `PublicTrade`, `OrderBookL1`), each
    /// open [`Position`](super::position::Position) has its `pnl_unrealised` re-calculated and its
    /// `time_exchange_update` advanced to the event's exchange timestamp.
    pub fn update_from_market(
        &mut self,
        event: &MarketEvent<InstrumentKey, InstrumentData::MarketEventKind>,
    ) where
        InstrumentData: InstrumentDataState<ExchangeKey, AssetKey, InstrumentKey>,
    {
        self.data.process(event);

        let Some(price) = self.data.price() else {
            return;
        };

        // The event is dispatched to this instrument, so `self.instrument` names it. Unlike the
        // generic `InstrumentKey`, `InstrumentNameInternal` is unconditionally `Display` — so the
        // diagnostic needs no `Debug` bound on the public method and logs a readable name
        // (`btc_usdt`) rather than an opaque index.
        let instrument = &self.instrument.name_internal;

        for position in self.position.positions.values_mut() {
            // A market fact landed regardless of whether the derived PnL turned out to be
            // representable, so advance the update clock unconditionally. This also finally
            // honours `Position::time_exchange_update`'s documented contract that a market-price
            // update advances it (previously no code did).
            position.time_exchange_update = event.time_exchange;

            if position.update_pnl_unrealised(price) == PnlUnrealisedUpdate::Overflowed {
                warn!(
                    %instrument,
                    %price,
                    "pnl_unrealised recompute overflowed Decimal; holding last-good value"
                );
            }
        }
    }
}

pub fn generate_unindexed_instrument_account_snapshot<
    InstrumentData,
    ExchangeKey,
    AssetKey,
    InstrumentKey,
>(
    exchange: ExchangeId,
    state: &InstrumentState<InstrumentData, ExchangeKey, AssetKey, InstrumentKey>,
) -> InstrumentAccountSnapshot<ExchangeId, AssetNameExchange, InstrumentNameExchange>
where
    ExchangeKey: Debug + Clone,
    InstrumentKey: Debug + Clone,
{
    let InstrumentState {
        key: _,
        instrument,
        tear_sheet: _,
        position: _,
        orders,
        data: _,
        fee_model: _,
        expiry_handling: _,
        expiration_processed: _,
        corporate_actions_processed: _,
        last_split: _,
        position_ids: _,
        pending_fills: _,
        exchange_id_to_cid: _,
        retired_routing: _,
        retired_client_routing: _,
        retired_without_position: _,
        reduce_only: _,
        orders_open_at_resync: _,
    } = state;

    InstrumentAccountSnapshot {
        instrument: instrument.name_exchange.clone(),
        orders: orders
            .orders()
            .filter_map(|order| {
                let Order {
                    key,
                    side,
                    price,
                    quantity,
                    kind,
                    time_in_force,
                    state: ActiveOrderState::Open(open),
                } = order
                else {
                    return None;
                };

                Some(OrderReport::state_only(Order {
                    key: OrderKey {
                        exchange,
                        instrument: instrument.name_exchange.clone(),
                        strategy: key.strategy.clone(),
                        cid: key.cid.clone(),
                    },
                    side: *side,
                    price: *price,
                    quantity: *quantity,
                    kind: *kind,
                    time_in_force: *time_in_force,
                    state: OrderState::active(open.clone()),
                }))
            })
            .collect(),
        // The engine's own record, not a read of the venue: it leaves out orders in flight, and
        // may still hold orders the venue has finished.
        orders_complete: false,
        // The engine does not know the venue's position.
        position: PositionReport::Unreported,
        isolated: None,
    }
}

/// Generates an indexed [`InstrumentStates`]. Uses default values for
pub fn generate_indexed_instrument_states<'a, FnPosMan, FnOrders, FnInsData, InstrumentData>(
    instruments: &'a IndexedInstruments,
    time_engine_start: Timestamp,
    position_manager_init: FnPosMan,
    orders_init: FnOrders,
    instrument_data_init: FnInsData,
) -> InstrumentStates<InstrumentData>
where
    FnPosMan: Fn() -> PositionManager,
    FnOrders: Fn() -> Orders,
    FnInsData: Fn(
        &'a Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>,
    ) -> InstrumentData,
{
    InstrumentStates(
        instruments
            .instruments()
            .iter()
            .map(|instrument| {
                (
                    instrument.value.name_internal.clone(),
                    InstrumentState {
                        key: instrument.key,
                        instrument: instrument
                            .value
                            .clone()
                            .map_exchange_key(|exchange| exchange.key),
                        tear_sheet: TearSheetGenerator::init(time_engine_start),
                        position: position_manager_init(),
                        orders: orders_init(),
                        data: instrument_data_init(instrument),
                        fee_model: FeeModelConfig::default(),
                        expiry_handling: ExpiryHandling::default(),
                        expiration_processed: false,
                        corporate_actions_processed: FnvHashSet::default(),
                        last_split: None,
                        position_ids: FnvHashMap::default(),
                        pending_fills: Vec::new(),
                        exchange_id_to_cid: FnvHashMap::default(),
                        retired_routing: FnvIndexMap::default(),
                        retired_client_routing: FnvIndexMap::default(),
                        retired_without_position: FnvIndexSet::default(),
                        reduce_only: ReduceOnlyBook::default(),
                        orders_open_at_resync: FnvHashMap::default(),
                    },
                )
            })
            .collect(),
    )
}

/// Record fill routing for a retired order in `map`, one of [`InstrumentState::retired_routing`]
/// and [`InstrumentState::retired_client_routing`], evicting the oldest entry at
/// [`MAX_RETIRED_ROUTING`].
///
/// Re-recording a key already present, such as a venue order id indexed again after an earlier
/// retirement, refreshes its `PositionId` without moving it in the insertion order and without
/// growing the map, which `IndexMap::insert` gives for free.
fn insert_bounded<Key>(map: &mut FnvIndexMap<Key, PositionId>, key: Key, position_id: PositionId)
where
    Key: std::hash::Hash + Eq + std::fmt::Display,
{
    if !map.contains_key(&key)
        && map.len() >= MAX_RETIRED_ROUTING
        && let Some((evicted, evicted_position)) = map.shift_remove_index(0)
    {
        debug!(
            %evicted,
            evicted_position_id = %evicted_position,
            capacity = MAX_RETIRED_ROUTING,
            "Retired-order fill routing at capacity — evicting oldest retirement. A fill \
             for the evicted order would now open a position under its raw order ID."
        );
    }

    map.insert(key, position_id);
}

/// [`insert_bounded`] for [`InstrumentState::retired_without_position`].
fn insert_id_bounded(ids: &mut FnvIndexSet<OrderId>, id: OrderId) {
    if !ids.contains(&id)
        && ids.len() >= MAX_RETIRED_ROUTING
        && let Some(evicted) = ids.shift_remove_index(0)
    {
        debug!(
            %evicted,
            capacity = MAX_RETIRED_ROUTING,
            "Ids of retired orders with no PositionId at capacity — evicting the oldest. A fill \
             for the evicted order would now count as matching no order."
        );
    }

    ids.insert(id);
}

/// Where [`InstrumentState::update_from_trade`] routes a Hedging fill by the client order id it
/// names.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ClientIdRoute {
    /// To the tracked order of that client order id, whose venue order id no report has named, or
    /// which an amend in flight may have moved to a new one:
    /// the fill names it, and the order's position.
    Tracked(ClientOrderId, PositionId),
    /// To the position of an order that retired with no venue order id indexed.
    Retired(PositionId),
}

/// Which leg of a venue settlement an orderless fill is on. See the settlement fills section of
/// [`InstrumentState::update_from_trade`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettlementLeg {
    /// A fill on the position the venue settles: a liquidation, auto-deleveraging or expiry, or
    /// the exercise or assignment of a contract that expires. It only reduces.
    Contract,
    /// The share leg of an exercise or assignment, on an instrument that never expires. It can
    /// open a position as well as reduce one.
    Delivery,
}

/// Why a hedged settlement fill that matched no order was applied to no position. See the
/// settlement fills section of [`InstrumentState::update_from_trade`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettlementFillUnplaced {
    /// The venue named the position side the fill would grow, not reduce.
    NamesTheSideItWouldGrow,
    /// The side the fill reduces holds this many open positions, not one.
    PositionsOnSide(usize),
}

impl std::fmt::Display for SettlementFillUnplaced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NamesTheSideItWouldGrow => {
                write!(f, "the venue names the position side it would grow")
            }
            Self::PositionsOnSide(open) => {
                write!(f, "{open} open positions on the side it reduces")
            }
        }
    }
}

/// `trade` cut to `held`, keeping its sign, with its fees cut in proportion. `held` is less than
/// `trade.quantity.abs()`.
fn capped_to<AssetKey, InstrumentKey>(
    trade: &Trade<AssetKey, InstrumentKey>,
    held: Decimal,
) -> Trade<AssetKey, InstrumentKey>
where
    AssetKey: Clone,
    InstrumentKey: Clone,
{
    // `trade.quantity.abs() > held >= 0`, so the division is defined and the share below one.
    let share = held / trade.quantity.abs();
    let mut capped = trade.clone();
    capped.quantity = if trade.quantity.is_sign_negative() {
        -held
    } else {
        held
    };
    capped.fees.fees *= share;
    capped.fees.fees_quote = capped.fees.fees_quote.map(|fees| fees * share);
    capped
}

/// The period of `flow` when it is the charge on a new loan and its producer gave one.
fn on_borrow_period<AssetKey, InstrumentKey>(
    flow: &CashFlow<AssetKey, InstrumentKey>,
) -> Option<CashFlowPeriod> {
    match flow.kind {
        CashFlowKind::MarginInterest {
            timing: Some(InterestTiming::OnBorrow),
            ..
        } => flow.period,
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // test code: panics acceptable
mod tests {
    use super::*;
    use crate::engine::state::{
        EngineState, fee::FeeConversionOutcome, order::in_flight_recorder::InFlightRequestRecorder,
    };
    use jiff::SignedDuration;
    use rust_decimal_macros::dec;
    use rustrade_execution::{
        cash_flow::CashFlowLoan,
        error::{ApiError, CancelRefusal, ConnectivityError, OrderError},
        order::{
            OrderKind, TimeInForce,
            amend::{AmendPatch, AmendTarget, Amended, RequestAmend},
            id::{ClientOrderId, OrderId, PositionId, StrategyId, VenueOrderId},
            report::{Replaces, ReportedTerms},
            request::{OrderRequestAmend, OrderRequestCancel, ReduceOnly, RequestCancel},
            state::{CancelInFlight, Cancelled, Expired, Filled, Open, OpenInFlight},
        },
        trade::{AssetFees, Trade, TradeId},
    };
    use rustrade_instrument::{
        instrument::spec::{
            InstrumentSpec, InstrumentSpecNotional, InstrumentSpecPrice, InstrumentSpecQuantity,
            OrderQuantityUnits,
        },
        test_utils::instrument as test_instrument,
    };

    /// When a test's in-flight request was sent; no test here depends on its value.
    const TIME_SENT: Timestamp = Timestamp::MIN;

    const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;
    const TIME: Timestamp = Timestamp::MIN;

    /// Each booked fill's quantity, and its position's signed size before and after it.
    fn moves(fills: &[FillBooked]) -> Vec<(Decimal, Decimal, Decimal)> {
        fills
            .iter()
            .map(|fill| {
                (
                    fill.trade.quantity,
                    fill.quantity_before,
                    fill.quantity_after,
                )
            })
            .collect()
    }

    /// The single instrument every test here trades, as an owned [`InstrumentState`] in the
    /// requested [`OmsMode`].
    ///
    /// Built through [`EngineState::builder`] rather than as a struct literal so the routing tables
    /// start in exactly the state the engine gives them, and so a field added to
    /// [`InstrumentState`] later cannot bypass this harness — the real construction path chooses
    /// its initial value, not a literal here that would silently keep compiling.
    fn instrument_state(
        mode: OmsMode,
    ) -> InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> {
        let instruments = IndexedInstruments::new([test_instrument(EXCHANGE, "btc", "usdt")]);

        let state: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .oms_mode(mode)
            .time_engine_start(TIME)
            .build();

        state
            .instruments
            .0
            .into_iter()
            .next()
            .expect("builder was handed exactly one instrument")
            .1
    }

    /// An order snapshot in whichever `state` the caller needs, for the harness instrument.
    fn order(
        cid: ClientOrderId,
        state: OrderState<AssetIndex, InstrumentIndex>,
    ) -> Order<ExchangeIndex, InstrumentIndex, OrderState<AssetIndex, InstrumentIndex>> {
        Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("strategy"),
                cid,
            },
            side: Side::Buy,
            price: Some(dec!(100)),
            quantity: dec!(10),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state,
        }
    }

    /// A fill reported against exchange `order_id`, with zero fees so an assertion reads the
    /// routing outcome rather than the fee model.
    /// The cumulative filled quantity the engine currently tracks for `cid`, or `None` if the
    /// order is no longer tracked.
    fn tracked_filled(
        state: &InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
    ) -> Option<Decimal> {
        match &state.orders.get(cid)?.state {
            ActiveOrderState::Open(open) => Some(open.filled_quantity),
            _ => None,
        }
    }

    /// A venue that reports the order's cumulative on the fill advances the order from the fill
    /// alone, with no order snapshot involved. Both OMS modes: `Netting` resolves its position
    /// without ever looking the order up, so the advance has to be independent of that lookup.
    #[test]
    fn a_fill_reporting_its_cumulative_advances_the_order() {
        for mode in [OmsMode::Netting, OmsMode::Hedging] {
            let mut state = instrument_state(mode);
            let cid = ClientOrderId::new("cid-1");
            let exchange_id = OrderId::new("ex-1");
            let position_id = PositionId::new("pos-1");
            rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

            assert_eq!(
                tracked_filled(&state, &cid),
                Some(Decimal::ZERO),
                "{mode:?}"
            );

            state.update_from_trade(&fill_reporting(
                exchange_id.clone(),
                Side::Buy,
                dec!(3),
                dec!(3),
            ));
            assert_eq!(tracked_filled(&state, &cid), Some(dec!(3)), "{mode:?}");

            // The second fill reports the running total, not its own size.
            state.update_from_trade(&fill_reporting(
                exchange_id.clone(),
                Side::Buy,
                dec!(4),
                dec!(7),
            ));
            assert_eq!(tracked_filled(&state, &cid), Some(dec!(7)), "{mode:?}");
        }
    }

    /// Advancing to a cumulative is idempotent. A re-delivered fill, or two arriving out of
    /// order, must not move the order backwards or double-count -- which is the whole reason the
    /// venue's running total is carried rather than each execution's size accumulated.
    #[test]
    fn a_redelivered_or_out_of_order_fill_cannot_move_the_order_backwards() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("ex-1");
        let position_id = PositionId::new("pos-1");
        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        let fill = fill_reporting(exchange_id.clone(), Side::Buy, dec!(5), dec!(5));
        state.update_from_trade(&fill);
        assert_eq!(tracked_filled(&state, &cid), Some(dec!(5)));

        state.update_from_trade(&fill);
        assert_eq!(
            tracked_filled(&state, &cid),
            Some(dec!(5)),
            "re-delivering the same fill must not advance the order"
        );

        state.update_from_trade(&fill_reporting(
            exchange_id.clone(),
            Side::Buy,
            dec!(2),
            dec!(2),
        ));
        assert_eq!(
            tracked_filled(&state, &cid),
            Some(dec!(5)),
            "a fill reporting an older cumulative must not move the order backwards"
        );
    }

    /// A fill that leaves nothing to fill retires the order, exactly as a snapshot reporting the
    /// same thing does. Previously only a snapshot could, so a venue that sent neither left a
    /// resting order behind that no longer existed at the exchange.
    #[test]
    fn a_fill_completing_the_order_retires_it() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("ex-1");
        let position_id = PositionId::new("pos-1");
        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        // The test order's quantity is 10.
        state.update_from_trade(&fill_reporting(
            exchange_id.clone(),
            Side::Buy,
            dec!(10),
            dec!(10),
        ));

        assert!(
            !state.orders.0.contains_key(&cid),
            "an order with nothing left to fill must not stay tracked"
        );
        assert!(
            !state.position_ids.contains_key(&cid),
            "retiring the order must prune the routing that referred to it"
        );
    }

    /// A fill can advance an order but never create one, so a fill arriving after its order
    /// retired is inert. An order *snapshot* in the same position reaches a vacant-entry arm that
    /// inserts, which is why that path needs a liveness gate at the client and this one does not.
    #[test]
    fn a_fill_for_a_retired_order_cannot_resurrect_it() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("ex-1");
        let position_id = PositionId::new("pos-1");
        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        state.update_from_trade(&fill_reporting(
            exchange_id.clone(),
            Side::Buy,
            dec!(10),
            dec!(10),
        ));
        assert!(!state.orders.0.contains_key(&cid), "precondition: retired");

        state.update_from_trade(&fill_reporting(
            exchange_id.clone(),
            Side::Buy,
            dec!(10),
            dec!(10),
        ));
        assert!(
            !state.orders.0.contains_key(&cid),
            "a fill must not re-insert an order that has retired"
        );
    }

    /// `None` means the venue did not report a cumulative -- not that nothing is filled. The
    /// order is left for a snapshot or a reconciliation fetch to update, exactly as before.
    #[test]
    fn a_fill_without_a_reported_cumulative_leaves_the_order_untouched() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("ex-1");
        let position_id = PositionId::new("pos-1");
        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));

        assert_eq!(
            tracked_filled(&state, &cid),
            Some(Decimal::ZERO),
            "a fill carrying no cumulative must not be read as one"
        );
    }

    fn fill(
        order_id: OrderId,
        side: Side,
        quantity: Decimal,
    ) -> Trade<AssetIndex, InstrumentIndex> {
        fill_inner(order_id, side, quantity, None)
    }

    /// A fill whose venue also reported the order's cumulative filled quantity.
    fn fill_reporting(
        order_id: OrderId,
        side: Side,
        quantity: Decimal,
        cumulative: Decimal,
    ) -> Trade<AssetIndex, InstrumentIndex> {
        fill_inner(order_id, side, quantity, Some(cumulative))
    }

    fn fill_inner(
        order_id: OrderId,
        side: Side,
        quantity: Decimal,
        order_filled_quantity: Option<Decimal>,
    ) -> Trade<AssetIndex, InstrumentIndex> {
        Trade::new(
            TradeId::new("trade"),
            order_id,
            InstrumentIndex(0),
            StrategyId::new("strategy"),
            TIME,
            side,
            dec!(100),
            quantity,
            order_filled_quantity,
            AssetFees {
                asset: AssetIndex(0),
                fees: Decimal::ZERO,
                fees_quote: Some(Decimal::ZERO),
            },
        )
    }

    /// Drive an order from submission to resting `Open` at the exchange, learning the
    /// `OrderId → ClientOrderId` mapping exactly as a venue ack would.
    ///
    /// `position_id` is what the strategy asked the fill to be booked against; passing `None`
    /// models an order this engine never submitted (external, or restored by reconciliation),
    /// which is precisely the state the raw-`OrderId` fallback exists to catch.
    fn rest_order_at_exchange(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        exchange_id: &OrderId,
        position_id: Option<&PositionId>,
    ) {
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));

        // `record_in_flight_open` writes this when the submitted request carries a `PositionId`.
        // It has to land while the CID is tracked in `orders.0`, or `cleanup_routing_tables`
        // prunes it on the very next snapshot.
        if let Some(position_id) = position_id {
            state.position_ids.insert(cid.clone(), position_id.clone());
        }

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id.clone()),
                TIME,
                Decimal::ZERO,
            )),
        )));
    }

    /// The `PositionId`s currently holding an open position, in map order.
    fn open_position_ids(
        state: &InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) -> Vec<PositionId> {
        state.position.positions.keys().cloned().collect()
    }

    // --- Routing that works -------------------------------------------------------------------
    //
    // These three pin the paths a correct fix must leave untouched.

    #[test]
    fn a_fill_routes_to_the_strategys_position_through_the_reverse_index() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");
        let position_id = PositionId::new("strategy-chosen");

        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        // Both tables are warm, so this is the O(1) fast path.
        assert_eq!(state.exchange_id_to_cid.get(&exchange_id), Some(&cid));
        assert_eq!(state.position_ids.get(&cid), Some(&position_id));

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![position_id],
            "a routable fill belongs to the position the strategy named"
        );
    }

    #[test]
    fn a_fill_routes_to_the_strategys_position_when_the_reverse_index_is_cold() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");
        let position_id = PositionId::new("strategy-chosen");

        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        // Evict only the reverse index, leaving the order resting and its PositionId mapped. This
        // is the state an order restored by snapshot reconciliation is in, and it forces the O(n)
        // scan rather than the fast path.
        state.exchange_id_to_cid.clear();

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![position_id],
            "the slow-path scan must reach the same position as the reverse index"
        );
    }

    #[test]
    fn a_fill_routes_to_the_strategys_position_while_its_cancel_is_in_flight() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");
        let position_id = PositionId::new("strategy-chosen");

        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        // A cancel is sent but not yet acked. The order is still working at the venue, so it can
        // still fill — the race the `CancelInFlight` arm of the scan exists for.
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(CancelInFlight {
                order: Some(Open::new(
                    VenueOrderId::Assigned(exchange_id.clone()),
                    TIME,
                    Decimal::ZERO,
                )),
                time_sent: TIME_SENT,
                open_sent: None,
                amend: None,
            }),
        )));

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![position_id],
            "a fill racing a cancel still belongs to the strategy's position"
        );
    }

    // --- The raw-`OrderId` fallback ------------------------------------------------------------
    //
    // Characterisation, not endorsement: these pin what the engine does today so a change to it is
    // visible as a diff here rather than as a silently different PnL split.

    #[test]
    fn a_fill_whose_order_lost_its_mapping_opens_a_position_under_the_raw_order_id() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");
        let position_id = PositionId::new("strategy-chosen");

        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));

        // Open a position the fill below ought to join.
        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));
        assert_eq!(open_position_ids(&state), vec![position_id.clone()]);

        // Now lose just the CID → PositionId mapping, with the order still resting and still
        // indexed. `Some(None)`: the scan finds the order but nothing says where its fills go.
        state.position_ids.remove(&cid);

        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![position_id, PositionId::new(exchange_id.0.clone())],
            "TODAY: the second fill opens a phantom position keyed by the raw exchange OrderId \
             instead of joining the position its own order opened, splitting the PnL across two \
             slots with only a warning to say so"
        );
    }

    #[test]
    fn a_fill_for_an_untracked_order_opens_a_position_under_the_raw_order_id() {
        let mut state = instrument_state(OmsMode::Hedging);
        let exchange_id = OrderId::new("oid-external");

        // No order at all: placed outside this engine, or dropped by snapshot reconciliation.
        // Nothing is `OpenInFlight`, so the fill cannot be queued for a later ack either.
        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![PositionId::new(exchange_id.0.clone())],
            "TODAY: an unroutable fill opens a position keyed by the raw exchange OrderId"
        );
        assert!(
            state.pending_fills.is_empty(),
            "with nothing in flight there is no ack to wait for, so the fill is not queued"
        );
    }

    // --- Fill-before-ack, which is routed correctly ---------------------------------------------

    #[test]
    fn a_fill_arriving_before_the_ack_is_queued_rather_than_routed() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");
        let position_id = PositionId::new("strategy-chosen");

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());

        // The websocket fill beats the REST ack, so no order carries this exchange OrderId yet.
        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));

        assert!(
            open_position_ids(&state).is_empty(),
            "the fill must not open a position before the ack says where it belongs"
        );
        assert_eq!(
            state.pending_fills.len(),
            1,
            "it is held until the ack supplies the OrderId → CID mapping"
        );
    }

    #[test]
    fn a_queued_fill_is_replayed_to_the_strategys_position_when_the_ack_lands() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");
        let position_id = PositionId::new("strategy-chosen");

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));

        // The ack arrives and carries the exchange OrderId, settling the mapping.
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id.clone()),
                TIME,
                dec!(4),
            )),
        )));

        assert!(
            state.pending_fills.is_empty(),
            "the ack drains everything queued against its OrderId"
        );
        assert_eq!(
            open_position_ids(&state),
            vec![position_id],
            "the replayed fill lands in the strategy's position, not under the raw OrderId"
        );
    }

    /// An immediate order can end in its own placement answer with part filled: `Expired` (Binance,
    /// Alpaca) or `Cancelled` (Alpaca, IBKR). A fill parked for it before that answer must be
    /// replayed by it, as for an answer reporting the order fully filled, or it stays parked for
    /// the rest of the run while the balance has moved.
    #[test]
    fn a_queued_fill_is_replayed_when_the_ack_ends_the_order_part_filled() {
        let exchange_id = OrderId::new("oid-1");
        let ends: [(&str, OrderState<AssetIndex, InstrumentIndex>); 2] = [
            (
                "expired",
                OrderState::inactive(Expired::new(exchange_id.clone(), TIME, Some(dec!(4)))),
            ),
            (
                "cancelled",
                OrderState::inactive(Cancelled::new(exchange_id.clone(), TIME, Some(dec!(4)))),
            ),
        ];
        for (end, ack) in ends {
            let mut state = instrument_state(OmsMode::Hedging);
            let cid = ClientOrderId::new("cid-1");
            let position_id = PositionId::new("strategy-chosen");

            state.update_from_state_only_snapshot(Snapshot(&order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )));
            state.position_ids.insert(cid.clone(), position_id.clone());
            state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));
            assert_eq!(state.pending_fills.len(), 1, "{end}: parked before the ack");

            state.update_from_state_only_snapshot(Snapshot(&order(cid.clone(), ack)));

            assert!(
                state.pending_fills.is_empty(),
                "{end}: the ack drains everything queued against its OrderId"
            );
            assert_eq!(
                open_position_ids(&state),
                vec![position_id],
                "{end}: the replayed fill lands in the strategy's position"
            );
        }
    }

    /// The answer to a cancel of `cid`: the venue cancelled the order `exchange_id`.
    fn cancel_answered(
        cid: &ClientOrderId,
        exchange_id: &OrderId,
    ) -> OrderResponseCancel<ExchangeIndex, AssetIndex, InstrumentIndex> {
        OrderResponseCancel {
            key: order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )
            .key,
            state: Ok(Cancelled::new(exchange_id.clone(), TIME, Some(dec!(4)))),
        }
    }

    /// An order awaiting its open's answer, with `position_id` chosen for it, the engine's cancel
    /// of it sent before that answer, and a fill of it parked first.
    fn cancel_sent_with_a_fill_parked(
        cid: &ClientOrderId,
        exchange_id: &OrderId,
        position_id: &PositionId,
    ) -> InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> {
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(CancelInFlight::new(None, TIME_SENT, None, None)),
        )));
        assert_eq!(state.pending_fills.len(), 1, "precondition: parked");
        state
    }

    /// A cancel sent before the open's answer leaves the order's venue id still to learn: the
    /// open's answer, working or ended, must still replay the fill parked for it.
    #[test]
    fn a_fill_parked_before_a_cancel_is_replayed_by_the_opens_answer() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let answers: [(&str, OrderState<AssetIndex, InstrumentIndex>); 3] = [
            (
                "open",
                OrderState::active(Open::new(
                    VenueOrderId::Assigned(exchange_id.clone()),
                    TIME,
                    dec!(4),
                )),
            ),
            (
                "cancelled",
                OrderState::inactive(Cancelled::new(exchange_id.clone(), TIME, Some(dec!(4)))),
            ),
            (
                "expired",
                OrderState::inactive(Expired::new(exchange_id.clone(), TIME, Some(dec!(4)))),
            ),
        ];
        for (answer, ack) in answers {
            let mut state = cancel_sent_with_a_fill_parked(&cid, &exchange_id, &position_id);

            state.update_from_state_only_snapshot(Snapshot(&order(cid.clone(), ack)));

            assert!(state.pending_fills.is_empty(), "{answer}: replayed");
            assert_eq!(
                open_position_ids(&state),
                vec![position_id.clone()],
                "{answer}: the fill lands in the strategy's position"
            );

            // A later fill of the order joins the same position, live or retired.
            state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(1)));
            assert_eq!(
                open_position_ids(&state),
                vec![position_id.clone()],
                "{answer}: a later fill routes to the same position"
            );
            assert_eq!(state.tear_sheet.fills_unmatched, 0, "{answer}");
        }
    }

    /// While the cancel waits, the order's venue id is still unknown, so a fill arriving then is
    /// parked for the open's answer too, not routed under its raw venue order id.
    #[test]
    fn a_fill_arriving_after_a_cancel_sent_before_the_opens_answer_is_parked() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = cancel_sent_with_a_fill_parked(&cid, &exchange_id, &position_id);

        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(1)));

        assert_eq!(state.pending_fills.len(), 2);
        assert!(open_position_ids(&state).is_empty());
    }

    /// A cancel answered before the open's answer names the venue order it ended, so the fills
    /// parked under that id are this order's: they are replayed to its position, and a later
    /// fill of it routes there too. One of another order, which nothing can claim any more, is
    /// booked under its own id.
    #[test]
    fn a_cancel_answer_replays_the_fills_parked_for_the_order_it_names() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = cancel_sent_with_a_fill_parked(&cid, &exchange_id, &position_id);
        // A fill of an order this engine never sent, parked meanwhile.
        state.update_from_trade(&fill(OrderId::new("oid-other"), Side::Buy, dec!(1)));

        state.update_from_cancel_response(&cancel_answered(&cid, &exchange_id));

        assert!(state.pending_fills.is_empty());
        let booked_under = |state: &InstrumentState<_, _, _, _>| {
            let mut ids = open_position_ids(state);
            ids.sort();
            ids
        };
        let positions = [PositionId::new("oid-other"), position_id.clone()];
        assert_eq!(booked_under(&state), positions);
        assert!(
            state.retired_client_routing.is_empty(),
            "kept by the venue id the answer names, not by client order id"
        );

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(1)));
        assert_eq!(booked_under(&state), positions);
        assert_eq!(state.position.quantity_signed(&position_id), dec!(5));
        assert_eq!(state.tear_sheet.fills_unmatched, 1, "the other order's");
    }

    /// A cancel answer that leaves the outcome unknown keeps the order awaiting its venue id, so
    /// the fills parked for it are kept for the answer that names it.
    #[test]
    fn a_cancel_answer_of_unknown_outcome_keeps_the_fills_parked() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = cancel_sent_with_a_fill_parked(&cid, &exchange_id, &position_id);

        state.update_from_cancel_response(&OrderResponseCancel {
            key: order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )
            .key,
            state: Err(OrderError::Connectivity(ConnectivityError::Timeout)),
        });

        assert_eq!(state.pending_fills.len(), 1, "kept");
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid,
            OrderState::inactive(Cancelled::new(exchange_id, TIME, Some(dec!(4)))),
        )));
        assert!(state.pending_fills.is_empty());
        assert_eq!(open_position_ids(&state), vec![position_id]);
    }

    /// A fill of `order_id` naming the client order id `cid`, as most venues report one.
    fn fill_naming(
        order_id: OrderId,
        cid: &ClientOrderId,
        side: Side,
        quantity: Decimal,
    ) -> Trade<AssetIndex, InstrumentIndex> {
        let mut trade = fill(order_id, side, quantity);
        trade.client_order_id = Some(cid.clone());
        trade
    }

    /// The answer to a cancel of `cid`: an error, `error`.
    fn cancel_refused_with(
        cid: &ClientOrderId,
        error: OrderError<AssetIndex, InstrumentIndex>,
    ) -> OrderResponseCancel<ExchangeIndex, AssetIndex, InstrumentIndex> {
        OrderResponseCancel {
            key: order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )
            .key,
            state: Err(error),
        }
    }

    /// A refused cancel of an order whose open is unanswered leaves the order awaiting that
    /// answer, so the fills parked for it stay parked and that answer replays them.
    #[test]
    fn a_refused_cancel_keeps_the_fills_parked_for_the_opens_answer() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = cancel_sent_with_a_fill_parked(&cid, &exchange_id, &position_id);

        state.update_from_cancel_response(&cancel_refused_with(
            &cid,
            OrderError::Rejected(ApiError::OrderRejected("in flight".to_owned())),
        ));

        assert_eq!(state.pending_fills.len(), 1, "kept");
        assert!(matches!(
            state.orders.get(&cid).map(|order| &order.state),
            Some(ActiveOrderState::OpenInFlight(_))
        ));
        assert_eq!(state.position_ids.get(&cid), Some(&position_id), "kept");

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid,
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id.clone()),
                TIME,
                dec!(4),
            )),
        )));
        assert!(
            state.pending_fills.is_empty(),
            "replayed by the open's answer"
        );
        assert_eq!(open_position_ids(&state), vec![position_id.clone()]);

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(1)));
        assert_eq!(open_position_ids(&state), vec![position_id]);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 0);
    }

    /// A cancel answered by an error proving the order ended, before any report named its venue
    /// id, retires it keeping its routing by client order id: a fill naming that id reaches its
    /// position, and teaches the venue id to the retired-order routing for a fill naming only it.
    #[test]
    fn a_cancel_answer_proving_the_order_ended_keeps_its_routing_by_client_order_id() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(CancelInFlight::new(None, TIME_SENT, None, None)),
        )));

        state.update_from_cancel_response(&cancel_refused_with(
            &cid,
            OrderError::Rejected(ApiError::OrderAlreadyFullyFilled),
        ));

        assert!(state.orders.get(&cid).is_none(), "retired");
        assert_eq!(
            state.retired_client_routing.get(&cid),
            Some(&position_id),
            "kept by client order id"
        );

        state.update_from_trade(&fill_naming(exchange_id.clone(), &cid, Side::Buy, dec!(4)));
        assert_eq!(open_position_ids(&state), vec![position_id.clone()]);
        assert_eq!(state.retired_routing.get(&exchange_id), Some(&position_id));

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(1)));
        assert_eq!(open_position_ids(&state), vec![position_id]);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
    }

    /// An order the venue accepted without assigning an id, such as a Hyperliquid trigger order,
    /// is working, so nothing parks for it. Its fill, naming the venue's id before any order
    /// update does, reaches the order's position by its client order id, and the venue id is
    /// indexed to the order for a fill naming only it.
    #[test]
    fn a_fill_of_an_order_the_venue_named_no_id_for_routes_by_its_client_order_id() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(VenueOrderId::ClientAssigned, TIME, Decimal::ZERO)),
        )));

        state.update_from_trade(&fill_naming(exchange_id.clone(), &cid, Side::Buy, dec!(4)));

        assert_eq!(open_position_ids(&state), vec![position_id.clone()]);
        assert_eq!(state.exchange_id_to_cid.get(&exchange_id), Some(&cid));

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(1)));
        assert_eq!(open_position_ids(&state), vec![position_id]);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 0);
    }

    /// An order the venue never named an id for, cancelled with the client order id standing in
    /// for it, retires with nothing indexed: a late fill naming its client order id still
    /// reaches its position.
    #[test]
    fn a_late_fill_of_an_order_retired_unnamed_routes_by_its_client_order_id() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(VenueOrderId::ClientAssigned, TIME, Decimal::ZERO)),
        )));
        state.update_from_cancel_response(&cancel_answered(&cid, &OrderId::new(cid.0.clone())));
        assert!(state.orders.get(&cid).is_none(), "retired");

        state.update_from_trade(&fill_naming(exchange_id, &cid, Side::Buy, dec!(4)));

        assert_eq!(open_position_ids(&state), vec![position_id]);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
    }

    /// A fill naming its order's client order id before the open is answered is routed at once,
    /// and the fills parked under its venue id, which came first, replay before it. The open's
    /// answer then has nothing left to replay.
    #[test]
    fn a_fill_naming_its_order_before_the_ack_replays_the_fills_parked_before_it() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        // A fill naming no client order id parks.
        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));
        assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

        let applied =
            state.update_from_trade(&fill_naming(exchange_id.clone(), &cid, Side::Buy, dec!(1)));

        assert!(state.pending_fills.is_empty(), "replayed");
        assert_eq!(
            moves(&applied.fills),
            [(dec!(4), dec!(0), dec!(4)), (dec!(1), dec!(4), dec!(5))],
            "the parked fill first"
        );
        assert_eq!(open_position_ids(&state), vec![position_id.clone()]);
        assert_eq!(
            state
                .position
                .positions
                .get(&position_id)
                .map(|position| position.quantity_abs),
            Some(dec!(5)),
            "both fills applied once"
        );

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid,
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id),
                TIME,
                dec!(5),
            )),
        )));
        assert_eq!(
            state
                .position
                .positions
                .get(&position_id)
                .map(|position| position.quantity_abs),
            Some(dec!(5)),
            "the ack replays nothing again"
        );
    }

    /// The venue order id wins over the client order id: a fill whose venue id is indexed to
    /// another order is not routed by the client order id it names. An order still holding it is
    /// found by the scan of working orders first. An id its order was moved from reaches the
    /// routing by client order id, which declines and says so. Either way the fill is booked under
    /// the raw id, that order having no position chosen, and not parked.
    #[test]
    fn a_fill_whose_venue_id_is_another_orders_is_not_routed_by_its_client_order_id() {
        let (cid, other, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            ClientOrderId::new("cid-other"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        for moved in [false, true] {
            let mut state = instrument_state(OmsMode::Hedging);
            // An order with no position chosen holds the venue id.
            rest_order_at_exchange(&mut state, &other, &exchange_id, None);
            if moved {
                let report = OrderReport::state_only(order(
                    other.clone(),
                    OrderState::active(Open::new(
                        VenueOrderId::Assigned(OrderId::new("oid-2")),
                        TIME,
                        Decimal::ZERO,
                    )),
                ))
                .with_replaces(Replaces::new(exchange_id.clone()));
                state.update_from_order_snapshot(Snapshot(&report));
            }
            state.update_from_state_only_snapshot(Snapshot(&order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )));
            state.position_ids.insert(cid.clone(), position_id.clone());

            let ((), events) = rustrade_instrument::test_utils::logs::capture(|| {
                state.update_from_trade(&fill_naming(
                    exchange_id.clone(),
                    &cid,
                    Side::Buy,
                    dec!(4),
                ));
            });

            assert!(
                !open_position_ids(&state).contains(&position_id),
                "{moved}: not routed to the order it names"
            );
            assert_eq!(
                state.exchange_id_to_cid.get(&exchange_id),
                Some(&other),
                "{moved}"
            );
            let declined = events.iter().any(|event| {
                event.level == tracing::Level::WARN
                    && event
                        .message()
                        .contains("names a client order id other than")
            });
            assert_eq!(declined, moved, "{moved}: {events:?}");
            assert!(state.pending_fills.is_empty(), "{moved}");
            assert_eq!(
                open_position_ids(&state),
                vec![PositionId::new(exchange_id.0.clone())],
                "{moved}"
            );
        }
    }

    /// A venue reusing client order ids: a late fill of an earlier order under the id, naming a
    /// venue id the tracked order does not hold, is not pulled into the tracked order. It goes to
    /// the earlier order's position when that order retired unnamed, and otherwise as before.
    #[test]
    fn a_fill_naming_a_reused_client_order_id_is_not_routed_to_the_later_order() {
        let (cid, old_id, new_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-old"),
            OrderId::new("oid-new"),
        );
        let (old_position, new_position) = (
            PositionId::new("position-old"),
            PositionId::new("position-new"),
        );
        for retired_unnamed in [false, true] {
            let mut state = instrument_state(OmsMode::Hedging);
            if retired_unnamed {
                state
                    .retired_client_routing
                    .insert(cid.clone(), old_position.clone());
            }
            rest_order_at_exchange(&mut state, &cid, &new_id, Some(&new_position));

            state.update_from_trade(&fill_naming(old_id.clone(), &cid, Side::Buy, dec!(4)));

            let expected = if retired_unnamed {
                old_position.clone()
            } else {
                PositionId::new(old_id.0.clone())
            };
            assert_eq!(
                open_position_ids(&state),
                vec![expected],
                "{retired_unnamed}"
            );
            assert_eq!(
                state.exchange_id_to_cid.get(&old_id),
                None,
                "{retired_unnamed}"
            );
        }
    }

    /// A fill on its tracked order's own venue id reaches that order's position though the index
    /// has lost the order and an amend of it is in flight, and not an earlier order's retired under
    /// the same client order id.
    #[test]
    fn a_fill_naming_its_tracked_orders_own_venue_id_is_not_routed_to_a_retired_order() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));
        state.orders.0.get_mut(&cid).expect("tracked").order.state =
            ActiveOrderState::AmendInFlight(rustrade_execution::order::state::AmendInFlight {
                order: Open::new(
                    VenueOrderId::Assigned(exchange_id.clone()),
                    TIME,
                    Decimal::ZERO,
                ),
                patch: AmendPatch::default().with_price(dec!(101)),
                time_sent: TIME_SENT,
            });
        state.exchange_id_to_cid.clear();
        state
            .retired_client_routing
            .insert(cid.clone(), PositionId::new("position-old"));

        state.update_from_trade(&fill_naming(exchange_id, &cid, Side::Buy, dec!(4)));

        assert_eq!(open_position_ids(&state), vec![position_id]);
    }

    /// An open the venue refused can have no fill, so nothing is kept for it by client order id:
    /// refusals, however many, evict no routing an order retired unnamed still needs.
    #[test]
    fn a_refused_open_keeps_no_routing_by_client_order_id() {
        let kept = (
            ClientOrderId::new("cid-unnamed"),
            PositionId::new("position-unnamed"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        state
            .retired_client_routing
            .insert(kept.0.clone(), kept.1.clone());

        for n in 0..=MAX_RETIRED_ROUTING {
            let cid = ClientOrderId::new(format!("cid-refused-{n}"));
            state.update_from_state_only_snapshot(Snapshot(&order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )));
            state
                .position_ids
                .insert(cid.clone(), PositionId::new(format!("position-{n}")));
            state.update_from_state_only_snapshot(Snapshot(&order(
                cid.clone(),
                OrderState::inactive(OrderError::Rejected(ApiError::OrderRejected(
                    "refused".to_owned(),
                ))),
            )));
            assert!(state.orders.get(&cid).is_none(), "{n}: retired");
        }

        assert_eq!(
            state.retired_client_routing.iter().collect::<Vec<_>>(),
            vec![(&kept.0, &kept.1)]
        );
    }

    /// A tracked order whose venue id an earlier fill taught it, though no report has named one,
    /// does not take a fill naming its client order id with another venue id: that is an earlier
    /// order's, under a reused client order id.
    #[test]
    fn a_fill_naming_another_venue_id_than_one_a_fill_taught_the_order_is_not_its() {
        let (cid, learned, other) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-learned"),
            OrderId::new("oid-other"),
        );
        let (position_id, old_position) = (
            PositionId::new("strategy-chosen"),
            PositionId::new("position-old"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(VenueOrderId::ClientAssigned, TIME, Decimal::ZERO)),
        )));
        state.update_from_trade(&fill_naming(learned.clone(), &cid, Side::Buy, dec!(4)));
        assert_eq!(state.exchange_id_to_cid.get(&learned), Some(&cid));
        state
            .retired_client_routing
            .insert(cid.clone(), old_position.clone());

        state.update_from_trade(&fill_naming(other.clone(), &cid, Side::Buy, dec!(1)));

        assert_eq!(open_position_ids(&state), vec![position_id, old_position]);
        assert_eq!(state.exchange_id_to_cid.get(&other), None);
    }

    /// An order with no position chosen is not routed by client order id: its fill before the
    /// ack parks as before.
    #[test]
    fn a_fill_naming_an_order_with_no_position_chosen_parks_as_before() {
        let (cid, exchange_id) = (ClientOrderId::new("cid-1"), OrderId::new("oid-1"));
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));

        state.update_from_trade(&fill_naming(exchange_id.clone(), &cid, Side::Buy, dec!(4)));

        assert_eq!(state.pending_fills.len(), 1);
        assert!(!state.exchange_id_to_cid.contains_key(&exchange_id));
    }

    /// An order whose venue id is indexed when it retires keeps its routing by that id alone:
    /// one acknowledged before it ended, and one its ending answer first names, as a simulated
    /// venue's orders always are. Nothing is kept by client order id.
    #[test]
    fn an_order_retired_with_its_venue_id_indexed_keeps_no_client_order_id_routing() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let ended =
            || OrderState::inactive(Cancelled::new(exchange_id.clone(), TIME, Some(dec!(4))));

        let mut acknowledged = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut acknowledged, &cid, &exchange_id, Some(&position_id));
        acknowledged.update_from_state_only_snapshot(Snapshot(&order(cid.clone(), ended())));

        let mut ended_on_ack = instrument_state(OmsMode::Hedging);
        ended_on_ack.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        ended_on_ack
            .position_ids
            .insert(cid.clone(), position_id.clone());
        ended_on_ack.update_from_state_only_snapshot(Snapshot(&order(cid.clone(), ended())));

        for (case, mut state) in [
            ("acknowledged", acknowledged),
            ("ended on ack", ended_on_ack),
        ] {
            // The next retirement demotes what the ending answer indexed.
            state.cleanup_routing_tables();
            assert!(state.retired_client_routing.is_empty(), "{case}");
            assert_eq!(
                state.retired_routing.get(&exchange_id),
                Some(&position_id),
                "{case}"
            );
        }
    }

    /// An open answered by a cancel's `Ok`, with no cancel recorded, settles its venue id as the
    /// open's own answer would.
    #[test]
    fn a_cancel_answer_for_an_unanswered_open_replays_its_parked_fills() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));

        state.update_from_cancel_response(&cancel_answered(&cid, &exchange_id));

        assert!(state.pending_fills.is_empty());
        assert_eq!(open_position_ids(&state), vec![position_id]);
    }

    /// An order acknowledged before its cancel already has its venue id indexed: the cancel's
    /// answer only retires it, leaving its routing to the retired-order map, and re-indexes
    /// nothing.
    #[test]
    fn a_cancel_answer_for_an_acknowledged_order_re_indexes_nothing() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &exchange_id, Some(&position_id));
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(CancelInFlight::new(
                Some(Open::new(
                    VenueOrderId::Assigned(exchange_id.clone()),
                    TIME,
                    Decimal::ZERO,
                )),
                TIME_SENT,
                None,
                None,
            )),
        )));

        state.update_from_cancel_response(&cancel_answered(&cid, &exchange_id));

        assert!(!state.position_ids.contains_key(&cid));
        assert!(!state.exchange_id_to_cid.contains_key(&exchange_id));
        assert_eq!(state.retired_routing.get(&exchange_id), Some(&position_id));
    }

    /// The fills a cancel answer replays are applied as any fill is, and what they did comes back
    /// to the caller: here, the position the parked fill closed.
    #[test]
    fn a_cancel_answer_returns_what_the_fills_it_replays_did() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = instrument_state(OmsMode::Hedging);
        let (opening_cid, opening_id) = (ClientOrderId::new("cid-0"), OrderId::new("oid-0"));
        rest_order_at_exchange(&mut state, &opening_cid, &opening_id, Some(&position_id));
        state.update_from_trade(&fill(opening_id, Side::Buy, dec!(4)));
        assert_eq!(open_position_ids(&state), vec![position_id.clone()]);

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id);
        state.update_from_trade(&fill(exchange_id.clone(), Side::Sell, dec!(4)));
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(CancelInFlight::new(None, TIME_SENT, None, None)),
        )));
        assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

        let applied = state.update_from_cancel_response(&cancel_answered(&cid, &exchange_id));

        assert!(
            applied.exited.is_some(),
            "the replayed sell closed the long"
        );
        assert!(open_position_ids(&state).is_empty());
    }

    /// Fills parked for an order whose cancel was sent before its open's answer are kept when
    /// another order's cancel is answered: that order's answer can still name them.
    #[test]
    fn another_orders_cancel_answer_keeps_fills_an_order_awaiting_its_answer_may_claim() {
        let (cid, exchange_id, position_id) = (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            PositionId::new("strategy-chosen"),
        );
        let mut state = cancel_sent_with_a_fill_parked(&cid, &exchange_id, &position_id);
        let (other_cid, other_id) = (ClientOrderId::new("cid-2"), OrderId::new("oid-2"));
        rest_order_at_exchange(&mut state, &other_cid, &other_id, None);
        state.update_from_state_only_snapshot(Snapshot(&order(
            other_cid.clone(),
            OrderState::active(CancelInFlight::new(
                Some(Open::new(
                    VenueOrderId::Assigned(other_id.clone()),
                    TIME,
                    Decimal::ZERO,
                )),
                TIME_SENT,
                None,
                None,
            )),
        )));

        state.update_from_cancel_response(&cancel_answered(&other_cid, &other_id));

        assert_eq!(
            state.pending_fills.len(),
            1,
            "still awaiting cid-1's answer"
        );
        state.update_from_cancel_response(&cancel_answered(&cid, &exchange_id));
        assert!(state.pending_fills.is_empty());
        assert_eq!(open_position_ids(&state), vec![position_id]);
    }

    /// A liquidation or an external fill is not for any order of this engine's, so an order of
    /// its own awaiting its ack must not hold it: that ack would never release it.
    #[test]
    fn a_fill_of_another_origin_is_not_queued_behind_an_order_awaiting_its_ack() {
        for origin in [TradeOrigin::Liquidation, TradeOrigin::External] {
            let mut state = instrument_state(OmsMode::Hedging);
            state.update_from_state_only_snapshot(Snapshot(&order(
                ClientOrderId::new("cid-1"),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )));

            state.update_from_trade(
                &fill(OrderId::new("venue-order"), Side::Sell, dec!(4)).with_origin(origin),
            );

            assert!(state.pending_fills.is_empty(), "{origin}");
            if origin.is_forced() {
                assert!(
                    open_position_ids(&state).is_empty(),
                    "{origin}: no long to reduce, so applied to no position"
                );
                assert_eq!(state.tear_sheet.fills_unallocated, 1);
            } else {
                assert_eq!(
                    open_position_ids(&state),
                    vec![PositionId::new("venue-order")],
                    "{origin}: applied, as an unmatched fill"
                );
                assert_eq!(state.tear_sheet.fills_unmatched, 1, "{origin}");
            }
        }
    }

    /// Hedged positions opened by external fills, one per `(id, quantity)`, each keyed by its id.
    fn hedged_positions(
        longs: &[(&str, Decimal)],
        shorts: &[(&str, Decimal)],
    ) -> InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> {
        let mut state = instrument_state(OmsMode::Hedging);
        for (side, positions) in [(Side::Buy, longs), (Side::Sell, shorts)] {
            for (id, quantity) in positions {
                state.update_from_trade(&fill(OrderId::new(*id), side, *quantity));
            }
        }
        state
    }

    fn held(
        state: &InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        id: &str,
    ) -> Option<Decimal> {
        state
            .position
            .positions
            .get(&PositionId::new(id))
            .map(|position| position.quantity_abs)
    }

    fn liquidation(side: Side, quantity: Decimal) -> Trade<AssetIndex, InstrumentIndex> {
        fill(OrderId::new("liquidation"), side, quantity).with_origin(TradeOrigin::Liquidation)
    }

    /// In Hedging mode a forced fill reduces the one position on the side it closes, not one of
    /// its own, whatever positions the other side holds.
    #[test]
    fn a_hedged_forced_fill_reduces_the_one_position_on_the_side_it_closes() {
        let mut state = hedged_positions(&[("long", dec!(5))], &[("short", dec!(3))]);

        let exited = state
            .update_from_trade(&liquidation(Side::Sell, dec!(2)))
            .exited;

        assert!(exited.is_none());
        assert_eq!(held(&state, "long"), Some(dec!(3)));
        assert_eq!(held(&state, "short"), Some(dec!(3)));
        assert_eq!(held(&state, "liquidation"), None, "no position of its own");
        assert_eq!(state.tear_sheet.fills_forced, 1);
        assert_eq!(state.tear_sheet.fills_unallocated, 0);
        assert_eq!(
            state.tear_sheet.fills_unmatched, 2,
            "only the two opening fills"
        );

        // A forced buy reduces the short, and the venue naming that side changes nothing.
        let exited = state
            .update_from_trade(&liquidation(Side::Buy, dec!(3)).with_position_side(Side::Sell))
            .exited;

        assert!(exited.is_some(), "the short is closed");
        assert_eq!(held(&state, "short"), None);
        assert_eq!(held(&state, "long"), Some(dec!(3)));
        assert_eq!(state.tear_sheet.fills_unallocated, 0);
    }

    /// When the side a forced fill closes holds no position, or several, the engine cannot tell
    /// which the venue closed: it opens nothing, and counts the fill.
    #[test]
    fn a_hedged_forced_fill_that_reduces_no_single_position_opens_nothing() {
        for longs in [&[][..], &[("a", dec!(2)), ("b", dec!(2))][..]] {
            let mut state = hedged_positions(longs, &[("short", dec!(3))]);
            let before = state.position.positions.clone();

            let applied = state.update_from_trade(&liquidation(Side::Sell, dec!(1)));

            assert!(applied.is_empty(), "applied to no position, so not booked");
            assert_eq!(state.position.positions, before, "{} longs", longs.len());
            assert_eq!(state.tear_sheet.fills_forced, 1);
            assert_eq!(state.tear_sheet.fills_unallocated, 1);
            assert_eq!(
                state
                    .tear_sheet
                    .generate(Decimal::ZERO, crate::statistic::time::Daily)
                    .fills_unallocated,
                1
            );
        }
    }

    /// A venue that names the side a forced fill would grow contradicts the fill: the engine
    /// applies it to no position.
    #[test]
    fn a_hedged_forced_fill_naming_the_side_it_would_grow_opens_nothing() {
        let mut state = hedged_positions(&[("long", dec!(5))], &[]);

        state.update_from_trade(&liquidation(Side::Sell, dec!(1)).with_position_side(Side::Sell));

        assert_eq!(held(&state, "long"), Some(dec!(5)));
        assert_eq!(state.position.positions.len(), 1);
        assert_eq!(state.tear_sheet.fills_unallocated, 1);
    }

    /// A forced fill reduces a hedged position even while an order of the engine's awaits its
    /// ack: it is not queued behind it.
    #[test]
    fn a_hedged_forced_fill_is_routed_while_an_order_awaits_its_ack() {
        let mut state = hedged_positions(&[("long", dec!(5))], &[]);
        state.update_from_state_only_snapshot(Snapshot(&order(
            ClientOrderId::new("cid-1"),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));

        state.update_from_trade(&liquidation(Side::Sell, dec!(2)));

        assert!(state.pending_fills.is_empty());
        assert_eq!(held(&state, "long"), Some(dec!(3)));
    }

    /// A forced fill reported with a negative quantity is measured by its size, so a large one is
    /// capped rather than flipping the position it reduces, and is booked at its size.
    #[test]
    fn a_hedged_forced_fill_with_a_negative_quantity_is_capped_by_its_size() {
        let mut state = hedged_positions(&[("long", dec!(2))], &[]);

        let applied = state.update_from_trade(&liquidation(Side::Sell, dec!(-5)));

        assert_eq!(moves(&applied.fills), [(dec!(2), dec!(2), dec!(0))]);
        let Some(exited) = applied.exited else {
            panic!("the long is closed");
        };
        assert_eq!(exited.quantity_abs_max, dec!(2));
        assert!(state.position.positions.is_empty(), "no short is opened");
        assert_eq!(state.tear_sheet.fills_forced, 1);
        assert_eq!(state.tear_sheet.fills_unallocated, 1);
    }

    /// A forced fill larger than the position it reduces closes that position and no more: the
    /// excess opens nothing on the other side, and is counted. Its fees are cut in proportion.
    #[test]
    fn a_hedged_forced_fill_larger_than_its_position_closes_it_and_opens_nothing() {
        let mut state = hedged_positions(&[("long", dec!(2))], &[]);
        let mut forced = liquidation(Side::Sell, dec!(5));
        forced.fees.fees = dec!(10);
        forced.fees.fees_quote = Some(dec!(10));

        let applied = state.update_from_trade(&forced);

        let Some(exited) = applied.exited else {
            panic!("the long is closed");
        };
        let [booked] = applied.fills.as_slice() else {
            panic!("one fill booked, got {:?}", applied.fills);
        };
        assert_eq!(booked.trade.quantity, dec!(2), "cut to the long");
        assert_eq!(booked.trade.fees.fees_quote, Some(dec!(4)));
        assert_eq!(
            (booked.quantity_before, booked.quantity_after),
            (dec!(2), dec!(0))
        );
        assert_eq!(exited.position_id, PositionId::new("long"));
        assert_eq!(exited.quantity_abs_max, dec!(2));
        assert_eq!(exited.fees_exit.fees, dec!(4), "two fifths of the fees");
        assert_eq!(exited.fees_exit.fees_quote, Some(dec!(4)));
        assert!(state.position.positions.is_empty(), "no short is opened");
        assert_eq!(state.tear_sheet.fills_forced, 1);
        assert_eq!(state.tear_sheet.fills_unallocated, 1);

        // Likewise a forced buy larger than the short it reduces.
        let mut state = hedged_positions(&[], &[("short", dec!(1))]);

        let exited = state
            .update_from_trade(&liquidation(Side::Buy, dec!(3)))
            .exited;

        assert_eq!(
            exited.map(|exited| exited.position_id),
            Some(PositionId::new("short"))
        );
        assert!(state.position.positions.is_empty(), "no long is opened");
    }

    /// Make the harness instrument an option, so it expires.
    fn as_option(
        mut state: InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) -> InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> {
        use rustrade_instrument::instrument::kind::option::{
            OptionContract, OptionExercise, OptionKind, OptionSettlement,
        };
        state.instrument.kind = InstrumentKind::Option(OptionContract {
            contract_size: Decimal::ONE,
            settlement_asset: state.instrument.underlying.quote,
            kind: OptionKind::Call,
            exercise: OptionExercise::American,
            settlement: OptionSettlement::Physical,
            expiry: TIME,
            strike: dec!(100),
        });
        state
    }

    fn venue_fill(
        origin: TradeOrigin,
        side: Side,
        quantity: Decimal,
    ) -> Trade<AssetIndex, InstrumentIndex> {
        fill(OrderId::new("venue"), side, quantity).with_origin(origin)
    }

    /// An expiry or exercise the venue reports on a contract that expires reduces the one hedged
    /// position it closes, as a forced fill does, without counting as forced.
    #[test]
    fn a_hedged_expiry_or_exercise_on_a_contract_reduces_its_position() {
        for origin in [TradeOrigin::Expiry, TradeOrigin::Exercise] {
            let mut state = as_option(hedged_positions(
                &[("long", dec!(2))],
                &[("short", dec!(1))],
            ));

            let exited = state
                .update_from_trade(&venue_fill(origin, Side::Sell, dec!(2)))
                .exited;

            assert!(exited.is_some(), "{origin}: the long is closed");
            assert_eq!(held(&state, "long"), None, "{origin}");
            assert_eq!(held(&state, "short"), Some(dec!(1)), "{origin}");
            assert_eq!(
                held(&state, "venue"),
                None,
                "{origin}: no position of its own"
            );
            assert_eq!(state.tear_sheet.fills_forced, 0, "{origin}");
            assert_eq!(state.tear_sheet.fills_unallocated, 0, "{origin}");
        }

        // With nothing on the side it closes, it opens nothing.
        let mut state = as_option(hedged_positions(&[("long", dec!(2))], &[]));
        state.update_from_trade(&venue_fill(TradeOrigin::Expiry, Side::Buy, dec!(1)));
        assert_eq!(held(&state, "venue"), None);
        assert_eq!(state.tear_sheet.fills_unallocated, 1);
    }

    /// An expiry only closes a contract, so on an instrument that never expires it opens nothing,
    /// unlike the share leg of an exercise or assignment.
    #[test]
    fn a_hedged_expiry_on_an_instrument_that_never_expires_opens_nothing() {
        let mut state = hedged_positions(&[("stock", dec!(100))], &[]);

        state.update_from_trade(&venue_fill(TradeOrigin::Expiry, Side::Buy, dec!(100)));

        assert_eq!(held(&state, "venue"), None, "no position of its own");
        assert_eq!(held(&state, "stock"), Some(dec!(100)));
        assert_eq!(state.tear_sheet.fills_unallocated, 1);
    }

    /// The share leg of an exercise or assignment, on an instrument that never expires, reduces
    /// the one position on the side it closes, as a covered call's assignment sells the shares
    /// held.
    #[test]
    fn a_hedged_share_leg_reduces_the_one_position_on_the_side_it_closes() {
        let mut state = hedged_positions(&[("stock", dec!(100))], &[]);

        let exited = state
            .update_from_trade(&venue_fill(TradeOrigin::Assignment, Side::Sell, dec!(100)))
            .exited;

        assert!(exited.is_some(), "the shares held are delivered");
        assert!(state.position.positions.is_empty());
        assert_eq!(state.tear_sheet.fills_forced, 1, "an assignment is forced");
        assert_eq!(state.tear_sheet.fills_unallocated, 0);
    }

    /// A share leg with nothing to reduce opens a position of its own, as a put's assignment buys
    /// shares the account did not hold. So does one whose venue names the side it grows.
    #[test]
    fn a_hedged_share_leg_with_nothing_to_reduce_opens_a_position() {
        for origin in [TradeOrigin::Assignment, TradeOrigin::Exercise] {
            let mut state = hedged_positions(&[], &[]);

            state.update_from_trade(&venue_fill(origin, Side::Buy, dec!(100)));

            assert_eq!(held(&state, "venue"), Some(dec!(100)), "{origin}");
            assert_eq!(state.tear_sheet.fills_unallocated, 0, "{origin}");
            assert_eq!(
                state.tear_sheet.fills_unmatched, 0,
                "{origin}: not external"
            );
        }

        let mut state = hedged_positions(&[("stock", dec!(100))], &[]);
        state.update_from_trade(
            &venue_fill(TradeOrigin::Exercise, Side::Sell, dec!(100))
                .with_position_side(Side::Sell),
        );
        assert_eq!(
            held(&state, "stock"),
            Some(dec!(100)),
            "the long is not reduced"
        );
        assert_eq!(held(&state, "venue"), Some(dec!(100)));
    }

    /// A share leg whose side holds several positions cannot tell which the venue delivered
    /// from, so it is applied to no position, as a forced fill is.
    #[test]
    fn a_hedged_share_leg_against_several_positions_opens_nothing() {
        let mut state = hedged_positions(&[("a", dec!(100)), ("b", dec!(100))], &[]);
        let before = state.position.positions.clone();

        state.update_from_trade(&venue_fill(TradeOrigin::Assignment, Side::Sell, dec!(100)));

        assert_eq!(state.position.positions, before);
        assert_eq!(state.tear_sheet.fills_unallocated, 1);
    }

    /// A forced fill moves the position like any other, and is counted; a fill of another
    /// origin that the venue did not force is not.
    #[test]
    fn forced_fills_are_applied_and_counted() {
        let mut state = instrument_state(OmsMode::Netting);

        state.update_from_trade(&fill(OrderId::new("own"), Side::Buy, dec!(4)));
        state.update_from_trade(
            &fill(OrderId::new("other"), Side::Buy, dec!(1)).with_origin(TradeOrigin::External),
        );
        assert_eq!(state.tear_sheet.fills_forced, 0);

        let exited = state
            .update_from_trade(
                &fill(OrderId::new("liquidation"), Side::Sell, dec!(5))
                    .with_origin(TradeOrigin::Liquidation),
            )
            .exited;

        assert!(exited.is_some(), "the liquidation closed the position");
        assert!(open_position_ids(&state).is_empty());
        assert_eq!(state.tear_sheet.fills_forced, 1);
        assert_eq!(
            state
                .tear_sheet
                .generate(Decimal::ZERO, crate::statistic::time::Daily)
                .fills_forced,
            1
        );
    }

    // --- The fallback is counted, not only logged ----------------------------------------------

    #[test]
    fn a_fill_whose_order_lost_its_mapping_is_counted_as_a_fallback_routing() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");

        rest_order_at_exchange(
            &mut state,
            &cid,
            &exchange_id,
            Some(&PositionId::new("strategy-chosen")),
        );
        state.position_ids.remove(&cid);

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(4)));

        assert_eq!(
            state.tear_sheet.fills_routed_by_fallback, 1,
            "a split position must be countable, not just greppable in the logs"
        );
        assert_eq!(
            state.tear_sheet.fills_unmatched, 0,
            "an order WAS found, so this is not the unmatched case"
        );
        assert_eq!(
            state.tear_sheet.first_fallback_detail.as_deref(),
            Some("no PositionId mapping for order oid-1"),
            "the first occurrence names the cause and the order it happened to"
        );
    }

    #[test]
    fn a_fill_for_an_untracked_order_is_counted_as_unmatched() {
        let mut state = instrument_state(OmsMode::Hedging);

        state.update_from_trade(&fill(OrderId::new("oid-external"), Side::Buy, dec!(4)));

        assert_eq!(state.tear_sheet.fills_unmatched, 1);
        assert_eq!(
            state.tear_sheet.fills_routed_by_fallback, 0,
            "no order was found, so this is not the lost-mapping case"
        );
        assert_eq!(
            state.tear_sheet.first_fallback_detail.as_deref(),
            Some("no order matched oid-external")
        );
    }

    #[test]
    fn a_routable_fill_counts_against_neither_cause() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");

        rest_order_at_exchange(
            &mut state,
            &cid,
            &exchange_id,
            Some(&PositionId::new("strategy-chosen")),
        );

        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(4)));

        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 0);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
        assert_eq!(
            state.tear_sheet.first_fallback_detail, None,
            "a clean session must leave the diagnostic empty, or it means nothing"
        );
    }

    #[test]
    fn the_first_fallback_detail_survives_a_later_failure_of_the_other_cause() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-1");
        let exchange_id = OrderId::new("oid-1");

        rest_order_at_exchange(
            &mut state,
            &cid,
            &exchange_id,
            Some(&PositionId::new("strategy-chosen")),
        );
        state.position_ids.remove(&cid);
        state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(4)));

        // A different cause, later. The detail is shared between both counters, so this pins that
        // it is genuinely first-wins rather than last-wins.
        state.update_from_trade(&fill(OrderId::new("oid-external"), Side::Buy, dec!(4)));

        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 1);
        assert_eq!(state.tear_sheet.fills_unmatched, 1);
        assert_eq!(
            state.tear_sheet.first_fallback_detail.as_deref(),
            Some("no PositionId mapping for order oid-1"),
            "the earliest cause is the one that identifies the session's problem"
        );
    }

    #[test]
    fn netting_mode_counts_no_fallback_routing_for_an_untracked_order() {
        let mut state = instrument_state(OmsMode::Netting);

        state.update_from_trade(&fill(OrderId::new("oid-external"), Side::Buy, dec!(4)));

        assert_eq!(
            (
                state.tear_sheet.fills_routed_by_fallback,
                state.tear_sheet.fills_unmatched
            ),
            (0, 0),
            "Netting resolves every fill to one slot, so neither counter can move"
        );
    }

    #[test]
    fn the_fallback_counters_reach_the_generated_tear_sheet() {
        use crate::statistic::time::Daily;

        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_trade(&fill(OrderId::new("oid-external"), Side::Buy, dec!(4)));

        // A counter the summary never carries is a counter nobody can read.
        let sheet = state.tear_sheet.generate(Decimal::ZERO, Daily);

        assert_eq!(sheet.fills_unmatched, 1);
        assert_eq!(sheet.fills_routed_by_fallback, 0);
        assert_eq!(
            sheet.first_fallback_detail.as_deref(),
            Some("no order matched oid-external")
        );
    }

    #[test]
    fn a_fallback_routing_records_the_position_it_opened_so_it_can_be_looked_up() {
        let mut state = instrument_state(OmsMode::Hedging);
        let exchange_id = OrderId::new("oid-external");

        state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(4)));

        assert_eq!(
            state.tear_sheet.fallback_positions,
            vec![PositionId::new(exchange_id.0.clone())],
            "a consumer reconciling this instrument needs the id, not a sentence to parse"
        );
        assert_eq!(
            open_position_ids(&state),
            state.tear_sheet.fallback_positions,
            "the recorded id must be the position that actually exists"
        );
    }

    #[test]
    fn repeated_fills_through_the_fallback_record_one_position_but_count_every_fill() {
        let mut state = instrument_state(OmsMode::Hedging);
        let exchange_id = OrderId::new("oid-external");

        for _ in 0..3 {
            state.update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(1)));
        }

        assert_eq!(
            state.tear_sheet.fallback_positions.len(),
            1,
            "one order filling three times is one suspect position, not three"
        );
        assert_eq!(
            state.tear_sheet.fills_unmatched, 3,
            "the counter stays exact even though the list deduplicates"
        );
    }

    #[test]
    fn the_recorded_position_list_stops_at_its_cap_while_the_counter_does_not() {
        use crate::statistic::summary::instrument::MAX_FALLBACK_POSITIONS;

        let mut state = instrument_state(OmsMode::Hedging);
        let overshoot = MAX_FALLBACK_POSITIONS + 5;

        // A distinct external order each time, so every one is a new position.
        for i in 0..overshoot {
            state.update_from_trade(&fill(OrderId::new(format!("oid-{i}")), Side::Buy, dec!(1)));
        }

        assert_eq!(
            state.tear_sheet.fallback_positions.len(),
            MAX_FALLBACK_POSITIONS,
            "the list is bounded so a pathological session cannot grow the tear sheet without limit"
        );
        assert_eq!(
            state.tear_sheet.fills_unmatched, overshoot,
            "the counter remains authoritative for how many fills were misrouted"
        );
        assert_eq!(
            state.tear_sheet.fallback_positions.first(),
            Some(&PositionId::new("oid-0")),
            "the retained entries are the first seen, so the list pairs with first_fallback_detail"
        );
    }

    // --- Netting, where the fallback is unreachable ---------------------------------------------

    #[test]
    fn netting_mode_routes_an_unroutable_fill_to_the_single_netting_slot() {
        let mut state = instrument_state(OmsMode::Netting);

        // The same untracked fill that opens a phantom position under Hedging.
        state.update_from_trade(&fill(OrderId::new("oid-external"), Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![PositionId::NETTING],
            "Netting keys every fill to one slot, so no routing failure can split a position"
        );
        assert!(state.pending_fills.is_empty());
    }

    // --- Late-fill routing after retirement --------------------------------------------------
    //
    // `cleanup_routing_tables` demotes a retiring order's routing into `retired_routing` instead
    // of dropping it, so the window covers `MAX_RETIRED_ROUTING` retirements.

    /// Retire an order by reporting it complete — an `Open` carrying its whole quantity as
    /// filled, which is how IBKR and REST reconciliation report a finished order.
    ///
    /// For an order whose venue id is indexed, as `rest_order_at_exchange` leaves it, this
    /// retirement moves its routing to `retired_routing` and re-indexes nothing, as a cancel does.
    fn complete_order(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        exchange_id: &OrderId,
    ) {
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id.clone()),
                TIME,
                dec!(10),
            )),
        )));
    }

    /// Retire an order by cancelling it.
    ///
    /// The order's live routing moves to `retired_routing`. A venue reporting an IOC's partial
    /// fill after the cancel that closed it lands exactly here — which is why `Cancelled` carries
    /// a `filled_quantity` at all.
    fn cancel_order(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        exchange_id: &OrderId,
    ) {
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::inactive(Cancelled::new(
                exchange_id.clone(),
                TIME,
                Some(Decimal::ZERO),
            )),
        )));
    }

    // --- Orders replaced at the venue ----------------------------------------------------------

    /// A report of `cid` working as the venue order `exchange_id`, linked to the order it
    /// replaces.
    fn replacement(
        cid: &ClientOrderId,
        exchange_id: &OrderId,
        replaces: Replaces,
    ) -> OrderReport<ExchangeIndex, AssetIndex, InstrumentIndex> {
        OrderReport::state_only(order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id.clone()),
                TIME,
                Decimal::ZERO,
            )),
        ))
        .with_replaces(replaces)
    }

    /// An order replaced at the venue keeps routing its fills to the position the strategy chose,
    /// under its new venue order id and the one it was replaced from, under a new client order
    /// id too, and after it retires.
    #[test]
    fn a_replaced_order_routes_fills_under_every_id_it_had() {
        let old_cid = ClientOrderId::new("cid-1");
        let new_cid = ClientOrderId::new("cid-2");
        let (old_id, new_id) = (OrderId::new("oid-1"), OrderId::new("oid-2"));
        let position_id = PositionId::new("strategy-chosen");
        for rekeyed in [false, true] {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &old_cid, &old_id, Some(&position_id));
            let (cid, replaces) = if rekeyed {
                (
                    &new_cid,
                    Replaces::new(old_id.clone()).with_cid(old_cid.clone()),
                )
            } else {
                (&old_cid, Replaces::new(old_id.clone()))
            };

            let applied =
                state.update_from_order_snapshot(Snapshot(&replacement(cid, &new_id, replaces)));

            assert_eq!(applied.orders.replaced.len(), 1, "{rekeyed}");
            assert_eq!(state.exchange_id_to_cid.get(&new_id), Some(cid));
            assert_eq!(state.exchange_id_to_cid.get(&old_id), Some(cid));
            assert_eq!(state.position_ids.get(cid), Some(&position_id));
            assert_eq!(state.position_ids.contains_key(&old_cid), !rekeyed);

            state.update_from_trade(&fill_reporting(new_id.clone(), Side::Buy, dec!(2), dec!(2)));
            state.update_from_trade(&fill_reporting(old_id.clone(), Side::Buy, dec!(1), dec!(3)));
            assert_eq!(tracked_filled(&state, cid), Some(dec!(3)), "{rekeyed}");
            assert_eq!(open_position_ids(&state), vec![position_id.clone()]);

            cancel_order(&mut state, cid, &new_id);
            assert!(state.orders.0.is_empty(), "{rekeyed}");
            state.update_from_trade(&fill(old_id.clone(), Side::Buy, dec!(1)));
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
            assert_eq!(
                open_position_ids(&state),
                vec![position_id.clone()],
                "{rekeyed}: a late fill on either id reaches the strategy's position"
            );
            assert_eq!(
                state.tear_sheet.fills_routed_by_fallback + state.tear_sheet.fills_unmatched,
                0,
                "{rekeyed}"
            );
        }
    }

    /// A report that moves an acknowledged order to a new venue order id and ends it there, part
    /// filled, replays the fill parked for the new id while another order's open was in flight.
    #[test]
    fn a_replaced_order_ending_under_its_new_id_replays_the_fill_parked_for_it() {
        let cid = ClientOrderId::new("cid-1");
        let (old_id, new_id) = (OrderId::new("oid-1"), OrderId::new("oid-2"));
        let position_id = PositionId::new("strategy-chosen");
        let ends: [(&str, OrderState<AssetIndex, InstrumentIndex>); 2] = [
            (
                "expired",
                OrderState::inactive(Expired::new(new_id.clone(), TIME, Some(dec!(1)))),
            ),
            (
                "cancelled",
                OrderState::inactive(Cancelled::new(new_id.clone(), TIME, Some(dec!(1)))),
            ),
        ];
        for (end, state_ended) in ends {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
            state.update_from_state_only_snapshot(Snapshot(&order(
                ClientOrderId::new("pending"),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )));
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
            assert_eq!(state.pending_fills.len(), 1, "{end}: parked");

            let applied = state.update_from_order_snapshot(Snapshot(
                &OrderReport::state_only(order(cid.clone(), state_ended))
                    .with_replaces(Replaces::new(old_id.clone())),
            ));

            assert_eq!(applied.orders.replaced.len(), 1, "{end}");
            assert!(state.pending_fills.is_empty(), "{end}: replayed");
            assert_eq!(
                open_position_ids(&state),
                vec![position_id.clone()],
                "{end}: the replayed fill lands in the strategy's position"
            );
        }
    }

    /// A reduce-only order moved to a new client order id is still known as one.
    #[test]
    fn a_reduce_only_order_moved_to_a_new_client_order_id_stays_reduce_only() {
        let mut state = instrument_state(OmsMode::Hedging);
        let (old_cid, new_cid) = (ClientOrderId::new("cid-1"), ClientOrderId::new("cid-2"));
        let old_id = OrderId::new("oid-1");
        state.reduce_only.register(&old_cid, ReduceOnly::Position);
        rest_order_at_exchange(&mut state, &old_cid, &old_id, None);

        state.update_from_order_snapshot(Snapshot(&replacement(
            &new_cid,
            &OrderId::new("oid-2"),
            Replaces::new(old_id).with_cid(old_cid.clone()),
        )));

        assert_eq!(state.reduce_only.sent_as(&old_cid), None);
        assert_eq!(
            state.reduce_only.sent_as(&new_cid),
            Some(ReduceOnly::Position)
        );
    }

    /// An amend answered under a new venue order id indexes it, so a fill on it still routes once
    /// the amend has retired the order.
    #[test]
    fn an_amend_answered_under_a_new_id_keeps_the_new_ids_routing() {
        let cid = ClientOrderId::new("cid-1");
        let (old_id, new_id) = (OrderId::new("oid-1"), OrderId::new("oid-2"));
        let position_id = PositionId::new("strategy-chosen");
        // Cut to the 4 filled, the amend leaves nothing to fill; to 6, the order goes on working.
        for (quantity, retired) in [(dec!(4), true), (dec!(6), false)] {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
            state.update_from_trade(&fill_reporting(old_id.clone(), Side::Buy, dec!(4), dec!(4)));
            let request = OrderRequestAmend {
                key: order(
                    cid.clone(),
                    OrderState::active(OpenInFlight::new(TIME_SENT)),
                )
                .key,
                state: RequestAmend::new(
                    VenueOrderId::Assigned(old_id.clone()),
                    AmendPatch::default().with_quantity(quantity),
                    AmendTarget {
                        side: Side::Buy,
                        price: Some(dec!(100)),
                        quantity: dec!(10),
                        kind: OrderKind::Limit,
                        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                        reduce_only: Some(ReduceOnly::No),
                    },
                    dec!(4),
                ),
            };
            InFlightRequestRecorder::record_in_flight_amend(&mut state.orders, &request, TIME_SENT);

            state.update_from_amend_response(&OrderResponseAmend {
                key: request.key.clone(),
                state: Ok(Amended::new(
                    Open::new(VenueOrderId::Assigned(new_id.clone()), TIME, dec!(4)),
                    Some(dec!(100)),
                    quantity,
                    OrderKind::Limit,
                    Some(VenueOrderId::Assigned(old_id.clone())),
                )),
            });

            assert_eq!(state.orders.get(&cid).is_none(), retired, "{quantity}");
            assert_eq!(
                state.exchange_id_to_cid.contains_key(&new_id),
                !retired,
                "{quantity}"
            );
            assert_eq!(
                state.retired_routing.get(&new_id),
                retired.then_some(&position_id),
                "{quantity}"
            );
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
            assert_eq!(open_position_ids(&state), vec![position_id.clone()]);
            assert_eq!(
                state.tear_sheet.fills_routed_by_fallback + state.tear_sheet.fills_unmatched,
                0,
                "{quantity}"
            );
        }
    }

    /// Record an amend of the order `cid`, resting as `held`, to `quantity` as sent and unanswered.
    fn send_amend(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        held: &OrderId,
        quantity: Decimal,
    ) {
        let request = OrderRequestAmend {
            key: order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )
            .key,
            state: RequestAmend::new(
                VenueOrderId::Assigned(held.clone()),
                AmendPatch::default().with_quantity(quantity),
                AmendTarget {
                    side: Side::Buy,
                    price: Some(dec!(100)),
                    quantity: dec!(10),
                    kind: OrderKind::Limit,
                    time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                    reduce_only: Some(ReduceOnly::No),
                },
                dec!(0),
            ),
        };
        InFlightRequestRecorder::record_in_flight_amend(&mut state.orders, &request, TIME_SENT);
    }

    /// Record a cancel of the order `cid`, addressed as `held`.
    fn send_cancel(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        held: &OrderId,
    ) {
        let request = OrderRequestCancel {
            key: order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )
            .key,
            state: RequestCancel::new(Some(VenueOrderId::Assigned(held.clone()))),
        };
        state.orders.record_in_flight_cancel(&request, TIME_SENT);
    }

    /// The answer to [`send_amend`]: the order rests as `new_id` in place of `held`, `filled` of
    /// it filled.
    fn amend_answered(
        cid: &ClientOrderId,
        (held, new_id): (&OrderId, &OrderId),
        quantity: Decimal,
        filled: Decimal,
    ) -> OrderResponseAmend<ExchangeIndex, AssetIndex, InstrumentIndex> {
        OrderResponseAmend {
            key: order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )
            .key,
            state: Ok(Amended::new(
                Open::new(VenueOrderId::Assigned(new_id.clone()), TIME, filled),
                Some(dec!(100)),
                quantity,
                OrderKind::Limit,
                Some(VenueOrderId::Assigned(held.clone())),
            )),
        }
    }

    /// The ids of the order the amend tests move: its client order id, the venue order ids before
    /// and after the amend, and the position it was sent for.
    fn amended_order() -> (ClientOrderId, OrderId, OrderId, PositionId) {
        (
            ClientOrderId::new("cid-1"),
            OrderId::new("oid-1"),
            OrderId::new("oid-2"),
            PositionId::new("strategy-chosen"),
        )
    }

    /// An order `cid-other` whose open is unanswered, so a fill naming no order parks.
    fn await_another_open(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) {
        state.update_from_state_only_snapshot(Snapshot(&order(
            ClientOrderId::new("cid-other"),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
    }

    /// A cancel naming the id an amend has replaced is refused, and the order found live under its
    /// new id: the order follows the link to it, so the next cancel names an order the venue has.
    /// It takes the terms it now has at once when no amend is known of, and from the amend's answer
    /// when one is. One filled past its old quantity is still live.
    #[test]
    fn an_order_a_refused_cancel_finds_replaced_works_on_under_its_new_id() {
        for (amend_known, quantity, filled) in [
            (true, dec!(6), dec!(0)),
            (false, dec!(6), dec!(0)),
            (true, dec!(20), dec!(12)),
        ] {
            let (cid, old_id, new_id, position_id) = amended_order();
            let mut state = instrument_state(OmsMode::Netting);
            rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
            if amend_known {
                send_amend(&mut state, &cid, &old_id, quantity);
            }
            send_cancel(&mut state, &cid, &old_id);

            let live = Open::new(
                VenueOrderId::Assigned(new_id.clone()),
                TIME + SignedDuration::from_secs(1),
                filled,
            );
            let mut listed = order(cid.clone(), OrderState::active(live));
            listed.price = Some(dec!(99));
            listed.quantity = quantity;
            let report = OrderReport::new(listed, ReportedTerms::ALL)
                .with_replaces(Replaces::new(old_id.clone()));
            state.update_from_order_snapshot(Snapshot(&report));
            state.update_from_cancel_response(&cancel_refused_with(
                &cid,
                OrderError::CancelRefused(CancelRefusal::NotApplied),
            ));

            if amend_known {
                let tracked = state.orders.get(&cid).unwrap();
                let ActiveOrderState::AmendInFlight(amend) = &tracked.state else {
                    panic!("the amend is still unanswered");
                };
                assert_eq!(amend.order.id, VenueOrderId::Assigned(new_id.clone()));
                assert_eq!(
                    (tracked.price, tracked.quantity),
                    (Some(dec!(100)), dec!(10)),
                    "the terms wait for the amend's answer"
                );
                let mut answer = amend_answered(&cid, (&old_id, &new_id), quantity, filled);
                answer.state.as_mut().unwrap().price = Some(dec!(99));
                state.update_from_amend_response(&answer);
            }

            let tracked = state.orders.get(&cid).unwrap();
            let ActiveOrderState::Open(open) = &tracked.state else {
                panic!("expected the order open, got {:?}", tracked.state);
            };
            assert_eq!(open.id, VenueOrderId::Assigned(new_id));
            assert_eq!(open.filled_quantity, filled);
            assert_eq!(
                (tracked.price, tracked.quantity),
                (Some(dec!(99)), quantity)
            );
        }
    }

    /// A fill on the venue order id an amend moves its order to, arriving before the amend's
    /// answer and naming the order's client order id, reaches the order's position at once,
    /// whether or not another order awaits its venue order id or a cancel was sent behind the
    /// amend. The answer books nothing again.
    #[test]
    fn a_fill_on_an_amends_new_id_before_its_answer_routes_by_client_order_id() {
        let (cid, old_id, new_id, position_id) = amended_order();
        for (another_awaits, cancelled) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
            send_amend(&mut state, &cid, &old_id, dec!(6));
            if cancelled {
                send_cancel(&mut state, &cid, &old_id);
            }
            if another_awaits {
                await_another_open(&mut state);
            }

            let applied =
                state.update_from_trade(&fill_naming(new_id.clone(), &cid, Side::Buy, dec!(1)));

            assert_eq!(
                moves(&applied.fills),
                [(dec!(1), dec!(0), dec!(1))],
                "{another_awaits} {cancelled}: booked at once"
            );
            assert!(
                state.pending_fills.is_empty(),
                "{another_awaits} {cancelled}"
            );
            assert_eq!(state.exchange_id_to_cid.get(&new_id), Some(&cid));

            let answered = state.update_from_amend_response(&amend_answered(
                &cid,
                (&old_id, &new_id),
                dec!(6),
                dec!(1),
            ));
            assert_eq!(
                answered.fills,
                [],
                "{another_awaits} {cancelled}: booked once"
            );

            // Neither id needs the client order id any more: a late fill on the old one, and the
            // next on the new.
            state.update_from_trade(&fill(old_id.clone(), Side::Buy, dec!(1)));
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
            assert_eq!(open_position_ids(&state), vec![position_id.clone()]);
            assert_eq!(state.position.quantity_signed(&position_id), dec!(3));
            assert_eq!(
                state.tear_sheet.fills_routed_by_fallback + state.tear_sheet.fills_unmatched,
                0,
                "{another_awaits} {cancelled}"
            );
        }
    }

    /// The same for an order the venue had named no id for, whose id an earlier fill taught.
    #[test]
    fn a_fill_on_an_amends_new_id_routes_though_a_fill_taught_the_old_one() {
        let (cid, old_id, new_id, position_id) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
        state.orders.0.get_mut(&cid).expect("tracked").order.state =
            ActiveOrderState::Open(Open::new(VenueOrderId::ClientAssigned, TIME, Decimal::ZERO));
        send_amend(&mut state, &cid, &old_id, dec!(6));

        state.update_from_trade(&fill_naming(new_id, &cid, Side::Buy, dec!(1)));

        assert_eq!(open_position_ids(&state), vec![position_id]);
    }

    /// A fill on an amend's new venue order id that names no client order id parks while another
    /// order awaits its own id. The amend's answer names the id, so it replays the fill into the
    /// order's position and returns what it did, also when the amend left nothing to fill and so
    /// retired the order.
    #[test]
    fn an_amend_answer_replays_the_fills_parked_for_its_new_id() {
        let (cid, old_id, new_id, position_id) = amended_order();
        for (quantity, retired) in [(dec!(6), false), (dec!(1), true)] {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
            send_amend(&mut state, &cid, &old_id, quantity);
            await_another_open(&mut state);
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
            // Another order's, which this answer does not claim.
            state.update_from_trade(&fill(OrderId::new("oid-other"), Side::Buy, dec!(5)));
            assert_eq!(state.pending_fills.len(), 2, "precondition: parked");

            let applied = state.update_from_amend_response(&amend_answered(
                &cid,
                (&old_id, &new_id),
                quantity,
                dec!(1),
            ));

            assert_eq!(moves(&applied.fills), [(dec!(1), dec!(0), dec!(1))]);
            assert_eq!(applied.fills[0].position_id, position_id);
            assert_eq!(
                state.pending_fills.len(),
                1,
                "{quantity}: the other's stays"
            );
            assert_eq!(open_position_ids(&state), vec![position_id.clone()]);
            assert_eq!(state.orders.get(&cid).is_none(), retired, "{quantity}");
            assert_eq!(
                state.retired_routing.get(&new_id),
                retired.then_some(&position_id),
                "{quantity}"
            );
        }
    }

    /// A fill on the venue order id an order with an amend in flight still holds is that order's,
    /// as one of a resting order is: with no position chosen for the order, it is booked under the
    /// raw id and counted, not parked for a report that would never replay it.
    #[test]
    fn a_fill_on_the_held_id_of_an_order_being_amended_is_booked_not_parked() {
        let (cid, old_id, _, _) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, None);
        send_amend(&mut state, &cid, &old_id, dec!(6));
        await_another_open(&mut state);

        let applied = state.update_from_trade(&fill(old_id.clone(), Side::Buy, dec!(1)));

        assert_eq!(moves(&applied.fills), [(dec!(1), dec!(0), dec!(1))]);
        assert!(state.pending_fills.is_empty());
        assert_eq!(open_position_ids(&state), vec![PositionId::new(old_id.0)]);
        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 1);
    }

    /// A fill replayed for an order with no position chosen that has retired is booked under the
    /// raw id and counted, though another order still awaits its venue order id: its own id is
    /// known, so no report would replay it again.
    #[test]
    fn a_replayed_fill_of_a_retired_order_with_no_position_chosen_is_not_parked_again() {
        let (cid, old_id, new_id, _) = amended_order();
        // The answer that retires the order: to its open, and to an amend of it.
        for amending in [false, true] {
            let mut state = instrument_state(OmsMode::Hedging);
            if amending {
                rest_order_at_exchange(&mut state, &cid, &old_id, None);
                send_amend(&mut state, &cid, &old_id, dec!(1));
            } else {
                state.update_from_state_only_snapshot(Snapshot(&order(
                    cid.clone(),
                    OrderState::active(OpenInFlight::new(TIME_SENT)),
                )));
            }
            await_another_open(&mut state);
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
            assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

            let applied = if amending {
                state.update_from_amend_response(&amend_answered(
                    &cid,
                    (&old_id, &new_id),
                    dec!(1),
                    dec!(1),
                ))
            } else {
                state.update_from_state_only_snapshot(Snapshot(&order(
                    cid.clone(),
                    OrderState::inactive(Cancelled::new(new_id.clone(), TIME, Some(dec!(1)))),
                )))
            };

            assert!(state.orders.get(&cid).is_none(), "{amending}: retired");
            assert_eq!(
                moves(&applied.fills),
                [(dec!(1), dec!(0), dec!(1))],
                "{amending}"
            );
            assert!(state.pending_fills.is_empty(), "{amending}");
            assert_eq!(
                open_position_ids(&state),
                vec![PositionId::new(new_id.0.clone())]
            );
            assert_eq!(state.tear_sheet.fills_routed_by_fallback, 1, "{amending}");
        }
    }

    /// An order cancelled behind its unanswered amend may still have been moved to a new id. The
    /// answer to another order's cancel keeps the fills parked meanwhile, as does the refusal of
    /// the order's own, and the amend's answer books them.
    #[test]
    fn an_amend_answer_behind_a_cancel_replays_the_fills_parked_for_its_new_id() {
        for cancel_refused in [false, true] {
            let (cid, old_id, new_id, position_id) = amended_order();
            let (other, other_id) = (ClientOrderId::new("cid-other"), OrderId::new("oid-other"));
            let mut state = cancel_sent_with_a_fill_parked(
                &other,
                &other_id,
                &PositionId::new("other-position"),
            );
            rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
            send_amend(&mut state, &cid, &old_id, dec!(6));
            send_cancel(&mut state, &cid, &old_id);
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));

            state.update_from_cancel_response(&cancel_answered(&other, &other_id));
            if cancel_refused {
                state.update_from_cancel_response(&cancel_refused_with(
                    &cid,
                    OrderError::Rejected(ApiError::OrderRejected("busy".to_owned())),
                ));
            }
            assert_eq!(
                state.pending_fills.len(),
                1,
                "{cancel_refused}: kept for the amend's answer"
            );

            let applied = state.update_from_amend_response(&amend_answered(
                &cid,
                (&old_id, &new_id),
                dec!(6),
                dec!(1),
            ));
            assert_eq!(
                moves(&applied.fills),
                [(dec!(1), dec!(0), dec!(1))],
                "{cancel_refused}"
            );
            assert_eq!(state.position.quantity_signed(&position_id), dec!(1));
        }
    }

    /// An amend's answer books the parked fills it leaves nothing to claim, refused or made, as a
    /// cancel's answer does. While another order awaits its id, they stay.
    #[test]
    fn an_amend_answer_books_the_parked_fills_nothing_can_claim() {
        let (cid, old_id, new_id, position_id) = amended_order();
        let refused = OrderResponseAmend {
            key: order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )
            .key,
            state: Err(OrderError::Rejected(ApiError::OrderRejected(
                "refused".to_owned(),
            ))),
        };
        let made = amend_answered(&cid, (&old_id, &new_id), dec!(6), dec!(0));
        for answer in [refused, made] {
            for another_awaits in [false, true] {
                let mut state = instrument_state(OmsMode::Hedging);
                rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
                send_amend(&mut state, &cid, &old_id, dec!(6));
                state
                    .pending_fills
                    .push(fill(OrderId::new("oid-external"), Side::Buy, dec!(1)));
                if another_awaits {
                    await_another_open(&mut state);
                }

                let applied = state.update_from_amend_response(&answer);

                let booked = usize::from(!another_awaits);
                assert_eq!(applied.fills.len(), booked);
                assert_eq!(state.tear_sheet.fills_unmatched, booked);
                assert_eq!(state.pending_fills.len(), usize::from(another_awaits));
            }
        }
    }

    /// A late fill of an order that retired with no `PositionId` is booked as it arrives and
    /// counted as a fill of a known order, whether or not it names the order and whether or not
    /// another order awaits its venue order id.
    #[test]
    fn a_late_fill_of_an_order_retired_without_a_position_is_booked_at_once() {
        let (cid, id, _, _) = amended_order();
        for (another_awaits, named) in [(false, false), (false, true), (true, false), (true, true)]
        {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &id, None);
            if another_awaits {
                await_another_open(&mut state);
            }
            cancel_order(&mut state, &cid, &id);

            let late = if named {
                fill_naming(id.clone(), &cid, Side::Buy, dec!(1))
            } else {
                fill(id.clone(), Side::Buy, dec!(1))
            };
            let applied = state.update_from_trade(&late);

            let case = format!("another awaits: {another_awaits}, named: {named}");
            assert_eq!(
                moves(&applied.fills),
                [(dec!(1), dec!(0), dec!(1))],
                "{case}"
            );
            assert_eq!(
                open_position_ids(&state),
                vec![PositionId::new(id.0.clone())],
                "{case}"
            );
            assert!(state.pending_fills.is_empty(), "{case}");
            assert_eq!(state.tear_sheet.fills_routed_by_fallback, 1, "{case}");
            assert_eq!(state.tear_sheet.fills_unmatched, 0, "{case}");
        }
    }

    /// The ids kept of orders retired with no `PositionId` are bounded, the oldest dropped first,
    /// and a netting instrument keeps none.
    #[test]
    fn the_ids_of_orders_retired_without_a_position_are_bounded() {
        let id = |n: usize| OrderId::new(format!("oid-{n}"));
        for (mode, kept) in [
            (OmsMode::Hedging, MAX_RETIRED_ROUTING),
            (OmsMode::Netting, 0),
        ] {
            let mut state = instrument_state(mode);
            for n in 0..=MAX_RETIRED_ROUTING {
                let cid = ClientOrderId::new(format!("cid-{n}"));
                rest_order_at_exchange(&mut state, &cid, &id(n), None);
                cancel_order(&mut state, &cid, &id(n));
            }
            let ids = &state.retired_without_position;
            assert_eq!(ids.len(), kept);
            assert!(!ids.contains(&id(0)));
            assert_eq!(ids.contains(&id(1)), kept > 0);
            assert_eq!(ids.contains(&id(MAX_RETIRED_ROUTING)), kept > 0);
        }
    }

    /// An external order's fill, parked while an order awaited its venue order id, is booked by the
    /// report that answers that order, naming another id or refusing it: nothing can claim the
    /// fill any more. It is counted once.
    #[test]
    fn a_report_books_the_parked_fills_nothing_can_claim() {
        let other = ClientOrderId::new("cid-other");
        for answer in [
            listed(&other, &OrderId::new("oid-other")),
            order(
                other.clone(),
                OrderState::inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                    ApiError::OrderRejected("refused".to_owned()),
                ))),
            ),
        ] {
            let mut state = instrument_state(OmsMode::Hedging);
            await_another_open(&mut state);
            let external = OrderId::new("oid-external");
            state.update_from_trade(&fill(external.clone(), Side::Buy, dec!(1)));
            assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

            let applied = state.update_from_state_only_snapshot(Snapshot(&answer));

            assert_eq!(moves(&applied.fills), [(dec!(1), dec!(0), dec!(1))]);
            assert_eq!(
                open_position_ids(&state),
                vec![PositionId::new(external.0.clone())]
            );
            assert!(state.pending_fills.is_empty());
            assert_eq!(state.tear_sheet.fills_unmatched, 1);
        }
    }

    /// An account snapshot books what nothing can claim only once all its reports are applied: the
    /// first here answers the order awaiting its id, and the second names the parked fill's.
    #[test]
    fn an_account_snapshot_books_unclaimed_fills_after_all_its_reports() {
        let mut state = instrument_state(OmsMode::Hedging);
        await_another_open(&mut state);
        let adopted = OrderId::new("oid-adopted");
        for id in [&adopted, &OrderId::new("oid-external")] {
            state.update_from_trade(&fill(id.clone(), Side::Buy, dec!(1)));
        }

        let applied = state.update_from_account_snapshot(&account_snapshot(
            vec![
                listed(&ClientOrderId::new("cid-other"), &OrderId::new("oid-other")),
                listed(&ClientOrderId::new("cid-adopted"), &adopted),
            ],
            true,
        ));

        assert_eq!(applied.fills.len(), 2);
        assert!(state.pending_fills.is_empty());
        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 1, "adopted");
        assert_eq!(state.tear_sheet.fills_unmatched, 1, "external");
    }

    /// Which orders keep a parked fill waiting: those an answer still to come may name a venue
    /// order id for. A cancel of an order already reported working names nothing new, whether or
    /// not the venue assigned the order an id.
    #[test]
    fn only_an_order_that_may_learn_a_venue_id_keeps_a_fill_waiting() {
        use rustrade_execution::order::state::{AmendInFlight, UnansweredAmend};

        let named = Open::new(VenueOrderId::Assigned(OrderId::new("oid-1")), TIME, dec!(0));
        let unnamed = Open::new(VenueOrderId::ClientAssigned, TIME, dec!(0));
        let patch = AmendPatch::default().with_quantity(dec!(6));
        let cancel = |order: Option<&Open>, amend| {
            ActiveOrderState::CancelInFlight(CancelInFlight::new(
                order.cloned(),
                TIME_SENT,
                None,
                amend,
            ))
        };
        let amend = Some(UnansweredAmend::new(patch, TIME_SENT));
        for (held, waits) in [
            (
                ActiveOrderState::OpenInFlight(OpenInFlight::new(TIME_SENT)),
                true,
            ),
            (ActiveOrderState::Open(named.clone()), false),
            (ActiveOrderState::Open(unnamed.clone()), false),
            (
                ActiveOrderState::AmendInFlight(AmendInFlight::new(
                    named.clone(),
                    patch,
                    TIME_SENT,
                )),
                true,
            ),
            (cancel(None, None), true),
            (cancel(Some(&unnamed), None), false),
            (cancel(Some(&named), amend), true),
            (cancel(Some(&named), None), false),
        ] {
            assert_eq!(may_claim_fill(&held), waits, "{held:?}");
        }
    }

    /// A parked fill naming a tracked order, on an id the venue moved the order to, waits for the
    /// report naming that id when nothing else can claim it, and so do the other fills on the id,
    /// parked before or arriving after. The report books them to the order's position. If the order
    /// ends under its old id instead, they are booked under their own.
    #[test]
    fn a_parked_fill_naming_a_tracked_order_waits_for_the_report_of_its_new_id() {
        let (cid, old_id, new_id, position_id) = amended_order();
        for moved in [true, false] {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
            await_another_open(&mut state);
            state.update_from_trade(&fill_naming(new_id.clone(), &cid, Side::Buy, dec!(1)));
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(2)));
            state.update_from_trade(&fill(OrderId::new("oid-external"), Side::Buy, dec!(1)));
            assert_eq!(state.pending_fills.len(), 3, "precondition: parked");

            let answered = listed(&ClientOrderId::new("cid-other"), &OrderId::new("oid-other"));
            state.update_from_state_only_snapshot(Snapshot(&answered));

            assert_eq!(
                open_position_ids(&state),
                vec![PositionId::new("oid-external")]
            );
            assert_eq!(state.pending_fills.len(), 2, "the named order's fills wait");
            state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(3)));
            assert_eq!(state.pending_fills.len(), 3, "a later one waits with them");

            let expected = if moved {
                let report = replacement(&cid, &new_id, Replaces::new(old_id.clone()));
                state.update_from_order_snapshot(Snapshot(&report));
                position_id.clone()
            } else {
                cancel_order(&mut state, &cid, &old_id);
                PositionId::new(new_id.0.clone())
            };

            assert!(state.pending_fills.is_empty(), "moved: {moved}");
            assert_eq!(
                state.position.quantity_signed(&expected),
                dec!(6),
                "moved: {moved}"
            );
        }
    }

    /// A second fill on the new id of an order being amended waits with the first, also once the
    /// open that parked the first is answered: the amend's answer books both to one position.
    #[test]
    fn a_second_fill_on_an_amends_new_id_waits_with_the_first() {
        let (cid, old_id, new_id, position_id) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
        send_amend(&mut state, &cid, &old_id, dec!(6));
        await_another_open(&mut state);
        state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
        let answered = listed(&ClientOrderId::new("cid-other"), &OrderId::new("oid-other"));
        state.update_from_state_only_snapshot(Snapshot(&answered));

        state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(2)));
        assert_eq!(state.pending_fills.len(), 2);

        state.update_from_amend_response(&amend_answered(
            &cid,
            (&old_id, &new_id),
            dec!(6),
            dec!(3),
        ));
        assert!(state.pending_fills.is_empty());
        assert_eq!(open_position_ids(&state), vec![position_id.clone()]);
        assert_eq!(state.position.quantity_signed(&position_id), dec!(3));
    }

    /// A parked fill naming a tracked order with no `PositionId` waits for no report of it: there is
    /// no position to place it in, so it is booked under its own id once nothing can claim it.
    #[test]
    fn a_parked_fill_naming_an_order_without_a_position_is_not_kept_waiting() {
        let (cid, old_id, new_id, _) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, None);
        await_another_open(&mut state);
        state.update_from_trade(&fill_naming(new_id.clone(), &cid, Side::Buy, dec!(1)));
        assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

        let answered = listed(&ClientOrderId::new("cid-other"), &OrderId::new("oid-other"));
        state.update_from_state_only_snapshot(Snapshot(&answered));

        assert!(state.pending_fills.is_empty());
        assert_eq!(open_position_ids(&state), vec![PositionId::new(new_id.0)]);
    }

    /// A parked fill naming an order that has ended is booked by the report that ends it, also when
    /// that report is the first to name the id the order ended under, which keeps the order's
    /// `PositionId` for its late fills.
    #[test]
    fn a_parked_fill_naming_an_order_is_booked_by_the_report_that_ends_it() {
        let (cid, first_id, parked_id, position_id) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        // The first fill teaches the order an id, so a fill on another waits for a report of it.
        state.update_from_trade(&fill_naming(first_id, &cid, Side::Buy, dec!(1)));
        state.update_from_trade(&fill_naming(parked_id.clone(), &cid, Side::Buy, dec!(2)));
        assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

        cancel_order(&mut state, &cid, &OrderId::new("oid-3"));

        assert!(
            state.position_ids.contains_key(&cid),
            "precondition: kept for late fills"
        );
        assert!(state.pending_fills.is_empty());
        assert_eq!(state.position.quantity_signed(&position_id), dec!(1));
        assert_eq!(
            state
                .position
                .quantity_signed(&PositionId::new(parked_id.0.clone())),
            dec!(2)
        );
    }

    /// A fill still parked when an instrument's orders are dropped, as at expiry, is counted as
    /// applied to no position.
    #[test]
    fn a_fill_parked_as_order_routing_is_cleared_is_counted() {
        let mut state = instrument_state(OmsMode::Hedging);
        await_another_open(&mut state);
        state.update_from_trade(&fill(OrderId::new("oid-1"), Side::Buy, dec!(1)));
        state.retired_without_position.insert(OrderId::new("oid-2"));

        state.clear_order_routing();

        assert!(state.pending_fills.is_empty());
        assert!(state.retired_without_position.is_empty());
        assert!(open_position_ids(&state).is_empty());
        assert_eq!(state.tear_sheet.fills_unallocated, 1);
    }

    /// While its amend is unanswered, an order takes a fill naming its client order id ahead of an
    /// earlier order retired under the same one: the documented limit of a reused id.
    #[test]
    fn an_order_being_amended_takes_a_fill_ahead_of_a_retired_order_of_its_client_order_id() {
        let (cid, old_id, new_id, position_id) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
        state
            .retired_client_routing
            .insert(cid.clone(), PositionId::new("position-old"));
        send_amend(&mut state, &cid, &old_id, dec!(6));

        state.update_from_trade(&fill_naming(new_id, &cid, Side::Buy, dec!(1)));

        assert_eq!(open_position_ids(&state), vec![position_id]);
    }

    /// An amend answered with no venue order id, as Hyperliquid answers one of an untriggered
    /// trigger order, leaves the order's new id to learn. The ids it was replaced from stay
    /// indexed and do not count as learned, so a fill naming its client order id teaches it.
    #[test]
    fn a_fill_teaches_the_id_of_an_order_whose_amend_answer_named_none() {
        let (cid, old_id, new_id, position_id) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
        send_amend(&mut state, &cid, &old_id, dec!(6));
        let mut answer = amend_answered(&cid, (&old_id, &new_id), dec!(6), dec!(0));
        if let Ok(amended) = &mut answer.state {
            amended.open.id = VenueOrderId::ClientAssigned;
        }
        state.update_from_amend_response(&answer);

        state.update_from_trade(&fill_naming(new_id.clone(), &cid, Side::Buy, dec!(1)));

        assert_eq!(open_position_ids(&state), vec![position_id]);
        assert_eq!(state.exchange_id_to_cid.get(&new_id), Some(&cid));
    }

    /// A report naming the new id that comes between a parked fill and the amend's answer replays
    /// the fill, and the answer does not book it again.
    #[test]
    fn a_fill_replayed_by_a_report_of_the_new_id_is_not_replayed_by_the_amend_answer() {
        let (cid, old_id, new_id, position_id) = amended_order();
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
        send_amend(&mut state, &cid, &old_id, dec!(6));
        await_another_open(&mut state);
        state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));
        assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

        let report = OrderReport::state_only(order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(new_id.clone()),
                TIME,
                dec!(1),
            )),
        ))
        .with_replaces(Replaces::new(old_id.clone()));
        let reported = state.update_from_order_snapshot(Snapshot(&report));
        let answered = state.update_from_amend_response(&amend_answered(
            &cid,
            (&old_id, &new_id),
            dec!(6),
            dec!(1),
        ));

        assert_eq!(moves(&reported.fills), [(dec!(1), dec!(0), dec!(1))]);
        assert_eq!(answered.fills, []);
        assert_eq!(state.position.quantity_signed(&position_id), dec!(1));
    }

    /// The answer to another order's cancel drops the parked fills nothing can claim. One that may
    /// be on the new venue order id of an amend in flight is kept, and the amend's answer replays
    /// it.
    #[test]
    fn a_cancel_answer_keeps_the_fills_an_amend_in_flight_may_claim() {
        let (cid, old_id, new_id, position_id) = amended_order();
        let (other, other_id) = (ClientOrderId::new("cid-other"), OrderId::new("oid-other"));
        let mut state =
            cancel_sent_with_a_fill_parked(&other, &other_id, &PositionId::new("other-position"));
        rest_order_at_exchange(&mut state, &cid, &old_id, Some(&position_id));
        send_amend(&mut state, &cid, &old_id, dec!(6));
        state.update_from_trade(&fill(new_id.clone(), Side::Buy, dec!(1)));

        state.update_from_cancel_response(&cancel_answered(&other, &other_id));
        assert_eq!(state.pending_fills.len(), 1, "kept for the amend's answer");

        state.update_from_amend_response(&amend_answered(
            &cid,
            (&old_id, &new_id),
            dec!(6),
            dec!(1),
        ));
        assert!(state.pending_fills.is_empty());
        assert_eq!(state.position.quantity_signed(&position_id), dec!(1));
    }

    /// An amend answer the order manager ignores, here one with no amend in flight, leaves its
    /// new venue order id unindexed: the order still holds the id it had.
    #[test]
    fn an_amend_answer_not_applied_leaves_its_new_id_unindexed() {
        let cid = ClientOrderId::new("cid-1");
        let (old_id, new_id) = (OrderId::new("oid-1"), OrderId::new("oid-2"));
        let mut state = instrument_state(OmsMode::Hedging);
        rest_order_at_exchange(&mut state, &cid, &old_id, None);
        let key = order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )
        .key;

        state.update_from_amend_response(&OrderResponseAmend {
            key,
            state: Ok(Amended::new(
                Open::new(VenueOrderId::Assigned(new_id.clone()), TIME, dec!(0)),
                Some(dec!(100)),
                dec!(6),
                OrderKind::Limit,
                Some(VenueOrderId::Assigned(old_id.clone())),
            )),
        });

        assert_eq!(
            state
                .orders
                .get(&cid)
                .and_then(|order| order.state.open_meta())
                .map(|open| open.id.clone()),
            Some(VenueOrderId::Assigned(old_id.clone()))
        );
        assert!(!state.exchange_id_to_cid.contains_key(&new_id));
        assert_eq!(state.exchange_id_to_cid.get(&old_id), Some(&cid));
    }

    /// A fill parked while another order's open was in flight is replayed once a venue's report
    /// adopts the order it names, rather than waiting on that other order.
    #[test]
    fn an_adopted_order_replays_the_fills_parked_for_its_id() {
        let mut state = instrument_state(OmsMode::Hedging);
        state.update_from_state_only_snapshot(Snapshot(&order(
            ClientOrderId::new("pending"),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        let external_id = OrderId::new("ext-1");
        state.update_from_trade(&fill(external_id.clone(), Side::Buy, dec!(2)));
        assert_eq!(state.pending_fills.len(), 1, "precondition: parked");

        let applied = state.update_from_state_only_snapshot(Snapshot(&order(
            ClientOrderId::new("external"),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(external_id.clone()),
                TIME,
                Decimal::ZERO,
            )),
        )));

        assert_eq!(applied.orders.adopted.len(), 1);
        assert!(state.pending_fills.is_empty());
        assert_eq!(
            open_position_ids(&state),
            vec![PositionId::new(external_id.0.clone())]
        );
    }

    #[test]
    fn a_late_fill_routes_after_a_later_order_has_also_retired() {
        let mut state = instrument_state(OmsMode::Hedging);
        let (cid_a, oid_a, pos_a) = (
            ClientOrderId::new("cid-a"),
            OrderId::new("oid-a"),
            PositionId::new("position-a"),
        );
        let (cid_b, oid_b, pos_b) = (
            ClientOrderId::new("cid-b"),
            OrderId::new("oid-b"),
            PositionId::new("position-b"),
        );

        rest_order_at_exchange(&mut state, &cid_a, &oid_a, Some(&pos_a));
        complete_order(&mut state, &cid_a, &oid_a);

        // Retiring the *next* order is what used to close the window: its `cleanup_routing_tables`
        // call pruned the live entries A kept before any fill of A's could use them.
        rest_order_at_exchange(&mut state, &cid_b, &oid_b, Some(&pos_b));
        complete_order(&mut state, &cid_b, &oid_b);

        assert!(
            !state.exchange_id_to_cid.contains_key(&oid_a),
            "A's live routing is gone — precisely the state the retired map exists to cover"
        );
        assert_eq!(state.retired_routing.get(&oid_a), Some(&pos_a));

        state.update_from_trade(&fill(oid_a, Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![pos_a],
            "a fill arriving after a later order also retired still belongs to its own position"
        );
        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 0);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
    }

    /// An order completed while its amend or its cancel is in flight keeps its routing for a late
    /// fill in `retired_routing`, as a resting order completed does: its venue id was indexed, so
    /// the completion re-indexes nothing.
    #[test]
    fn an_order_completed_with_a_request_in_flight_keeps_its_routing_for_a_late_fill() {
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");
        let working = Open::new(VenueOrderId::Assigned(oid.clone()), TIME, Decimal::ZERO);

        for in_flight in [
            ActiveOrderState::AmendInFlight(rustrade_execution::order::state::AmendInFlight {
                order: working.clone(),
                patch: rustrade_execution::order::amend::AmendPatch::default()
                    .with_price(dec!(101)),
                time_sent: TIME_SENT,
            }),
            ActiveOrderState::CancelInFlight(CancelInFlight::new(
                Some(working.clone()),
                TIME_SENT,
                None,
                None,
            )),
        ] {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));
            state.orders.0.get_mut(&cid).expect("tracked").order.state = in_flight.clone();

            state.update_from_state_only_snapshot(Snapshot(&order(
                cid.clone(),
                OrderState::fully_filled(Filled::new(oid.clone(), TIME, dec!(10), None)),
            )));

            assert!(state.orders.0.is_empty(), "{in_flight:?}");
            assert!(
                !state.exchange_id_to_cid.contains_key(&oid),
                "{in_flight:?}"
            );
            assert!(state.position_ids.is_empty(), "{in_flight:?}");
            assert_eq!(state.retired_routing.get(&oid), Some(&pos), "{in_flight:?}");

            state.update_from_trade(&fill(oid.clone(), Side::Buy, dec!(4)));

            assert_eq!(
                open_position_ids(&state),
                vec![pos.clone()],
                "{in_flight:?}"
            );
            assert_eq!(state.tear_sheet.fills_unmatched, 0, "{in_flight:?}");
        }
    }

    /// A completion ending an acknowledged order moves its routing to `retired_routing`,
    /// re-indexing nothing, and a late fill still routes.
    #[test]
    fn a_late_fill_on_the_most_recently_completed_order_still_routes() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");

        rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));
        complete_order(&mut state, &cid, &oid);

        assert!(!state.exchange_id_to_cid.contains_key(&oid));
        assert!(state.position_ids.is_empty());
        assert_eq!(state.retired_routing.get(&oid), Some(&pos));

        state.update_from_trade(&fill(oid, Side::Buy, dec!(4)));

        assert_eq!(open_position_ids(&state), vec![pos]);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
    }

    #[test]
    fn a_late_fill_after_a_cancel_routes() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");

        rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));
        cancel_order(&mut state, &cid, &oid);

        assert!(!state.exchange_id_to_cid.contains_key(&oid));
        assert_eq!(state.retired_routing.get(&oid), Some(&pos));

        state.update_from_trade(&fill(oid, Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![pos],
            "an IOC's fill reported after the cancel that closed it belongs to its own position"
        );
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
    }

    /// As for a cancel: an expiry ending an acknowledged order moves its routing to
    /// `retired_routing` rather than re-indexing it, and a late fill still routes.
    #[test]
    fn a_late_fill_after_an_expiry_routes() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");

        rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::inactive(Expired::new(oid.clone(), TIME, Some(Decimal::ZERO))),
        )));

        assert!(!state.exchange_id_to_cid.contains_key(&oid));
        assert_eq!(state.retired_routing.get(&oid), Some(&pos));

        state.update_from_trade(&fill(oid, Side::Buy, dec!(4)));

        assert_eq!(open_position_ids(&state), vec![pos]);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
    }

    /// Send `cid` routed to `position_id`, and report it resting with no venue order id, as a
    /// venue that accepts an order without assigning one does.
    fn rest_client_assigned_order(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        position_id: &PositionId,
    ) {
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(VenueOrderId::ClientAssigned, TIME, Decimal::ZERO)),
        )));
    }

    /// An order the venue accepted without an id is first named by the report ending it, whatever
    /// that report's state: the report indexes the id, so a late fill on it still reaches the
    /// order's position.
    #[test]
    fn the_report_ending_an_order_accepted_without_a_venue_id_indexes_the_id_it_names() {
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");

        for (case, ended) in [
            (
                "cancelled",
                OrderState::inactive(Cancelled::new(oid.clone(), TIME, Some(Decimal::ZERO))),
            ),
            (
                "expired",
                OrderState::inactive(Expired::new(oid.clone(), TIME, Some(Decimal::ZERO))),
            ),
            (
                "fully filled",
                OrderState::fully_filled(Filled::new(oid.clone(), TIME, dec!(10), None)),
            ),
        ] {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_client_assigned_order(&mut state, &cid, &pos);
            assert!(state.exchange_id_to_cid.is_empty(), "{case}");

            state.update_from_state_only_snapshot(Snapshot(&order(cid.clone(), ended)));

            assert!(state.orders.0.is_empty(), "{case}");
            assert_eq!(state.exchange_id_to_cid.get(&oid), Some(&cid), "{case}");

            state.update_from_trade(&fill(oid.clone(), Side::Buy, dec!(4)));

            assert_eq!(open_position_ids(&state), vec![pos.clone()], "{case}");
            assert_eq!(state.tear_sheet.fills_routed_by_fallback, 0, "{case}");
            assert_eq!(state.tear_sheet.fills_unmatched, 0, "{case}");
        }
    }

    /// An order the venue accepted without an id, then reported working under one, has that id
    /// indexed by the report: a fill on it routes without scanning the orders.
    #[test]
    fn a_working_report_first_naming_an_order_s_venue_id_indexes_it() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");
        rest_client_assigned_order(&mut state, &cid, &pos);

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(oid.clone()),
                TIME,
                Decimal::ZERO,
            )),
        )));

        assert_eq!(state.exchange_id_to_cid.get(&oid), Some(&cid));
        assert_eq!(state.position_ids.get(&cid), Some(&pos));
    }

    /// A working report naming a venue order other than the one the order holds is refused by
    /// `Orders`, so it indexes nothing: a fill of that other order does not reach this order's
    /// position. Whether the order rests, or has an amend or a cancel in flight.
    #[test]
    fn a_report_naming_another_venue_order_indexes_nothing() {
        let cid = ClientOrderId::new("cid-a");
        let (oid, foreign) = (OrderId::new("oid-a"), OrderId::new("oid-x"));
        let pos = PositionId::new("position-a");
        let working = Open::new(VenueOrderId::Assigned(oid.clone()), TIME, Decimal::ZERO);

        for held in [
            None,
            Some(ActiveOrderState::AmendInFlight(
                rustrade_execution::order::state::AmendInFlight {
                    order: working.clone(),
                    patch: rustrade_execution::order::amend::AmendPatch::default()
                        .with_price(dec!(101)),
                    time_sent: TIME_SENT,
                },
            )),
            Some(ActiveOrderState::CancelInFlight(CancelInFlight::new(
                Some(working.clone()),
                TIME_SENT,
                None,
                None,
            ))),
        ] {
            let mut state = instrument_state(OmsMode::Hedging);
            rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));
            if let Some(held) = &held {
                state.orders.0.get_mut(&cid).expect("tracked").order.state = held.clone();
            }

            state.update_from_state_only_snapshot(Snapshot(&order(
                cid.clone(),
                OrderState::active(Open::new(
                    VenueOrderId::Assigned(foreign.clone()),
                    TIME,
                    Decimal::ZERO,
                )),
            )));

            assert!(state.orders.0.contains_key(&cid), "{held:?}");
            assert!(!state.exchange_id_to_cid.contains_key(&foreign), "{held:?}");
            assert_eq!(state.exchange_id_to_cid.get(&oid), Some(&cid), "{held:?}");

            state.update_from_trade(&fill(foreign.clone(), Side::Buy, dec!(4)));

            assert!(
                !state.position.positions.contains_key(&pos),
                "{held:?}: another venue order's fill is not this order's"
            );
        }
    }

    /// A report of an order already retired indexes nothing: no tracked order holds the id it
    /// names, and the routing a late fill needs is already in `retired_routing`.
    #[test]
    fn a_repeated_end_of_a_retired_order_indexes_nothing() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");
        rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));
        cancel_order(&mut state, &cid, &oid);

        cancel_order(&mut state, &cid, &oid);

        assert!(state.exchange_id_to_cid.is_empty());
        assert!(state.position_ids.is_empty());
        assert_eq!(state.retired_routing.get(&oid), Some(&pos));
    }

    /// An ack that names its order's venue id while only another order's fill is parked replays
    /// nothing, so it prunes once: the order it retired keeps the routing indexed for it in the
    /// live maps until the next retirement moves it to `retired_routing`.
    #[test]
    fn an_ack_replaying_no_parked_fill_prunes_once() {
        let mut state = instrument_state(OmsMode::Hedging);
        let (cid_a, oid_a, pos_a) = (
            ClientOrderId::new("cid-a"),
            OrderId::new("oid-a"),
            PositionId::new("position-a"),
        );
        for cid in [&cid_a, &ClientOrderId::new("cid-b")] {
            state.update_from_state_only_snapshot(Snapshot(&order(
                cid.clone(),
                OrderState::active(OpenInFlight::new(TIME_SENT)),
            )));
        }
        state.position_ids.insert(cid_a.clone(), pos_a.clone());
        state.update_from_trade(&fill(OrderId::new("oid-b"), Side::Buy, dec!(1)));
        assert_eq!(state.pending_fills.len(), 1);

        state.update_from_state_only_snapshot(Snapshot(&order(
            cid_a.clone(),
            OrderState::fully_filled(Filled::new(oid_a.clone(), TIME, dec!(10), None)),
        )));

        assert_eq!(
            state.pending_fills.len(),
            1,
            "the other order's fill stays parked"
        );
        assert_eq!(state.exchange_id_to_cid.get(&oid_a), Some(&cid_a));
        assert_eq!(state.position_ids.get(&cid_a), Some(&pos_a));
        assert!(!state.retired_routing.contains_key(&oid_a));
    }

    #[test]
    fn a_late_fill_is_not_buffered_behind_an_unrelated_in_flight_order() {
        let mut state = instrument_state(OmsMode::Hedging);
        let (cid_a, oid_a, pos_a) = (
            ClientOrderId::new("cid-a"),
            OrderId::new("oid-a"),
            PositionId::new("position-a"),
        );

        rest_order_at_exchange(&mut state, &cid_a, &oid_a, Some(&pos_a));
        cancel_order(&mut state, &cid_a, &oid_a);

        // An unrelated order still awaiting its ack. The no-match arm buffers a fill into
        // `pending_fills` whenever one of these exists — but a buffered fill is only released by
        // an ack for an order still tracked in `orders`, so a fill for the already-retired A would
        // never be replayed and never dropped.
        state.update_from_state_only_snapshot(Snapshot(&order(
            ClientOrderId::new("cid-c"),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));

        state.update_from_trade(&fill(oid_a, Side::Buy, dec!(4)));

        assert!(
            state.pending_fills.is_empty(),
            "the retired map is consulted before the buffer, so nothing is parked here to leak"
        );
        assert_eq!(open_position_ids(&state), vec![pos_a]);
    }

    #[test]
    fn a_corporate_action_pruned_mapping_is_never_demoted() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");

        rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));

        // What the corporate-action split handler does to a position it floors to zero: prune the
        // routing entry BY VALUE, leaving the resting order itself in place for the venue to adjust
        // or cancel.
        state.position_ids.retain(|_, mapped| *mapped != pos);

        // Retiring it now makes it a demotion candidate. The join must still fail.
        complete_order(&mut state, &cid, &oid);

        assert!(
            state.retired_routing.is_empty(),
            "demotion joins through `position_ids`, which is exactly what the split path removed"
        );
        assert!(state.retired_without_position.contains(&oid));

        state.update_from_trade(&fill(oid.clone(), Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![PositionId::new(oid.0.clone())],
            "the fill must reach the fallback, not silently reopen the floored-out position"
        );
        assert_eq!(state.tear_sheet.fills_routed_by_fallback, 1);
        assert_eq!(state.tear_sheet.fills_unmatched, 0);
    }

    #[test]
    fn a_live_order_outranks_a_retired_entry_for_the_same_exchange_id() {
        let mut state = instrument_state(OmsMode::Hedging);
        let cid = ClientOrderId::new("cid-live");
        let oid = OrderId::new("oid-shared");
        let pos_live = PositionId::new("position-live");

        // Exchange `OrderId` uniqueness is a venue guarantee this library does not enforce, so
        // pin the precedence rather than assuming the collision cannot happen.
        state
            .retired_routing
            .insert(oid.clone(), PositionId::new("position-stale"));

        rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos_live));
        state.update_from_trade(&fill(oid, Side::Buy, dec!(4)));

        assert_eq!(
            open_position_ids(&state),
            vec![pos_live],
            "a live order's routing wins over a retired entry for the same exchange id"
        );
    }

    /// Re-recording a key the map already holds, at capacity, refreshes its `PositionId` in place
    /// and evicts nothing: the map is not growing.
    #[test]
    fn retired_routing_at_capacity_refreshes_a_key_it_holds_without_evicting() {
        let mut map = FnvIndexMap::default();
        for n in 0..MAX_RETIRED_ROUTING {
            insert_bounded(
                &mut map,
                OrderId::new(format!("oid-{n}")),
                PositionId::new(format!("position-{n}")),
            );
        }
        let last = OrderId::new(format!("oid-{}", MAX_RETIRED_ROUTING - 1));

        insert_bounded(&mut map, last.clone(), PositionId::new("refreshed"));

        assert_eq!(map.len(), MAX_RETIRED_ROUTING);
        assert!(map.contains_key(&OrderId::new("oid-0")), "nothing evicted");
        assert_eq!(map.get(&last), Some(&PositionId::new("refreshed")));
    }

    #[test]
    fn retired_routing_evicts_the_oldest_retirement_at_capacity() {
        let mut state = instrument_state(OmsMode::Hedging);

        let ids: Vec<(ClientOrderId, OrderId, PositionId)> = (0..=MAX_RETIRED_ROUTING)
            .map(|i| {
                (
                    ClientOrderId::new(format!("cid-{i}")),
                    OrderId::new(format!("oid-{i}")),
                    PositionId::new(format!("position-{i}")),
                )
            })
            .collect();

        for (cid, oid, pos) in &ids {
            rest_order_at_exchange(&mut state, cid, oid, Some(pos));
            cancel_order(&mut state, cid, oid);
        }

        assert_eq!(
            state.retired_routing.len(),
            MAX_RETIRED_ROUTING,
            "one retirement past capacity must not grow the map"
        );

        let (_, oldest_oid, _) = &ids[0];
        let (_, newest_oid, newest_pos) = &ids[MAX_RETIRED_ROUTING];
        assert!(
            !state.retired_routing.contains_key(oldest_oid),
            "eviction is oldest-retirement-first"
        );
        assert_eq!(state.retired_routing.get(newest_oid), Some(newest_pos));

        // A fill for the evicted order routes as it did before this map existed, and is counted.
        state.update_from_trade(&fill(oldest_oid.clone(), Side::Buy, dec!(4)));
        assert_eq!(state.tear_sheet.fills_unmatched, 1);
        assert_eq!(
            open_position_ids(&state),
            vec![PositionId::new(oldest_oid.0.clone())]
        );
    }

    #[test]
    fn netting_mode_never_populates_retired_routing() {
        let mut state = instrument_state(OmsMode::Netting);
        let cid = ClientOrderId::new("cid-a");
        let oid = OrderId::new("oid-a");
        let pos = PositionId::new("position-a");

        rest_order_at_exchange(&mut state, &cid, &oid, Some(&pos));
        cancel_order(&mut state, &cid, &oid);

        assert!(
            state.retired_routing.is_empty(),
            "Netting keys every fill to one slot, so there is no routing decision to preserve"
        );

        state.update_from_trade(&fill(oid, Side::Buy, dec!(4)));
        assert_eq!(open_position_ids(&state), vec![PositionId::NETTING]);
    }

    // --- Retiring orders a complete account snapshot no longer lists --------------------------

    /// An account snapshot for the harness instrument listing `orders`, declared complete or not.
    fn account_snapshot(
        orders: Vec<Order<ExchangeIndex, InstrumentIndex, OrderState<AssetIndex, InstrumentIndex>>>,
        orders_complete: bool,
    ) -> InstrumentAccountSnapshot<ExchangeIndex, AssetIndex, InstrumentIndex> {
        InstrumentAccountSnapshot {
            instrument: InstrumentIndex(0),
            orders: orders.into_iter().map(OrderReport::state_only).collect(),
            orders_complete,
            position: PositionReport::Unreported,
            isolated: None,
        }
    }

    /// `cid` as the venue lists it: `Open` under `exchange_id`, nothing filled.
    fn listed(
        cid: &ClientOrderId,
        exchange_id: &OrderId,
    ) -> Order<ExchangeIndex, InstrumentIndex, OrderState<AssetIndex, InstrumentIndex>> {
        order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id.clone()),
                TIME,
                Decimal::ZERO,
            )),
        )
    }

    #[test]
    fn a_complete_snapshot_retires_an_open_order_it_no_longer_lists() {
        let mut state = instrument_state(OmsMode::Hedging);
        let (gone, gone_oid, gone_pos) = (
            ClientOrderId::new("cid-gone"),
            OrderId::new("oid-gone"),
            PositionId::new("position-gone"),
        );
        let (kept, kept_oid) = (ClientOrderId::new("cid-kept"), OrderId::new("oid-kept"));
        rest_order_at_exchange(&mut state, &gone, &gone_oid, Some(&gone_pos));
        rest_order_at_exchange(&mut state, &kept, &kept_oid, None);

        state.begin_account_resync();
        state.update_from_account_snapshot(&account_snapshot(vec![listed(&kept, &kept_oid)], true));

        assert!(!state.orders.0.contains_key(&gone));
        assert!(state.orders.0.contains_key(&kept));
        assert_eq!(
            state.retired_routing.get(&gone_oid),
            Some(&gone_pos),
            "a fill recovered after the retirement must still reach the order's position"
        );
        assert!(
            state.orders_open_at_resync.is_empty(),
            "the record is consumed"
        );
    }

    #[test]
    fn a_snapshot_not_declared_complete_retires_nothing() {
        let mut state = instrument_state(OmsMode::Netting);
        let (cid, oid) = (ClientOrderId::new("cid-1"), OrderId::new("oid-1"));
        rest_order_at_exchange(&mut state, &cid, &oid, None);

        state.begin_account_resync();
        state.update_from_account_snapshot(&account_snapshot(Vec::new(), false));

        assert!(state.orders.0.contains_key(&cid));
        assert!(
            state.orders_open_at_resync.is_empty(),
            "the record is consumed"
        );
    }

    /// The race the resync record exists for: the venue accepts an order just after the snapshot
    /// read it, and the order's `Open` response reaches the engine before the snapshot does.
    #[test]
    fn an_order_opened_after_the_resync_began_survives_a_snapshot_that_cannot_list_it() {
        let mut state = instrument_state(OmsMode::Netting);
        let (cid, oid) = (ClientOrderId::new("cid-new"), OrderId::new("oid-new"));

        state.begin_account_resync();
        rest_order_at_exchange(&mut state, &cid, &oid, None);
        state.update_from_account_snapshot(&account_snapshot(Vec::new(), true));

        assert!(state.orders.0.contains_key(&cid));
    }

    #[test]
    fn orders_in_flight_survive_a_complete_snapshot_that_leaves_them_out() {
        let mut state = instrument_state(OmsMode::Netting);

        // In flight before the resync began: never recorded.
        let opening = ClientOrderId::new("cid-opening");
        state.update_from_state_only_snapshot(Snapshot(&order(
            opening.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));

        // `Open` when the resync began, with a cancel sent before the snapshot arrives: recorded,
        // but no longer `Open`, and the cancel's answer settles it.
        let (cancelling, cancelling_oid) = (
            ClientOrderId::new("cid-cancelling"),
            OrderId::new("oid-cancelling"),
        );
        rest_order_at_exchange(&mut state, &cancelling, &cancelling_oid, None);

        state.begin_account_resync();
        state.update_from_state_only_snapshot(Snapshot(&order(
            cancelling.clone(),
            OrderState::active(CancelInFlight {
                order: None,
                time_sent: TIME_SENT,
                open_sent: None,
                amend: None,
            }),
        )));
        state.update_from_account_snapshot(&account_snapshot(Vec::new(), true));

        assert!(state.orders.0.contains_key(&opening));
        assert!(state.orders.0.contains_key(&cancelling));
    }

    /// A client id reused for a new order between the resync and the snapshot names a different
    /// venue order than the one recorded, so the new order is not retired in the old one's place.
    #[test]
    fn a_reused_client_id_does_not_retire_the_new_order() {
        let mut state = instrument_state(OmsMode::Netting);
        let cid = ClientOrderId::new("cid-reused");
        let (old_oid, new_oid) = (OrderId::new("oid-old"), OrderId::new("oid-new"));
        rest_order_at_exchange(&mut state, &cid, &old_oid, None);

        state.begin_account_resync();
        cancel_order(&mut state, &cid, &old_oid);
        rest_order_at_exchange(&mut state, &cid, &new_oid, None);
        state.update_from_account_snapshot(&account_snapshot(Vec::new(), true));

        assert_eq!(
            state.orders.get(&cid).map(|order| &order.state),
            Some(&ActiveOrderState::Open(Open::new(
                VenueOrderId::Assigned(new_oid),
                TIME,
                Decimal::ZERO,
            )))
        );
    }

    /// An order the venue never named cannot be shown to be the one recorded, so even a complete
    /// snapshot that leaves it out keeps it.
    #[test]
    fn an_order_the_venue_never_named_survives_a_complete_snapshot_that_leaves_it_out() {
        let mut state = instrument_state(OmsMode::Netting);
        let cid = ClientOrderId::new("cid-unnamed");
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        let resting =
            ActiveOrderState::Open(Open::new(VenueOrderId::ClientAssigned, TIME, Decimal::ZERO));
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::Active(resting.clone()),
        )));

        state.begin_account_resync();
        state.update_from_account_snapshot(&account_snapshot(Vec::new(), true));

        assert_eq!(
            state.orders.get(&cid).map(|order| &order.state),
            Some(&resting)
        );
        assert!(state.orders_open_at_resync.is_empty());
    }

    /// The snapshot that starts a run has no resync before it, so it retires nothing.
    #[test]
    fn a_complete_snapshot_without_a_resync_retires_nothing() {
        let mut state = instrument_state(OmsMode::Netting);
        let (cid, oid) = (ClientOrderId::new("cid-1"), OrderId::new("oid-1"));
        rest_order_at_exchange(&mut state, &cid, &oid, None);

        state.update_from_account_snapshot(&account_snapshot(Vec::new(), true));

        assert!(state.orders.0.contains_key(&cid));
    }

    #[test]
    fn a_resync_gives_only_the_next_snapshot_the_chance_to_retire() {
        let mut state = instrument_state(OmsMode::Netting);
        let (cid, oid) = (ClientOrderId::new("cid-1"), OrderId::new("oid-1"));
        rest_order_at_exchange(&mut state, &cid, &oid, None);

        state.begin_account_resync();
        state.update_from_account_snapshot(&account_snapshot(vec![listed(&cid, &oid)], true));
        state.update_from_account_snapshot(&account_snapshot(Vec::new(), true));

        assert!(state.orders.0.contains_key(&cid));
    }

    /// The engine arms the record on every instrument of the reconnecting exchange, and on no
    /// other.
    #[test]
    fn an_account_reconnect_records_open_orders_on_that_exchange_only() {
        const OTHER: ExchangeId = ExchangeId::Kraken;
        let instruments = IndexedInstruments::new([
            test_instrument(EXCHANGE, "btc", "usdt"),
            test_instrument(OTHER, "eth", "usdt"),
        ]);
        let mut engine: EngineState<(), ()> =
            EngineState::builder(&instruments, (), |_| ()).build();
        let cid = ClientOrderId::new("cid-1");
        for (index, instrument) in engine.instruments.0.values_mut().enumerate() {
            let mut resting = listed(&cid, &OrderId::new("oid-1"));
            resting.key.exchange = ExchangeIndex(index);
            resting.key.instrument = InstrumentIndex(index);
            instrument.update_from_state_only_snapshot(Snapshot(&resting));
        }

        engine
            .update_from_account_reconnecting(&EXCHANGE)
            .expect("the harness exchange is tracked");

        let recorded = |exchange: ExchangeId| {
            engine
                .instruments
                .0
                .values()
                .find(|state| {
                    engine.connectivity.exchanges().get_index_of(&exchange)
                        == Some(state.instrument.exchange.index())
                })
                .expect("one instrument per exchange")
                .orders_open_at_resync
                .contains_key(&cid)
        };
        assert!(recorded(EXCHANGE));
        assert!(!recorded(OTHER));
    }

    /// Run `f`, returning its value and the number of `WARN` events it emitted on this thread.
    /// Whether a flow left out of carry is a WARN or a DEBUG is the observable contract, so the
    /// returned [`CarryUpdate`] alone cannot tell them apart.
    fn count_warnings<T>(f: impl FnOnce() -> T) -> (T, usize) {
        let (value, events) = rustrade_instrument::test_utils::logs::capture(f);
        let warnings = events
            .iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .count();
        (value, warnings)
    }

    /// `seconds` after [`TIME`], the session start and the harness fills' time.
    fn after(seconds: i64) -> Timestamp {
        TIME + SignedDuration::from_secs(seconds)
    }

    /// A funding payment for the harness instrument, in `asset`, posted at `time`.
    fn funding(
        asset: AssetIndex,
        amount: Decimal,
        time: Timestamp,
    ) -> CashFlow<AssetIndex, InstrumentIndex> {
        CashFlow::new(
            rustrade_execution::cash_flow::CashFlowKind::Funding {
                rate: None,
                position_quantity: None,
            },
            asset,
            amount,
            Some(InstrumentIndex(0)),
            time,
            None,
        )
    }

    #[test]
    fn flows_after_entry_accumulate_in_carry_and_reach_the_exit() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(
            state
                .update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)))
                .exited
                .is_none()
        );

        let (updates, warnings) = count_warnings(|| {
            [
                state.update_from_cash_flow(&funding(quote, dec!(-2), after(2))),
                // Out of order: still applied, and the update time does not move back.
                state.update_from_cash_flow(&funding(quote, dec!(0.5), after(1))),
            ]
        });
        assert_eq!(updates, [CarryUpdate::Applied, CarryUpdate::Applied]);
        assert_eq!(warnings, 0);
        let position = &state.position.positions[&PositionId::NETTING];
        assert_eq!(position.carry, dec!(-1.5));
        assert_eq!(position.pnl_realised, Decimal::ZERO);
        assert_eq!(position.time_exchange_update, after(2));
        assert_eq!(position.pnl_realised_net(dec!(100)), Some(dec!(-1.5)));

        let exited = state
            .update_from_trade(&fill(OrderId::new("close"), Side::Buy, dec!(1)))
            .exited
            .expect("a fill for the whole quantity exits the position");
        assert_eq!(exited.carry, dec!(-1.5));
        assert_eq!(exited.pnl_realised_net(), Ok(dec!(-1.5)));
    }

    #[test]
    fn a_flow_from_before_the_positions_entry_is_left_out_with_a_warning_only_in_the_session() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let position = state
            .position
            .positions
            .get_mut(&PositionId::NETTING)
            .unwrap();
        position.time_enter = after(10);
        state.tear_sheet.time_engine_start = after(5);

        let (update, warnings) =
            count_warnings(|| state.update_from_cash_flow(&funding(quote, dec!(-2), after(5))));
        assert_eq!(update, CarryUpdate::BeforeEntry);
        assert_eq!(warnings, 1, "a flow from the session is a WARN");

        let (update, warnings) =
            count_warnings(|| state.update_from_cash_flow(&funding(quote, dec!(-2), after(4))));
        assert_eq!(update, CarryUpdate::BeforeEntry);
        assert_eq!(warnings, 0, "a flow from before the session is a DEBUG");
        assert_eq!(
            state.position.positions[&PositionId::NETTING].carry,
            Decimal::ZERO
        );
    }

    /// The hour from `start` seconds after [`TIME`].
    fn hour_from(start: i64) -> Option<CashFlowPeriod> {
        CashFlowPeriod::new(after(start), after(start + 3600))
    }

    /// A margin interest charge for the harness instrument, in `asset`, with `timing`, stamped
    /// at `time` and for `period`.
    fn interest(
        asset: AssetIndex,
        timing: InterestTiming,
        time: Timestamp,
        period: Option<CashFlowPeriod>,
    ) -> CashFlow<AssetIndex, InstrumentIndex> {
        CashFlow::new(
            CashFlowKind::MarginInterest {
                rate: None,
                principal: None,
                timing: Some(timing),
            },
            asset,
            dec!(-0.25),
            Some(InstrumentIndex(0)),
            time,
            None,
        )
        .with_period(period)
    }

    /// Fill `side` for `quantity` on order `order_id`, `seconds` after [`TIME`].
    fn fill_after(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        order_id: &str,
        side: Side,
        quantity: Decimal,
        seconds: i64,
    ) -> Option<PositionExited<AssetIndex, InstrumentIndex>> {
        let mut trade = fill(OrderId::new(order_id), side, quantity);
        trade.time_exchange = after(seconds);
        state.update_from_trade(&trade).exited
    }

    fn netting_carry(
        state: &InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) -> Decimal {
        state.position.positions[&PositionId::NETTING].carry
    }

    #[test]
    fn a_charge_on_borrow_stamped_at_its_periods_start_reaches_a_position_opened_in_that_period() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "open", Side::Sell, dec!(1), 1800).is_none());

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&interest(
                quote,
                InterestTiming::OnBorrow,
                after(0),
                hour_from(0),
            ))
        });

        assert_eq!(update, CarryUpdate::Applied);
        assert_eq!(warnings, 0);
        assert_eq!(netting_carry(&state), dec!(-0.25));
    }

    #[test]
    fn a_charge_before_entry_without_a_period_or_not_on_borrow_or_for_an_earlier_period_is_left_out()
     {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "open", Side::Sell, dec!(1), 3600).is_none());

        for (case, flow) in [
            (
                "no period",
                interest(quote, InterestTiming::OnBorrow, after(0), None),
            ),
            (
                "periodic",
                interest(quote, InterestTiming::Periodic, after(0), hour_from(0)),
            ),
            (
                "a period that ends at the entry",
                interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0)),
            ),
            (
                "a period that starts after the entry",
                interest(quote, InterestTiming::OnBorrow, after(0), hour_from(3601)),
            ),
        ] {
            let (update, warnings) = count_warnings(|| state.update_from_cash_flow(&flow));
            assert_eq!(update, CarryUpdate::BeforeEntry, "{case}");
            assert_eq!(warnings, 1, "{case}");
        }
        assert_eq!(netting_carry(&state), Decimal::ZERO);
    }

    #[test]
    fn a_charge_on_borrow_whose_period_an_earlier_position_was_open_in_is_left_out_with_a_warning()
    {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "open a", Side::Sell, dec!(1), 60).is_none());
        assert!(fill_after(&mut state, "close a", Side::Buy, dec!(1), 600).is_some());
        assert!(fill_after(&mut state, "open b", Side::Sell, dec!(1), 1800).is_none());
        assert_eq!(state.position.time_history_start(), Some(after(600)));

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&interest(
                quote,
                InterestTiming::OnBorrow,
                after(0),
                hour_from(0),
            ))
        });

        assert_eq!(update, CarryUpdate::BeforeHistory);
        assert_eq!(warnings, 1);
        assert_eq!(netting_carry(&state), Decimal::ZERO);
    }

    #[test]
    fn a_charge_on_borrow_whose_period_starts_when_the_earlier_position_closed_is_applied() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "open a", Side::Sell, dec!(1), 60).is_none());
        assert!(fill_after(&mut state, "close a", Side::Buy, dec!(1), 3600).is_some());
        assert!(fill_after(&mut state, "open b", Side::Sell, dec!(1), 4000).is_none());

        let update = state.update_from_cash_flow(&interest(
            quote,
            InterestTiming::OnBorrow,
            after(3600),
            hour_from(3600),
        ));

        assert_eq!(update, CarryUpdate::Applied);
        assert_eq!(netting_carry(&state), dec!(-0.25));
    }

    #[test]
    fn a_charge_on_borrow_in_the_period_a_position_was_seeded_in_is_left_out_with_a_warning() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        crate::engine::state::position::PositionSeed::new(
            "btc_usdt",
            Side::Sell,
            dec!(1),
            dec!(100),
            after(1800),
        )
        .seed_into(&mut state.position, InstrumentIndex(0), quote, Decimal::ONE)
        .unwrap();
        assert_eq!(state.position.time_history_start(), Some(after(1800)));

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&interest(
                quote,
                InterestTiming::OnBorrow,
                after(0),
                hour_from(0),
            ))
        });

        assert_eq!(
            update,
            CarryUpdate::BeforeHistory,
            "it may be in the seeded carry"
        );
        assert_eq!(warnings, 1);
        assert_eq!(netting_carry(&state), Decimal::ZERO);
    }

    #[test]
    fn a_charge_on_borrow_in_the_hour_of_a_flip_is_left_out_with_a_warning() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "long", Side::Buy, dec!(1), 60).is_none());
        // One fill closes the long and opens a short of 1.
        assert!(fill_after(&mut state, "flip", Side::Sell, dec!(2), 1800).is_some());
        assert_eq!(state.position.time_history_start(), Some(after(1800)));

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&interest(
                quote,
                InterestTiming::OnBorrow,
                after(0),
                hour_from(0),
            ))
        });
        assert_eq!(
            update,
            CarryUpdate::BeforeHistory,
            "either side may have borrowed"
        );
        assert_eq!(warnings, 1);
    }

    /// `flow`, naming the loan order `order_id` took `seconds` after [`TIME`].
    fn lent_by(
        flow: CashFlow<AssetIndex, InstrumentIndex>,
        order_id: &str,
        seconds: i64,
    ) -> CashFlow<AssetIndex, InstrumentIndex> {
        flow.with_loan(Some(CashFlowLoan::new(
            after(seconds),
            OrderId::new(order_id),
            ClientOrderId::new(order_id),
        )))
    }

    /// A charge on the loan of the order that opened the position is the position's, whenever it
    /// is stamped: before the entry, outside the entry's period, or after it.
    #[test]
    fn a_charge_on_the_loan_of_the_order_that_opened_the_position_is_applied_whenever_stamped() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        // A resting order that borrowed at 60 fills two hours later.
        assert!(fill_after(&mut state, "borrower", Side::Sell, dec!(1), 7200).is_none());

        for (case, flow) in [
            (
                "stamped at the start of the loan's hour, before the entry's",
                interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0)),
            ),
            (
                "stamped with no period",
                interest(quote, InterestTiming::OnBorrow, after(60), None),
            ),
            (
                "stamped after the entry",
                interest(quote, InterestTiming::OnBorrow, after(7200), None),
            ),
        ] {
            let (update, warnings) =
                count_warnings(|| state.update_from_cash_flow(&lent_by(flow, "borrower", 60)));
            assert_eq!(update, CarryUpdate::Applied, "{case}");
            assert_eq!(warnings, 0, "{case}");
        }
        assert_eq!(netting_carry(&state), dec!(-0.75));
    }

    #[test]
    fn a_charge_on_the_loan_of_an_order_that_added_to_the_position_is_applied() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "open", Side::Sell, dec!(1), 60).is_none());
        assert!(fill_after(&mut state, "add", Side::Sell, dec!(1), 5400).is_none());

        let update = state.update_from_cash_flow(&lent_by(
            interest(
                quote,
                InterestTiming::OnBorrow,
                after(3600),
                hour_from(3600),
            ),
            "add",
            4000,
        ));

        assert_eq!(update, CarryUpdate::Applied);
        assert_eq!(netting_carry(&state), dec!(-0.25));
    }

    /// A charge on the loan of an order that did not open or add to the position is left out,
    /// even where a charge naming no loan would be applied: the order may still rest on the book
    /// while another opened the position, or have traded into an earlier position, or only
    /// reduced this one. WARN from the session start, DEBUG before it.
    #[test]
    fn a_charge_on_the_loan_of_another_order_is_left_out_with_a_warning_only_in_the_session() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "earlier", Side::Sell, dec!(1), 10).is_none());
        assert!(fill_after(&mut state, "close", Side::Buy, dec!(1), 20).is_some());
        state.tear_sheet.time_engine_start = after(1000);
        assert!(fill_after(&mut state, "open", Side::Sell, dec!(2), 1800).is_none());
        assert!(fill_after(&mut state, "reduce", Side::Buy, dec!(1), 1900).is_none());

        // Each in-session charge but the one stamped after the entry would be applied if it named
        // no loan: it is stamped in the hour the position entered in, which starts after the last
        // close and in the session.
        let in_entry_hour = || {
            interest(
                quote,
                InterestTiming::OnBorrow,
                after(1500),
                hour_from(1500),
            )
        };
        for (case, order, flow, expected_warnings) in [
            (
                "a resting order, in the hour the position entered in",
                "resting",
                in_entry_hour(),
                1,
            ),
            (
                "a resting order, stamped after the entry",
                "resting",
                interest(
                    quote,
                    InterestTiming::OnBorrow,
                    after(3600),
                    hour_from(3600),
                ),
                1,
            ),
            ("an earlier position's order", "earlier", in_entry_hour(), 1),
            (
                "an order that only reduced the position",
                "reduce",
                in_entry_hour(),
                1,
            ),
            (
                "stamped before the session",
                "resting",
                interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0)),
                0,
            ),
        ] {
            let (update, warnings) =
                count_warnings(|| state.update_from_cash_flow(&lent_by(flow, order, 0)));
            assert_eq!(update, CarryUpdate::LoanOfOtherOrder, "{case}");
            assert_eq!(warnings, expected_warnings, "{case}");
        }
        assert_eq!(netting_carry(&state), Decimal::ZERO);
    }

    /// The order that flips a position borrowed for the position it opened, so the charge on its
    /// loan is that position's, where a charge naming no loan is left out. The flipped position's
    /// own order is not the new position's.
    #[test]
    fn a_charge_on_the_loan_of_a_flipping_order_is_the_position_it_opened() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "long", Side::Buy, dec!(1), 60).is_none());
        assert!(fill_after(&mut state, "flip", Side::Sell, dec!(2), 1800).is_some());

        let charge = || interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0));
        assert_eq!(
            state.update_from_cash_flow(&lent_by(charge(), "long", 60)),
            CarryUpdate::LoanOfOtherOrder
        );
        assert_eq!(
            state.update_from_cash_flow(&lent_by(charge(), "flip", 1800)),
            CarryUpdate::Applied
        );
        assert_eq!(netting_carry(&state), dec!(-0.25));
    }

    /// A seeded position given no orders names none, so a charge on a loan is not given to it.
    #[test]
    fn a_charge_on_a_loan_is_not_given_to_a_seeded_position() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        crate::engine::state::position::PositionSeed::new(
            "btc_usdt",
            Side::Sell,
            dec!(1),
            dec!(100),
            after(1800),
        )
        .seed_into(&mut state.position, InstrumentIndex(0), quote, Decimal::ONE)
        .unwrap();

        let update = state.update_from_cash_flow(&lent_by(
            interest(quote, InterestTiming::OnBorrow, after(3600), None),
            "before the seed",
            0,
        ));

        assert_eq!(update, CarryUpdate::LoanOfOtherOrder);
        assert_eq!(netting_carry(&state), Decimal::ZERO);
    }

    /// A charge on the loan of an order given to `PositionSeed::with_orders_enter` is the seeded
    /// position's whenever it is stamped, even before the seed's `time_enter`, as for a position
    /// built from that order's fill; it adds to the seeded carry. A charge on another order's
    /// loan is still left out.
    #[test]
    fn a_charge_on_the_loan_of_a_seeded_order_is_applied_whenever_stamped() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        crate::engine::state::position::PositionSeed::new(
            "btc_usdt",
            Side::Sell,
            dec!(1),
            dec!(100),
            after(1800),
        )
        .with_carry(dec!(-1))
        .with_orders_enter([OrderId::new("opened"), OrderId::new("added")])
        .seed_into(&mut state.position, InstrumentIndex(0), quote, Decimal::ONE)
        .unwrap();

        for (case, order, flow) in [
            (
                "the opening order's charge, stamped at the start of its hour, before the seed",
                "opened",
                interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0)),
            ),
            (
                "an adding order's charge, stamped after the seed",
                "added",
                interest(quote, InterestTiming::OnBorrow, after(3600), None),
            ),
        ] {
            let (update, warnings) =
                count_warnings(|| state.update_from_cash_flow(&lent_by(flow, order, 0)));
            assert_eq!(update, CarryUpdate::Applied, "{case}");
            assert_eq!(warnings, 0, "{case}");
        }
        assert_eq!(netting_carry(&state), dec!(-1.5));

        let update = state.update_from_cash_flow(&lent_by(
            interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0)),
            "another",
            0,
        ));
        assert_eq!(update, CarryUpdate::LoanOfOtherOrder);
        assert_eq!(netting_carry(&state), dec!(-1.5));
    }

    /// A seeded order that fills again into the seeded position, as one resting at the seed may,
    /// is not listed twice.
    #[test]
    fn a_seeded_order_that_fills_again_is_listed_once() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        crate::engine::state::position::PositionSeed::new(
            "btc_usdt",
            Side::Sell,
            dec!(1),
            dec!(100),
            after(1800),
        )
        .with_orders_enter([OrderId::new("resting")])
        .seed_into(&mut state.position, InstrumentIndex(0), quote, Decimal::ONE)
        .unwrap();
        assert_eq!(
            state.position.positions[&PositionId::NETTING].orders_enter,
            [OrderId::new("resting")]
        );

        assert!(fill_after(&mut state, "resting", Side::Sell, dec!(1), 3600).is_none());
        assert!(fill_after(&mut state, "other", Side::Sell, dec!(1), 3700).is_none());

        assert_eq!(
            state.position.positions[&PositionId::NETTING].orders_enter,
            ["resting", "other"].map(OrderId::new)
        );
    }

    /// One order listed in two open hedging positions, a state a live engine can reach (a late
    /// fill it can no longer route opens a position of its own): a charge on the order's loan is
    /// left out as `SeveralOpen`. Seeds sharing an order are refused, so the second position is
    /// placed directly.
    #[test]
    fn a_charge_on_the_loan_of_an_order_in_two_hedging_positions_is_left_out() {
        let mut state = instrument_state(OmsMode::Hedging);
        let quote = state.instrument.underlying.quote;
        let seed = |slot: &str| {
            crate::engine::state::position::PositionSeed::new(
                "btc_usdt",
                Side::Sell,
                dec!(1),
                dec!(100),
                after(1800),
            )
            .with_position_id(PositionId::new(slot))
            .with_orders_enter([OrderId::new("both")])
        };
        seed("a")
            .seed_into(&mut state.position, InstrumentIndex(0), quote, Decimal::ONE)
            .unwrap();
        assert!(matches!(
            seed("b").seed_into(&mut state.position, InstrumentIndex(0), quote, Decimal::ONE),
            Err(crate::engine::state::position::PositionSeedError::DuplicateOrder { .. })
        ));
        let second_open = state.position.positions[&PositionId::new("a")].clone();
        state
            .position
            .positions
            .insert(PositionId::new("b"), second_open);

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&lent_by(
                interest(quote, InterestTiming::OnBorrow, after(3600), None),
                "both",
                0,
            ))
        });

        assert_eq!(update, CarryUpdate::SeveralOpen);
        assert_eq!(warnings, 1);
    }

    #[test]
    fn a_hedging_survivor_is_not_given_a_charge_on_borrow_from_a_period_a_sibling_closed_in() {
        let mut state = instrument_state(OmsMode::Hedging);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "a", Side::Sell, dec!(1), 1800).is_none());
        assert!(fill_after(&mut state, "b", Side::Sell, dec!(1), 1900).is_none());
        let flow = interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0));

        let (update, warnings) = count_warnings(|| state.update_from_cash_flow(&flow));
        assert_eq!(
            update,
            CarryUpdate::SeveralOpen,
            "two open: the period rule is not reached"
        );
        assert_eq!(warnings, 1);

        // `b` closes; `a` is the only one left, but `b` was open in the period too.
        let mut close_b = fill(OrderId::new("b"), Side::Buy, dec!(1));
        close_b.time_exchange = after(2000);
        assert!(state.update_from_trade(&close_b).exited.is_some());
        assert_eq!(state.position.positions.len(), 1);

        let (update, warnings) = count_warnings(|| state.update_from_cash_flow(&flow));
        assert_eq!(update, CarryUpdate::BeforeHistory);
        assert_eq!(warnings, 1);
    }

    #[test]
    fn a_charge_on_borrow_whose_period_starts_at_the_session_start_is_applied() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        state.tear_sheet.time_engine_start = after(100);
        assert!(fill_after(&mut state, "open", Side::Sell, dec!(1), 1800).is_none());

        let update = state.update_from_cash_flow(&interest(
            quote,
            InterestTiming::OnBorrow,
            after(100),
            hour_from(100),
        ));

        assert_eq!(update, CarryUpdate::Applied);
        assert_eq!(netting_carry(&state), dec!(-0.25));
    }

    #[test]
    fn a_charge_on_borrow_in_the_period_a_seed_from_before_the_session_entered_in_is_quiet() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        crate::engine::state::position::PositionSeed::new(
            "btc_usdt",
            Side::Sell,
            dec!(1),
            dec!(100),
            after(1800),
        )
        .seed_into(&mut state.position, InstrumentIndex(0), quote, Decimal::ONE)
        .unwrap();
        state.tear_sheet.time_engine_start = after(1900);

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&interest(
                quote,
                InterestTiming::OnBorrow,
                after(0),
                hour_from(0),
            ))
        });

        assert_eq!(update, CarryUpdate::BeforeHistory);
        assert_eq!(warnings, 0, "the charge belongs to the seeded carry");
        assert_eq!(netting_carry(&state), Decimal::ZERO);
    }

    #[test]
    fn a_charge_on_borrow_whose_period_began_before_the_session_is_left_out_with_a_warning() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        // The last close is before the period, so only the session start rules the flow out. The
        // position enters at the session start, which is in the session, so the drop warns.
        assert!(fill_after(&mut state, "open a", Side::Sell, dec!(1), 10).is_none());
        assert!(fill_after(&mut state, "close a", Side::Buy, dec!(1), 50).is_some());
        state.tear_sheet.time_engine_start = after(1800);
        assert!(fill_after(&mut state, "open b", Side::Sell, dec!(1), 1800).is_none());

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&interest(
                quote,
                InterestTiming::OnBorrow,
                after(100),
                hour_from(100),
            ))
        });

        assert_eq!(update, CarryUpdate::BeforeHistory);
        assert_eq!(warnings, 1);
        assert_eq!(netting_carry(&state), Decimal::ZERO);
    }

    #[test]
    fn a_flow_for_a_flat_instrument_warns_only_from_the_session_start() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;
        state.tear_sheet.time_engine_start = after(10);

        let (replayed, warnings) =
            count_warnings(|| state.update_from_cash_flow(&funding(quote, dec!(-2), after(9))));
        assert_eq!(replayed, CarryUpdate::NoOpenPosition);
        assert_eq!(warnings, 0);

        let (live, warnings) =
            count_warnings(|| state.update_from_cash_flow(&funding(quote, dec!(-2), after(10))));
        assert_eq!(live, CarryUpdate::NoOpenPosition);
        assert_eq!(warnings, 1);
        assert!(state.position.positions.is_empty());
    }

    #[test]
    fn a_flow_with_several_hedging_positions_open_is_left_out() {
        let mut state = instrument_state(OmsMode::Hedging);
        let quote = state.instrument.underlying.quote;
        let _ = state.update_from_trade(&fill(OrderId::new("a"), Side::Buy, dec!(1)));

        // One open slot: nothing to guess.
        assert_eq!(
            state.update_from_cash_flow(&funding(quote, dec!(-1), after(1))),
            CarryUpdate::Applied
        );

        let _ = state.update_from_trade(&fill(OrderId::new("b"), Side::Sell, dec!(1)));
        let (update, warnings) =
            count_warnings(|| state.update_from_cash_flow(&funding(quote, dec!(-1), after(2))));
        assert_eq!(update, CarryUpdate::SeveralOpen);
        assert_eq!(warnings, 1);
        let carry: Vec<Decimal> = state.position.positions.values().map(|p| p.carry).collect();
        assert_eq!(carry, [dec!(-1), Decimal::ZERO]);
    }

    /// The order that took a loan picks the position the charge on it belongs to, so the charge
    /// is applied with several hedging positions open, where a flow naming no loan is left out.
    #[test]
    fn a_charge_on_a_loan_reaches_the_hedging_position_its_order_opened() {
        let mut state = instrument_state(OmsMode::Hedging);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "a", Side::Sell, dec!(1), 60).is_none());
        assert!(fill_after(&mut state, "b", Side::Sell, dec!(1), 120).is_none());
        let charge = || interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0));

        assert_eq!(
            state.update_from_cash_flow(&lent_by(charge(), "b", 120)),
            CarryUpdate::Applied
        );
        let (update, warnings) =
            count_warnings(|| state.update_from_cash_flow(&lent_by(charge(), "resting", 0)));
        assert_eq!(update, CarryUpdate::LoanOfOtherOrder);
        assert_eq!(warnings, 1);

        let carry = |id: &str| state.position.positions[&PositionId::new(id)].carry;
        assert_eq!(carry("a"), Decimal::ZERO);
        assert_eq!(carry("b"), dec!(-0.25));
    }

    /// An order is not expected in two positions' `orders_enter`, but if it is, which position took
    /// its loan is unknown, so the charge is left out rather than given to either.
    #[test]
    fn a_charge_on_a_loan_whose_order_entered_several_hedging_positions_is_left_out() {
        let mut state = instrument_state(OmsMode::Hedging);
        let quote = state.instrument.underlying.quote;
        assert!(fill_after(&mut state, "a", Side::Sell, dec!(1), 60).is_none());
        assert!(fill_after(&mut state, "b", Side::Sell, dec!(1), 120).is_none());
        state
            .position
            .positions
            .get_mut(&PositionId::new("b"))
            .unwrap()
            .orders_enter
            .push(OrderId::new("a"));

        let (update, warnings) = count_warnings(|| {
            state.update_from_cash_flow(&lent_by(
                interest(quote, InterestTiming::OnBorrow, after(0), hour_from(0)),
                "a",
                60,
            ))
        });

        assert_eq!(update, CarryUpdate::SeveralOpen);
        assert_eq!(warnings, 1);
        assert!(state.position.positions.values().all(|p| p.carry.is_zero()));
    }

    #[test]
    fn a_flow_in_the_base_asset_is_carried_and_valued_at_the_exit_price() {
        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));

        let (updates, warnings) = count_warnings(|| {
            [
                state.update_from_cash_flow(&funding(base, dec!(-0.01), after(1))),
                state.update_from_cash_flow(&funding(base, dec!(-0.005), after(2))),
            ]
        });
        assert_eq!(updates, [CarryUpdate::Applied, CarryUpdate::Applied]);
        assert_eq!(warnings, 0);
        let position = &state.position.positions[&PositionId::NETTING];
        assert_eq!(position.carry, Decimal::ZERO, "quote carry is untouched");
        assert_eq!(position.carry_assets.base, dec!(-0.015));
        assert_eq!(position.pnl_realised_net(dec!(100)), Some(dec!(-1.5)));
        assert_eq!(position.pnl_realised_net(dec!(200)), Some(dec!(-3)));

        let exited = state
            .update_from_trade(&fill(OrderId::new("close"), Side::Buy, dec!(1)))
            .exited
            .expect("a fill for the whole quantity exits the position");
        assert_eq!(exited.price_exit, Some(dec!(100)));
        assert_eq!(exited.carry_valued(), Ok(dec!(-1.5)));
        assert_eq!(exited.pnl_realised_net(), Ok(dec!(-1.5)));
    }

    #[test]
    fn a_flow_in_a_third_asset_is_carried_unconverted() {
        let mut state = instrument_state(OmsMode::Netting);
        let bnb = AssetIndex(99);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));

        let (updates, warnings) = count_warnings(|| {
            [
                state.update_from_cash_flow(&funding(bnb, dec!(-2), after(1))),
                state.update_from_cash_flow(&funding(bnb, dec!(-1), after(2))),
            ]
        });
        assert_eq!(updates, [CarryUpdate::Applied, CarryUpdate::Applied]);
        assert_eq!(warnings, 0);
        let position = &state.position.positions[&PositionId::NETTING];
        assert_eq!(position.carry_assets.other, [(bnb, dec!(-3))]);
        assert_eq!(position.carry, Decimal::ZERO);
        assert_eq!(position.carry_assets.base, Decimal::ZERO);

        let exited = state
            .update_from_trade(&fill(OrderId::new("close"), Side::Buy, dec!(1)))
            .exited
            .expect("a fill for the whole quantity exits the position");
        assert_eq!(exited.carry_assets.other, [(bnb, dec!(-3))]);
        assert_eq!(
            exited.pnl_realised_net(),
            Ok(Decimal::ZERO),
            "an asset with no price is in no PnL figure"
        );
    }

    // --- A spot fee in the base asset is netted from the position ------------------------------

    /// A fill at 100 whose venue charged `fee` in `asset`, with its quote equivalent at that price.
    fn fill_charging(
        side: Side,
        quantity: Decimal,
        asset: AssetIndex,
        fee: Decimal,
    ) -> Trade<AssetIndex, InstrumentIndex> {
        let mut trade = fill(OrderId::new("venue"), side, quantity);
        trade.fees = AssetFees {
            asset,
            fees: fee,
            fees_quote: Some(fee * trade.price),
        };
        trade
    }

    fn netting_position(
        state: &InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) -> Option<&crate::engine::state::position::Position<AssetIndex, InstrumentIndex>> {
        state.position.positions.get(&PositionId::NETTING)
    }

    /// A buy whose fee is taken from the base it receives holds its quantity less the fee, and
    /// PnL is still charged the fee's quote equivalent.
    #[test]
    fn a_spot_buy_holds_its_quantity_less_a_base_fee() {
        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;

        assert!(
            state
                .update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)))
                .exited
                .is_none()
        );

        let position = netting_position(&state).unwrap();
        assert_eq!(position.side, Side::Buy);
        assert_eq!(position.quantity_abs, dec!(0.999));
        assert_eq!(position.price_entry_average, dec!(100));
        assert_eq!(position.pnl_realised, dec!(-0.1));
        assert_eq!(position.fees_enter.fees, dec!(0.001));
        assert_eq!(position.fees_enter.fees_quote, Some(dec!(0.1)));
    }

    /// Selling the netted holding closes the position exactly, and its realised PnL is the
    /// account's: 100 paid for 0.999 held, sold at 110 for 109.89.
    #[test]
    fn selling_a_netted_holding_closes_it_with_the_accounts_pnl() {
        let mut state = instrument_state(OmsMode::Netting);
        let (base, quote) = (
            state.instrument.underlying.base,
            state.instrument.underlying.quote,
        );
        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));

        let mut close = fill_charging(Side::Sell, dec!(0.999), quote, Decimal::ZERO);
        close.price = dec!(110);
        let exited = state
            .update_from_trade(&close)
            .exited
            .expect("the sell closes the holding");

        assert_eq!(exited.pnl_realised, dec!(9.89));
        assert!(netting_position(&state).is_none());
    }

    /// A sell whose fee is taken in base delivers its quantity plus the fee.
    #[test]
    fn a_spot_sell_with_a_base_fee_delivers_its_quantity_plus_the_fee() {
        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;
        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(2), base, Decimal::ZERO));

        let _ = state.update_from_trade(&fill_charging(Side::Sell, dec!(1), base, dec!(0.01)));

        let position = netting_position(&state).unwrap();
        assert_eq!(position.side, Side::Buy);
        assert_eq!(position.quantity_abs, dec!(0.99));
        assert_eq!(position.pnl_realised, dec!(-1));
    }

    /// A negative base fee, a rebate, adds to the holding on either side. Inverting the fee's
    /// sign is a known bug class in other libraries, so both sides are pinned.
    #[test]
    fn a_base_fee_rebate_adds_to_the_holding() {
        let mut buy = instrument_state(OmsMode::Netting);
        let base = buy.instrument.underlying.base;
        let _ = buy.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(-0.001)));
        let position = netting_position(&buy).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Buy, dec!(1.001))
        );
        assert_eq!(position.pnl_realised, dec!(0.1));

        let mut sell = instrument_state(OmsMode::Netting);
        let _ = sell.update_from_trade(&fill_charging(Side::Sell, dec!(1), base, dec!(-0.001)));
        let position = netting_position(&sell).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Sell, dec!(0.999))
        );
    }

    /// A base fee larger than a buy's quantity takes more base than the buy received, so the fill
    /// moves the holding down: from flat, it opens a short of the difference.
    #[test]
    fn a_base_fee_larger_than_a_buy_sells_the_difference() {
        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(0.001), base, dec!(0.003)));

        let position = netting_position(&state).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Sell, dec!(0.002))
        );
        assert_eq!(position.pnl_realised, dec!(-0.3));
    }

    /// A base fee equal to a buy's quantity moves no holding. It charges the fee to a position
    /// that is open, and from flat opens none and charges the tear sheet instead.
    #[test]
    fn a_base_fee_equal_to_a_buy_moves_no_holding() {
        let mut flat = instrument_state(OmsMode::Netting);
        let base = flat.instrument.underlying.base;
        let (applied, warnings) = count_warnings(|| {
            flat.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(1)))
        });
        assert!(applied.exited.is_none());
        assert_eq!(
            moves(&applied.fills),
            [(dec!(0), dec!(0), dec!(0))],
            "booked, though it moved nothing"
        );
        assert!(netting_position(&flat).is_none());
        assert_eq!(warnings, 1);
        assert_eq!(flat.tear_sheet.pnl_returns.fees_unattributed, dec!(100));
        assert_eq!(flat.tear_sheet.pnl_returns.pnl_raw, dec!(-100));

        let mut held = instrument_state(OmsMode::Netting);
        let _ = held.update_from_trade(&fill_charging(Side::Buy, dec!(2), base, Decimal::ZERO));
        let _ = held.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(1)));
        let position = netting_position(&held).unwrap();
        assert_eq!(position.quantity_abs, dec!(2));
        assert_eq!(position.pnl_realised, dec!(-100));
        assert_eq!(held.tear_sheet.pnl_returns.fees_unattributed, Decimal::ZERO);

        let mut short = instrument_state(OmsMode::Netting);
        let _ = short.update_from_trade(&fill_charging(Side::Sell, dec!(2), base, Decimal::ZERO));
        let _ = short.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(1)));
        let position = netting_position(&short).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Sell, dec!(2))
        );
        assert_eq!(position.pnl_realised, dec!(-100));
        assert_eq!(
            short.tear_sheet.pnl_returns.fees_unattributed,
            Decimal::ZERO
        );
    }

    /// The fee of a fill that opens no position reaches the tear sheet's PnL and its drawdown,
    /// but no per-position statistic: it is no round trip.
    #[test]
    fn an_unattributed_fee_reaches_the_tear_sheet_pnl_but_not_its_returns() {
        use crate::statistic::time::Annual365;

        let mut state = instrument_state(OmsMode::Netting);
        let (base, quote) = (
            state.instrument.underlying.base,
            state.instrument.underlying.quote,
        );
        // A round trip that makes 10, then a buy from flat whose base fee takes all of it.
        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), quote, Decimal::ZERO));
        let mut close = fill_charging(Side::Sell, dec!(1), quote, Decimal::ZERO);
        close.price = dec!(110);
        assert!(state.update_from_trade(&close).exited.is_some());
        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(0.05), base, dec!(0.05)));

        let sheet = state.tear_sheet.generate(Decimal::ZERO, Annual365);
        assert_eq!(sheet.pnl, dec!(5));
        assert_eq!(sheet.fees_unattributed, dec!(5));
        assert_eq!(sheet.carry, Decimal::ZERO);
        // The PnL total fell from its peak of 10 to 5.
        assert_eq!(
            sheet.pnl_drawdown.map(|drawdown| drawdown.value),
            Some(dec!(0.5))
        );
        // One round trip, a win of 10 % on 100.
        assert_eq!(state.tear_sheet.pnl_returns.total.count, Decimal::ONE);
        assert_eq!(state.tear_sheet.pnl_returns.total.sum, dec!(0.1));
        assert_eq!(state.tear_sheet.pnl_returns.losses.count, Decimal::ZERO);
    }

    /// A fill of zero quantity is booked the same way whatever its fee's asset: here a quote fee,
    /// which nets nothing from the holding. One with no fee changes no PnL and moves no clock.
    #[test]
    fn a_zero_quantity_fill_from_flat_charges_its_fee_to_the_tear_sheet() {
        let mut state = instrument_state(OmsMode::Netting);
        let quote = state.instrument.underlying.quote;

        let (applied, warnings) = count_warnings(|| {
            state.update_from_trade(&fill_charging(Side::Buy, Decimal::ZERO, quote, dec!(0.02)))
        });
        assert!(applied.exited.is_none());
        assert!(netting_position(&state).is_none());
        assert_eq!(warnings, 1);
        assert_eq!(state.tear_sheet.pnl_returns.fees_unattributed, dec!(2));

        let before = state.tear_sheet.clone();
        let mut free = fill_charging(Side::Buy, Decimal::ZERO, quote, Decimal::ZERO);
        free.time_exchange = TIME + SignedDuration::from_hours(24);
        let (_, warnings) = count_warnings(|| state.update_from_trade(&free));
        assert_eq!(warnings, 1);
        assert_eq!(state.tear_sheet, before);
    }

    /// The unattributed fee is the whole fee PnL would have charged a position: the venue's
    /// base fee at the fill's price, plus what this state's own fee model adds in quote.
    #[test]
    fn an_unattributed_fee_includes_the_engine_fee_model_fee() {
        use rustrade_execution::PercentageFeeModel;

        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;
        // 1 % of a notional of 100.
        state.fee_model = FeeModelConfig::Percentage(PercentageFeeModel::new(dec!(0.01)));

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(1)));
        assert!(netting_position(&state).is_none());
        assert_eq!(state.tear_sheet.pnl_returns.fees_unattributed, dec!(101));
        assert_eq!(state.tear_sheet.pnl_returns.pnl_raw, dec!(-101));
    }

    /// In `OmsMode::Hedging` the check is per slot: a fill that moves nothing on the empty slot it
    /// routes to charges the tear sheet, even while another slot holds a position.
    #[test]
    fn a_hedging_fill_that_moves_nothing_on_an_empty_slot_charges_the_tear_sheet() {
        let mut state = instrument_state(OmsMode::Hedging);
        let base = state.instrument.underlying.base;
        let mut open = fill_charging(Side::Buy, dec!(2), base, Decimal::ZERO);
        open.order_id = OrderId::new("open");
        let _ = state.update_from_trade(&open);

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(1)));

        assert_eq!(state.position.positions.len(), 1);
        let position = &state.position.positions[&PositionId::new("open")];
        assert_eq!(position.pnl_realised, Decimal::ZERO);
        assert_eq!(state.tear_sheet.pnl_returns.fees_unattributed, dec!(100));
    }

    /// The engine's own fee model prices a fee in quote and adds it to the fill's fee, whatever
    /// asset the venue charged in. Only the venue's base fee is netted from the holding; the
    /// model's fee reaches PnL alone.
    #[test]
    fn an_engine_fee_model_fee_is_not_netted_as_base() {
        use rustrade_execution::PercentageFeeModel;

        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;
        // 1 % of a notional of 100.
        state.fee_model = FeeModelConfig::Percentage(PercentageFeeModel::new(dec!(0.01)));

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));
        let position = netting_position(&state).unwrap();
        assert_eq!(position.quantity_abs, dec!(0.999));
        assert_eq!(position.pnl_realised, dec!(-1.1));

        let mut zero_venue_fee = instrument_state(OmsMode::Netting);
        zero_venue_fee.fee_model = state.fee_model.clone();
        let _ = zero_venue_fee.update_from_trade(&fill_charging(
            Side::Buy,
            dec!(1),
            base,
            Decimal::ZERO,
        ));
        let position = netting_position(&zero_venue_fee).unwrap();
        assert_eq!(position.quantity_abs, dec!(1));
        assert_eq!(position.pnl_realised, dec!(-1));
    }

    /// The engine's fee model learns what a fill's order had filled before it from the order's
    /// cumulative filled quantity, so a ticket per order is charged on its first fill only. A fill
    /// that does not report it is priced as its order's first.
    #[test]
    fn an_engine_fee_model_charges_a_ticket_once_per_order_where_the_fill_says_what_filled() {
        use rustrade_execution::{CompositeFeeModel, FeeBasis, FeeComponent};

        let mut state = instrument_state(OmsMode::Netting);
        state.fee_model = FeeModelConfig::Composite(
            CompositeFeeModel::new(vec![FeeComponent::new(FeeBasis::PerOrder(dec!(5)))]).unwrap(),
        );
        let fees = |state: &InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>| {
            -netting_position(state).unwrap().pnl_realised
        };

        let mut first = fill_reporting(OrderId::new("a"), Side::Buy, dec!(1), dec!(1));
        first.id = TradeId::new("a1");
        let _ = state.update_from_trade(&first);
        assert_eq!(
            fees(&state),
            dec!(5),
            "the order's first fill pays the ticket"
        );

        let mut second = fill_reporting(OrderId::new("a"), Side::Buy, dec!(1), dec!(2));
        second.id = TradeId::new("a2");
        let _ = state.update_from_trade(&second);
        assert_eq!(fees(&state), dec!(5), "its second fill does not");

        let mut unreported = fill(OrderId::new("a"), Side::Buy, dec!(1));
        unreported.id = TradeId::new("a3");
        let _ = state.update_from_trade(&unreported);
        assert_eq!(
            fees(&state),
            dec!(10),
            "a fill that does not say what its order filled is priced as the order's first"
        );
    }

    /// The engine's fee model prices a fill at the fill's exchange time, so a schedule that changes
    /// over time charges each fill the fee in effect when it filled.
    #[test]
    fn an_engine_fee_model_charges_the_fee_in_effect_at_the_fill_time() {
        use rustrade_execution::{DatedFeeModel, FeeChange, PerContractFeeModel};

        let per_contract = |commission_per_contract| {
            FeeModelConfig::PerContract(PerContractFeeModel {
                commission_per_contract,
            })
        };
        let mut state = instrument_state(OmsMode::Netting);
        state.fee_model = FeeModelConfig::Dated(
            DatedFeeModel::new(
                per_contract(dec!(1)),
                vec![FeeChange::new(
                    TIME + SignedDuration::from_secs(1),
                    per_contract(dec!(3)),
                )],
            )
            .unwrap(),
        );
        let fees = |state: &InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>| {
            -netting_position(state).unwrap().pnl_realised
        };

        let mut before = fill(OrderId::new("a"), Side::Buy, dec!(1));
        before.id = TradeId::new("a1");
        let _ = state.update_from_trade(&before);
        assert_eq!(fees(&state), dec!(1), "before the change");

        let mut after = fill(OrderId::new("b"), Side::Buy, dec!(1));
        after.id = TradeId::new("b1");
        after.time_exchange = TIME + SignedDuration::from_secs(1);
        let _ = state.update_from_trade(&after);
        assert_eq!(fees(&state), dec!(4), "from the change");
    }

    /// The engine's fee model reads the order's whole quantity from the order it tracks, so a fee
    /// charged only from an order size charges a small fill of a large order, and not a fill of a
    /// smaller one. A fill of an order it does not track is charged it.
    #[test]
    fn an_engine_fee_model_reads_the_order_size_from_the_tracked_order() {
        use rustrade_execution::{CompositeFeeModel, FeeBasis, FeeComponent};

        let fees_from = |threshold, order_id: &str, cid: Option<&str>| {
            let mut state = instrument_state(OmsMode::Netting);
            state.fee_model = FeeModelConfig::Composite(
                CompositeFeeModel::new(vec![
                    FeeComponent::new(FeeBasis::PerContract(dec!(1)))
                        .from_order_quantity(threshold),
                ])
                .unwrap(),
            );
            // A tracked order of 10, the venue's `ex-1`.
            rest_order_at_exchange(
                &mut state,
                &ClientOrderId::new("cid-1"),
                &OrderId::new("ex-1"),
                None,
            );
            let mut trade = fill(OrderId::new(order_id), Side::Buy, dec!(4));
            trade.client_order_id = cid.map(ClientOrderId::new);
            let _ = state.update_from_trade(&trade);
            -netting_position(&state).unwrap().pnl_realised
        };

        assert_eq!(
            fees_from(dec!(10), "ex-1", None),
            dec!(4),
            "a fill of an order of 10"
        );
        assert_eq!(
            fees_from(dec!(11), "ex-1", None),
            Decimal::ZERO,
            "an order short of it"
        );
        assert_eq!(
            fees_from(dec!(11), "unknown", Some("cid-1")),
            Decimal::ZERO,
            "found by the client order id the fill names"
        );
        assert_eq!(
            fees_from(dec!(11), "untracked", None),
            dec!(4),
            "an order of unknown size is charged"
        );
    }

    /// Only a fee in the base asset is a change in the holding. One in quote, or in a third asset
    /// such as BNB, leaves the quantity as traded.
    #[test]
    fn a_fee_in_the_quote_or_a_third_asset_is_not_netted() {
        let probe = instrument_state(OmsMode::Netting);
        let quote = probe.instrument.underlying.quote;
        for asset in [quote, AssetIndex(99)] {
            let mut state = instrument_state(OmsMode::Netting);
            let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), asset, dec!(0.1)));
            assert_eq!(netting_position(&state).unwrap().quantity_abs, dec!(1));
        }
    }

    /// A derivative's position is counted in contracts, so a fee in its base asset is not netted.
    #[test]
    fn a_derivative_fee_in_the_base_asset_is_not_netted() {
        use rustrade_instrument::instrument::kind::perpetual::PerpetualContract;

        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;
        state.instrument.kind = InstrumentKind::Perpetual(PerpetualContract {
            contract_size: Decimal::ONE,
            settlement_asset: base,
        });

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));
        assert_eq!(netting_position(&state).unwrap().quantity_abs, dec!(1));
    }

    // --- A base-fee-netted spot position is rounded toward zero to the quantity step ------------

    /// `state` with a spec counting quantities in `unit`, given the base asset, in steps of `step`.
    fn with_quantity_step(
        mut state: InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        unit: impl FnOnce(AssetIndex) -> OrderQuantityUnits<AssetIndex>,
        step: Decimal,
    ) -> InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> {
        let unit = unit(state.instrument.underlying.base);
        state.instrument.spec = Some(InstrumentSpec::new(
            InstrumentSpecPrice::new(dec!(0.01), dec!(0.01)),
            InstrumentSpecQuantity::new(unit, step, step),
            InstrumentSpecNotional::new(Decimal::ZERO),
        ));
        state
    }

    /// The harness instrument, netting, with a step of 0.01 in its base.
    fn stepped_state() -> InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> {
        with_quantity_step(
            instrument_state(OmsMode::Netting),
            |_| OrderQuantityUnits::Base,
            dec!(0.01),
        )
    }

    /// A buy of 1 with a base fee of 0.001 holds 0.999. The position books 0.99, what a close can
    /// sell, and the 0.009 left over is held, valued at the fill's price, with only the venue's
    /// fee charged.
    #[test]
    fn a_base_fee_netted_position_is_rounded_toward_zero_to_the_step() {
        let mut state = stepped_state();
        let base = state.instrument.underlying.base;

        let applied =
            state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));

        let position = netting_position(&state).unwrap();
        assert_eq!(position.side, Side::Buy);
        assert_eq!(position.quantity_abs, dec!(0.99));
        assert_eq!(applied.fills[0].trade.quantity, dec!(0.99));
        assert_eq!(applied.fills[0].quantity_after, dec!(0.99));
        assert_eq!(position.price_entry_average, dec!(100));
        assert_eq!(position.fees_enter.fees, dec!(0.001));
        assert_eq!(position.fees_enter.fees_quote, Some(dec!(0.1)));
        assert_eq!(position.pnl_realised, dec!(-0.1));
        assert_eq!(state.tear_sheet.fills_dust, 1);
        assert_eq!(
            (state.tear_sheet.dust_quantity, state.tear_sheet.dust_value),
            (dec!(0.009), dec!(0.9))
        );
    }

    /// Selling the rounded position closes it exactly. Its PnL and the held dust's gain together
    /// are what the account made: 100 paid, 0.99 sold at 110 for 108.9, and 0.009 still held,
    /// now worth 0.99.
    #[test]
    fn a_full_close_of_a_rounded_position_lands_flat() {
        use crate::statistic::time::Annual365;

        let mut state = stepped_state();
        let (base, quote) = (
            state.instrument.underlying.base,
            state.instrument.underlying.quote,
        );
        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));

        let mut close = fill_charging(Side::Sell, dec!(0.99), quote, Decimal::ZERO);
        close.price = dec!(110);
        let exited = state
            .update_from_trade(&close)
            .exited
            .expect("the sell closes the position");

        assert_eq!(exited.pnl_realised, dec!(9.8));
        assert!(netting_position(&state).is_none());
        let sheet = state.tear_sheet.generate(Decimal::ZERO, Annual365);
        assert_eq!(sheet.pnl, dec!(9.8));
        assert_eq!(
            (sheet.fills_dust, sheet.dust_quantity, sheet.dust_value),
            (1, dec!(0.009), dec!(0.9))
        );
        let dust_gain = sheet.dust_quantity * close.price - sheet.dust_value;
        assert_eq!(sheet.pnl + dust_gain, dec!(108.9) - dec!(100) + dec!(0.99));
    }

    /// It is the position that is rounded, not the fill's move. A sell of 1 with a base fee of
    /// 0.001 from 2 leaves 0.999: rounding the move of 1.001 would book 1, more than the account
    /// holds, so the position books 0.99 and the sell moves it by 1.01.
    #[test]
    fn a_sell_with_a_base_fee_rounds_the_position_not_the_move() {
        let mut state = stepped_state();
        let base = state.instrument.underlying.base;
        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(2), base, Decimal::ZERO));

        let _ = state.update_from_trade(&fill_charging(Side::Sell, dec!(1), base, dec!(0.001)));

        let position = netting_position(&state).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Buy, dec!(0.99))
        );
        assert_eq!(position.pnl_realised, dec!(-0.1));
        assert_eq!(
            (state.tear_sheet.dust_quantity, state.tear_sheet.dust_value),
            (dec!(0.009), dec!(0.9))
        );
    }

    /// A position already off the step, from before the instrument had one, is rounded at the
    /// next netting: 0.999 plus a netted 0.999 is 1.998, which books 1.99.
    #[test]
    fn a_position_already_off_the_step_is_rounded_at_the_next_netting() {
        let mut state = instrument_state(OmsMode::Netting);
        let base = state.instrument.underlying.base;
        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));
        let mut state = with_quantity_step(state, OrderQuantityUnits::Asset, dec!(0.01));

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));

        assert_eq!(netting_position(&state).unwrap().quantity_abs, dec!(1.99));
        assert_eq!(
            (state.tear_sheet.dust_quantity, state.tear_sheet.dust_value),
            (dec!(0.008), dec!(0.8))
        );
    }

    /// A short bought back in full with a base fee still owes the fee. Rounded toward zero, the
    /// position closes, and the debt is held as owed dust, valued at the fill's price: the fill's
    /// PnL is its fee alone.
    #[test]
    fn a_short_bought_back_with_a_base_fee_lands_flat_owing_the_fee_as_dust() {
        let mut state = stepped_state();
        let (base, quote) = (
            state.instrument.underlying.base,
            state.instrument.underlying.quote,
        );
        let _ = state.update_from_trade(&fill_charging(Side::Sell, dec!(1), quote, Decimal::ZERO));

        let exited = state
            .update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)))
            .exited
            .expect("the buy closes the short");

        assert_eq!(exited.pnl_realised, dec!(-0.1));
        assert!(netting_position(&state).is_none());
        assert_eq!(
            (
                state.tear_sheet.fills_dust,
                state.tear_sheet.dust_quantity,
                state.tear_sheet.dust_value
            ),
            (1, dec!(-0.001), dec!(-0.1))
        );
    }

    /// A buy that holds less than one step once its fee is netted books nothing. From flat it
    /// opens no position, so the tear sheet's unattributed fees take its fee, and all it holds is
    /// dust.
    #[test]
    fn a_buy_holding_less_than_a_step_from_flat_charges_its_fee_to_the_tear_sheet() {
        let mut state = stepped_state();
        let base = state.instrument.underlying.base;

        let (applied, warnings) = count_warnings(|| {
            state.update_from_trade(&fill_charging(Side::Buy, dec!(0.01), base, dec!(0.00001)))
        });

        assert!(applied.exited.is_none());
        assert!(netting_position(&state).is_none());
        assert_eq!(warnings, 1);
        assert_eq!(state.tear_sheet.pnl_returns.fees_unattributed, dec!(0.001));
        assert_eq!(
            (
                state.tear_sheet.fills_dust,
                state.tear_sheet.dust_quantity,
                state.tear_sheet.dust_value
            ),
            (1, dec!(0.00999), dec!(0.999))
        );
    }

    /// A netted holding already on the step books as it is, with no dust.
    #[test]
    fn a_netted_holding_on_the_step_leaves_no_dust() {
        let mut state = stepped_state();
        let base = state.instrument.underlying.base;

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.01)));

        let position = netting_position(&state).unwrap();
        assert_eq!(position.quantity_abs, dec!(0.99));
        assert_eq!(position.fees_enter.fees_quote, Some(dec!(1)));
        assert_eq!(
            (
                state.tear_sheet.fills_dust,
                state.tear_sheet.dust_quantity,
                state.tear_sheet.dust_value
            ),
            (0, Decimal::ZERO, Decimal::ZERO)
        );
    }

    /// A spec whose quantity is in quote gives no step for a position, so the holding stays exact.
    #[test]
    fn a_step_in_quote_leaves_the_netted_holding_exact() {
        let mut state = with_quantity_step(
            instrument_state(OmsMode::Netting),
            |_| OrderQuantityUnits::Quote,
            dec!(0.01),
        );
        let base = state.instrument.underlying.base;

        let _ = state.update_from_trade(&fill_charging(Side::Buy, dec!(1), base, dec!(0.001)));

        assert_eq!(netting_position(&state).unwrap().quantity_abs, dec!(0.999));
        assert_eq!(state.tear_sheet.fills_dust, 0);
    }

    /// In `OmsMode::Hedging` the position rounded is the one the fill routes to.
    #[test]
    fn a_hedging_fill_rounds_the_position_it_routes_to() {
        let mut state = with_quantity_step(
            instrument_state(OmsMode::Hedging),
            OrderQuantityUnits::Asset,
            dec!(0.01),
        );
        let base = state.instrument.underlying.base;
        let mut open = fill_charging(Side::Buy, dec!(2), base, Decimal::ZERO);
        open.order_id = OrderId::new("open");
        let _ = state.update_from_trade(&open);

        let mut other = fill_charging(Side::Buy, dec!(1), base, dec!(0.001));
        other.order_id = OrderId::new("other");
        let _ = state.update_from_trade(&other);

        assert_eq!(
            state.position.positions[&PositionId::new("open")].quantity_abs,
            dec!(2)
        );
        assert_eq!(
            state.position.positions[&PositionId::new("other")].quantity_abs,
            dec!(0.99)
        );
    }

    /// A buy with a base fee that flips a short rounds the long it opens. From a short of 0.5, a
    /// buy of 1.01 with a fee of 0.001 holds 0.509: the position books a long of 0.5, a move of 1,
    /// the fee is split between the two halves, and the 0.009 left over is held.
    #[test]
    fn a_base_fee_netted_flip_rounds_the_position_it_opens() {
        let mut state = stepped_state();
        let (base, quote) = (
            state.instrument.underlying.base,
            state.instrument.underlying.quote,
        );
        let _ =
            state.update_from_trade(&fill_charging(Side::Sell, dec!(0.5), quote, Decimal::ZERO));

        let exited = state
            .update_from_trade(&fill_charging(Side::Buy, dec!(1.01), base, dec!(0.001)))
            .exited
            .expect("the buy closes the short");

        assert_eq!(exited.pnl_realised, dec!(-0.05));
        let position = netting_position(&state).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Buy, dec!(0.5))
        );
        assert_eq!(position.fees_enter.fees_quote, Some(dec!(0.05)));
        assert_eq!(
            (
                state.tear_sheet.fills_dust,
                state.tear_sheet.dust_quantity,
                state.tear_sheet.dust_value
            ),
            (1, dec!(0.009), dec!(0.9))
        );
    }

    /// A sell with a base fee from flat opens a short of what it sold, rounded toward zero. The
    /// fee is base still owed on the loan, held as owed dust, and the fee is as charged.
    #[test]
    fn a_sell_with_a_base_fee_opening_a_short_owes_the_fee_as_dust() {
        let mut state = stepped_state();
        let base = state.instrument.underlying.base;

        let _ = state.update_from_trade(&fill_charging(Side::Sell, dec!(1), base, dec!(0.001)));

        let position = netting_position(&state).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Sell, dec!(1))
        );
        assert_eq!(position.fees_enter.fees, dec!(0.001));
        assert_eq!(position.fees_enter.fees_quote, Some(dec!(0.1)));
        assert_eq!(
            (
                state.tear_sheet.fills_dust,
                state.tear_sheet.dust_quantity,
                state.tear_sheet.dust_value
            ),
            (1, dec!(-0.001), dec!(-0.1))
        );
    }

    // --- A reduce-only fill never grows or flips the position -----------------------------------

    /// Send `cid` as an open, reduce-only or not, and rest it at the exchange as `exchange_id`: as
    /// the engine records an open request in flight, then a venue acknowledges it.
    fn send_order(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        exchange_id: &OrderId,
        reduce_only: ReduceOnly,
    ) {
        send_in_flight(state, cid, reduce_only);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id.clone()),
                TIME,
                Decimal::ZERO,
            )),
        )));
    }

    /// Record `cid` as an open in flight, reduce-only or not, as `record_in_flight_open` does.
    fn send_in_flight(
        state: &mut InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex>,
        cid: &ClientOrderId,
        reduce_only: ReduceOnly,
    ) {
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.reduce_only.register(cid, reduce_only);
    }

    /// `trade` charged `fee` in `asset`, worth `fee_quote`.
    fn charged(
        mut trade: Trade<AssetIndex, InstrumentIndex>,
        asset: AssetIndex,
        fee: Decimal,
        fee_quote: Decimal,
    ) -> Trade<AssetIndex, InstrumentIndex> {
        trade.fees = AssetFees {
            asset,
            fees: fee,
            fees_quote: Some(fee_quote),
        };
        trade
    }

    /// A cash flow's routing, to an instrument or to the account, survives serde, and loads as
    /// `None` from output serialised before `cash_flow` existed.
    #[test]
    fn a_cash_flows_routing_round_trips_and_loads_as_none_when_serialised_before_it_existed() {
        let routed: AccountEventApplied<AssetIndex> = AccountEventApplied {
            cash_flow: Some(CashFlowRouted::Instrument {
                instrument: InstrumentIndex(3),
                carry: CarryUpdate::BeforeHistory,
            }),
            ..AccountEventApplied::default()
        };
        let account: AccountEventApplied<AssetIndex> = AccountEventApplied {
            cash_flow: Some(CashFlowRouted::Account),
            ..AccountEventApplied::default()
        };
        let round_trip =
            |applied: &AccountEventApplied<AssetIndex>| -> AccountEventApplied<AssetIndex> {
                serde_json::from_value(serde_json::to_value(applied).unwrap()).unwrap()
            };
        assert_eq!(round_trip(&routed), routed);
        assert_eq!(round_trip(&account), account);

        let mut json = serde_json::to_value(&routed).unwrap();
        json.as_object_mut().unwrap().remove("cash_flow").unwrap();
        let loaded: AccountEventApplied<AssetIndex> = serde_json::from_value(json).unwrap();

        assert_eq!(loaded, AccountEventApplied::default());
    }

    /// The sizes a booked fill moved its position between are signed, through opening, growing,
    /// flipping and closing it, on either side.
    #[test]
    fn a_booked_fill_says_what_it_moved_the_position_from_and_to() {
        for (open, close, sign) in [
            (Side::Buy, Side::Sell, Decimal::ONE),
            (Side::Sell, Side::Buy, -Decimal::ONE),
        ] {
            let mut state = instrument_state(OmsMode::Netting);
            for (side, quantity, before, after, closes) in [
                (open, dec!(2), dec!(0), dec!(2), false),
                (open, dec!(1), dec!(2), dec!(3), false),
                (close, dec!(5), dec!(3), dec!(-2), true),
                (open, dec!(2), dec!(-2), dec!(0), true),
            ] {
                let reported = fill(OrderId::new("order"), side, quantity);

                let applied = state.update_from_trade(&reported);

                assert_eq!(applied.exited.is_some(), closes, "{side} {quantity}");
                assert_eq!(
                    applied.fills,
                    [FillBooked {
                        trade: reported,
                        position_id: PositionId::NETTING,
                        quantity_before: before * sign,
                        quantity_after: after * sign,
                    }]
                );
            }
        }
    }

    /// Booked fills survive serde, and load as none from output serialised before they existed.
    #[test]
    fn booked_fills_round_trip_and_load_as_none_when_serialised_before_they_existed() {
        let mut state = instrument_state(OmsMode::Netting);
        let applied: AccountEventApplied<AssetIndex> =
            state.update_from_trade(&fill(OrderId::new("open"), Side::Buy, dec!(1)));
        assert!(!applied.is_empty());

        let mut json = serde_json::to_value(&applied).unwrap();
        let loaded: AccountEventApplied<AssetIndex> = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(loaded, applied);

        json.as_object_mut().unwrap().remove("fills").unwrap();
        let loaded: AccountEventApplied<AssetIndex> = serde_json::from_value(json).unwrap();
        assert!(loaded.is_empty());
    }

    /// Applying several things together keeps every fill, cut and order report in order, the last
    /// exit, and the last fee conversion and cash flow there was.
    #[test]
    fn what_was_applied_together_is_kept_in_order_with_the_last_exit() {
        let closed = |id: &str| {
            let mut state = instrument_state(OmsMode::Netting);
            let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Buy, dec!(1)));
            state.update_from_trade(&fill(OrderId::new(id), Side::Sell, dec!(1)))
        };
        let valued = |id: &str| {
            Some(FeeConversion {
                instrument: InstrumentIndex(0),
                trade_id: TradeId::new(id),
                asset: AssetIndex(2),
                fees: dec!(1),
                outcome: FeeConversionOutcome::NoPricingInstrument,
            })
        };
        let routed = CashFlowRouted::Instrument {
            instrument: InstrumentIndex(0),
            carry: CarryUpdate::NoOpenPosition,
        };
        let mut applied: AccountEventApplied<AssetIndex> = AccountEventApplied {
            fee_conversion: valued("first"),
            cash_flow: Some(CashFlowRouted::Account),
            ..AccountEventApplied::default()
        };

        applied.extend(closed("first"));
        assert_eq!(applied.fee_conversion, valued("first"));
        assert_eq!(applied.cash_flow, Some(CashFlowRouted::Account));

        let mut second = closed("second");
        second.fee_conversion = valued("second");
        second.cash_flow = Some(routed);
        if let Some(exited) = &mut second.exited {
            exited.position_id = PositionId::new("second");
        }
        applied.extend(second);
        applied.extend(AccountEventApplied::default());

        let orders: Vec<_> = applied
            .fills
            .iter()
            .map(|fill| fill.trade.order_id.0.as_str())
            .collect();
        assert_eq!(orders, ["first", "second"]);
        assert_eq!(
            applied.exited.map(|exited| exited.position_id),
            Some(PositionId::new("second"))
        );
        assert_eq!(applied.fee_conversion, valued("second"));
        assert_eq!(applied.cash_flow, Some(routed));
    }

    /// A cut serialised before it said what its order was sent as loads as `Position`, the only
    /// reduce-only value there was, and as trading no free base.
    #[test]
    fn a_reduce_only_cut_serialised_without_what_its_order_was_sent_as_loads_as_position() {
        let capped = ReduceOnlyCapped {
            instrument: InstrumentIndex(0),
            trade_id: TradeId::new("t"),
            order_id: OrderId::new("o"),
            client_order_id: None,
            position_id: PositionId::NETTING,
            held: dec!(1),
            excess: dec!(-0.5),
            excess_value: dec!(50),
            fees_unattributed: Decimal::ZERO,
            reduce_only: ReduceOnly::PositionAndFreeBase,
            trades_free_base: true,
        };
        let mut json = serde_json::to_value(&capped).unwrap();
        let fields = json.as_object_mut().unwrap();
        fields.remove("reduce_only").unwrap();
        fields.remove("trades_free_base").unwrap();

        let loaded: ReduceOnlyCapped = serde_json::from_value(json).unwrap();

        assert_eq!(
            loaded,
            ReduceOnlyCapped {
                reduce_only: ReduceOnly::Position,
                trades_free_base: false,
                ..capped
            }
        );
    }

    /// A repayment buy sized above the short it closes: its base fee is netted first, then the
    /// move is cut at the short. The short closes flat, the excess is reported, and the fee is
    /// split between the position and the tear sheet in proportion.
    #[test]
    fn a_reduce_only_fill_larger_than_the_short_is_cut_to_land_it_flat() {
        let mut state = stepped_state();
        let base = state.instrument.underlying.base;
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(10)));
        let (cid, exchange_id) = (ClientOrderId::new("repay"), OrderId::new("ex-repay"));
        send_order(&mut state, &cid, &exchange_id, ReduceOnly::Position);

        let repay = charged(
            fill(exchange_id.clone(), Side::Buy, dec!(10.5)),
            base,
            dec!(0.01),
            dec!(1),
        );
        let applied = state.update_from_trade(&repay);

        let exited = applied.exited.expect("the short closes");
        assert!(netting_position(&state).is_none());
        let kept = dec!(1) * dec!(10) / dec!(10.49);
        let [booked] = applied.fills.as_slice() else {
            panic!("one fill booked, got {:?}", applied.fills);
        };
        assert_eq!(booked.trade.quantity, dec!(10));
        assert_eq!(booked.trade.fees.fees_quote, Some(kept));
        assert_eq!(
            (booked.quantity_before, booked.quantity_after),
            (dec!(-10), dec!(0))
        );
        assert_eq!(exited.fees_exit.fees_quote, Some(kept));
        assert_eq!(
            applied.capped,
            vec![ReduceOnlyCapped {
                instrument: InstrumentIndex(0),
                trade_id: repay.id.clone(),
                order_id: exchange_id,
                client_order_id: Some(cid),
                position_id: PositionId::NETTING,
                held: dec!(-10),
                excess: dec!(0.49),
                excess_value: dec!(49),
                fees_unattributed: dec!(1) - kept,
                reduce_only: ReduceOnly::Position,
                trades_free_base: false,
            }]
        );
        assert_eq!(state.tear_sheet.fills_reduce_only_capped, 1);
        assert_eq!(state.tear_sheet.reduce_only_excess, dec!(49));
        assert_eq!(
            state.tear_sheet.pnl_returns.fees_unattributed,
            dec!(1) - kept
        );
        // Flat is on the step: nothing is rounded off.
        assert_eq!(state.tear_sheet.fills_dust, 0);
    }

    /// A reduce-only fill against a flat position, or one on its own side, is applied to none.
    /// Its whole fee goes to the tear sheet, and the position is left as it was.
    #[test]
    fn a_reduce_only_fill_that_reduces_nothing_applies_nothing() {
        for held in [Decimal::ZERO, dec!(1)] {
            let mut state = instrument_state(OmsMode::Netting);
            let quote = state.instrument.underlying.quote;
            if !held.is_zero() {
                let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Buy, held));
            }
            let before = state.position.clone();
            let exchange_id = OrderId::new("ex-close");
            send_order(
                &mut state,
                &ClientOrderId::new("close"),
                &exchange_id,
                ReduceOnly::Position,
            );

            let applied = state.update_from_trade(&charged(
                fill(exchange_id, Side::Buy, dec!(2)),
                quote,
                dec!(0.2),
                dec!(0.2),
            ));

            assert!(applied.exited.is_none(), "held {held}");
            let [booked] = applied.fills.as_slice() else {
                panic!("held {held}: one fill booked, got {:?}", applied.fills);
            };
            assert_eq!(
                (
                    booked.trade.quantity,
                    booked.trade.fees.fees_quote,
                    booked.quantity_before,
                    booked.quantity_after
                ),
                (dec!(0), Some(dec!(0)), held, held),
                "held {held}"
            );
            let [capped] = applied.capped.as_slice() else {
                panic!("held {held}: one cut, got {:?}", applied.capped);
            };
            assert_eq!(
                (capped.held, capped.excess, capped.fees_unattributed),
                (held, dec!(2), dec!(0.2)),
                "held {held}"
            );
            assert_eq!(state.position, before, "held {held}");
            assert_eq!(state.tear_sheet.fills_reduce_only_capped, 1, "held {held}");
            assert_eq!(
                state.tear_sheet.pnl_returns.fees_unattributed,
                dec!(0.2),
                "held {held}"
            );
        }
    }

    /// A reduce-only fill the position takes whole is booked as any other fill, and reports no cut.
    #[test]
    fn a_reduce_only_fill_the_position_takes_is_applied_whole() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(2)));
        let exchange_id = OrderId::new("ex-close");
        send_order(
            &mut state,
            &ClientOrderId::new("close"),
            &exchange_id,
            ReduceOnly::Position,
        );

        let reported = fill(exchange_id, Side::Buy, dec!(1));
        let applied = state.update_from_trade(&reported);

        assert_eq!(
            applied,
            AccountEventApplied {
                fills: vec![FillBooked {
                    trade: reported,
                    position_id: PositionId::NETTING,
                    quantity_before: dec!(-2),
                    quantity_after: dec!(-1),
                }],
                ..AccountEventApplied::default()
            }
        );
        let position = netting_position(&state).unwrap();
        assert_eq!(
            (position.side, position.quantity_abs),
            (Side::Sell, dec!(1))
        );
        assert_eq!(state.tear_sheet.fills_reduce_only_capped, 0);
    }

    /// An order not sent reduce-only flips the position as before.
    #[test]
    fn a_fill_of_an_order_not_sent_reduce_only_is_not_cut() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let exchange_id = OrderId::new("ex-buy");
        send_order(
            &mut state,
            &ClientOrderId::new("buy"),
            &exchange_id,
            ReduceOnly::No,
        );

        let applied = state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(3)));

        assert!(applied.capped.is_empty());
        let position = netting_position(&state).unwrap();
        assert_eq!((position.side, position.quantity_abs), (Side::Buy, dec!(2)));
    }

    /// A fill that names its client order id is cut before the venue acknowledges the order,
    /// when no venue order id can find it.
    #[test]
    fn a_reduce_only_fill_naming_its_client_order_id_is_cut_before_the_ack() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let cid = ClientOrderId::new("close");
        send_in_flight(&mut state, &cid, ReduceOnly::Position);

        let applied = state.update_from_trade(
            &fill(OrderId::new("ex-close"), Side::Buy, dec!(3)).with_client_order_id(cid.clone()),
        );

        assert_eq!(applied.capped.len(), 1);
        assert_eq!(applied.capped[0].client_order_id, Some(cid));
        assert!(netting_position(&state).is_none());
    }

    /// A fill arriving after its reduce-only order retired is still cut, whether it names its
    /// client order id or only the venue's order id.
    #[test]
    fn a_late_fill_of_a_retired_reduce_only_order_is_cut() {
        let (cid, exchange_id) = (ClientOrderId::new("close"), OrderId::new("ex-close"));
        let retired = || {
            let mut state = instrument_state(OmsMode::Netting);
            let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
            send_order(&mut state, &cid, &exchange_id, ReduceOnly::Position);
            cancel_order(&mut state, &cid, &exchange_id);
            assert!(state.exchange_id_to_cid.is_empty());
            assert_eq!(
                state
                    .reduce_only
                    .lookup_ids(None, &exchange_id)
                    .map(|order| (order.cid.clone(), order.reduce_only)),
                Some((cid.clone(), ReduceOnly::Position))
            );
            state
        };

        let named = fill(exchange_id.clone(), Side::Buy, dec!(3)).with_client_order_id(cid.clone());
        let unnamed = fill(exchange_id.clone(), Side::Buy, dec!(3));
        for late in [named, unnamed] {
            let mut state = retired();
            let applied = state.update_from_trade(&late);
            assert_eq!(applied.capped.len(), 1, "{:?}", late.client_order_id);
            assert_eq!(applied.capped[0].client_order_id, Some(cid.clone()));
            assert!(netting_position(&state).is_none());
        }
    }

    /// An order filled on its acknowledgement retires before its venue order id is indexed, so
    /// the book takes the id for the retired order. A late fill naming only that id is still cut,
    /// after a later cleanup prunes the entry indexed for it too.
    #[test]
    fn a_late_fill_of_a_reduce_only_order_filled_on_ack_is_cut_by_its_venue_order_id() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let (cid, exchange_id) = (ClientOrderId::new("close"), OrderId::new("ex-close"));
        send_in_flight(&mut state, &cid, ReduceOnly::Position);
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::fully_filled(Filled::new(exchange_id.clone(), TIME, dec!(1), None)),
        )));
        assert_eq!(
            state
                .reduce_only
                .lookup_ids(None, &exchange_id)
                .map(|order| order.cid.clone()),
            Some(cid.clone())
        );

        // Any later order update prunes the index entry.
        send_order(
            &mut state,
            &ClientOrderId::new("other"),
            &OrderId::new("ex-other"),
            ReduceOnly::No,
        );
        assert!(!state.exchange_id_to_cid.contains_key(&exchange_id));

        let applied = state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(3)));

        assert_eq!(applied.capped.len(), 1);
        assert!(netting_position(&state).is_none());
    }

    /// A tracked order outranks a retired reduce-only one under the same venue order id.
    #[test]
    fn a_tracked_order_outranks_a_retired_reduce_only_one_under_the_same_venue_order_id() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let exchange_id = OrderId::new("ex-shared");
        let gone = ClientOrderId::new("gone");
        send_order(&mut state, &gone, &exchange_id, ReduceOnly::Position);
        cancel_order(&mut state, &gone, &exchange_id);
        send_order(
            &mut state,
            &ClientOrderId::new("live"),
            &exchange_id,
            ReduceOnly::No,
        );

        let applied = state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(3)));

        assert!(applied.capped.is_empty());
        let position = netting_position(&state).unwrap();
        assert_eq!((position.side, position.quantity_abs), (Side::Buy, dec!(2)));
    }

    /// A client order id reused for an order not sent reduce-only drops the flag the earlier one
    /// left, whether that order retired or is still tracked, so the new order's fills are not cut.
    #[test]
    fn a_client_order_id_reused_for_another_order_drops_its_flag() {
        let cid = ClientOrderId::new("reused");
        for retire_first in [true, false] {
            let mut state = instrument_state(OmsMode::Netting);
            let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
            send_order(
                &mut state,
                &cid,
                &OrderId::new("ex-1"),
                ReduceOnly::Position,
            );
            if retire_first {
                cancel_order(&mut state, &cid, &OrderId::new("ex-1"));
            }

            send_order(&mut state, &cid, &OrderId::new("ex-2"), ReduceOnly::No);

            assert_eq!(
                state
                    .reduce_only
                    .lookup_ids(Some(&cid), &OrderId::new("ex-2"))
                    .map(|order| order.reduce_only),
                Some(ReduceOnly::No),
                "{retire_first}"
            );
            let applied = state.update_from_trade(&fill(OrderId::new("ex-2"), Side::Buy, dec!(3)));
            assert!(applied.capped.is_empty(), "{retire_first}");
        }
    }

    /// Reduce-only orders leaving together retire in the order they were sent, so which is
    /// evicted first at capacity does not depend on hashing.
    #[test]
    fn reduce_only_orders_retire_in_the_order_sent() {
        let mut state = instrument_state(OmsMode::Netting);
        let cids: Vec<ClientOrderId> = (0..ReduceOnlyBook::RETIRED_CAPACITY + 2)
            .map(|i| ClientOrderId::new(format!("cid-{i}")))
            .collect();
        for cid in &cids {
            send_in_flight(&mut state, cid, ReduceOnly::Position);
        }

        state.orders.0.clear();
        state.cleanup_routing_tables();

        let found =
            |cid: &ClientOrderId| state.reduce_only.lookup_ids(Some(cid), &OrderId::new("-"));
        assert!(found(&cids[0]).is_none() && found(&cids[1]).is_none());
        assert!(cids[2..].iter().all(|cid| found(cid).is_some()));
    }

    /// The reduce-only orders, live and retired with or without a venue order id, survive a
    /// round trip through JSON.
    #[test]
    fn the_reduce_only_orders_round_trip_through_json() {
        let mut state = instrument_state(OmsMode::Netting);
        let (acked, exchange_id) = (ClientOrderId::new("acked"), OrderId::new("ex-acked"));
        send_order(&mut state, &acked, &exchange_id, ReduceOnly::Position);
        cancel_order(&mut state, &acked, &exchange_id);
        let unacked = ClientOrderId::new("unacked");
        send_in_flight(&mut state, &unacked, ReduceOnly::Position);
        // Cancelled straight out of flight: no acknowledgement ever indexed its venue order id.
        cancel_order(&mut state, &unacked, &OrderId::new("ex-unacked"));
        send_in_flight(
            &mut state,
            &ClientOrderId::new("live"),
            ReduceOnly::Position,
        );
        assert!(
            state
                .reduce_only
                .lookup_ids(None, &exchange_id)
                .is_some_and(|order| order.cid == &acked)
        );
        assert!(
            state
                .reduce_only
                .lookup_ids(Some(&unacked), &OrderId::new("-"))
                .is_some()
        );

        let loaded: InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();

        assert_eq!(loaded.reduce_only, state.reduce_only);
    }

    /// What is kept of orders retired unnamed or without a position survives a round trip through
    /// JSON, and a state serialised without it, such as before it existed, loads with none.
    #[test]
    fn the_retired_client_routing_round_trips_and_loads_empty_when_absent() {
        let mut state = instrument_state(OmsMode::Hedging);
        state.retired_without_position.insert(OrderId::new("oid-1"));
        state
            .retired_client_routing
            .insert(ClientOrderId::new("cid-1"), PositionId::new("position-1"));

        let loaded: InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        assert_eq!(loaded.retired_client_routing, state.retired_client_routing);
        assert_eq!(
            loaded.retired_without_position,
            state.retired_without_position
        );

        let mut value = serde_json::to_value(&state).unwrap();
        for field in ["retired_client_routing", "retired_without_position"] {
            value.as_object_mut().unwrap().remove(field).unwrap();
        }
        let loaded: InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> =
            serde_json::from_value(value).unwrap();
        assert!(loaded.retired_client_routing.is_empty());
        assert!(loaded.retired_without_position.is_empty());
    }

    /// Dropping all order routing, as at expiry, drops the routing kept by client order id too.
    #[test]
    fn clearing_order_routing_drops_the_retired_client_routing() {
        let mut state = instrument_state(OmsMode::Hedging);
        state
            .retired_client_routing
            .insert(ClientOrderId::new("cid-1"), PositionId::new("position-1"));

        state.clear_order_routing();

        assert!(state.retired_client_routing.is_empty());
    }

    /// A state serialised without the reduce-only book, such as before it existed, loads with none
    /// recorded.
    #[test]
    fn a_state_serialised_without_the_reduce_only_book_loads() {
        let mut state = instrument_state(OmsMode::Netting);
        send_in_flight(
            &mut state,
            &ClientOrderId::new("close"),
            ReduceOnly::Position,
        );
        let mut value = serde_json::to_value(&state).unwrap();
        let fields = value.as_object_mut().unwrap();
        fields.remove("reduce_only").unwrap();

        let loaded: InstrumentState<(), ExchangeIndex, AssetIndex, InstrumentIndex> =
            serde_json::from_value(value).unwrap();

        assert!(loaded.reduce_only.is_empty());
        assert_eq!(loaded.orders, state.orders);
    }

    #[test]
    fn retired_reduce_only_orders_evict_the_oldest_at_capacity() {
        let mut state = instrument_state(OmsMode::Netting);
        let ids: Vec<(ClientOrderId, OrderId)> = (0..=ReduceOnlyBook::RETIRED_CAPACITY)
            .map(|i| {
                (
                    ClientOrderId::new(format!("cid-{i}")),
                    OrderId::new(format!("oid-{i}")),
                )
            })
            .collect();

        for (cid, oid) in &ids {
            send_order(&mut state, cid, oid, ReduceOnly::Position);
            cancel_order(&mut state, cid, oid);
        }

        let found =
            |cid: &ClientOrderId| state.reduce_only.lookup_ids(Some(cid), &OrderId::new("-"));
        assert!(found(&ids[0].0).is_none());
        assert!(found(&ids[1].0).is_some());
        assert!(found(&ids[ReduceOnlyBook::RETIRED_CAPACITY].0).is_some());
    }

    /// In a hedged account the cut is against the position the order is routed to.
    #[test]
    fn a_hedged_reduce_only_fill_is_cut_at_its_routed_position() {
        let mut state = instrument_state(OmsMode::Hedging);
        let position_id = PositionId::new("pos-1");
        let (open_cid, open_oid) = (ClientOrderId::new("open"), OrderId::new("ex-open"));
        rest_order_at_exchange(&mut state, &open_cid, &open_oid, Some(&position_id));
        let _ = state.update_from_trade(&fill(open_oid, Side::Sell, dec!(2)));
        let (cid, exchange_id) = (ClientOrderId::new("close"), OrderId::new("ex-close"));
        state.position_ids.insert(cid.clone(), position_id.clone());
        send_order(&mut state, &cid, &exchange_id, ReduceOnly::Position);

        let applied = state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(3)));

        assert_eq!(
            applied.exited.map(|exited| exited.position_id),
            Some(position_id.clone())
        );
        assert_eq!(applied.capped.len(), 1);
        assert_eq!(
            (
                applied.capped[0].position_id.clone(),
                applied.capped[0].excess
            ),
            (position_id, dec!(1))
        );
        assert!(state.position.positions.is_empty());
    }

    /// A fill queued before its order's ack is cut when the ack replays it, and the cut is
    /// returned with the replay.
    #[test]
    fn a_queued_reduce_only_fill_is_cut_when_replayed() {
        let mut state = instrument_state(OmsMode::Hedging);
        let position_id = PositionId::new("pos-1");
        let (open_cid, open_oid) = (ClientOrderId::new("open"), OrderId::new("ex-open"));
        rest_order_at_exchange(&mut state, &open_cid, &open_oid, Some(&position_id));
        let _ = state.update_from_trade(&fill(open_oid, Side::Sell, dec!(2)));
        let (cid, exchange_id) = (ClientOrderId::new("close"), OrderId::new("ex-close"));
        send_in_flight(&mut state, &cid, ReduceOnly::Position);
        state.position_ids.insert(cid.clone(), position_id.clone());
        assert!(
            state
                .update_from_trade(&fill(exchange_id.clone(), Side::Buy, dec!(3)))
                .is_empty()
        );
        assert_eq!(state.pending_fills.len(), 1);

        let applied = state.update_from_state_only_snapshot(Snapshot(&order(
            cid,
            OrderState::active(Open::new(
                VenueOrderId::Assigned(exchange_id),
                TIME,
                Decimal::ZERO,
            )),
        )));

        assert_eq!(
            applied.exited.map(|exited| exited.position_id),
            Some(position_id)
        );
        assert_eq!(applied.capped.len(), 1);
        assert!(state.position.positions.is_empty());
    }

    /// A fill a cancel answer replays is cut as the reduce-only record says, as one an ack replays
    /// is: a replica, which records no request in flight, has only the record to go by.
    #[test]
    fn a_fill_a_cancel_answer_replays_is_cut_as_the_reduce_only_record_says() {
        let mut state = instrument_state(OmsMode::Hedging);
        let position_id = PositionId::new("pos-1");
        let (open_cid, open_oid) = (ClientOrderId::new("open"), OrderId::new("ex-open"));
        rest_order_at_exchange(&mut state, &open_cid, &open_oid, Some(&position_id));
        let _ = state.update_from_trade(&fill(open_oid, Side::Sell, dec!(2)));
        let (cid, exchange_id) = (ClientOrderId::new("close"), OrderId::new("ex-close"));
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(OpenInFlight::new(TIME_SENT)),
        )));
        state.position_ids.insert(cid.clone(), position_id.clone());
        let closing = fill(exchange_id.clone(), Side::Buy, dec!(3));
        assert!(state.update_from_trade(&closing).is_empty());
        state.update_from_state_only_snapshot(Snapshot(&order(
            cid.clone(),
            OrderState::active(CancelInFlight::new(None, TIME_SENT, None, None)),
        )));

        let applied = state.replay_cancel_response(
            &cancel_answered(&cid, &exchange_id),
            &[(InstrumentIndex(0), closing.id.clone(), ReduceOnly::Position)],
        );

        assert_eq!(
            applied.exited.map(|exited| exited.position_id),
            Some(position_id)
        );
        assert_eq!(applied.capped.len(), 1);
        assert_eq!(moves(&applied.fills), [(dec!(2), dec!(-2), dec!(0))]);
        assert!(state.position.positions.is_empty());
    }

    /// A replica, which records no request in flight, cuts a fill it is told is reduce-only, and
    /// only that fill: not another of its instrument, nor one of another instrument that shares its
    /// trade ID.
    #[test]
    fn a_replayed_fill_named_reduce_only_is_cut_without_its_order() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let named = fill(OrderId::new("ex-close"), Side::Buy, dec!(3));
        let mut other = named.clone();
        other.id = TradeId::new("other");

        let elsewhere = [(InstrumentIndex(1), named.id.clone(), ReduceOnly::Position)];
        assert!(
            state
                .clone()
                .replay_trade(&named, &elsewhere)
                .capped
                .is_empty()
        );

        let applied = state.replay_trade(
            &named,
            &[
                (
                    InstrumentIndex(0),
                    TradeId::new("unrelated"),
                    ReduceOnly::Position,
                ),
                (InstrumentIndex(0), named.id.clone(), ReduceOnly::Position),
            ],
        );

        assert_eq!(applied.capped.len(), 1);
        assert_eq!(applied.capped[0].client_order_id, None);
        assert!(netting_position(&state).is_none());
        assert!(
            state
                .replay_trade(
                    &other,
                    &[(InstrumentIndex(0), named.id.clone(), ReduceOnly::Position)]
                )
                .capped
                .is_empty()
        );
        let position = netting_position(&state).unwrap();
        assert_eq!((position.side, position.quantity_abs), (Side::Buy, dec!(3)));
    }

    /// The excess of a contract fill is valued by its contract size.
    #[test]
    fn a_reduce_only_contract_fill_values_its_excess_by_the_contract_size() {
        let mut state = instrument_state(OmsMode::Netting);
        state.instrument.kind = InstrumentKind::Perpetual(
            rustrade_instrument::instrument::kind::perpetual::PerpetualContract {
                contract_size: dec!(10),
                settlement_asset: state.instrument.underlying.quote,
            },
        );
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let exchange_id = OrderId::new("ex-close");
        send_order(
            &mut state,
            &ClientOrderId::new("close"),
            &exchange_id,
            ReduceOnly::Position,
        );

        let applied = state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(3)));

        assert_eq!(applied.capped[0].excess, dec!(2));
        // Two contracts of ten at 100.
        assert_eq!(applied.capped[0].excess_value, dec!(2000));
    }

    // --- A fill sized to trade free base past its position -------------------------------------

    /// A fill of an order sent to trade free base is cut at the position like any reduce-only
    /// fill, but its excess is read as intended: nothing logged above DEBUG, since such a fill can
    /// come on every step of a simulation, and counted apart from the reduce-only fills cut. A
    /// sell past a long sells free base; a buy past a short buys base owed outside it. The
    /// excess's share of the fee goes to the tear sheet.
    #[test]
    fn a_fill_sized_to_trade_free_base_is_cut_at_the_position_and_counted_apart() {
        for (held_side, side) in [(Side::Buy, Side::Sell), (Side::Sell, Side::Buy)] {
            let mut state = instrument_state(OmsMode::Netting);
            let quote = state.instrument.underlying.quote;
            let _ = state.update_from_trade(&fill(OrderId::new("open"), held_side, dec!(1)));
            let exchange_id = OrderId::new("ex-sweep");
            send_order(
                &mut state,
                &ClientOrderId::new("sweep"),
                &exchange_id,
                ReduceOnly::PositionAndFreeBase,
            );

            let (applied, events) = rustrade_instrument::test_utils::logs::capture(|| {
                state.update_from_trade(&charged(
                    fill(exchange_id, side, dec!(1.5)),
                    quote,
                    dec!(0.15),
                    dec!(0.15),
                ))
            });

            // `Level` orders by verbosity: anything louder than DEBUG compares below it.
            let loud: Vec<_> = events
                .iter()
                .filter(|event| event.level < tracing::Level::DEBUG)
                .collect();
            assert!(loud.is_empty(), "{side}: logged above DEBUG: {loud:?}");
            assert!(
                events
                    .iter()
                    .any(|event| event.message().starts_with("fill sized to trade free base")),
                "{side}: the fill is still logged at DEBUG: {events:?}"
            );
            let exited = applied.exited.expect("the position closes");
            assert_eq!(exited.fees_exit.fees_quote, Some(dec!(0.1)), "{side}");
            assert!(netting_position(&state).is_none(), "{side}");
            let [capped] = applied.capped.as_slice() else {
                panic!("{side}: one cut, got {:?}", applied.capped);
            };
            let excess = match side {
                Side::Buy => dec!(0.5),
                Side::Sell => dec!(-0.5),
            };
            assert_eq!(
                (
                    capped.excess,
                    capped.excess_value,
                    capped.fees_unattributed,
                    capped.reduce_only,
                    capped.trades_free_base
                ),
                (
                    excess,
                    dec!(50),
                    dec!(0.05),
                    ReduceOnly::PositionAndFreeBase,
                    true
                ),
                "{side}"
            );
            let sheet = &state.tear_sheet;
            assert_eq!(
                (sheet.fills_free_base_traded, sheet.free_base_traded),
                (1, dec!(50)),
                "{side}"
            );
            assert_eq!(
                (sheet.fills_reduce_only_capped, sheet.reduce_only_excess),
                (0, Decimal::ZERO),
                "{side}"
            );
            assert_eq!(sheet.pnl_returns.fees_unattributed, dec!(0.05), "{side}");
        }
    }

    /// From flat, all of a fill sized to trade free base is free base, on either side: no
    /// position takes any of it, and all its fee goes to the tear sheet. A sell sweeps base a
    /// closed long left; a buy covers base still owed after a short closed.
    #[test]
    fn a_fill_sized_to_trade_free_base_from_flat_is_all_free_base() {
        for (side, excess) in [(Side::Sell, dec!(-0.01)), (Side::Buy, dec!(0.01))] {
            let mut state = instrument_state(OmsMode::Netting);
            let quote = state.instrument.underlying.quote;
            let exchange_id = OrderId::new("ex-sweep");
            send_order(
                &mut state,
                &ClientOrderId::new("sweep"),
                &exchange_id,
                ReduceOnly::PositionAndFreeBase,
            );

            let (applied, warnings) = count_warnings(|| {
                state.update_from_trade(&charged(
                    fill(exchange_id, side, dec!(0.01)),
                    quote,
                    dec!(0.001),
                    dec!(0.001),
                ))
            });

            assert_eq!(warnings, 0, "{side}");
            assert!(applied.exited.is_none(), "{side}");
            assert!(state.position.positions.is_empty(), "{side}");
            assert_eq!(
                applied
                    .capped
                    .iter()
                    .map(|capped| (capped.excess, capped.trades_free_base))
                    .collect::<Vec<_>>(),
                vec![(excess, true)],
                "{side}"
            );
            assert_eq!(
                (
                    state.tear_sheet.fills_free_base_traded,
                    state.tear_sheet.free_base_traded,
                    state.tear_sheet.pnl_returns.fees_unattributed
                ),
                (1, dec!(1), dec!(0.001)),
                "{side}"
            );
        }
    }

    /// A fill sized to trade free base that only grows the position, a buy while long or a sell
    /// while short, reduces nothing: whatever its order was sent as, the order is on the wrong
    /// side. It is applied to no position, and its excess is a mistake: WARN, and counted as a
    /// reduce-only fill cut.
    #[test]
    fn a_fill_sized_to_trade_free_base_that_grows_the_position_is_a_mistake() {
        for (side, excess) in [(Side::Buy, dec!(0.5)), (Side::Sell, dec!(-0.5))] {
            let mut state = instrument_state(OmsMode::Netting);
            let _ = state.update_from_trade(&fill(OrderId::new("open"), side, dec!(1)));
            let exchange_id = OrderId::new("ex-wrong-side");
            send_order(
                &mut state,
                &ClientOrderId::new("wrong-side"),
                &exchange_id,
                ReduceOnly::PositionAndFreeBase,
            );

            let (applied, warnings) =
                count_warnings(|| state.update_from_trade(&fill(exchange_id, side, dec!(0.5))));

            assert_eq!(warnings, 1, "{side}");
            let position = netting_position(&state).expect("the position stays open");
            assert_eq!(
                (position.side, position.quantity_abs),
                (side, dec!(1)),
                "{side}"
            );
            let [capped] = applied.capped.as_slice() else {
                panic!("{side}: one cut, got {:?}", applied.capped);
            };
            assert_eq!(
                (capped.excess, capped.reduce_only, capped.trades_free_base),
                (excess, ReduceOnly::PositionAndFreeBase, false),
                "{side}"
            );
            let sheet = &state.tear_sheet;
            assert_eq!(
                (sheet.fills_reduce_only_capped, sheet.fills_free_base_traded),
                (1, 0),
                "{side}"
            );
        }
    }

    /// A derivative has no free base, so the excess of a fill sent to trade it is a mistake, as
    /// for any reduce-only fill: WARN, and counted as a reduce-only fill cut.
    #[test]
    fn a_derivative_fill_sent_to_trade_free_base_is_cut_as_a_mistake() {
        let mut state = instrument_state(OmsMode::Netting);
        state.instrument.kind = InstrumentKind::Perpetual(
            rustrade_instrument::instrument::kind::perpetual::PerpetualContract {
                contract_size: Decimal::ONE,
                settlement_asset: state.instrument.underlying.quote,
            },
        );
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let exchange_id = OrderId::new("ex-close");
        send_order(
            &mut state,
            &ClientOrderId::new("close"),
            &exchange_id,
            ReduceOnly::PositionAndFreeBase,
        );

        let (applied, warnings) =
            count_warnings(|| state.update_from_trade(&fill(exchange_id, Side::Buy, dec!(3))));

        assert_eq!(warnings, 1);
        let [capped] = applied.capped.as_slice() else {
            panic!("one cut, got {:?}", applied.capped);
        };
        assert_eq!(
            (capped.reduce_only, capped.trades_free_base),
            (ReduceOnly::PositionAndFreeBase, false)
        );
        assert_eq!(state.tear_sheet.fills_reduce_only_capped, 1);
        assert_eq!(state.tear_sheet.fills_free_base_traded, 0);
    }

    /// A replica told a fill's order was sent to trade free base counts it as the engine did,
    /// without finding the order.
    #[test]
    fn a_replayed_fill_named_to_trade_free_base_is_counted_as_free_base() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Buy, dec!(1)));
        let named = fill(OrderId::new("ex-sweep"), Side::Sell, dec!(1.5));

        let applied = state.replay_trade(
            &named,
            &[(
                InstrumentIndex(0),
                named.id.clone(),
                ReduceOnly::PositionAndFreeBase,
            )],
        );

        assert!(netting_position(&state).is_none());
        assert_eq!(
            applied
                .capped
                .iter()
                .map(|capped| capped.trades_free_base)
                .collect::<Vec<_>>(),
            vec![true]
        );
        assert_eq!(state.tear_sheet.fills_free_base_traded, 1);
        assert_eq!(state.tear_sheet.fills_reduce_only_capped, 0);
    }

    /// An order the reverse index has lost is still found by its venue order id among the open
    /// orders, and only that order: a fill of a plain order is not taken for a reduce-only one.
    #[test]
    fn a_reduce_only_order_missing_from_the_reverse_index_is_found_by_its_venue_order_id() {
        let mut state = instrument_state(OmsMode::Netting);
        let _ = state.update_from_trade(&fill(OrderId::new("open"), Side::Sell, dec!(1)));
        let (reduce_only, plain) = (OrderId::new("ex-reduce"), OrderId::new("ex-plain"));
        send_order(
            &mut state,
            &ClientOrderId::new("reduce"),
            &reduce_only,
            ReduceOnly::Position,
        );
        send_order(
            &mut state,
            &ClientOrderId::new("plain"),
            &plain,
            ReduceOnly::No,
        );
        state.exchange_id_to_cid.clear();

        // Both fills are larger than the position, so taking either order for the other shows.
        let applied = state.update_from_trade(&fill(plain, Side::Buy, dec!(3)));
        assert!(applied.capped.is_empty());
        let position = netting_position(&state).unwrap();
        assert_eq!((position.side, position.quantity_abs), (Side::Buy, dec!(2)));

        let applied = state.update_from_trade(&fill(reduce_only, Side::Sell, dec!(3)));
        assert_eq!(
            applied.capped[0].client_order_id,
            Some(ClientOrderId::new("reduce"))
        );
        assert!(netting_position(&state).is_none());
    }

    /// Clearing order routing, as at expiry, drops what the orders were sent as too.
    #[test]
    fn clearing_order_routing_drops_the_reduce_only_flags() {
        let mut state = instrument_state(OmsMode::Netting);
        send_order(
            &mut state,
            &ClientOrderId::new("live"),
            &OrderId::new("ex-live"),
            ReduceOnly::Position,
        );
        send_order(
            &mut state,
            &ClientOrderId::new("gone"),
            &OrderId::new("ex-gone"),
            ReduceOnly::Position,
        );
        cancel_order(
            &mut state,
            &ClientOrderId::new("gone"),
            &OrderId::new("ex-gone"),
        );
        assert!(!state.reduce_only.is_empty());

        state.clear_order_routing();

        assert!(state.reduce_only.is_empty());
    }

    /// `ExpiryHandling` round-trips in its own form, and the bare `"Engine"` written before
    /// `Engine` carried a `LongOptionExpiry` still loads, as the exercise it named.
    #[test]
    fn expiry_handling_serde_round_trips_and_reads_the_bare_engine() {
        for handling in [
            ExpiryHandling::Engine(LongOptionExpiry::Exercise),
            ExpiryHandling::Engine(LongOptionExpiry::Lapse),
            ExpiryHandling::Venue,
        ] {
            let json = serde_json::to_string(&handling).unwrap();
            assert_eq!(
                serde_json::from_str::<ExpiryHandling>(&json).unwrap(),
                handling
            );
        }
        assert_eq!(
            serde_json::to_string(&ExpiryHandling::Engine(LongOptionExpiry::Lapse)).unwrap(),
            r#"{"Engine":"Lapse"}"#
        );
        assert_eq!(
            serde_json::from_str::<ExpiryHandling>(r#""Engine""#).unwrap(),
            ExpiryHandling::Engine(LongOptionExpiry::Exercise)
        );
        assert_eq!(
            serde_json::from_str::<ExpiryHandling>(r#""Venue""#).unwrap(),
            ExpiryHandling::Venue
        );
        assert_eq!(
            serde_json::from_str::<ExpiryHandling>(r#"{"Venue":null}"#).unwrap(),
            ExpiryHandling::Venue
        );

        // A bad value is named in the error.
        for (json, named) in [
            (r#""Lapse""#, "Lapse"),
            (r#"{"Engine":"Never"}"#, "Never"),
            (r#"{"Elsewhere":"Exercise"}"#, "Elsewhere"),
        ] {
            let error = serde_json::from_str::<ExpiryHandling>(json).unwrap_err();
            assert!(error.to_string().contains(named), "{json}: {error}");
        }
        // A map must hold exactly one variant.
        assert!(serde_json::from_str::<ExpiryHandling>("{}").is_err());
        assert!(
            serde_json::from_str::<ExpiryHandling>(r#"{"Engine":"Lapse","Venue":null}"#).is_err()
        );
        // Neither a name nor a map: the error says what would have been read.
        let error = serde_json::from_str::<ExpiryHandling>("1").unwrap_err();
        assert!(
            error
                .to_string()
                .contains(r#"{"Engine": <LongOptionExpiry>}, "Venue", or "Engine""#),
            "{error}"
        );
    }

    /// A deserializer that reads its inner one as a binary format would: not human-readable, so
    /// it reads a value by the shape asked for, as an enum.
    struct NotHumanReadable<D>(D);

    impl<'de, D: Deserializer<'de>> Deserializer<'de> for NotHumanReadable<D> {
        type Error = D::Error;

        fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
            Err(serde::de::Error::custom(
                "a binary format cannot deserialize_any",
            ))
        }

        fn deserialize_enum<V: Visitor<'de>>(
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

    /// A binary format reads `ExpiryHandling` in its derived form, as a variant, and so cannot
    /// read the bare `"Engine"`, which only a human-readable format was ever written with.
    #[test]
    fn expiry_handling_binary_format_reads_the_derived_form() {
        for handling in [
            ExpiryHandling::Engine(LongOptionExpiry::Exercise),
            ExpiryHandling::Engine(LongOptionExpiry::Lapse),
            ExpiryHandling::Venue,
        ] {
            let written = serde_json::to_value(handling).unwrap();
            assert_eq!(
                ExpiryHandling::deserialize(NotHumanReadable(&written)).unwrap(),
                handling
            );
        }
        let bare_engine = serde_json::Value::String("Engine".to_owned());
        assert!(ExpiryHandling::deserialize(NotHumanReadable(&bare_engine)).is_err());
    }

    #[test]
    fn expiry_handling_defaults_to_the_engine_exercising() {
        assert_eq!(
            ExpiryHandling::default(),
            ExpiryHandling::Engine(LongOptionExpiry::Exercise)
        );
    }
}
