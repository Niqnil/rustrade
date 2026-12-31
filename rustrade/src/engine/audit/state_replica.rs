use crate::{
    EngineEvent,
    engine::{
        EngineMeta, EngineOutput, Processor, SplitCommitContext,
        audit::{AuditTick, EngineAudit, ProcessAudit, context::EngineContext},
        classify_option_split, split_plan_position_mut,
        state::{
            EngineState,
            instrument::{ExpiryHandling, data::InstrumentDataState},
        },
    },
    execution::AccountStreamEvent,
};
use rustrade_integration::collection::none_one_or_many::NoneOneOrMany;
// (used by `update_from_event` to inspect the live engine's outputs)
use rustrade_data::{event::MarketEvent, streams::consumer::MarketStreamEvent};
use rustrade_execution::{AccountEvent, order::request::ReduceOnly, trade::TradeId};
use rustrade_instrument::{
    corporate_action::{CorporateActionKind, SplitRoundingPolicy},
    instrument::{InstrumentIndex, kind::InstrumentKind},
};
use rustrade_integration::Terminal;
use serde::{Deserialize, Serialize};
use std::{cell::Cell, fmt::Debug};
use tracing::{info, info_span};

/// The name of the span [`StateReplicaManager::run`] applies the audit stream inside, so a log
/// line the replica writes carries it as context.
///
/// [`ReplicaLogFilter`](crate::logging::ReplicaLogFilter) does not rely on it: a log filter can
/// disable the span (an INFO span under `RUST_LOG=warn`, or any span under a filter that names
/// only other targets), and the replica's lines would then be outside it.
pub const AUDIT_REPLICA_STATE_UPDATE_SPAN_NAME: &str = "audit_replica_state_update_span";

thread_local! {
    /// Whether this thread is applying an audit event to a replica, in
    /// [`StateReplicaManager::update_from_event`].
    static UPDATING_REPLICA: Cell<bool> = const { Cell::new(false) };
}

/// Whether this thread is applying an audit event to a replica: inside
/// [`StateReplicaManager::update_from_event`], directly or through [`StateReplicaManager::run`].
/// [`ReplicaLogFilter`](crate::logging::ReplicaLogFilter) drops what is logged then.
pub(crate) fn updating_replica() -> bool {
    UPDATING_REPLICA.get()
}

/// Marks this thread as [`updating_replica`] until dropped, restoring the previous mark, also on
/// unwind.
#[must_use = "the thread is marked only while the guard is held"]
pub(crate) struct UpdatingReplica {
    previous: bool,
}

impl UpdatingReplica {
    pub(crate) fn enter() -> Self {
        Self {
            previous: UPDATING_REPLICA.replace(true),
        }
    }
}

impl Drop for UpdatingReplica {
    fn drop(&mut self) {
        UPDATING_REPLICA.set(self.previous);
    }
}

/// Manages a replica of an `EngineState` instance by processing AuditStream events produced by
/// the `Engine`.
///
/// Useful for supporting non-hot path trading system components such as UIs, web apps, etc.
///
/// # In-flight requests are not mirrored
///
/// The live engine records each open and cancel request it sends as in flight, on its orders and
/// in its instrument data, before the venue has answered. The replica records none of them,
/// whatever sent them; that includes the cancels a `ContractExpiry` sends before it fails to
/// settle for want of a price. So until the venue answers, the replica can lack an order the
/// engine has just opened and still show as open an order the engine is cancelling. It catches up
/// from the venue's answer on the account stream: an active order snapshot inserts an order it
/// does not hold, and a cancel confirmation or fill updates it as on the live engine.
///
/// Nor does it learn which orders were sent reduce-only. It cuts a reduce-only fill as the
/// engine did because the engine's [`EngineOutput::ReduceOnlyCapped`] output names each fill it
/// cut.
///
/// # Logging
///
/// The replica applies each event through the same `EngineState` methods as the engine, so
/// whatever they log, the replica logs again. While [`update_from_event`](Self::update_from_event)
/// applies an event, called directly or by [`run`](Self::run), it marks its thread, and
/// [`ReplicaLogFilter`](crate::logging::ReplicaLogFilter) drops every event logged on that thread
/// meanwhile, whatever the subscriber's level or target filters. That includes what your own
/// `GlobalData` and instrument data processors log as the replica applies an event, which they
/// already logged when the engine applied it. The [`logging`](crate::logging) initialisers install
/// that filter; add it to a subscriber you build yourself, or each line on that path is written
/// twice.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct StateReplicaManager<State, Updates> {
    pub meta_start: EngineMeta,
    pub state_replica: AuditTick<State, EngineContext>,
    pub updates: Updates,
}

impl<State, Updates> StateReplicaManager<State, Updates> {
    /// Construct a new `StateReplicaManager` using the provided `EngineState` snapshot as a seed.
    pub fn new(snapshot: AuditTick<State>, updates: Updates) -> Self {
        Self {
            meta_start: EngineMeta {
                time_start: snapshot.context.time,
                sequence: snapshot.context.sequence,
                // The replica seeds from a snapshot taken before any drain begins, and follows the
                // live Engine's stop decision via `ProcessAudit::shutdown` rather than tracking a
                // drain of its own.
                draining: false,
            },
            state_replica: snapshot,
            updates,
        }
    }
}

impl<GlobalData, InstrumentData, Updates>
    StateReplicaManager<EngineState<GlobalData, InstrumentData>, Updates>
where
    InstrumentData: InstrumentDataState,
    GlobalData: for<'a> Processor<&'a AccountEvent>
        + for<'a> Processor<&'a MarketEvent<InstrumentIndex, InstrumentData::MarketEventKind>>,
{
    /// Run the `StateReplicaManager`, managing a replica of an `EngineState` instance by processing
    /// AuditStream events produced by an `Engine`.
    pub fn run<OnDisable, OnDisconnect>(&mut self) -> Result<(), String>
    where
        Updates: Iterator<
            Item = AuditTick<
                EngineAudit<
                    EngineEvent<InstrumentData::MarketEventKind>,
                    EngineOutput<OnDisable, OnDisconnect>,
                >,
            >,
        >,
        OnDisable: Debug,
        OnDisconnect: Debug,
    {
        info!("StateReplicaManager running");

        // Context for the replica's log lines; `update_from_event` marks the thread for
        // `ReplicaLogFilter`, which a log filter cannot disable as it can this span.
        let audit_span = info_span!(AUDIT_REPLICA_STATE_UPDATE_SPAN_NAME);
        let audit_span_guard = audit_span.enter();

        let shutdown_audit = loop {
            let Some(AuditTick {
                event: EngineAudit::Process(audit),
                context,
            }) = self.updates.next()
            else {
                break "FeedEnded";
            };

            if self.state_replica.context.sequence >= context.sequence {
                continue;
            } else {
                self.validate_and_update_context(context)?;
            }

            let shutdown = audit.is_terminal();

            let ProcessAudit { event, outputs, .. } = audit;
            self.update_from_event(event, &outputs);

            if shutdown {
                break "EngineEvent::Shutdown";
            }
        };

        drop(audit_span_guard);

        info!(%shutdown_audit, "AuditManager stopped");

        Ok(())
    }

    fn validate_and_update_context(&mut self, next: EngineContext) -> Result<(), String> {
        if self.state_replica.context.sequence.value() != next.sequence.value() - 1 {
            return Err(format!(
                "AuditManager | out-of-order AuditStream | next: {:?} does not follow from {:?}",
                next.sequence, self.state_replica.context.sequence,
            ));
        }

        self.state_replica.context = next;
        Ok(())
    }

    /// Updates the internal `EngineState` using the provided `EngineEvent` and the
    /// `outputs` produced by the live engine for that same event.
    ///
    /// # Two distinct replay strategies
    ///
    /// Different event types use different update strategies — intentionally:
    ///
    /// - **`OrderSnapshot`** (via `Account` arm): replays the event directly on the replica
    ///   state. This is correct because the replica can independently compute the same state
    ///   transition as the live engine (order state machine is deterministic given the event).
    ///   Deferred fill replay also runs here, as it does for an account snapshot and a cancel
    ///   answer, with the one input from `outputs` that `Trade` takes (below).
    ///
    /// - **`Trade`** (via `Account` arm): replayed like `OrderSnapshot`, with one input taken
    ///   from `outputs`: the fills the live engine cut as reduce-only, which its
    ///   `ReduceOnlyCapped` outputs name. Whether an order was reduce-only is known only from the
    ///   request the engine sent, which the replica does not record (see the type's docs).
    ///
    /// - **`ContractExpiry`**: consults `outputs` from the live engine rather than replaying
    ///   the event. This is necessary because `process_contract_expiry` is *conditional*: it
    ///   declines to settle (emitting `ContractExpiryNotSettled` and no exits) when the event names
    ///   an instrument the engine was not built with, the instrument never expires, or the
    ///   settlement price is unavailable. The replica mirrors the decision
    ///   by inspecting the `ContractExpiryNotSettled` and `PositionExit` outputs.
    ///
    /// - **`CorporateAction`**: a *hybrid*. `Position::apply_split` is deterministic, so the
    ///   adjustment (quantity / basis / unrealised PnL) is **event-replayed** for every position
    ///   from the payload — after re-running the same guards (unknown instrument / idempotency /
    ///   non-`Spot` / unsupported-kind, plus the ambiguous-target and pre-validation guards inside
    ///   the shared prepare pass, all of which skip without mutating). The Floor-to-zero **close**
    ///   is **output-mirrored** (like `ContractExpiry`): the live handler stamps the closing
    ///   `PositionExit.time_exit` with the engine clock's time, which the replica, having no clock,
    ///   cannot reproduce from the payload, so the replica removes the slot and folds the *live*
    ///   `PositionExit` into the tear sheet. Parity (incl. tear sheets) is asserted by the
    ///   replica-parity integration test, which guards against the live handler and this arm
    ///   drifting apart. The rescale of every tracked order is event-replayed too, from the same
    ///   prepare pass.
    ///
    /// Adding a new event type: choose event replay (deterministic transition) or output
    /// mirroring (conditional/non-deterministic) based on whether the replica can reproduce
    /// the live engine's branching from the event alone.
    ///
    /// # Logging
    ///
    /// Marks its thread while it runs, so that
    /// [`ReplicaLogFilter`](crate::logging::ReplicaLogFilter) drops the log lines the engine
    /// already wrote for this event. See the type's docs.
    pub fn update_from_event<OnDisable, OnDisconnect>(
        &mut self,
        event: EngineEvent<InstrumentData::MarketEventKind>,
        outputs: &NoneOneOrMany<EngineOutput<OnDisable, OnDisconnect>>,
    ) {
        let _updating = UpdatingReplica::enter();
        match event {
            EngineEvent::Shutdown(_) | EngineEvent::Command(_) => {
                // No action required
            }
            EngineEvent::TradingStateUpdate(trading_state) => {
                let _audit = self
                    .replica_engine_state_mut()
                    .trading
                    .update(trading_state);
            }
            // The three `UntrackedExchange` results below are event-replayed, not output-mirrored:
            // the replica's `ConnectivityStates` is a clone of the live engine's, so the same
            // lookup against the same map reaches the same verdict from the event alone. On `Err`
            // the live engine mutated nothing, and so does the replica — discarding the result
            // *is* the mirror. (The live engine already emitted the observable and logged it; the
            // replica mirrors state, not outputs.)
            EngineEvent::Account(event) => match event {
                AccountStreamEvent::Reconnecting(exchange) => {
                    let _untracked = self
                        .replica_engine_state_mut()
                        .update_from_account_reconnecting(&exchange);
                }
                // The fills the live engine cut as reduce-only, and what their orders were sent
                // as: the replica records no request in flight, so it cannot find either itself
                // (see `replay_account`).
                AccountStreamEvent::Item(event) => {
                    let reduce_only_fills: Vec<(InstrumentIndex, TradeId, ReduceOnly)> = outputs
                        .iter()
                        .filter_map(|output| match output {
                            EngineOutput::ReduceOnlyCapped(capped) => Some((
                                capped.instrument,
                                capped.trade_id.clone(),
                                capped.reduce_only,
                            )),
                            _ => None,
                        })
                        .collect();
                    let _applied = self
                        .replica_engine_state_mut()
                        .replay_account(&event, &reduce_only_fills);
                }
            },
            EngineEvent::Market(event) => match event {
                MarketStreamEvent::Reconnecting(exchange) => {
                    let _untracked = self
                        .replica_engine_state_mut()
                        .connectivity
                        .update_from_market_reconnecting(&exchange);
                }
                MarketStreamEvent::Item(event) => {
                    let _untracked = self.replica_engine_state_mut().update_from_market(&event);
                }
            },
            EngineEvent::ContractExpiry(key) => {
                // The live engine's `process_contract_expiry` is conditional: it may decline
                // to settle, closing no position and leaving `expiration_processed` unset. The
                // replica mirrors this by deciding from the outputs of *this* audit tick:
                //
                // - `ContractExpiryNotSettled` for this instrument → the instrument is unknown to
                //   the engine, never expires, or the settlement price was unavailable → leave
                //   state untouched. Checked first: an unknown index must not reach the lookup
                //   below, and a never-expiring instrument with no position must not fall through
                //   to the empty-branch arm below and be marked processed.
                // - Already `expiration_processed` → the live engine skipped the duplicate
                //   without touching state → neither does the replica.
                // - Any `PositionExit` output → live engine processed expiry → clear
                //   positions and mark processed.
                // - No `PositionExit` outputs but instrument has no positions, or the venue
                //   settles it (`ExpiryHandling::Venue`) → live engine took the no-settlement
                //   branch and marked it processed → mark only, leaving any position for the
                //   venue's trades.
                let not_settled = outputs.iter().any(|o| {
                    matches!(
                        o,
                        EngineOutput::ContractExpiryNotSettled { instrument, .. }
                            if *instrument == key
                    )
                });
                if not_settled {
                    return;
                }
                let state = self.replica_engine_state_mut();
                let instrument_state = state.instruments.instrument_index_mut(&key);
                if instrument_state.expiration_processed {
                    return;
                }
                let any_exit = outputs
                    .iter()
                    .any(|o| matches!(o, EngineOutput::PositionExit(_)));
                // Mirror the live engine's per-position loop: remove exactly the
                // positions that were reported as exited via PositionExit outputs,
                // rather than clearing all positions atomically. This ensures the
                // replica stays correct even if the live engine's loop skips a
                // position slot (e.g., due to a race condition or future partial-
                // settlement logic).
                if any_exit {
                    for output in outputs.iter() {
                        if let EngineOutput::PositionExit(exit) = output {
                            // Guard: only remove positions that belong to the expiring
                            // instrument. Without this, if ContractExpiry ever produces
                            // PositionExit outputs for other instruments (e.g. future
                            // cross-instrument settlement logic), we would call
                            // shift_remove on the wrong instrument's position map.
                            if exit.instrument == key {
                                // `remove_ended` also moves the history start, as the live
                                // settlement fill does.
                                let _ = instrument_state
                                    .position
                                    .remove_ended(&exit.position_id, exit.time_exit);
                                // Fold the live exit into the tear sheet, as the live handler does.
                                instrument_state.tear_sheet.update_from_position(exit);
                            }
                        }
                    }
                    // Eagerly clear orders in replica: cancel acks for expiry-cancelled
                    // orders arrive async in the live engine (and are processed benignly),
                    // but the replica doesn't need to process them.
                    instrument_state.orders.clear();
                    instrument_state.clear_order_routing();
                    instrument_state.expiration_processed = true;
                } else if instrument_state.position.positions.is_empty()
                    || instrument_state.expiry_handling == ExpiryHandling::Venue
                {
                    instrument_state.orders.clear();
                    instrument_state.clear_order_routing();
                    instrument_state.expiration_processed = true;
                }
            }
            EngineEvent::CorporateAction {
                id,
                instrument,
                kind,
                policy,
                effective_time,
            } => {
                // Hybrid replay (mirrors the live `process_corporate_action`):
                //  - the split rescale is deterministic ⇒ event-replay it for every position
                //    (commit the shared `prepare_corporate_action_split` plan via `commit_split`)
                //    to reproduce the quantity / basis / unrealised-PnL adjustment exactly.
                //  - the Floor-to-zero close is OUTPUT-MIRRORED (like the `ContractExpiry` arm),
                //    because the live handler stamps the closing `PositionExit.time_exit` with
                //    the engine clock's time, which the replica, having no clock, cannot reproduce
                //    from the payload. Folding the *live* exit keeps tear-sheet parity
                //    exact. Keep this branch structurally symmetric with the live handler — the
                //    replica-parity test fails if they drift. Warnings are intentionally omitted
                //    (the live engine already logged them for this event).

                // Guards — each skips WITHOUT mutating or recording `id`, exactly as the live
                // handler does, so the replica never applies an action the live engine rejected.
                let instruments = &self.replica_engine_state().instruments;
                // An index this engine was not built with: the live engine rejected it untouched.
                let Some(instrument_state) = instruments.get_index(&instrument) else {
                    return;
                };
                // Idempotency: already applied (the set mirrors the live engine's).
                if instrument_state.corporate_actions_processed.contains(&id) {
                    return;
                }
                // Unsupported instrument kind (checked first, like the live handler): equity
                // splits only apply to the deliverable equity. `id` not recorded ⇒ retryable.
                // Shares `split_eligible_target` with the live handler so the two cannot drift.
                let Some(split_target) = instruments.split_eligible_target(&instrument) else {
                    return;
                };
                let ratio = match &kind {
                    CorporateActionKind::StockSplit { ratio } => *ratio,
                    // Put back by the same prepare and commit the live handler calls, so the two
                    // cannot drift. The live engine reported and logged it.
                    CorporateActionKind::UndoStockSplit { id: undone } => {
                        if let Ok(plan) = split_target.prepare_split_undo(undone) {
                            let _ = self
                                .replica_engine_state_mut()
                                .instruments
                                .commit_split_undo(&id, plan);
                        }
                        return;
                    }
                    // Unsupported action kind — the compiler-mandated arm for the
                    // `#[non_exhaustive]` `CorporateActionKind`. `id` not recorded.
                    _ => return,
                };
                // The typed `SplitRatio` (`ratio`) threads into `prepare_corporate_action_split`
                // and each `commit_split`; the split arithmetic (including the option strike
                // division) now lives in the shared prepare pass, so — like the live handler — the
                // replica no longer extracts the inner `Decimal` here.

                // Classify for option handling ONCE, up front (mirrors the live handler's Step 2c),
                // via the shared `classify_option_split` so the replica and the live handler collapse
                // `SplitAdjustmentKind` into the same Standard→adjust-in-place decision by
                // construction. Only a Standard split mutates option state here; NonStandard, any
                // future `#[non_exhaustive]` variant, and the unreachable non-split (all `Err(_)` ⇒
                // `false`) deliberately skip — the live handler emits only a signal output for them,
                // which the replica (mirroring state, not outputs) has nothing to apply. No `warn!`
                // (the live engine already logged it). Hoisted above the mutation so pre-validation
                // and application share one classification and cannot drift.
                let adjust_options_in_place = classify_option_split(&kind).unwrap_or(false);

                // Pre-compute the whole action BEFORE mutating anything, mirroring the live
                // handler's Step 2c: if the live engine rejected it (an ambiguous split target, a
                // Decimal overflow — equity, option strike, or option position — or a corrupted
                // option contract count) it recorded no `id` and mutated nothing, so the replica
                // must do the same or state parity drifts. Single-sourced via the same
                // `prepare_corporate_action_split` the live handler calls, so both reach the
                // identical accept/reject decision AND the identical committed values — including
                // which options are excluded as already-adjusted by this `id`. No output emitted —
                // the replica mirrors state, and the live engine already logged the rejection.
                let split_plan = match split_target.prepare_corporate_action_split(
                    &id,
                    ratio,
                    policy,
                    effective_time,
                    adjust_options_in_place,
                ) {
                    Ok(plan) => plan,
                    Err(_) => return,
                };

                // Rescale the equity's tracked orders (mirrors the live handler's Step 3). The
                // replica tracks the same orders from the same reports, so the shared prepare pass
                // rescaled exactly the orders it holds. The before/after terms feed only the live
                // observable.
                let instrument_state = self
                    .replica_engine_state_mut()
                    .instruments
                    .instrument_index_mut(&instrument);
                let _ = instrument_state
                    .orders
                    .commit_split(split_plan.equity_orders);

                // Restate the held market, then read the last price for the eager `pnl_unrealised`
                // recompute, as the live handler does. Identical here because the replica replayed
                // the same market data.
                instrument_state
                    .data
                    .apply_split(ratio, policy, effective_time);
                let last_price = instrument_state.data.price();

                // Commit the split to ALL positions (N in Hedging), driving from the plan's
                // pre-computed rescales (mirrors the live handler). The plan already carries owned
                // ids, so no separate collection is needed to avoid the per-position re-borrow.
                for (pos_id, prepared) in split_plan.equity_positions {
                    let instrument_state = self
                        .replica_engine_state_mut()
                        .instruments
                        .instrument_index_mut(&instrument);
                    // Fail loudly on a missing id (see `split_plan_position_mut`): the plan collected
                    // `pos_id` from this same replayed map, so a miss is plan/state corruption that
                    // must crash rather than let replica state drift from the live engine.
                    let position = split_plan_position_mut(
                        &mut instrument_state.position.positions,
                        &pos_id,
                        SplitCommitContext {
                            leg: "replica equity",
                            instrument: &instrument,
                            id: &id,
                            ratio,
                        },
                    );
                    // Infallible: the shared prepare pass already computed (and overflow-checked)
                    // this position's rescale into `prepared`. The replica discards the returned
                    // `SplitResult` — it mirrors state, not outputs.
                    position.commit_split(prepared, last_price);
                }

                // Mirror Floor-to-zero closes from the live `PositionExit` outputs: remove the slot
                // and fold the live exit into the tear sheet (carrying the live `time_exit`).
                for output in outputs.iter() {
                    if let EngineOutput::PositionExit(exit) = output
                        && exit.instrument == instrument
                    {
                        let instrument_state = self
                            .replica_engine_state_mut()
                            .instruments
                            .instrument_index_mut(&instrument);
                        let _ = instrument_state
                            .position
                            .remove_ended(&exit.position_id, exit.time_exit);
                        instrument_state.tear_sheet.update_from_position(exit);
                        // Mirror the live handler's Hedging fill-routing prune on floor-to-zero
                        // (engine/mod.rs): drop the now-dangling `cid → removed_pos_id` mapping by
                        // VALUE. Without this, the replica retains a stale routing entry the live
                        // engine has already pruned, so the full-state `assert_eq!` over
                        // `InstrumentState` (which includes `position_ids`) diverges for any
                        // `OmsMode::Hedging` position floored to zero by a reverse split.
                        instrument_state
                            .position_ids
                            .retain(|_, mapped| *mapped != exit.position_id);
                    }
                }

                // Standard option adjustment (mirrors the live handler's option-handling step).
                // For a STANDARD (whole-number forward) split, the engine adjusts each option on
                // this underlying: the pre-computed post-split strike is assigned and each held
                // position is committed via `commit_split`. This is fully deterministic (the shared
                // prepare pass already overflow-checked the strike; commit reads the option's own
                // replayed price), so it is PURE event-replay — options never floor-to-zero on a
                // forward split, so no output-mirror is needed (unlike the equity Floor-to-zero
                // close above). NON-standard splits leave options untouched (the live handler only
                // emits a signal and mutates no option state), so this whole block is skipped.
                // Branches on `adjust_options_in_place` computed up front (see the hoist above).
                if adjust_options_in_place {
                    // Drive from the pre-computed `SplitPlan` (mirrors the live handler): one
                    // `OptionSplitPlan` per registered option on the underlying (held OR unheld),
                    // carrying the CHECKED post-split strike and a `PreparedSplit` per held position.
                    // No re-scan and no in-place `strike /=` — the shared prepare pass already
                    // overflow-checked the strike division, so the replica commits it infallibly.
                    // Unheld options get the strike fix only; held options additionally commit each
                    // per-position rescale.
                    for opt_plan in split_plan.options {
                        let opt_key = opt_plan.key;
                        let option_state = self
                            .replica_engine_state_mut()
                            .instruments
                            .instrument_index_mut(&opt_key);
                        // Mirror the live handler's loud unreachable: the plan carried only Option
                        // instruments, so a non-Option here is corruption — fail observably rather
                        // than commit a position rescale without adjusting the strike.
                        let InstrumentKind::Option(ref mut contract) = option_state.instrument.kind
                        else {
                            unreachable!(
                                "replica: SplitPlan carried a non-Option instrument {opt_key:?} \
                                 (id={id}, ratio={ratio})"
                            );
                        };
                        contract.strike = opt_plan.strike_post_split;

                        // Record `id` on the OPTION's own set (mirrors the live handler): the
                        // replica's `InstrumentState` is asserted field-for-field against the live
                        // engine's, and this set now gates whether a later delivery of the same
                        // action re-adjusts the option — so omitting it would both fail parity and
                        // let the replica double-divide a strike the live engine skipped. Written
                        // before the unheld early-out, exactly as the live handler does.
                        option_state.corporate_actions_processed.insert(id.clone());
                        option_state.last_split = Some(Box::new(opt_plan.record));

                        // Rescale the option's tracked orders, held or unheld (mirrors the live
                        // handler, which does so before its unheld early-out).
                        let _ = option_state.orders.commit_split(opt_plan.orders);

                        // Restate the option's held market, held or unheld (mirrors the live
                        // handler).
                        option_state.data.apply_split(
                            ratio,
                            SplitRoundingPolicy::Fractional,
                            effective_time,
                        );

                        // Unheld option: strike correction and order rescale are the whole job,
                        // mirroring the live handler.
                        if opt_plan.positions.is_empty() {
                            continue;
                        }
                        let option_last_price = option_state.data.price();
                        for (pos_id, prepared) in opt_plan.positions {
                            // Fail loudly on a missing id (see `split_plan_position_mut`), mirroring
                            // the live handler.
                            let position = split_plan_position_mut(
                                &mut option_state.position.positions,
                                &pos_id,
                                SplitCommitContext {
                                    leg: "replica option",
                                    instrument: &opt_key,
                                    id: &id,
                                    ratio,
                                },
                            );
                            // Infallible: the shared prepare pass pre-computed this option leg's
                            // rescale into `prepared` (with `Fractional`, as the live handler does —
                            // the equity's whole-share-lot policy does not govern option legs). The
                            // replica discards the returned `SplitResult` — it mirrors state.
                            position.commit_split(prepared, option_last_price);
                        }
                    }
                }

                // Record `id` and what the split changed — the action has now been applied
                // (mirrors the live handler).
                let instrument_state = self
                    .replica_engine_state_mut()
                    .instruments
                    .instrument_index_mut(&instrument);
                instrument_state.corporate_actions_processed.insert(id);
                instrument_state.last_split = Some(Box::new(split_plan.equity_record));
            }
        }
    }

    /// Returns a reference to the `EngineState` replica.
    pub fn replica_engine_state(&self) -> &EngineState<GlobalData, InstrumentData> {
        &self.state_replica.event
    }

    fn replica_engine_state_mut(&mut self) -> &mut EngineState<GlobalData, InstrumentData> {
        &mut self.state_replica.event
    }
}
