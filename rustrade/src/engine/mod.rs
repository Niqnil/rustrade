use crate::{
    EngineEvent, Sequence,
    engine::{
        action::{
            ActionOutput,
            cancel_orders::CancelOrders,
            close_positions::ClosePositions,
            generate_algo_orders::{GenerateAlgoOrders, GenerateAlgoOrdersOutput},
        },
        audit::{AuditTick, Auditor, EngineAudit, ProcessAudit, context::EngineContext},
        clock::EngineClock,
        command::Command,
        execution_tx::ExecutionTxMap,
        in_flight::{InFlightDeadlines, InFlightOverdue, InFlightWatch},
        order_deadline::{AwaitingAck, OrderDeadlineOutput},
        state::{
            EngineState,
            connectivity::UntrackedExchange,
            fee::FeeConversion,
            instrument::{
                AccountEventApplied, CashFlowRouted, ExpiryHandling, FillBooked, LongOptionExpiry,
                OptionSplitPlan, ReduceOnlyCapped, SplitUndoPlan, data::InstrumentDataState,
                filter::InstrumentFilter,
            },
            order::{
                applied::{OrderAdopted, OrderNotAdopted, OrderReplaced},
                in_flight_recorder::InFlightRequestRecorder,
                manager::OrderManager,
                split::SplitSource,
                terms::{OrderTerms, OrderTermsChanged, OrderTermsDiverged},
            },
            position::{
                EngineCheckpoint, Position, PositionDrift, PositionExited, PositionId,
                SplitRoundingPolicy, TradeOutcome,
            },
            trading::TradingState,
        },
    },
    execution::{AccountStreamEvent, request::ExecutionRequest},
    risk::RiskManager,
    shutdown::{Shutdown, SyncShutdown},
    statistic::summary::TradingSummaryGenerator,
    strategy::{
        algo::AlgoStrategy,
        cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::ClosePositionsStrategy,
        on_disconnect::{Disconnect, OnDisconnectStrategy},
        on_trading_disabled::OnTradingDisabled,
    },
};
use derive_more::Constructor;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_data::{event::MarketEvent, streams::consumer::MarketStreamEvent};
use rustrade_execution::{
    AccountConnection, AccountEvent, AccountEventKind,
    corporate_action::VenueCorporateAction,
    order::{Order, id::ClientOrderId},
    trade::{AssetFees, Trade, TradeId, TradeOrigin},
};
use rustrade_instrument::{
    Side,
    asset::AssetIndex,
    corporate_action::{CorporateActionKind, SplitAdjustmentKind, SplitRatio},
    exchange::ExchangeIndex,
    instrument::{
        Instrument, InstrumentIndex,
        kind::{InstrumentKind, option::OptionKind},
    },
};
use rustrade_integration::channel::Tx;
use rustrade_integration::collection::FnvIndexMap;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use std::fmt::Debug;
use tracing::{debug, info, warn};

/// Defines how the [`Engine`] actions a [`Command`], and the associated outputs.
pub mod action;

/// Defines an `Engine` audit types as well as utilities for handling the `Engine` `AuditStream`.
///
/// eg/ `StateReplicaManager` component can be used to maintain an `EngineState` replica.
pub mod audit;

/// Defines the [`EngineClock`] interface used to determine the current `Engine` time.
///
/// This flexibility enables back-testing runs to use approximately correct historical timestamps.
pub mod clock;

/// Defines an [`Engine`] [`Command`] - used to give trading directives to the `Engine` from an
/// external process (eg/ ClosePositions).
pub mod command;

/// Defines all possible errors that can occur in the [`Engine`].
pub mod error;

/// Defines the [`ExecutionTxMap`] interface that models a collection of transmitters used to route
/// can `ExecutionRequest` to the appropriate `ExecutionManagers`.
pub mod execution_tx;

// Documented by its own inner doc comment, which rustdoc would merge with an outer one here.
pub mod in_flight;

// Documented by its own inner doc comment, which rustdoc would merge with an outer one here.
pub mod order_deadline;

/// Defines all state used by the`Engine` to algorithmically trade.
///
/// eg/ `ConnectivityStates`, `AssetStates`, `InstrumentStates`, `Position`, etc.
pub mod state;

/// `Engine` runners for processing input `Events`.
///
/// eg/ `fn sync_run`, `fn sync_run_with_audit`, `fn async_run`, `fn async_run_with_audit`,
pub mod run;

/// Defines how a component processing an input Event and generates an appropriate Audit.
pub trait Processor<Event> {
    type Audit;
    fn process(&mut self, event: Event) -> Self::Audit;
}

/// Process and `Event` with the `Engine` and product an [`AuditTick`] of work done.
pub fn process_with_audit<Event, Engine>(
    engine: &mut Engine,
    event: Event,
) -> AuditTick<Engine::Audit, EngineContext>
where
    Engine: Processor<Event> + Auditor<Engine::Audit, Context = EngineContext>,
{
    let output = engine.process(event);
    engine.audit(output)
}

/// Algorithmic trading `Engine`.
///
/// The `Engine`:
/// * Processes input [`EngineEvent`] (or custom events if implemented).
/// * Maintains the internal [`EngineState`] (instrument data state, open orders, positions, etc.).
/// * Generates algo orders (if `TradingState::Enabled`).
///
/// # Type Parameters
/// * `Clock` - [`EngineClock`] implementation.
/// * `State` - Engine `State` implementation (eg/ [`EngineState`]).
/// * `ExecutionTxs` - [`ExecutionTxMap`] implementation for sending execution requests.
/// * `Strategy` - Trading Strategy implementation (see [`super::strategy`]).
/// * `Risk` - [`RiskManager`] implementation.
///
/// The execution transmitters are private: every order request reaches an exchange through the
/// engine's own actions, which validate it and record it as in flight. Construct an `Engine`
/// with [`Engine::new`].
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Engine<Clock, State, ExecutionTxs, Strategy, Risk> {
    pub clock: Clock,
    pub meta: EngineMeta,
    pub state: State,
    /// Private so that no order request can be sent without the engine's in-flight tracking.
    execution_txs: ExecutionTxs,
    /// Flags orders in flight past their exchange's deadline (see [`InFlightDeadlines`]).
    in_flight: InFlightWatch,
    /// Orders whose `cancel_after` ran out before the venue acknowledged them (see
    /// [`order_deadline`]).
    awaiting_ack: AwaitingAck,
    pub strategy: Strategy,
    pub risk: Risk,
}

/// Running [`Engine`] metadata.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct EngineMeta {
    /// [`EngineClock`] start timestamp of the current [`Engine`] `run`.
    pub time_start: Timestamp,
    /// Monotonically increasing [`Sequence`] associated with the number of events processed.
    pub sequence: Sequence,

    /// Whether a [`Shutdown::AfterDrain`] is in progress.
    ///
    /// While set, the `Engine` generates no new orders and ends the run as soon as nothing is
    /// left in flight. Cleared by [`Engine::reset_metadata`].
    ///
    /// `#[serde(default)]` so metadata serialised before this field existed still loads.
    #[serde(default)]
    pub draining: bool,
}

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk>
    Processor<EngineEvent<InstrumentData::MarketEventKind>>
    for Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>
where
    Clock: EngineClock + for<'a> Processor<&'a EngineEvent<InstrumentData::MarketEventKind>>,
    InstrumentData: InstrumentDataState,
    GlobalData: for<'a> Processor<&'a AccountEvent>
        + for<'a> Processor<&'a MarketEvent<InstrumentIndex, InstrumentData::MarketEventKind>>,
    ExecutionTxs: ExecutionTxMap<ExchangeIndex, InstrumentIndex>,
    Strategy: OnTradingDisabled<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Risk>
        + OnDisconnectStrategy<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Risk>
        + AlgoStrategy<State = EngineState<GlobalData, InstrumentData>>
        + ClosePositionsStrategy<State = EngineState<GlobalData, InstrumentData>>
        + CashFlowAttributionStrategy<State = EngineState<GlobalData, InstrumentData>>,
    Risk: RiskManager<State = EngineState<GlobalData, InstrumentData>>,
{
    type Audit = EngineAudit<
        EngineEvent<InstrumentData::MarketEventKind>,
        EngineOutput<Strategy::OnTradingDisabled, Strategy::OnDisconnect>,
    >;

    fn process(&mut self, mut event: EngineEvent<InstrumentData::MarketEventKind>) -> Self::Audit {
        self.clock.process(&event);

        // Before the event updates the state or is recorded in the audit, so a replica replaying
        // the audit applies the attributed flow as this engine does.
        if let EngineEvent::Account(AccountStreamEvent::Item(account)) = &mut event {
            self.attribute_cash_flow(account);
        }

        // Whether this event may provoke new algo orders. `ContractExpiry` and `CorporateAction`
        // are engine-driven settlements that apply regardless of `TradingState` and never do.
        let mut generates_algo_orders = true;

        let process_audit = match &event {
            EngineEvent::Shutdown(Shutdown::Immediate) => return EngineAudit::process(event),
            EngineEvent::Shutdown(Shutdown::AfterDrain) => {
                // Stop generating new orders, and tell every ExecutionManager to drain. The run
                // ends when the account feed ends, not here: each manager finishes its in-flight
                // requests, forwards the account events those produced, and only then closes its
                // channel, which ends the feed and terminates this Engine with `FeedEnded`.
                //
                // The Engine deliberately does *not* decide the moment itself. Its only local
                // signal is request quiescence, and a response resolves an in-flight request
                // before the trade that opens the position has necessarily been read — stopping
                // on it truncated the trade and balance ledgers by a varying amount every run.
                self.meta.draining = true;
                // The drivers drop their deadlines too: they accept no more requests, so a cancel
                // could not reach the venue.
                self.awaiting_ack = AwaitingAck::default();
                self.drain_execution();
                return EngineAudit::process(event);
            }
            EngineEvent::Command(command) => {
                let output = self.action(command);

                if let Some(unrecoverable) = output.unrecoverable_errors() {
                    return EngineAudit::process_with_output_and_errs(event, unrecoverable, output);
                } else {
                    ProcessAudit::with_output(event, output)
                }
            }
            EngineEvent::TradingStateUpdate(trading_state) => {
                let trading_disabled = self.update_from_trading_state_update(*trading_state);
                ProcessAudit::with_trading_state_update(event, trading_disabled)
            }
            EngineEvent::Account(account) => {
                let output = self.update_from_account_stream(account);
                // The venue applied a corporate action: the engine applies it to its own state
                // here, where the venue's stream puts it. As for one injected, below.
                let action = match &output {
                    UpdateFromAccountOutput::CorporateAction(action) => {
                        Some(self.process_venue_corporate_action(action))
                    }
                    _ => None,
                };
                let mut audit = ProcessAudit::with_account_update(event, output);
                if let Some(outputs) = action {
                    for output in outputs {
                        audit = audit.add_output(output);
                    }
                    generates_algo_orders = false;
                }
                audit
            }
            EngineEvent::Market(market) => {
                let output = self.update_from_market_stream(market);
                ProcessAudit::with_market_update(event, output)
            }
            EngineEvent::ContractExpiry(key) => {
                let outputs = self.process_contract_expiry(key);
                // Fold each output into the audit: a FillBooked and a PositionExit per closed
                // position (0 or 1 in Netting mode, up to N in Hedging mode), or a single
                // ContractExpiryNotSettled.
                let mut audit = ProcessAudit::with_event(event);
                for output in outputs {
                    audit = audit.add_output(output);
                }
                // ContractExpiry settles regardless of TradingState and does not
                // trigger algo order generation.
                generates_algo_orders = false;
                audit
            }
            EngineEvent::CorporateAction {
                id,
                instrument,
                kind,
                policy,
                effective_time,
            } => {
                let outputs =
                    self.process_corporate_action(id, instrument, kind, *policy, *effective_time);
                // Fold each observable output (SplitRemainder / OpenOrdersAtSplit /
                // OptionPositionAdjustedForSplit / OptionPositionsRequireIdentityChange /
                // PositionExit / UnsupportedCorporateAction) into the audit. Like ContractExpiry, a
                // corporate action is engine-driven and settles regardless of TradingState.
                let mut audit = ProcessAudit::with_event(event);
                for output in outputs {
                    audit = audit.add_output(output);
                }
                generates_algo_orders = false;
                audit
            }
        };

        // After the event, so an order the event answered is not flagged; before the drain check,
        // which returns early, so an order stranded during a drain is still flagged. The arms
        // that return early above skip the check until the next event.
        let mut process_audit = process_audit;
        for overdue in self.flag_overdue_in_flight() {
            process_audit = process_audit.add_output(EngineOutput::InFlightOverdue(overdue));
        }

        // Also before the drain check, so a deadline that reaches a draining engine is reported,
        // although it sends nothing. Whatever the trading state: a cancel only takes risk off. An
        // order acknowledged by this event is cancelled first, then a deadline this event carries.
        for output in self.cancel_acknowledged_past_deadline() {
            process_audit = order_deadline::add_to_audit(process_audit, output);
        }
        if let EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            kind: AccountEventKind::OrderDeadline(deadline),
            ..
        })) = &process_audit.event
        {
            let output = self.on_order_deadline(deadline);
            process_audit = order_deadline::add_to_audit(process_audit, output);
        }

        // A drain in progress outranks everything below: no new orders. The run is *not* ended
        // here — see the `Shutdown::AfterDrain` arm above for why the execution side owns that
        // decision.
        if self.meta.draining {
            return EngineAudit::from(process_audit);
        }

        if generates_algo_orders && matches!(self.state.trading, TradingState::Enabled) {
            let output = self.generate_algo_orders();

            if output.is_empty() {
                EngineAudit::from(process_audit)
            } else if let Some(unrecoverable) = output.unrecoverable_errors() {
                EngineAudit::Process(process_audit.add_errors(unrecoverable))
            } else {
                EngineAudit::from(process_audit.add_output(output))
            }
        } else {
            EngineAudit::from(process_audit)
        }
    }
}

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk> SyncShutdown
    for Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>
where
    ExecutionTxs: ExecutionTxMap,
{
    type Result = ();

    fn shutdown(&mut self) -> Self::Result {
        self.execution_txs.iter().for_each(|execution_tx| {
            let _send_result = execution_tx.send(ExecutionRequest::Shutdown);
        });
    }
}

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk>
    Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>
{
    /// Ask the `Strategy` which position an account-level [`CashFlow`](AccountEventKind::CashFlow)
    /// belongs to, and set its `instrument` to the answer.
    ///
    /// Does nothing for any other event, or for a flow that already names an instrument. An answer
    /// that names no instrument this state tracks on the flow's exchange is logged and ignored.
    /// See [`CashFlowAttributionStrategy::attribute_cash_flow`].
    ///
    /// [`Engine::process`](Processor::process) calls this on the event of each
    /// [`AccountStreamEvent::Item`]. A caller that drives the `Engine` by hand, through
    /// [`Engine::update_from_account_stream`], calls it first: before `update_from_account_stream`,
    /// and before recording the event in any audit it keeps, so the recorded event carries the
    /// instrument the state applied. It can pass every account event, since any other kind is left
    /// alone.
    ///
    /// Call it once per event. A flow it attributed is not asked about again, but a flow left on
    /// the account is asked about again on every call.
    pub fn attribute_cash_flow(&mut self, event: &mut AccountEvent)
    where
        Strategy: CashFlowAttributionStrategy<State = EngineState<GlobalData, InstrumentData>>,
    {
        let AccountEvent {
            exchange,
            kind: AccountEventKind::CashFlow(flow),
        } = event
        else {
            return;
        };
        if flow.instrument.is_some() {
            return;
        }
        let Some(instrument) = self
            .strategy
            .attribute_cash_flow(&self.state, *exchange, flow)
        else {
            return;
        };
        match self.state.instruments.get_index(&instrument) {
            Some(state) if state.instrument.exchange == *exchange => {
                debug!(
                    ?exchange,
                    ?instrument,
                    kind = ?flow.kind,
                    asset = ?flow.asset,
                    amount = %flow.amount,
                    "strategy attributed account-level cash flow to instrument",
                );
                flow.instrument = Some(instrument);
            }
            tracked => warn!(
                ?exchange,
                ?instrument,
                instrument_exchange = ?tracked.map(|state| state.instrument.exchange),
                kind = ?flow.kind,
                asset = ?flow.asset,
                amount = %flow.amount,
                "strategy attributed account-level cash flow to an instrument not tracked on its \
                 exchange — left on the account",
            ),
        }
    }

    /// Flag the orders whose request has newly passed its exchange's in-flight deadline.
    fn flag_overdue_in_flight(&mut self) -> Vec<InFlightOverdue>
    where
        Clock: EngineClock,
    {
        let clock = &self.clock;
        self.in_flight.check(
            || clock.instant(),
            || clock.time(),
            self.state.instruments.instruments(&InstrumentFilter::None),
        )
    }

    /// Tell every `ExecutionManager` to finish what it has in flight and then stop.
    ///
    /// Sends [`ExecutionRequest::Drain`], the graceful counterpart to the
    /// [`ExecutionRequest::Shutdown`] that [`SyncShutdown::shutdown`] sends. Used on entry to a
    /// [`Shutdown::AfterDrain`]: the managers, not the
    /// `Engine`, decide when the run has genuinely finished, because only they can see whether the
    /// account events belonging to a completed request have been read yet.
    ///
    /// Send failures are ignored — a manager that has already stopped needs no telling.
    ///
    /// [`Shutdown::AfterDrain`]: crate::shutdown::Shutdown::AfterDrain
    pub fn drain_execution(&self)
    where
        ExecutionTxs: ExecutionTxMap,
    {
        self.execution_txs.iter().for_each(|execution_tx| {
            let _send_result = execution_tx.send(ExecutionRequest::Drain);
        });
    }

    /// Action an `Engine` [`Command`], producing an [`ActionOutput`] of work done.
    pub fn action(&mut self, command: &Command) -> ActionOutput
    where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState + InFlightRequestRecorder,
        ExecutionTxs: ExecutionTxMap,
        Strategy: ClosePositionsStrategy<State = EngineState<GlobalData, InstrumentData>>,
        Risk: RiskManager,
    {
        match &command {
            Command::SendCancelRequests(requests) => {
                debug!(
                    ?requests,
                    "Engine actioning user Command::SendCancelRequests"
                );
                ActionOutput::CancelOrders(self.send_cancel_requests(requests.clone()))
            }
            Command::SendOpenRequests(requests) => {
                debug!(?requests, "Engine actioning user Command::SendOpenRequests");
                // Stamped like any other open the Engine emits -- a user command is no less a
                // decision point than an algo order, and a simulated venue needs a price for it
                // just the same. See `MarketSnapshotSource`.
                ActionOutput::OpenOrders(self.send_open_requests(requests.clone()))
            }
            Command::SendCancelThenOpenRequests(groups) => {
                debug!(
                    ?groups,
                    "Engine actioning user Command::SendCancelThenOpenRequests"
                );
                // Opens stamped like those of `SendOpenRequests`, for the same reason.
                ActionOutput::CancelThenOpens(self.send_cancel_then_open_requests(groups.clone()))
            }
            Command::SendAmendRequests(amends) => {
                debug!(?amends, "Engine actioning user Command::SendAmendRequests");
                ActionOutput::Amends(self.send_amend_requests(amends.clone()))
            }
            Command::ClosePositions(filter) => {
                debug!(?filter, "Engine actioning user Command::ClosePositions");
                ActionOutput::ClosePositions(self.close_positions(filter))
            }
            Command::CancelOrders(filter) => {
                debug!(?filter, "Engine actioning user Command::CancelOrders");
                ActionOutput::CancelOrders(self.cancel_orders(filter))
            }
        }
    }

    /// Update the `Engine` [`TradingState`].
    ///
    /// If the `TradingState` transitions to `TradingState::Disabled`, the `Engine` will call
    /// the configured [`OnTradingDisabled`] strategy logic.
    pub fn update_from_trading_state_update(
        &mut self,
        update: TradingState,
    ) -> Option<Strategy::OnTradingDisabled>
    where
        Strategy:
            OnTradingDisabled<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Risk>,
    {
        self.state
            .trading
            .update(update)
            .transitioned_to_disabled()
            .then(|| Strategy::on_trading_disabled(self))
    }

    /// Update the [`Engine`] from an [`AccountStreamEvent`].
    ///
    /// If the input `AccountStreamEvent` indicates the exchange execution link has disconnected,
    /// the `Engine` will call the configured [`OnDisconnectStrategy`] strategy logic: when the
    /// account stream ended, and when the client reports its connection
    /// [`Lost`](AccountConnection::Lost) with the stream still open.
    ///
    /// A cash flow returns [`UpdateFromAccountOutput::Applied`] with
    /// [`AccountEventApplied::cash_flow`] set: the instrument it went to and what applying it to
    /// carry did, or [`CashFlowRouted::Account`].
    ///
    /// Asks no [`CashFlowAttributionStrategy`]: [`Engine::process`](Processor::process) does that
    /// before calling this. A caller passing events here directly calls
    /// [`Engine::attribute_cash_flow`] on each account event first, or a cash flow on the account as
    /// a whole stays on the account unless its `instrument` is already set, and comes back as
    /// [`CashFlowRouted::Account`] even when the strategy would have attributed it.
    ///
    /// A [`CorporateAction`](AccountEventKind::CorporateAction) a venue announces is returned as
    /// [`UpdateFromAccountOutput::CorporateAction`], **not applied**.
    /// [`Engine::process`](Processor::process) passes it to
    /// [`Engine::process_venue_corporate_action`]. A caller passing events here directly does the
    /// same, or the engine stays on the scale from before the split.
    pub fn update_from_account_stream(
        &mut self,
        event: &AccountStreamEvent,
    ) -> UpdateFromAccountOutput<Strategy::OnDisconnect>
    where
        InstrumentData: InstrumentDataState,
        GlobalData: for<'a> Processor<&'a AccountEvent>,
        Strategy: OnDisconnectStrategy<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Risk>,
    {
        match event {
            AccountStreamEvent::Reconnecting(exchange) => {
                // An untracked exchange skips `on_disconnect` as well as the state update: the
                // strategy has no link to that venue to react to, and the engine's own health is
                // unaffected by one it never tracked.
                match self.state.update_from_account_reconnecting(exchange) {
                    Ok(()) => UpdateFromAccountOutput::OnDisconnect(Strategy::on_disconnect(
                        self,
                        *exchange,
                        Disconnect::AccountStream,
                    )),
                    Err(untracked) => UpdateFromAccountOutput::UntrackedExchange(untracked),
                }
            }
            AccountStreamEvent::Item(event) => {
                let applied = self.state.update_from_account(event);
                if let AccountEventKind::VenueCheckpoint(venue) = &event.kind {
                    // Every account event the venue sent before this one is applied, so the
                    // engine's positions are those the venue's snapshot holds.
                    return UpdateFromAccountOutput::Checkpoint(Box::new(EngineCheckpoint::new(
                        (**venue).clone(),
                        self.state.position_checkpoints(event.exchange),
                        self.state.corporate_action_checkpoints(event.exchange),
                    )));
                }
                if let AccountEventKind::CorporateAction(action) = &event.kind {
                    return UpdateFromAccountOutput::CorporateAction(action.clone());
                }
                if let AccountEventKind::Connection(AccountConnection::Lost) = &event.kind {
                    let exchange = self.state.connectivity.exchange_id(event.exchange);
                    return UpdateFromAccountOutput::OnDisconnect(Strategy::on_disconnect(
                        self,
                        exchange,
                        Disconnect::AccountConnection,
                    ));
                }
                let AccountEventKind::Snapshot(snapshot) = &event.kind else {
                    return if applied.is_empty() {
                        UpdateFromAccountOutput::None
                    } else {
                        UpdateFromAccountOutput::Applied(applied)
                    };
                };
                let drift = self.state.position_drift(snapshot);
                if drift.is_empty() && applied.is_empty() {
                    return UpdateFromAccountOutput::None;
                }
                for drift in &drift {
                    warn!(
                        exchange = ?event.exchange,
                        instrument = ?drift.instrument,
                        quantity_engine = %drift.quantity_engine,
                        quantity_venue = %drift.quantity_venue,
                        "venue account snapshot reports a different position than the engine holds"
                    );
                }
                UpdateFromAccountOutput::AccountSnapshot { drift, applied }
            }
        }
    }

    /// Update the [`Engine`] from a [`MarketStreamEvent`].
    ///
    /// If the input `MarketStreamEvent` indicates the exchange market data link has disconnected,
    /// the `Engine` will call the configured [`OnDisconnectStrategy`] strategy logic.
    pub fn update_from_market_stream(
        &mut self,
        event: &MarketStreamEvent<InstrumentIndex, InstrumentData::MarketEventKind>,
    ) -> UpdateFromMarketOutput<Strategy::OnDisconnect>
    where
        InstrumentData: InstrumentDataState,
        GlobalData:
            for<'a> Processor<&'a MarketEvent<InstrumentIndex, InstrumentData::MarketEventKind>>,
        Strategy: OnDisconnectStrategy<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Risk>,
    {
        match event {
            MarketStreamEvent::Reconnecting(exchange) => {
                // An untracked exchange skips `on_disconnect` as well as the state update — see the
                // equivalent account-stream arm above.
                match self
                    .state
                    .connectivity
                    .update_from_market_reconnecting(exchange)
                {
                    Ok(()) => UpdateFromMarketOutput::OnDisconnect(Strategy::on_disconnect(
                        self,
                        *exchange,
                        Disconnect::MarketStream,
                    )),
                    Err(untracked) => UpdateFromMarketOutput::UntrackedExchange(untracked),
                }
            }
            MarketStreamEvent::Item(event) => match self.state.update_from_market(event) {
                Ok(()) => UpdateFromMarketOutput::None,
                Err(untracked) => UpdateFromMarketOutput::UntrackedExchange(untracked),
            },
        }
    }

    /// Returns a [`TradingSummaryGenerator`] for the current trading session.
    pub fn trading_summary_generator(&self, risk_free_return: Decimal) -> TradingSummaryGenerator
    where
        Clock: EngineClock,
    {
        TradingSummaryGenerator::init(
            risk_free_return,
            self.meta.time_start,
            self.time(),
            &self.state.instruments,
            &self.state.assets,
        )
    }

    /// Processes a `ContractExpiry` event for the given `InstrumentIndex`, returning the outputs to
    /// fold into the audit.
    ///
    /// # Algorithm
    /// 1. Rejects the event, mutating nothing, with an [`EngineOutput::ContractExpiryNotSettled`]
    ///    carrying:
    ///    - [`ContractExpiryNotSettledReason::UnknownInstrument`] when `key` is not an instrument
    ///      this engine was built with;
    ///    - [`ContractExpiryNotSettledReason::InstrumentNeverExpires`] when the instrument never
    ///      expires (`Spot`, `Perpetual`, `Cfd`).
    ///
    ///    No order is cancelled, no position is closed, and `expiration_processed` stays unset.
    /// 2. Guards on `expiration_processed` (idempotent).
    /// 3. Cancels all open orders for the instrument by sending `ExecutionRequest::Cancel` for each.
    /// 4. Derives each position's settlement price from instrument data and the contract
    ///    specification:
    ///    - option, OTM: settlement price = 0
    ///    - option, ITM call: settlement = spot - strike (per-contract intrinsic value), where spot
    ///      is the last price of the underlying `Spot` instrument on the same exchange
    ///    - option, ITM put: settlement = strike - spot (per-contract intrinsic value)
    ///    - long option under [`ExpiryHandling::Engine`] with [`LongOptionExpiry::Lapse`]: 0, in
    ///      the money or not, with no underlying price needed. Short options settle as above.
    ///    - future: the contract's own last price
    /// 5. Synthesises a closing `Trade` at the settlement price for every open position, and emits
    ///    an [`EngineOutput::FillBooked`] and an [`EngineOutput::PositionExit`] for each.
    /// 6. Sets `instrument_state.expiration_processed = true`.
    ///
    /// If no position is open for the instrument, steps 4–5 are skipped.
    ///
    /// If the instrument's [`ExpiryHandling`] is [`Venue`](ExpiryHandling::Venue), steps 4–5 are
    /// skipped too. The open positions are left for the trades the venue reports for the expiry,
    /// exercise or assignment, so nothing is closed twice. No settlement price is needed, so none
    /// of the [`ContractExpiryNotSettled`](EngineOutput::ContractExpiryNotSettled) cases below
    /// apply.
    ///
    /// If the price any open position's settlement needs is unavailable, the method emits an
    /// [`EngineOutput::ContractExpiryNotSettled`] carrying
    /// [`ContractExpiryNotSettledReason::SettlementPriceUnavailable`] and synthesises no fill. The
    /// orders cancelled in step 3 stay cancelled, but positions are untouched and
    /// `expiration_processed` is **not** set, so the event is **retryable**: re-inject
    /// `ContractExpiry` once that price has arrived.
    ///
    /// If a position that needs the underlying's price is open and more than one `Spot` instrument
    /// matches the option's underlying, the method emits an
    /// [`EngineOutput::ContractExpiryNotSettled`] carrying
    /// [`ContractExpiryNotSettledReason::AmbiguousUnderlying`] and synthesises no fill, with the
    /// same effects as above. Re-injecting the event is rejected the same way. With no position
    /// open, or only lapsing long options, no price is needed, so the expiry completes as usual.
    ///
    /// Nothing is settled in part: when one position lacks its price, none is closed.
    ///
    /// # Not modelled (deferred)
    ///
    /// - **Assignment for short writers:** short positions at expiry are closed at intrinsic
    ///   value (OTM at 0, ITM at `|spot − strike|`), whatever [`LongOptionExpiry`] says. A short
    ///   only a little out of the money, which a holder might still exercise, settles at 0. True
    ///   assignment — where the short writer is obligated to deliver the underlying — is not
    ///   modelled. A future enhancement would detect net-short positions and open a synthetic
    ///   underlying position instead of (or in addition to) closing the option position.
    ///
    /// - **Physical settlement:** all settlements are cash-equivalent (a synthetic fill at the
    ///   settlement price adjusts PnL). No separate "deliver/receive underlying" position is
    ///   opened. For a venue that settles physically and reports it, set
    ///   [`ExpiryHandling::Venue`] and feed the venue's trades to the engine instead.
    pub fn process_contract_expiry<OnTradingDisabled, OnDisconnect>(
        &mut self,
        key: &InstrumentIndex,
    ) -> Vec<EngineOutput<OnTradingDisabled, OnDisconnect>>
    where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState + InFlightRequestRecorder,
        ExecutionTxs: ExecutionTxMap,
    {
        // Step 1a: reject an index this engine was not built with. The event is built by the
        // caller, so a stale or foreign index must not panic a running engine.
        let Some(instrument_state) = self.state.instruments.get_index_mut(key) else {
            warn!(
                instrument = ?key,
                "ContractExpiry targets an instrument this engine was not built with — rejected, \
                 nothing mutated. Emitting ContractExpiryNotSettled."
            );
            return vec![EngineOutput::ContractExpiryNotSettled {
                instrument: *key,
                reason: ContractExpiryNotSettledReason::UnknownInstrument,
            }];
        };

        // Step 1b: reject an instrument that never expires, before anything is touched. Settling it
        // would close every position at the last price and set `expiration_processed` for good,
        // so the instrument could never trade again in this run.
        let Some((expiry, settlement)) = ExpirySettlement::of(&instrument_state.instrument) else {
            warn!(
                instrument = ?key,
                kind = ?instrument_state.instrument.kind,
                "ContractExpiry targets an instrument that never expires — rejected, nothing \
                 mutated. Emitting ContractExpiryNotSettled."
            );
            return vec![EngineOutput::ContractExpiryNotSettled {
                instrument: *key,
                reason: ContractExpiryNotSettledReason::InstrumentNeverExpires,
            }];
        };

        // Step 2: idempotent — ignore duplicates after first processing. Warn so the skip is
        // observable in logs. It emits no output: a duplicate is the expected shape of an
        // at-least-once injector, not a failure to settle.
        if instrument_state.expiration_processed {
            warn!(
                instrument = ?key,
                "ContractExpiry already processed — skipping (idempotent). Re-injecting the same \
                 expiry is a no-op."
            );
            return vec![];
        }

        // Step 3: Cancel all open orders for this instrument.
        let cancel_requests: Vec<_> = instrument_state
            .orders
            .orders()
            .filter_map(Order::to_request_cancel)
            .collect();
        // A cancel that fails to send is logged where it fails, and settlement goes ahead anyway.
        let _cancels = self.send_cancel_requests(cancel_requests);

        // Re-borrow after sending (which needs all of `self`).
        let instrument_state = self.state.instruments.instrument_index_mut(key);

        // Steps 4–5: Synthesise settlement fills only if positions are open and the engine, not
        // the venue, settles them.
        let long_options = match instrument_state.expiry_handling {
            ExpiryHandling::Engine(long_options) => Some(long_options),
            ExpiryHandling::Venue => None,
        };
        let venue_settles = long_options.is_none();
        if venue_settles || instrument_state.position.positions.is_empty() {
            if venue_settles && !instrument_state.position.positions.is_empty() {
                info!(
                    instrument = ?key,
                    positions = instrument_state.position.positions.len(),
                    "ContractExpiry: the venue settles this instrument, so its open positions are \
                     left for the venue's expiry, exercise or assignment trades"
                );
            }
            instrument_state.expiration_processed = true;
            instrument_state.orders.clear();
            // Pending fills too, even when no positions exist — a fill-before-ack race
            // that was in progress at expiry should not accumulate orphaned fills.
            instrument_state.clear_order_routing();
            return vec![];
        }

        // A long option that lapses settles at zero whatever the underlying did, so it needs no
        // reference price. Look the price up only when some position settles against it.
        let lapses = |side: Side| settlement.lapses(long_options, side);
        let needs_reference = instrument_state
            .position
            .positions
            .values()
            .any(|position| !lapses(position.side));

        // The reference price settlement is computed from (see `ExpirySettlement`).
        // For options, ITM/OTM determination requires the *underlying's* price, not the
        // option's own market price (which includes premium and would give wrong results).
        // We find the underlying spot instrument by matching the option's underlying base and
        // quote, filtered to the option's exchange. Without the exchange filter, a
        // multi-exchange setup (e.g. BTC/USD on both Binance and Alpaca) would
        // silently use the wrong exchange's price.
        let reference_price = match settlement {
            _ if !needs_reference => None,
            ExpirySettlement::OptionIntrinsic {
                base: base_key,
                quote: quote_key,
                exchange,
                ..
            } => {
                // Find the spot instrument on the same exchange whose underlying matches
                // the option's underlying base AND quote. Both are required: without the
                // quote filter, BTC/USDT and BTC/USDC options on the same exchange would
                // silently share the same spot price (M3).
                //
                // The rule here is "the settlement reference is the DELIVERABLE underlying" —
                // `InstrumentKind::Spot` is only its current spelling. An option settles into, or
                // cash-settles against, the deliverable; a `Cfd` is never deliverable (an AAPL
                // option settles against AAPL shares, not an AAPL CFD), so it is excluded
                // permanently, not pending a future CFD broker. Admitting a second eligible kind
                // would also arbitrate the most consequential number in this function by map
                // insertion order, ie/ by the order the user happened to declare instruments.
                //
                // Deliberately NOT the same predicate as `is_split_eligible`. The two agree on
                // every variant today, but they answer different questions — "is this the
                // deliverable an option settles against" versus "can split arithmetic be applied
                // to this" — so folding them would tie each one's future to the other's. Widen
                // either on its own rule, not on the fact that they currently match.
                let mut spot_matches = self.state.instruments.0.values().filter(|s| {
                    matches!(&s.instrument.kind, InstrumentKind::Spot)
                        && s.instrument.underlying.base == base_key
                        && s.instrument.underlying.quote == quote_key
                        && s.instrument.exchange == exchange
                });
                let first = spot_matches.next();
                // A second match leaves nothing to say which one the option is written on, so
                // settling against either would be a guess the caller never learns of. Reject it,
                // as a split on the same ambiguous identity is rejected (`AmbiguousSplitTarget`).
                if spot_matches.next().is_some() {
                    warn!(
                        instrument = ?key,
                        // The two matches already taken, plus any left.
                        count = 2 + spot_matches.count(),
                        "ContractExpiry: more than one Spot instrument matches the option's \
                         underlying (base, quote, exchange), so its settlement reference is \
                         ambiguous — not settled. Construct the engine with one Spot instrument \
                         per underlying. Emitting ContractExpiryNotSettled."
                    );
                    return vec![EngineOutput::ContractExpiryNotSettled {
                        instrument: *key,
                        reason: ContractExpiryNotSettledReason::AmbiguousUnderlying,
                    }];
                }
                first.and_then(|s| s.data.price())
            }
            ExpirySettlement::OwnLastPrice => {
                self.state.instruments.instrument_index(key).data.price()
            }
        };

        // Re-borrow mutably after the immutable scan above.
        let instrument_state = self.state.instruments.instrument_index_mut(key);

        // Each position's settlement price: zero for a lapsing long option, otherwise computed
        // from the reference price. `None` when that price is unavailable.
        let settlements: Option<Vec<(PositionId, Decimal)>> = instrument_state
            .position
            .positions
            .iter()
            .map(|(position_id, position)| {
                let price = if lapses(position.side) {
                    Some(Decimal::ZERO)
                } else {
                    reference_price.map(|reference| settlement.price(reference))
                };
                price.map(|price| (position_id.clone(), price))
            })
            .collect();

        let Some(settlements) = settlements else {
            warn!(
                instrument = ?key,
                "ContractExpiry: settlement price unavailable — cannot compute settlement. \
                 For an option, ensure the underlying spot instrument is subscribed. \
                 Re-inject ContractExpiry once market data arrives. Emitting \
                 ContractExpiryNotSettled."
            );
            // Do NOT set expiration_processed — the event is retryable once data is available.
            return vec![EngineOutput::ContractExpiryNotSettled {
                instrument: *key,
                reason: ContractExpiryNotSettledReason::SettlementPriceUnavailable,
            }];
        };

        // Advance the engine clock to the contract's expiry instant before stamping the synthetic
        // settlement trades below. The `ContractExpiry` event carries no timestamp on its payload
        // (unlike `CorporateAction`, whose `effective_time` advances the clock via `TimeExchange`),
        // so without this a backtest would stamp the settlement fill at the prior market tick. The
        // expiry instant is engine-side ground truth on the instrument's kind (captured above).
        // `advance_to` is monotonic and a no-op on `LiveClock`.
        self.clock.advance_to(expiry);

        // Engine clock time for all synthetic trades in this expiry batch.
        // Using self.time() (not Timestamp::now()) keeps backtests deterministic.
        let engine_time = self.time();

        // Each settlement's fill, then the position it closed.
        let mut outputs = Vec::with_capacity(settlements.len() * 2);

        for (pos_id, settlement_price) in settlements {
            let instrument_state = self.state.instruments.instrument_index_mut(key);

            let Some(open_position) = instrument_state.position.positions.get(&pos_id) else {
                continue;
            };

            let closing_side = match open_position.side {
                Side::Buy => Side::Sell,
                Side::Sell => Side::Buy,
            };
            let closing_quantity = open_position.quantity_abs;

            // Each synthetic trade gets a unique ID derived from its position ID and
            // the engine clock timestamp. The timestamp component prevents dedup key
            // collisions across engine restarts where expiration_processed was not
            // persisted (Netting mode always uses the same pos_id = "netting").
            // Always heap-allocates (>22 chars): use String directly rather than SmolStr.
            let trade_tag = format!(
                "expiry-settlement-{}-{}",
                pos_id,
                engine_time.as_microsecond()
            );
            // Use the instrument's quote asset for fee tracking (amount is zero)
            let quote_asset = instrument_state.instrument.underlying.quote;
            let settlement_trade = Trade::new(
                TradeId::new(&trade_tag),
                rustrade_execution::order::id::OrderId::new(&trade_tag),
                *key,
                rustrade_execution::order::id::StrategyId::ENGINE_EXPIRY,
                engine_time,
                closing_side,
                settlement_price,
                closing_quantity,
                // Engine-generated settlement, not a venue execution: there is no order for it
                // to advance.
                None,
                AssetFees {
                    asset: quote_asset,
                    fees: Decimal::ZERO,
                    fees_quote: Some(Decimal::ZERO),
                },
            )
            .with_origin(TradeOrigin::Expiry);

            // Route settlement directly to the correct position by ID.
            // We bypass InstrumentState::update_from_trade (which calls update_from_trade
            // without a PositionId) because in Hedging mode that would derive the ID from
            // trade.order_id, opening a spurious new position instead of closing the real one.
            //
            // Fee model bypass: settlement_trade.fees is always Decimal::ZERO (set above).
            // The fee model is intentionally not applied — exchange settlement commission,
            // if any, must be accounted for separately by the caller. Callers that configure
            // FeeModelConfig::PerContract for options should note this invariant.
            debug_assert_eq!(
                settlement_trade.fees.fees,
                Decimal::ZERO,
                "settlement trade must carry zero fees before update_from_trade_with_id"
            );
            let contract_size = instrument_state.instrument.kind.contract_size();
            let quantity_before = instrument_state.position.quantity_signed(&pos_id);
            // A settlement closes an open position and carries no fee, so nothing here is left
            // unapplied with a fee to book.
            if let TradeOutcome::Applied { exited: Some(exit) } = instrument_state
                .position
                .update_from_trade_with_id(&settlement_trade, &pos_id, contract_size)
            {
                instrument_state.tear_sheet.update_from_position(&exit);
                outputs.push(EngineOutput::FillBooked(Box::new(FillBooked {
                    trade: settlement_trade,
                    quantity_before,
                    quantity_after: instrument_state.position.quantity_signed(&pos_id),
                    position_id: pos_id,
                })));
                outputs.push(EngineOutput::PositionExit(Box::new(exit)));
            }
        }

        // Step 6: Mark as processed and clear all routing tables.
        // No fills will arrive for this instrument post-expiry. Cancel-ack messages
        // for the orders cancelled in step 2 may never arrive (exchanges silently void
        // them), so cleanup_routing_tables() cannot remove the CancelInFlight entries —
        // they would accumulate indefinitely across expiry cycles in Hedging mode.
        // Clear orders, position_ids, exchange_id_to_cid, and pending_fills explicitly,
        // matching the replica's eager-clear logic in StateReplicaManager::update_from_event.
        let instrument_state = self.state.instruments.instrument_index_mut(key);
        instrument_state.expiration_processed = true;
        instrument_state.orders.clear();
        // Pending fills too: any buffered in a fill-before-ack race that was in progress at
        // expiry. Without this, orphaned pending_fills accumulate across expiry cycles
        // in a long-running engine with persisted state.
        instrument_state.clear_order_routing();

        outputs
    }

    /// Applies a corporate action a venue announced on its account stream, as
    /// [`process_corporate_action`](Self::process_corporate_action) applies one injected, and
    /// returns the same outputs.
    ///
    /// It differs in what the venue has not answered yet: an order whose open is unanswered is not
    /// rescaled, nor listed in the [`EngineOutput::OpenOrdersAtSplit`], and the new values of an
    /// unanswered amend are kept as sent. A simulated run delivers the answers to what the venue
    /// took before the action ahead of the announcement, so a request still unanswered reached the
    /// venue after it, and is on the terms it was sent with there. In paper trading the answers
    /// travel apart from the announcement: see "After a split" on
    /// [`TrackedOrder`](crate::engine::state::order::TrackedOrder) for when they cross.
    pub fn process_venue_corporate_action<OnTradingDisabled, OnDisconnect>(
        &mut self,
        action: &VenueCorporateAction,
    ) -> Vec<EngineOutput<OnTradingDisabled, OnDisconnect>>
    where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState,
    {
        self.apply_corporate_action(
            SplitSource::Venue,
            &action.id,
            &action.instrument,
            &action.kind,
            action.policy,
            action.effective_time,
        )
    }

    /// Processes a `CorporateAction` (stock split / reverse split) for the given instrument,
    /// adjusting **every** open position and returning the observable outputs to fold into the
    /// audit.
    ///
    /// Unlike `process_contract_expiry`, this **does not** cancel resting orders (a venue adjusts
    /// or cancels them by its own rule, so an engine-side cancel would act on a guess; the engine
    /// rescales its view of them instead, step 3) and **does not** require a market price (the
    /// split is applied regardless; see below).
    ///
    /// All outputs (and any folded `PositionExit`) are stamped at the engine clock's current time.
    /// The caller is expected to have advanced the clock to the event's `effective_time` before
    /// dispatch; the engine's event loop does this automatically via the clock's time-exchange
    /// handling, so a direct caller (e.g. a test) must advance the clock first.
    ///
    /// Note this is clock-kind dependent: under `HistoricalClock` (backtest) the clock is advanced
    /// to `effective_time`, so outputs carry it; under `LiveClock` the clock is **not** advanceable
    /// and outputs are stamped at `Timestamp::now()`, not `effective_time` (correct for live —
    /// the adjustment happens now — but worth noting if you compare live and replayed stamps).
    ///
    /// # Algorithm
    /// 0. Rejects a `key` this engine was not built with, mutating nothing and recording no `id`,
    ///    with [`UnsupportedCorporateActionReason::UnknownInstrument`].
    /// 1. Idempotency guard on `id` (per-instrument `corporate_actions_processed` set). A
    ///    duplicate `id` is skipped with a warning. The target's set is the only guard on the equity
    ///    leg; on a standard split, each option's own set guards that option (step 5). This holds
    ///    within a live session but does **not** survive a snapshot taken before the set existed:
    ///    with the target's record missing, its positions are split again while options a standard
    ///    split already adjusted are skipped.
    ///    See the `corporate_actions_processed` field on
    ///    [`InstrumentState`](crate::engine::state::instrument::InstrumentState) for the migration
    ///    caveat.
    /// 2. **Unsupported guards (no silent no-op, `id` not recorded ⇒ retryable).** The
    ///    instrument-kind check runs **first** so a split on an option is attributed to the
    ///    instrument, not the (supported) kind:
    ///    - target instrument is not `Spot` ⇒ [`UnsupportedCorporateActionReason::InstrumentKindNotSupported`];
    ///    - action kind is not a stock split ⇒ [`UnsupportedCorporateActionReason::ActionKindNotSupported`]
    ///      (the compiler-mandated arm for the `#[non_exhaustive]` [`CorporateActionKind`]);
    ///    - another registered instrument is also split-eligible on the target's
    ///      `(base, quote, exchange)` ⇒ [`UnsupportedCorporateActionReason::AmbiguousSplitTarget`],
    ///      because the option chain below is resolved by that identity alone.
    /// 3. Rescale the engine's view of every tracked order (quantity and filled × `ratio`, prices
    ///    ÷ `ratio`, no rounding) and list them, with their terms before and after, in an
    ///    [`EngineOutput::OpenOrdersAtSplit`]. Nothing is sent: no cancel, no amend. The venue's
    ///    next report of each order replaces the rescaled state, even with less filled (see "After
    ///    a split" on [`TrackedOrder`](crate::engine::state::order::TrackedOrder)).
    /// 4. Apply the split to every open position — the same per-position rescale as
    ///    [`Position::apply_split`](crate::engine::state::position::Position::apply_split), but the
    ///    handler does **not** call it directly: it pre-computes every affected position atomically
    ///    (prepare) then writes each infallibly (commit), so a mid-batch overflow rejects the whole
    ///    action rather than leaving a subset rescaled. Emit one
    ///    [`EngineOutput::SplitRemainder`] per position that disposed a fractional sliver. A
    ///    position floored to zero quantity is removed and folded as an
    ///    [`EngineOutput::PositionExit`].
    /// 5. Scan for option positions on the same underlying and handle them per the OCC
    ///    standard/non-standard rule ([`CorporateActionKind::split_kind`]):
    ///    - **standard** (whole-number forward split) ⇒ adjust each option **in place**
    ///      (strike ÷ `ratio`, contracts × `ratio` — the same rescale as
    ///      [`Position::apply_split`](crate::engine::state::position::Position::apply_split), multiplier
    ///      unchanged), emitting one [`EngineOutput::OptionPositionAdjustedForSplit`] per position
    ///      plus — if the option has resting orders — an [`EngineOutput::OpenOrdersAtSplit`] for them,
    ///      rescaled as the equity's are (contracts × `ratio`, premium ÷ `ratio`; the engine sends
    ///      nothing). Because option positions
    ///      are held in **whole contracts**, a whole-number ratio applied to them disposes no
    ///      fractional sliver, so — unlike the equity path above, where a fractional remainder can
    ///      arise — **no** [`EngineOutput::SplitRemainder`] is emitted on this path;
    ///    - **non-standard** (every reverse split, every fractional forward split) ⇒ the engine
    ///      **cannot** adjust them (the OCC assigns a new contract identity), so it emits
    ///      [`EngineOutput::OptionPositionsRequireIdentityChange`] and leaves them at pre-split
    ///      terms. The equity split is applied and the `id` recorded **regardless**.
    ///
    ///    On the **standard** path `id` is recorded in each adjusted option's *own*
    ///    `corporate_actions_processed`, so an option already carrying it is skipped rather than
    ///    strike-divided twice — surfaced as a per-option
    ///    [`EngineOutput::CorporateActionAlreadyProcessed`]. The non-standard path mutates no option
    ///    state and therefore records nothing on the options.
    /// 6. Record `id` in the **target's** `corporate_actions_processed`, and what the split changed
    ///    in its `last_split`, as step 5 does on each option it adjusts.
    ///
    /// An [`UndoStockSplit`](CorporateActionKind::UndoStockSplit) takes steps 0 to 2, then puts
    /// back what the split it names recorded: see `# Correcting a split` on
    /// [`EngineEvent::CorporateAction`].
    ///
    /// # Missing last price
    /// If the instrument's last price is unavailable the split is **still applied** and the `id`
    /// **recorded** (the quantity/basis arithmetic needs no price); `pnl_unrealised` is set to
    /// zero with a warning and corrected on the next market tick. This is **not** retryable —
    /// contrast `process_contract_expiry`, which bails and is retryable.
    ///
    /// # The price after the split
    /// Before marking anything, the handler has the instrument's data state restate the prices it
    /// holds from before `effective_time`, with [`InstrumentDataState::apply_split`], and does the
    /// same for each option it adjusts. So a position held through the split keeps its unrealised
    /// PnL (less the share of any fraction `Floor` disposes) until another price arrives. That
    /// price is the one the split implies, not one the market has traded at yet.
    ///
    /// The next price is taken as it comes. One from before the split that arrives after it, such
    /// as a bar closing at `effective_time` itself, marks the position on the old scale: see
    /// [`InstrumentDataState::apply_split`].
    pub fn process_corporate_action<OnTradingDisabled, OnDisconnect>(
        &mut self,
        id: &SmolStr,
        key: &InstrumentIndex,
        kind: &CorporateActionKind,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) -> Vec<EngineOutput<OnTradingDisabled, OnDisconnect>>
    where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState,
    {
        self.apply_corporate_action(SplitSource::Injected, id, key, kind, policy, effective_time)
    }

    /// The steps of [`process_corporate_action`](Self::process_corporate_action), for an action
    /// heard of from `source`.
    fn apply_corporate_action<OnTradingDisabled, OnDisconnect>(
        &mut self,
        source: SplitSource,
        id: &SmolStr,
        key: &InstrumentIndex,
        kind: &CorporateActionKind,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) -> Vec<EngineOutput<OnTradingDisabled, OnDisconnect>>
    where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState,
    {
        let mut outputs = Vec::new();
        // Engine clock time for deterministic stamping. Not `effective_time`, which the clock may
        // already be past: a split can arrive late.
        let engine_time = self.time();

        // Step 0: reject an index this engine was not built with. The event is built by the
        // caller, so a stale or foreign index must not panic a running engine. Do NOT record `id`.
        let Some(instrument_state) = self.state.instruments.get_index(key) else {
            warn!(
                %id,
                instrument = ?key,
                "CorporateAction targets an instrument this engine was not built with — rejected, \
                 nothing mutated. Emitting UnsupportedCorporateAction; id NOT recorded."
            );
            outputs.push(EngineOutput::UnsupportedCorporateAction {
                instrument: *key,
                kind: kind.clone(),
                reason: UnsupportedCorporateActionReason::UnknownInstrument,
            });
            return outputs;
        };

        // Step 1: idempotency guard (keyed on `id` alone). Warn on suppression — a wrapper-reused
        // `id` would otherwise silently drop a real action.
        if instrument_state.corporate_actions_processed.contains(id) {
            warn!(
                %id,
                instrument = ?key,
                effective_time = ?engine_time,
                "CorporateAction id already processed — skipping (idempotent). Ensure each \
                 action, the undoing of a split included, carries a unique id."
            );
            // Surface the idempotent skip on the output/audit stream (distinct from the
            // rejection paths' UnsupportedCorporateAction — this is a non-mutating no-op, not a
            // retryable rejection), so a consumer watching only the stream can tell it apart from a
            // successful split that had nothing to adjust.
            outputs.push(EngineOutput::CorporateActionAlreadyProcessed {
                instrument: *key,
                kind: kind.clone(),
                id: id.clone(),
            });
            return outputs;
        }

        // Step 2a: reject targets that are not the deliverable equity (checked BEFORE the action
        // kind so a split on an option is attributed to the instrument, not the supported kind).
        // Do NOT record `id`.
        //
        // The rule is "the deliverable equity" — `InstrumentKind::Spot` is merely its current
        // spelling — and it lives in `InstrumentKind::is_split_eligible`, applied by
        // `InstrumentStates::split_eligible_target`, which the audit replica calls too.
        // Single-sourced deliberately: the split arithmetic these guards protect was already
        // single-sourced into `prepare_corporate_action_split` for the same reason, so the replica
        // cannot drift from the live engine by hand-mirroring vigilance. The returned target is
        // the only way to reach that split pass, so the check cannot be skipped by a caller.
        let Some(split_target) = self.state.instruments.split_eligible_target(key) else {
            warn!(
                %id,
                instrument = ?key,
                kind = ?instrument_state.instrument.kind,
                "CorporateAction targets an instrument that is not the deliverable equity — \
                 unsupported (equity splits only). Emitting UnsupportedCorporateAction; id NOT \
                 recorded (retryable)."
            );
            outputs.push(EngineOutput::UnsupportedCorporateAction {
                instrument: *key,
                kind: kind.clone(),
                reason: UnsupportedCorporateActionReason::InstrumentKindNotSupported,
            });
            return outputs;
        };

        // Step 2b: extract the split ratio, or undo a split. `CorporateActionKind` is
        // `#[non_exhaustive]` and defined in another crate, so the compiler mandates the last arm.
        // It is runtime-unreachable until another kind exists, then becomes the "action kind not
        // supported" rejection. Do NOT record `id`.
        let ratio = match kind {
            CorporateActionKind::StockSplit { ratio } => ratio,
            CorporateActionKind::UndoStockSplit { id: undone } => {
                match split_target.prepare_split_undo(undone, source) {
                    Ok(plan) => self.undo_split(id, key, plan, &mut outputs),
                    Err(reason) => {
                        warn!(
                            %id,
                            instrument = ?key,
                            %undone,
                            ?reason,
                            "CorporateAction: the split cannot be undone — nothing was mutated. \
                             Emitting UnsupportedCorporateAction; id NOT recorded."
                        );
                        outputs.push(EngineOutput::UnsupportedCorporateAction {
                            instrument: *key,
                            kind: kind.clone(),
                            reason,
                        });
                    }
                }
                return outputs;
            }
            _ => {
                warn!(
                    %id,
                    instrument = ?key,
                    kind = ?kind,
                    "CorporateAction kind not supported (stock splits only). Emitting \
                     UnsupportedCorporateAction; id NOT recorded (retryable once supported)."
                );
                outputs.push(EngineOutput::UnsupportedCorporateAction {
                    instrument: *key,
                    kind: kind.clone(),
                    reason: UnsupportedCorporateActionReason::ActionKindNotSupported,
                });
                return outputs;
            }
        };
        // `ratio` is a validated `SplitRatio` (always `> 0`, enforced at construction and on
        // deserialization), so the engine's split arithmetic can never receive a degenerate ratio
        // through the event path. Copy the `SplitRatio` out (it is `Copy`) to carry the type-level
        // invariant unbroken into the output records and into pre-validation; the split arithmetic
        // (including the option strike division) now lives in `prepare_corporate_action_split`, so
        // the handler no longer extracts the inner `Decimal` here.
        let ratio: SplitRatio = *ratio;

        // Classify the split for OPTION handling ONCE, up front: `true` ⇒ adjust the options in
        // place (standard whole-number forward split); `false` ⇒ signal a downstream identity
        // change. Computed here so pre-validation (Step 2c) and application (Step 5) share the
        // identical classification and can never drift.
        let adjust_options_in_place = option_split_adjust_in_place(id, key, kind);

        // Step 2c: PRE-COMPUTE the whole split against EVERY position and option strike it would
        // mutate, WITHOUT mutating anything, BEFORE Step 3's output push and Step 4's mutation —
        // producing a `SplitPlan` the commit phase (Steps 4–5) applies INFALLIBLY. A feed that would
        // overflow `Decimal` (an equity/option-position rescale OR an option strike division), or a
        // corrupted (non-integer) option contract count, rejects the action ATOMICALLY here — no
        // position or strike is partially mutated and the `id` is NOT recorded (retryable once the
        // blocking condition is resolved). Single-sourced with the audit replica via
        // `SplitEligibleTarget::prepare_corporate_action_split`, so both reach the identical
        // accept/reject decision AND the identical committed values by construction rather than by
        // hand-mirrored vigilance. Because every fallible arithmetic step ran here, the commit loops
        // below carry no overflow error path — the previous per-position `apply_split` `unreachable!`
        // arms are gone by construction.
        let split_plan = match split_target.prepare_corporate_action_split(
            id,
            ratio,
            policy,
            effective_time,
            adjust_options_in_place,
            source,
        ) {
            Ok(plan) => plan,
            Err(reason) => {
                warn!(
                    %id,
                    instrument = ?key,
                    ?reason,
                    "CorporateAction rejected by pre-validation (an ambiguous target, or a \
                     mutation that could not be applied atomically) — nothing was mutated. \
                     Emitting UnsupportedCorporateAction; id NOT recorded (retryable once the \
                     blocking condition is resolved)."
                );
                outputs.push(EngineOutput::UnsupportedCorporateAction {
                    instrument: *key,
                    kind: kind.clone(),
                    reason,
                });
                return outputs;
            }
        };

        // Step 3: rescale the engine's view of every tracked order (pre-computed in Step 2c) and
        // keep each one's terms before and after for the observable — do NOT cancel or send
        // anything (a venue adjusts or cancels resting orders itself, and its next report of each
        // says which). Re-borrow the instrument state: pre-validation above released the earlier
        // borrow.
        let instrument_state = self.state.instruments.instrument_index_mut(key);
        let resting_orders = instrument_state
            .orders
            .commit_split(split_plan.equity_orders);

        // Bring the held market onto the post-split scale before reading a price from it: the
        // next event may carry no price, or one the held input outranks, so a pre-split price left
        // here would keep marking the position.
        instrument_state
            .data
            .apply_split(ratio, policy, effective_time);

        // Last price for the eager `pnl_unrealised` recompute. None ⇒ 0 (+ warn); the split is
        // still applied and the `id` recorded (NOT retryable).
        let last_price = instrument_state.data.price();
        if last_price.is_none() {
            warn!(
                %id,
                instrument = ?key,
                "CorporateAction: instrument last price unavailable — pnl_unrealised set to 0, \
                 corrected on the next market tick. The split is still applied (not retryable)."
            );
        }

        // Step 4: COMMIT the split to ALL open positions (N in Hedging mode). Drive the loop from the
        // `SplitPlan`'s pre-computed rescales — one `(PositionId, PreparedSplit)` per open position,
        // captured in position-map order — instead of re-collecting ids: the plan already snapshots
        // exactly the positions Step 2c pre-computed, so committing them cannot overflow (the
        // fallible arithmetic is already done). The per-position re-borrow still needs owned ids,
        // which the plan carries.
        // Pre-size for the equity leg: up to a SplitRemainder + a PositionExit per position, plus the
        // equity OpenOrdersAtSplit and one option-handling observable. This is a lower-bound hint, not
        // an exact count — the standard-option path may push further OptionPositionAdjustedForSplit /
        // per-option OpenOrdersAtSplit outputs, which the `Vec` accommodates by growing as needed.
        outputs.reserve(split_plan.equity_positions.len() * 2 + 2);

        for (pos_id, prepared) in split_plan.equity_positions {
            let instrument_state = self.state.instruments.instrument_index_mut(key);
            // Fail loudly on a missing id (see `split_plan_position_mut`): the plan collected
            // `pos_id` from this same map (only Step 3's read-only order snapshot ran since), so a
            // miss is plan/state corruption that must crash, never silently continue.
            let position = split_plan_position_mut(
                &mut instrument_state.position.positions,
                &pos_id,
                SplitCommitContext {
                    leg: "equity",
                    instrument: key,
                    id,
                    ratio,
                },
            );

            let side = position.side;
            // Infallible: Step 2c pre-computed (and overflow-checked) this position's rescale into
            // `prepared`, so the commit only writes fields + does the self-correcting `pnl_unrealised`
            // recompute (which degrades to 0 on an extreme `last_price`, flagged on the result).
            let result = position.commit_split(prepared, last_price);
            if result.pnl_unrealised_overflowed {
                warn!(
                    %id,
                    instrument = ?key,
                    position_id = ?pos_id,
                    "CorporateAction: post-split pnl_unrealised recompute overflowed Decimal \
                     (extreme last price) — set to 0, corrected on the next market tick. The split \
                     (quantity/basis) was still applied atomically."
                );
            }
            // Read the post-split basis AFTER commit_split overwrote it: quantity
            // and price then share the post-split era, valuing the disposed sliver with one
            // multiply and no ratio knowledge.
            let price_entry_average_post_split = position.price_entry_average;
            let quantity_abs_after = position.quantity_abs;

            if result.remainder > Decimal::ZERO {
                outputs.push(EngineOutput::SplitRemainder {
                    instrument: *key,
                    position_id: pos_id.clone(),
                    side,
                    quantity_fractional_disposed: result.remainder,
                    price_entry_average_post_split,
                });
            }

            // Floor whole-position disposal: a reverse split under `Floor` can round the quantity
            // to zero. Remove the slot and fold a PositionExit so no zero-qty zombie strands its
            // pnl_realised (which would later leak into a fresh post-split buy via VWAP-from-zero).
            if quantity_abs_after.is_zero() {
                let instrument_state = self.state.instruments.instrument_index_mut(key);
                if let Some(closed) = instrument_state.position.remove_ended(&pos_id, engine_time) {
                    // No trade closed it, so there is no exit price to value its base-asset carry at.
                    let mut exit = closed.into_exited(None);
                    exit.position_id = pos_id.clone();
                    exit.time_exit = engine_time;
                    instrument_state.tear_sheet.update_from_position(&exit);
                    outputs.push(EngineOutput::PositionExit(Box::new(exit)));

                    // Prune the hedging fill-routing map for the removed position. This must prune
                    // by VALUE (the removed `PositionId`), NOT via `cleanup_routing_tables` (which
                    // retains by `ClientOrderId` still present in `self.orders`): the split
                    // deliberately leaves the position's resting order in place (the venue adjusts
                    // or cancels it), so its CID is still in `orders` and `cleanup_routing_tables`
                    // would keep the now-dangling `cid → removed_pos_id` mapping. Left stale, an
                    // `OmsMode::Hedging` late fill on that order would resolve the dead id and
                    // silently reopen a floored-out position.
                    instrument_state
                        .position_ids
                        .retain(|_, mapped| *mapped != pos_id);
                }
            }
        }

        // Emit the observable resting-orders snapshot if any rest.
        if !resting_orders.is_empty() {
            outputs.push(EngineOutput::OpenOrdersAtSplit {
                instrument: *key,
                orders: resting_orders,
            });
        }

        // Step 5: options-on-underlying handling. A split targets the underlying equity; listed
        // options on that underlying must also be adjusted (standard split) or flagged for a
        // wrapper-side identity change (non-standard split).
        //
        // Step 5 branches on the option classification computed up front in Step 2c — reused here
        // (rather than recomputed) so application can never diverge from what pre-validation
        // checked. `true` ⇒ adjust the options in place (standard split); `false` ⇒ signal a
        // downstream identity change (see [`option_split_adjust_in_place`]).
        if adjust_options_in_place {
            // Surface every option this action had ALREADY adjusted (its own
            // `corporate_actions_processed` carries `id`), which pre-validation excluded from the
            // plan so the strike is not divided twice. Reported as the same non-mutating
            // `CorporateActionAlreadyProcessed` the target-level guard emits — same meaning, per
            // instrument — so a consumer watching only the stream can tell a suppressed re-adjust
            // from an option that simply had nothing to adjust. One aggregate warning, not one per
            // option: a full chain can be large.
            if !split_plan.options_already_adjusted.is_empty() {
                warn!(
                    %id,
                    instrument = ?key,
                    count = split_plan.options_already_adjusted.len(),
                    "CorporateAction: options on the splitting underlying already carry this id \
                     and were skipped (idempotent) — they were adjusted by an earlier delivery of \
                     this same action."
                );
                outputs.extend(split_plan.options_already_adjusted.into_iter().map(
                    |option_instrument| EngineOutput::CorporateActionAlreadyProcessed {
                        instrument: option_instrument,
                        kind: kind.clone(),
                        id: id.clone(),
                    },
                ));
            }
            self.commit_standard_option_split(
                id,
                ratio,
                effective_time,
                split_plan.options,
                &mut outputs,
            );
        } else {
            self.emit_option_identity_change(id, key, ratio, &mut outputs);
        }

        // Step 6: record the `id` — the action has now been applied — and what it changed, for it
        // to be undone.
        let instrument_state = self.state.instruments.instrument_index_mut(key);
        instrument_state
            .corporate_actions_processed
            .insert(id.clone());
        instrument_state.last_split = Some(Box::new(split_plan.equity_record));

        outputs
    }

    /// Commits `plan`, which undoes a split of the equity `key`, under `id`, and reports it.
    fn undo_split<OnTradingDisabled, OnDisconnect>(
        &mut self,
        id: &SmolStr,
        key: &InstrumentIndex,
        plan: SplitUndoPlan,
        outputs: &mut Vec<EngineOutput<OnTradingDisabled, OnDisconnect>>,
    ) where
        InstrumentData: InstrumentDataState,
    {
        let (undone, ratio) = (plan.undone.clone(), plan.ratio);
        let legs = self.state.instruments.commit_split_undo(id, plan);
        // First, so that the orders listed after it read as put back, not as split.
        outputs.push(EngineOutput::SplitUndone {
            instrument: *key,
            id: undone,
            ratio,
            options: legs
                .iter()
                .map(|leg| leg.instrument)
                .filter(|instrument| instrument != key)
                .collect(),
        });
        for leg in legs {
            for position_id in leg.pnl_overflowed {
                warn!(
                    %id,
                    instrument = ?leg.instrument,
                    ?position_id,
                    "CorporateAction: the unrealised PnL of a position overflowed Decimal once its \
                     split was undone — set to 0, corrected on the next market tick."
                );
            }
            if !leg.orders.is_empty() {
                outputs.push(EngineOutput::OpenOrdersAtSplit {
                    instrument: leg.instrument,
                    orders: leg.orders,
                });
            }
        }
    }

    /// Commit the **standard**-split option leg: adjust every registered option on the splitting
    /// underlying in place.
    ///
    /// A standard split (whole-number forward, OCC Art. VI §11) leaves the option's contract
    /// identity intact, so the adjustment is purely mechanical (strike ÷ ratio; contracts × ratio for
    /// held positions; multiplier/contract_size unchanged). The strike of EVERY registered option on
    /// the underlying — held OR unheld — is adjusted. The instrument set is fixed at construction, so
    /// an option that is unheld at split time can have a position opened later and then settle at
    /// expiry against its strike; leaving it on the pre-split strike would mis-settle that future
    /// position. Unheld options get the strike correction SILENTLY (a registry fix, no position
    /// event); held options additionally get per-position commit + observables.
    ///
    /// Driven entirely from the pre-computed [`SplitPlan`](crate::engine::state::instrument::SplitPlan):
    /// one [`OptionSplitPlan`] per registered option on the underlying (held OR unheld), each
    /// carrying the CHECKED post-split strike and a `PreparedSplit` for every held position. No
    /// re-scan and no in-place `strike /=` (that previously-unchecked division is overflow-checked
    /// while preparing the plan) — the plan is authoritative, so this commit phase is infallible.
    /// Options this action had already adjusted are absent from the plan (see
    /// [`SplitPlan::options_already_adjusted`](crate::engine::state::instrument::SplitPlan)), so
    /// every entry reaching this loop is one to mutate.
    ///
    /// Each adjusted option records `id` in its **own** `corporate_actions_processed`, which is what
    /// makes that exclusion possible on a later delivery of the same action.
    fn commit_standard_option_split<OnTradingDisabled, OnDisconnect>(
        &mut self,
        id: &SmolStr,
        ratio: SplitRatio,
        effective_time: Timestamp,
        options: Vec<OptionSplitPlan<InstrumentData>>,
        outputs: &mut Vec<EngineOutput<OnTradingDisabled, OnDisconnect>>,
    ) where
        InstrumentData: InstrumentDataState,
    {
        for opt_plan in options {
            let opt_key = opt_plan.key;
            let option_state = self.state.instruments.instrument_index_mut(&opt_key);

            // Commit the pre-checked strike in place. The plan was built only from Option
            // instruments (`is_option_on_underlying`), so the `else` is a structural invariant;
            // fail loudly rather than silently misadjust if it is ever broken.
            let InstrumentKind::Option(ref mut contract) = option_state.instrument.kind else {
                unreachable!(
                    "SplitPlan carried a non-Option instrument {opt_key:?} \
                         (id={id}, ratio={ratio})"
                );
            };
            let strike_pre_split = contract.strike;
            contract.strike = opt_plan.strike_post_split;
            let strike_post_split = opt_plan.strike_post_split;

            // Record `id` on the OPTION's own set, not just the target's: this option's strike has
            // now been divided, and only its own record can stop a second trigger for the same
            // action from dividing it again. Written here — before the unheld early-out below — so
            // an unheld option, whose adjustment is otherwise a silent registry fix with no
            // position event, carries the same evidence a held one does.
            option_state.corporate_actions_processed.insert(id.clone());
            option_state.last_split = Some(Box::new(opt_plan.record));

            // Rescale the option's tracked orders BEFORE the unheld early-out and before adjusting
            // any positions, keeping each one's terms for the observable — the engine cancels
            // nothing, but the wrapper must know (and a backtest's simulated venue would otherwise
            // fill a now-stale-premium resting order against the post-split print). Mirrors the
            // equity leg, which rescales regardless of position state: an UNHELD option can still
            // carry a resting order to *open* a position, so it must be rescaled and surfaced just
            // the same.
            let option_orders = option_state.orders.commit_split(opt_plan.orders);

            // The option's own held market, held or unheld for the same reason: an order sent on it
            // next is priced from this. `Fractional`, as Step 2c pre-computed its positions with.
            option_state
                .data
                .apply_split(ratio, SplitRoundingPolicy::Fractional, effective_time);

            // Unheld option: the strike correction + resting-order snapshot above are the whole
            // job — no positions to split (`opt_plan.positions` is empty). Still surface any
            // resting orders (equity-leg parity), then move on; no per-position observable applies.
            if opt_plan.positions.is_empty() {
                if !option_orders.is_empty() {
                    outputs.push(EngineOutput::OpenOrdersAtSplit {
                        instrument: opt_key,
                        orders: option_orders,
                    });
                }
                continue;
            }

            // The OPTION's own last price (premium) for the eager pnl_unrealised recompute —
            // not the underlying equity's. None ⇒ 0 (+ warn), mirroring the equity path: the
            // split is still applied, corrected on the next market tick.
            let option_last_price = option_state.data.price();
            if option_last_price.is_none() {
                warn!(
                    %id,
                    instrument = ?opt_key,
                    "CorporateAction: option last price unavailable — pnl_unrealised set to 0 \
                     after the standard-split adjustment, corrected on the next market tick. \
                     The split is still applied (not retryable)."
                );
            }

            // Commit the split to EACH of the option's positions (N in Hedging) and emit one
            // per-position record, driving from the plan's pre-computed rescales. A whole-number
            // ratio × an integer contract count leaves a whole contract count ⇒ no fractional
            // remainder, no CIL, no floor-to-zero, regardless of `policy` — Step 2c pre-computed
            // each leg with `Fractional` (the equity's whole-share-lot `SplitRoundingPolicy` does
            // not govern option legs) having already rejected any non-integer contract count as
            // `PositionStateInvalid`.
            for (pos_id, prepared) in opt_plan.positions {
                // Fail loudly on a missing id (see `split_plan_position_mut`), matching the
                // strike-adjust `unreachable!` above rather than silently skipping an
                // OptionPositionAdjustedForSplit whose contract asserts the position WAS adjusted.
                let position = split_plan_position_mut(
                    &mut option_state.position.positions,
                    &pos_id,
                    SplitCommitContext {
                        leg: "option",
                        instrument: &opt_key,
                        id,
                        ratio,
                    },
                );

                // Infallible: Step 2c pre-computed (and overflow-checked) this option leg's
                // rescale into `prepared`; the commit only writes fields + the self-correcting
                // `pnl_unrealised` recompute (degrades to 0 on an extreme premium, flagged).
                let opt_result = position.commit_split(prepared, option_last_price);
                if opt_result.pnl_unrealised_overflowed {
                    warn!(
                        %id,
                        instrument = ?opt_key,
                        position_id = ?pos_id,
                        "CorporateAction: post-split option pnl_unrealised recompute overflowed \
                         Decimal (extreme premium) — set to 0, corrected on the next market \
                         tick. The option adjustment (contract count/basis) was still applied \
                         atomically."
                    );
                }
                outputs.push(EngineOutput::OptionPositionAdjustedForSplit {
                    option_instrument: opt_key,
                    ratio,
                    strike_pre_split,
                    strike_post_split,
                    position_id: pos_id,
                });
            }

            if !option_orders.is_empty() {
                outputs.push(EngineOutput::OpenOrdersAtSplit {
                    instrument: opt_key,
                    orders: option_orders,
                });
            }
        }
    }

    /// Emit the **non-standard**-split option signal, adjusting no option state.
    ///
    /// On a non-standard split (every reverse split, every fractional forward split) the OCC assigns
    /// a new contract identity (new deliverable / symbol e.g. MSFT → MSFT1), which the engine cannot
    /// represent (fixed-at-construction instrument set) — and there is no correct in-place strike
    /// fix, since the deliverable itself changes. So this touches NO option strikes; it only signals
    /// the wrapper about HELD option positions that need an identity change, leaving them at
    /// pre-split terms. The equity split itself is still applied and the `id` still recorded by the
    /// caller.
    fn emit_option_identity_change<OnTradingDisabled, OnDisconnect>(
        &self,
        id: &SmolStr,
        key: &InstrumentIndex,
        ratio: SplitRatio,
        outputs: &mut Vec<EngineOutput<OnTradingDisabled, OnDisconnect>>,
    ) {
        // The base/quote/exchange identity is computed here because only the non-standard path
        // needs it — the standard path's option scan lives in the pre-computed `SplitPlan`. Both
        // `base` AND `quote` are matched: `Underlying` is a full pair identity, and a
        // `CorporateAction` targets a single `InstrumentIndex`; without the quote filter a BTC/USDT
        // split would also touch BTC/USDC options the engine never adjusted — wrong.
        let (equity_base, equity_quote, equity_exchange) = {
            let equity = self.state.instruments.instrument_index(key);
            (
                equity.instrument.underlying.base,
                equity.instrument.underlying.quote,
                equity.instrument.exchange,
            )
        };
        let affected_options: Vec<InstrumentIndex> = self
            .state
            .instruments
            .0
            .values()
            .filter(|state| {
                state.is_affected_option_on_underlying(
                    &equity_base,
                    &equity_quote,
                    &equity_exchange,
                )
            })
            .map(|state| state.key)
            .collect();
        if !affected_options.is_empty() {
            warn!(
                %id,
                instrument = ?key,
                count = affected_options.len(),
                %ratio,
                "CorporateAction: non-standard split — option positions on the splitting \
                 underlying require a new contract identity the engine cannot apply. Emitting \
                 OptionPositionsRequireIdentityChange; options left at pre-split terms."
            );
            outputs.push(EngineOutput::OptionPositionsRequireIdentityChange {
                split_instrument: *key,
                ratio,
                affected_options,
            });
        }
    }
}

/// Collapse a stock split's OCC [`SplitAdjustmentKind`] into the engine **policy** decision of
/// whether this engine can adjust affected option positions **in place**:
/// - `Ok(true)` — a **standard** whole-number forward split (OCC Art. VI §11): strike ÷ ratio,
///   contracts × ratio, same contract identity ⇒ adjustable in place;
/// - `Ok(false)` — a **non-standard** split (every reverse split, every fractional forward split, and
///   the `ratio == 1` no-op): the OCC assigns a new contract identity the engine cannot represent ⇒
///   leave the options at pre-split terms;
/// - `Err(other)` — the kind is not a split (unreachable once `StockSplit` is destructured) **or** a
///   future `#[non_exhaustive]` [`SplitAdjustmentKind`] variant this engine does not yet classify.
///   The conservative fallback (treat as non-standard) and any logging are the **caller's** choice, so
///   this stays pure and side-effect-free — letting the live handler `warn!` while the audit replica
///   (which re-derives state silently) does not.
///
/// Single-sourced so the live [`Engine::process_corporate_action`] and the audit replica reach the
/// identical Standard→in-place decision by construction rather than by two hand-mirrored matches. This
/// is engine **policy**, not an OCC/domain fact (the fact is [`CorporateActionKind::split_kind`]), so
/// it lives here in the engine crate, `pub(crate)`.
pub(crate) fn classify_option_split(
    kind: &CorporateActionKind,
) -> Result<bool, Option<SplitAdjustmentKind>> {
    match kind.split_kind() {
        Some(SplitAdjustmentKind::Standard) => Ok(true),
        Some(SplitAdjustmentKind::NonStandard) => Ok(false),
        other => Err(other),
    }
}

/// The live handler's thin wrapper over [`classify_option_split`]: same Standard→`true` /
/// non-standard→`false` decision, but `warn!`ing (observable over silent) when the classification is
/// an unexpected/future variant before conservatively taking the non-standard path. The audit replica
/// calls [`classify_option_split`] directly (no `warn!` — the live engine already logged it).
fn option_split_adjust_in_place(
    id: &SmolStr,
    key: &InstrumentIndex,
    kind: &CorporateActionKind,
) -> bool {
    classify_option_split(kind).unwrap_or_else(|other| {
        warn!(
            %id,
            instrument = ?key,
            classification = ?other,
            "CorporateAction: unexpected option split classification — handling conservatively \
             as non-standard (engine cannot adjust options in place)."
        );
        false
    })
}

/// Diagnostic context threaded into [`split_plan_position_mut`]'s cold `unreachable!` path. Every
/// field feeds **only** the panic message; grouping them here keeps the hot lookup signature down to
/// the map and the position id. `leg` and `instrument` distinguish which of the four commit loops (live +
/// replica × equity + option) diverged; `id` and `ratio` identify the split.
pub(crate) struct SplitCommitContext<'a, InstrumentKey> {
    /// Which commit loop hit the divergence: `"equity"`, `"option"`, `"replica equity"`, or
    /// `"replica option"`.
    pub leg: &'a str,
    /// The underlying/option instrument key whose positions map the plan indexed.
    pub instrument: &'a InstrumentKey,
    /// The corporate-action `id` being committed.
    pub id: &'a SmolStr,
    /// The (validated, strictly positive) split ratio.
    pub ratio: SplitRatio,
}

/// Look up a position the pre-validated [`SplitPlan`](crate::engine::state::instrument::SplitPlan)
/// committed the handler to rescaling, panicking loudly if it is absent.
///
/// The plan collected `pos_id` from this same positions map earlier in the same single-threaded
/// commit, so a miss is a plan/state divergence = state corruption, which **must** crash rather than
/// silently drop a position and let the live engine and its audit replica drift (per CQRS: a
/// post-validation application failure is corruption, never a retryable domain error). Shared by all
/// four split commit loops (live + replica × equity + option) so they fail identically.
///
/// `#[track_caller]` so the panic reports the **calling** commit loop's location, not this shared
/// helper's — preserving the per-site diagnosability of the four distinct `unreachable!`s it replaces.
/// The [`SplitCommitContext`] carries each site's distinguishing `leg` (e.g. `"equity"` /
/// `"replica option"`) and `instrument` key, preserving per-site diagnosability under one shared,
/// normalized message template.
#[track_caller]
pub(crate) fn split_plan_position_mut<'m, AssetKey, InstrumentKey>(
    positions: &'m mut FnvIndexMap<PositionId, Position<AssetKey, InstrumentKey>>,
    pos_id: &PositionId,
    context: SplitCommitContext<'_, InstrumentKey>,
) -> &'m mut Position<AssetKey, InstrumentKey>
where
    InstrumentKey: Debug,
{
    match positions.get_mut(pos_id) {
        Some(position) => position,
        // Plan/state divergence = corruption (see above): `unreachable!`, matching the sibling
        // invariant checks and the four inline `unreachable!`s this helper replaces.
        None => {
            let SplitCommitContext {
                leg,
                instrument,
                id,
                ratio,
            } = context;
            unreachable!(
                "SplitPlan carried {leg} position id {pos_id:?} absent from instrument \
                 {instrument:?}'s positions map (id={id}, ratio={ratio})"
            )
        }
    }
}

impl<Clock, State, ExecutionTxs, Strategy, Risk> Engine<Clock, State, ExecutionTxs, Strategy, Risk>
where
    Clock: EngineClock,
{
    /// Construct a new `Engine`.
    ///
    /// An initial [`EngineMeta`] is constructed from the provided `clock` and `Sequence(0)`.
    ///
    /// This is the only way to construct an `Engine` outside this crate, as the execution
    /// transmitters are private.
    ///
    /// `in_flight_deadlines` says how long an order's request may stay in flight on each exchange
    /// before the engine flags it with [`EngineOutput::InFlightOverdue`]. Pass the deadlines
    /// [`ExecutionBuild`](crate::execution::builder::ExecutionBuild) derived from each
    /// `ExecutionManager`'s `request_timeout`, or [`InFlightDeadlines::default`] to check nothing.
    /// The engine checks after each event it processes, except a `Shutdown` and a `Command` whose
    /// action hit an unrecoverable error.
    pub fn new(
        clock: Clock,
        state: State,
        execution_txs: ExecutionTxs,
        in_flight_deadlines: InFlightDeadlines,
        strategy: Strategy,
        risk: Risk,
    ) -> Self {
        Self {
            meta: EngineMeta {
                time_start: clock.time(),
                sequence: Sequence(0),
                draining: false,
            },
            clock,
            state,
            execution_txs,
            in_flight: InFlightWatch::new(in_flight_deadlines),
            awaiting_ack: AwaitingAck::default(),
            strategy,
            risk,
        }
    }

    /// The deadlines the engine flags orders in flight by (see [`EngineOutput::InFlightOverdue`]).
    pub fn in_flight_deadlines(&self) -> &InFlightDeadlines {
        self.in_flight.deadlines()
    }

    /// Return `Engine` clock time.
    pub fn time(&self) -> Timestamp {
        self.clock.time()
    }

    /// Reset the internal `EngineMeta` to the `clock` time and `Sequence(0)`.
    pub fn reset_metadata(&mut self) {
        self.meta.time_start = self.clock.time();
        self.meta.sequence = Sequence(0);
        self.meta.draining = false;
    }
}

/// Output produced by [`Engine`] operations, used to construct an `Engine` [`EngineAudit`].
///
/// `#[non_exhaustive]`: engine-driven outputs (e.g. corporate-action observables) can be added
/// without breaking downstream exhaustive matches. External matchers must carry a wildcard arm.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum EngineOutput<
    OnTradingDisabled,
    OnDisconnect,
    ExchangeKey = ExchangeIndex,
    InstrumentKey = InstrumentIndex,
> {
    /// Output of an actioned [`Command`].
    ///
    /// **Inline.** [`ActionOutput`]'s inner order payloads are boxed at the root (#195), so
    /// `ActionOutput` is only ~96 B — well under the ~152 B `AlgoOrders` variant that floors
    /// this enum's size. Carrying it inline therefore costs `EngineOutput`
    /// nothing in stack size (and thus in the per-tick [`ProcessAudit`] copy), while avoiding a
    /// heap allocation and pointer indirection on the command path that an outer `Box` would add.
    /// The audit wire format is unchanged (a newtype variant serializes its payload identically
    /// whether boxed or not).
    Commanded(ActionOutput<ExchangeKey, InstrumentKey>),
    OnTradingDisabled(OnTradingDisabled),
    AccountDisconnect(OnDisconnect),
    /// A position closed.
    ///
    /// **Boxed**, because a [`PositionExited`] is large (it carries its per-asset carry and exit
    /// price) and a close is rare: boxing keeps this enum small, and with it the per-tick
    /// [`ProcessAudit`] copy, for an allocation only when a position exits. The audit wire format
    /// is unchanged (a boxed payload serializes as its content).
    PositionExit(Box<PositionExited<AssetIndex, InstrumentKey>>),
    MarketDisconnect(OnDisconnect),

    /// Summary of algorithmic orders generated for a processed event (the per-tick auto-generation
    /// path).
    ///
    /// **Inline.** `GenerateAlgoOrdersOutput`'s inner order payloads are boxed at the root (#195),
    /// so it is only ~152 B, the variant that floors this enum's size now that
    /// [`PositionExit`](Self::PositionExit) is boxed. Carrying it inline therefore costs
    /// `EngineOutput` nothing beyond that floor in stack size (and thus in the per-tick [`ProcessAudit`] copy). The only allocation is the root
    /// boxing of the orders themselves, paid solely when the strategy actually emits some — the
    /// empty no-order case short-circuits before this variant is even constructed. The audit wire
    /// format is unchanged (a newtype variant serializes its payload identically whether boxed or
    /// not).
    AlgoOrders(GenerateAlgoOrdersOutput<ExchangeKey, InstrumentKey>),

    /// An order whose request has been in flight past its exchange's deadline. The engine leaves
    /// the order in flight; see [`in_flight`] for why, and [`InFlightOverdue`] for when it fires.
    InFlightOverdue(InFlightOverdue<ExchangeKey, InstrumentKey>),

    /// Cash-in-lieu observable: a corporate-action split disposed a fractional share quantity
    /// (under [`SplitRoundingPolicy::Floor`]) from one open position. Emitted **per position**
    /// (`position_id` attributes it in hedging mode). The engine writes no balances — the
    /// wrapper reconciles this against the broker's CIL payment, which a simulated venue reports
    /// as a balance snapshot of the quote asset.
    ///
    /// `quantity_fractional_disposed × price_entry_average_post_split` is the cost basis of the
    /// disposed sliver; both fields share the post-split era (Decimal arithmetic, no ratio).
    ///
    /// # Relationship to [`PositionExit`](Self::PositionExit)
    /// A reverse split under `Floor` can round a position's quantity to zero. When that happens the
    /// handler emits **both** a `SplitRemainder` **and** a [`PositionExit`](Self::PositionExit) for
    /// the same `instrument` + `position_id` — there is no value double-count: the `PositionExit`
    /// closes the now-zero-quantity slot and books its realised PnL, while this `SplitRemainder`
    /// records the disposed fractional sliver as cash-in-lieu. So when both share a `position_id`,
    /// this `SplitRemainder` is the position's **entire** remaining disposal.
    ///
    /// **Ordering contract:** within the handler's output `Vec` the `SplitRemainder` is always
    /// emitted **before** its paired `PositionExit`, so a consumer that books cash-in-lieu before
    /// finalising the close can rely on encountering them in that order.
    SplitRemainder {
        /// Instrument whose position was split.
        instrument: InstrumentKey,
        /// Position the remainder was disposed from.
        position_id: PositionId,
        /// Direction of the position (sign of the disposed sliver).
        side: Side,
        /// Post-split fractional shares disposed by `Floor` rounding (always `< 1`, `> 0`).
        quantity_fractional_disposed: Decimal,
        /// The position's split-adjusted per-share basis (`= old_avg / ratio`), read **after**
        /// the split is applied.
        price_entry_average_post_split: Decimal,
    },

    /// The orders an instrument tracked when a split was applied, with the terms the engine
    /// rescaled each to. Also those it put back when the split was undone: there, `pre_split` holds
    /// the terms before the undoing and `post_split` those after it. At a split a venue announced,
    /// it leaves out an order whose open is unanswered, which is not rescaled: see
    /// [`Engine::process_venue_corporate_action`].
    ///
    /// The engine rescales its **view** of each order exactly (quantity and filled quantity × the
    /// ratio, prices ÷ the ratio, no rounding) and takes the venue's next report of it whatever it
    /// says, even with less filled (see "After a split" on
    /// [`TrackedOrder`](crate::engine::state::order::TrackedOrder)). It sends **nothing**: a venue
    /// adjusts resting orders or cancels them, by its own rule, so an engine-side cancel or amend
    /// would act on a guess. The wrapper decides whether to cancel, keep or re-price each order.
    ///
    /// In backtest, the simulated venue cancels or adjusts each order on the split equity itself,
    /// by its configured rule (see
    /// [`SimulatedVenue::apply_corporate_action`](rustrade_execution::exchange::mock::SimulatedVenue::apply_corporate_action)),
    /// and its report of each follows this output. It cancels every order on an option of the
    /// equity, which an `OpenOrdersAtSplit` for that option lists on a standard split, and
    /// refuses a non-standard split while the account holds an option of the equity or has an
    /// order on one.
    OpenOrdersAtSplit {
        /// Instrument whose orders are listed.
        instrument: InstrumentKey,
        /// The orders, each with its terms before and after the split.
        orders: Vec<OpenOrderAtSplit>,
    },

    /// Observable record that a **standard** (OCC even / whole-number-forward) split on an
    /// underlying equity was applied to one option position on that underlying **in place**: the
    /// option's strike was divided by `ratio`, its contract count multiplied by `ratio` (the same
    /// rescale as [`Position::apply_split`](crate::engine::state::position::Position::apply_split),
    /// which the handler does not call directly), and its
    /// cost basis divided by `ratio`. The deliverable/multiplier (`contract_size`) is **unchanged**
    /// — the OCC standard rule keeps the same contract identity, so the engine's ledger stays valid
    /// without any instrument re-registration.
    ///
    /// Emitted **per position** (`position_id` attributes the adjusted slot in hedging mode, where
    /// one option instrument can hold N independent positions) — the same granularity as
    /// [`EngineOutput::SplitRemainder`], because this is an audit record of a completed per-slot
    /// mutation rather than a directive. The strike change is an instrument-level fact repeated in
    /// each per-position record: `strike_pre_split`/`strike_post_split` are identical across all
    /// records for the same `option_instrument` (only `position_id` differs), so a consumer needing
    /// just the strike adjustment can read the first record and ignore the rest.
    ///
    /// The same standard adjustment **also** emits an [`EngineOutput::OpenOrdersAtSplit`] for the
    /// adjusted option's own resting orders, if it has any, rescaled as on the equity path —
    /// observable, never cancelled. No [`EngineOutput::SplitRemainder`]
    /// accompanies it: a whole-number ratio applied to an integer contract count disposes no
    /// fractional sliver.
    OptionPositionAdjustedForSplit {
        /// The option instrument whose strike and position were adjusted.
        option_instrument: InstrumentKey,
        /// The forward split ratio that was applied, as a validated [`SplitRatio`] (always `> 0`;
        /// in practice a whole number `> 1`, since this variant is emitted only for standard splits).
        ratio: SplitRatio,
        /// The option strike before the split was applied.
        strike_pre_split: Decimal,
        /// The option strike after the split (`= strike_pre_split / ratio`).
        strike_post_split: Decimal,
        /// The specific position slot that was adjusted (attribution in hedging mode).
        position_id: PositionId,
    },

    /// Observable signal that a **non-standard** split (every reverse split, and every fractional
    /// forward split) on an underlying equity affected option positions the engine **cannot**
    /// adjust in place. The OCC assigns such options a new contract identity (new deliverable, new
    /// symbol e.g. `MSFT` → `MSFT1`), which would require runtime instrument re-registration — a
    /// wrapper concern, not a library one.
    ///
    /// Unlike [`EngineOutput::UnsupportedCorporateAction`], the underlying equity split **was**
    /// applied and its `id` **was** recorded (the `Spot` target always splits); only the listed
    /// option positions are left at their pre-split terms. This is therefore **not** retryable —
    /// the wrapper must close the listed options (and/or open positions under a pre-declared new
    /// identity), it must not re-inject the same action.
    ///
    /// **Resting option orders are the caller's responsibility here.** Unlike the standard-split
    /// path (and the equity path), this non-standard branch emits **no**
    /// [`EngineOutput::OpenOrdersAtSplit`] for the affected options — the engine touches no option
    /// state on a non-standard split. Any resting orders on the old option identity are therefore
    /// **not** surfaced through this observable; the wrapper must cancel them as part of the
    /// identity change, since they reference a contract identity that no longer trades post-split.
    ///
    /// # Backtest pattern
    /// This is fully backtestable through the same aux-event seam used for the split itself, because
    /// a backtest replays *known* history: pre-declare **both** identities at construction (each with
    /// its own data series — the new identity naturally has prints only post-split), then inject BOTH
    /// the [`CorporateAction`](crate::EngineEvent::CorporateAction) and a flatten
    /// [`Command::ClosePositions`] for the old identity at the split boundary. **Caveat**
    /// (identical to the
    /// [`EngineOutput::OpenOrdersAtSplit`] backtest caveat): in backtest the close trigger is
    /// *pre-planned* (the split date is known ahead), not *reactive* from this observable — the
    /// backtest harness disables the audit stream, so this output is invisible there; the reactive
    /// decision code runs live. Fill timing and P&L stay faithful (the aux merge respects each
    /// event's time).
    OptionPositionsRequireIdentityChange {
        /// The underlying equity instrument that was split.
        split_instrument: InstrumentKey,
        /// The split ratio that was applied to the underlying, as a validated [`SplitRatio`]
        /// (always `> 0`).
        ratio: SplitRatio,
        /// Option instruments (holding positions) on that underlying that require a wrapper-side
        /// identity change; left at pre-split terms by the engine.
        affected_options: Vec<InstrumentKey>,
    },

    /// Observable signal that a [`CorporateAction`](crate::EngineEvent::CorporateAction) could
    /// **not** be processed. The action was **not** applied and its `id` was **not** recorded, so
    /// it remains retryable once the blocking condition is resolved — a corrected instrument key, a
    /// future library version, or a reconciled position. Note some reasons are only retryable after
    /// upstream state is fixed (not automatically on the next identical event); see the per-variant
    /// notes on [`UnsupportedCorporateActionReason`].
    UnsupportedCorporateAction {
        /// The instrument the rejected action targeted.
        instrument: InstrumentKey,
        /// The action's market-fact kind (carried verbatim for the consumer).
        kind: CorporateActionKind,
        /// Why the action could not be processed.
        reason: UnsupportedCorporateActionReason,
    },

    /// Observable, **non-mutating** signal that a
    /// [`CorporateAction`](crate::EngineEvent::CorporateAction) was skipped because its `id` had
    /// already been processed (the handler's idempotency guard fired).
    ///
    /// This is deliberately a **distinct** variant from
    /// [`EngineOutput::UnsupportedCorporateAction`], not a new reason under it: an idempotent skip
    /// is the *opposite* of a rejection on both axes. The `id` **was** recorded — by a **prior,
    /// successful** application — and the action is **not** retryable (re-submitting the same `id`
    /// will always hit this same guard). Reporting it as `UnsupportedCorporateAction` would falsely
    /// tell a consumer the action was not applied and remains retryable.
    ///
    /// Emitted so a consumer watching only the output/audit stream can distinguish "duplicate `id`,
    /// correctly ignored" from "a successful split on an instrument with nothing to adjust" — both
    /// otherwise produce no mutation observables.
    ///
    /// **`instrument` was not mutated.** A consumer that folds
    /// [`SplitRemainder`](Self::SplitRemainder) / [`PositionExit`](Self::PositionExit) /
    /// [`OptionPositionAdjustedForSplit`](Self::OptionPositionAdjustedForSplit) into a mutation
    /// tally must **not** count this variant.
    ///
    /// # Two emitters — read `instrument`, not the variant
    /// - The **target** guard: the action named `instrument` and its `id` was already applied
    ///   there. Nothing was mutated anywhere, and this is the only output of the event.
    /// - The **per-option** guard on a standard split: `instrument` is an *option* on the splitting
    ///   underlying that this same `id` had already adjusted, so its strike was not divided again.
    ///   The rest of the action still proceeds, so this arrives **alongside** the target's mutation
    ///   observables — one per suppressed option.
    CorporateActionAlreadyProcessed {
        /// The instrument that was skipped — the duplicate action's target, or an option on the
        /// splitting underlying this action had already adjusted (see above).
        instrument: InstrumentKey,
        /// The re-submitted action's market-fact kind (carried verbatim for the consumer). This is
        /// the kind of the duplicate event, which — should a caller violate the idempotency contract
        /// by reusing an `id` with a different `kind` — is not necessarily the originally-applied one.
        kind: CorporateActionKind,
        /// The already-processed action `id` that was skipped.
        id: SmolStr,
    },

    /// Observable, **non-mutating** signal that a market or account stream event named an exchange
    /// the engine was not built against, so it could not be routed and was dropped.
    ///
    /// Emitted in place of the panic this path used to take. The check is now performed on **every**
    /// market event rather than only while global connectivity is degraded, so a misconfigured
    /// exchange is reported on its first event instead of surfacing hours later on a reconnect —
    /// see [`UntrackedExchange`] for the full rationale and for exactly what was left untouched.
    ///
    /// **No state was mutated**, including
    /// [`ConnectivityStates::global()`](crate::engine::state::connectivity::ConnectivityStates::global()).
    /// A consumer folding
    /// observables into a mutation tally must not count this variant — the same treatment as
    /// [`CorporateActionAlreadyProcessed`](Self::CorporateActionAlreadyProcessed).
    ///
    /// Repeats per offending event, not once per exchange: the engine holds no "already reported"
    /// set for untracked venues, since by definition it has no state keyed on them. A consumer that
    /// wants one alert per venue must deduplicate on `exchange` itself.
    UntrackedExchange(UntrackedExchange),

    /// Observable signal that a [`ContractExpiry`](crate::EngineEvent::ContractExpiry) did **not**
    /// settle the instrument: no position was closed and `expiration_processed` was **not** set.
    ///
    /// Whether the event is worth re-injecting depends on `reason` — see
    /// [`ContractExpiryNotSettledReason`]. An expiry that settles with no position open emits no
    /// output at all, and neither does a duplicate of an expiry already processed.
    ContractExpiryNotSettled {
        /// The instrument the expiry targeted.
        instrument: InstrumentKey,
        /// Why the expiry was not settled.
        reason: ContractExpiryNotSettledReason,
    },

    /// An account snapshot reported a position that differs from the engine's, one output per
    /// instrument. See [`PositionDrift`] and
    /// [`EngineState::position_drift`](crate::engine::state::EngineState::position_drift) for what
    /// is compared.
    ///
    /// The engine checks every account snapshot it processes: the one each execution link sends
    /// when it connects, and again after every reconnect. Only instruments whose position the
    /// venue reports are compared, see
    /// [`PositionReport`](rustrade_execution::position::PositionReport).
    ///
    /// Nothing is corrected: the engine keeps its own positions, and the strategy and risk
    /// manager keep acting on them. Drift can be transient, when a fill reached the venue's
    /// position before its trade reached the engine; it can also mean a position changed outside
    /// the engine, by a manual order, a liquidation or an expiry the engine did not see. Deciding
    /// between them, and what to do, is the caller's.
    PositionDrift(PositionDrift<InstrumentKey>),

    /// The engine followed an order it tracks across a replace at the venue, to a new venue order
    /// id, a new client order id, or both, as a venue's report linked it. See [`OrderReplaced`],
    /// which says what happens to a request in flight under the old client order id.
    ///
    /// Emitted for the account event carrying the report, an order snapshot or an account
    /// snapshot, before any other output of that event. Not emitted for the answer to the engine's own amend.
    ///
    /// **Boxed**, as [`OrderTermsChanged`](Self::OrderTermsChanged).
    OrderReplaced(Box<OrderReplaced<ExchangeKey, InstrumentKey>>),

    /// A venue reported terms for an order the engine tracks that differ from those it tracked,
    /// and the engine adopted them: the order changed at the venue, other than by an amend the
    /// engine sent and has the answer to. See [`OrderTermsChanged`] and
    /// [`OrderManager::update_from_order_snapshot`] for what is adopted.
    ///
    /// Only terms the report says the venue stated
    /// ([`ReportedTerms`](rustrade_execution::order::report::ReportedTerms)) are read, so a venue
    /// whose reports state none never produces this. Emitted for the account event carrying the
    /// report, an order snapshot or an account snapshot, after any
    /// [`OrderReplaced`](Self::OrderReplaced) and before any other output of that event.
    ///
    /// **Boxed**, because it carries the order's terms twice and is rare.
    OrderTermsChanged(Box<OrderTermsChanged<ExchangeKey, InstrumentKey>>),

    /// A venue reported terms for an order the engine tracks that the engine did not adopt: a
    /// change of kind or time in force, or terms matching neither side of an amend in flight. The
    /// engine goes on tracking the order on its own terms. See [`OrderTermsDiverged`].
    ///
    /// Emitted after any [`OrderTermsChanged`](Self::OrderTermsChanged) of the same report. What to
    /// do (look the order up, cancel it, carry on) is the caller's.
    ///
    /// **Boxed**, as [`OrderTermsChanged`](Self::OrderTermsChanged).
    OrderTermsDiverged(Box<OrderTermsDiverged<ExchangeKey, InstrumentKey>>),

    /// The engine began tracking an order from a venue's report of it, not from a request it
    /// sent: an order placed outside the engine, or one an earlier run placed, listed again. See
    /// [`OrderAdopted`].
    ///
    /// Emitted for the account event carrying the report, an order snapshot or an account
    /// snapshot, after any [`OrderTermsDiverged`](Self::OrderTermsDiverged) of the same event.
    /// What to do with the order (cancel it, hand it to a strategy, leave it) is the caller's.
    ///
    /// **Boxed**, because it carries a whole order.
    OrderAdopted(Box<OrderAdopted<ExchangeKey, InstrumentKey>>),

    /// A venue reported an untracked order working that the engine did not track, for the reason
    /// [`OrderNotAdopted`] gives. The order may still be working at the venue.
    ///
    /// Emitted after any [`OrderAdopted`](Self::OrderAdopted) of the same event. The engine keeps
    /// no record of a refusal, so it is emitted again for every report of the order that cannot
    /// be tracked, an account snapshot listing it included. A consumer acting on it once
    /// deduplicates on the order's key.
    ///
    /// **Boxed**, as [`OrderAdopted`](Self::OrderAdopted).
    OrderNotAdopted(Box<OrderNotAdopted<ExchangeKey, InstrumentKey>>),

    /// A simulated venue's checkpoint reached the engine, and this is the engine's answer: the
    /// venue's state, and the engine's positions and applied corporate actions on that venue, at
    /// the same point in the account stream. See [`EngineCheckpoint`] for how to restore both from
    /// it.
    ///
    /// Emitted for the
    /// [`VenueCheckpoint`](rustrade_execution::AccountEventKind::VenueCheckpoint) account event,
    /// which only a simulated venue sends, when asked: for a paper venue, by
    /// [`PaperVenue::checkpoint`](crate::execution::paper::PaperVenue::checkpoint). An engine
    /// driven by hand reads it off the audit [`process`](Processor::process) returns.
    ///
    /// **Boxed**, because a checkpoint holds a venue's whole state and is rare.
    Checkpoint(Box<EngineCheckpoint>),

    /// A reduce-only order's fill the engine cut so it would not grow or flip the position it
    /// reduces, or applied none of. See the reduce-only section of
    /// [`InstrumentState::update_from_trade`](crate::engine::state::instrument::InstrumentState::update_from_trade).
    ///
    /// Emitted for the account event that booked the fill, before the fill's
    /// [`FillBooked`](Self::FillBooked) and any [`PositionExit`](Self::PositionExit) it caused,
    /// and only when the cut acted: a reduce-only fill its position took whole emits none.
    ///
    /// [`StateReplicaManager`](crate::engine::audit::state_replica::StateReplicaManager) reads it
    /// to cut the same fill, since a replica cannot know an order was reduce-only.
    ReduceOnlyCapped(ReduceOnlyCapped<InstrumentKey>),

    /// A fill whose fee was charged in a third asset, neither the instrument's base nor its quote,
    /// and how the engine valued that fee in quote: the pricing instrument and price, or why it
    /// could not. See [`FeeConversion`] and
    /// [`EngineState::update_from_account`](crate::engine::state::EngineState::update_from_account).
    ///
    /// One per such fill, converted or not, emitted for the account event whose fill it was,
    /// before any [`ReduceOnlyCapped`](Self::ReduceOnlyCapped) or
    /// [`PositionExit`](Self::PositionExit) for that fill. A fill with no fee, or one in base or
    /// quote, emits none. An unconverted fill is also counted on
    /// [`TearSheet::fills_fee_unconverted`](crate::statistic::summary::instrument::TearSheet::fills_fee_unconverted).
    FeeConversion(FeeConversion<AssetIndex, InstrumentKey>),

    /// Where the engine routed a cash flow: to an instrument, with what applying it to that
    /// instrument's carry did, or to the account as a whole. See [`CashFlowRouted`] and
    /// [`InstrumentState::update_from_cash_flow`](crate::engine::state::instrument::InstrumentState::update_from_cash_flow).
    ///
    /// One for each [`AccountEventKind::CashFlow`], whatever happened to it, emitted for that
    /// event. A flow not applied to carry is also logged, but this is the signal a program can
    /// count: a flow from before the session, as a restart re-reads to rebuild a restored
    /// position's carry, is logged only at DEBUG.
    CashFlowRouted(CashFlowRouted<InstrumentKey>),

    /// What the engine did about an order whose
    /// [`cancel_after`](rustrade_execution::order::request::RequestOpen::cancel_after) ran out:
    /// see [`OrderDeadlineOutput`] and [`order_deadline`].
    ///
    /// One for each
    /// [`AccountEventKind::OrderDeadline`], emitted for that event, and one more on the event that acknowledged an order the deadline
    /// found unacknowledged.
    OrderDeadline(OrderDeadlineOutput<ExchangeKey, InstrumentKey>),

    /// A fill, as the engine booked it to a position: its quantity and fees as PnL counts them,
    /// which can differ from the trade the venue reported, and the position's size before and
    /// after. See [`FillBooked`].
    ///
    /// One per fill booked, in the order booked, for the event that booked it:
    /// - the account event that reported the fill;
    /// - a later account event, when the fill had to wait for the report that names its order;
    /// - an [`EngineEvent::ContractExpiry`] the engine settled.
    ///
    /// Emitted before the [`PositionExit`](Self::PositionExit) of a position the fill closed. A
    /// [`StateReplicaManager`](crate::engine::audit::state_replica::StateReplicaManager) does not
    /// read it: it books the fill itself.
    ///
    /// **Boxed**, because it carries a whole trade.
    FillBooked(Box<FillBooked<AssetIndex, InstrumentKey>>),

    /// Observable record that a split was undone by an
    /// [`UndoStockSplit`](CorporateActionKind::UndoStockSplit): every position it rescaled, and the
    /// strike of every option it adjusted, is back to what it was before the split. Followed by an
    /// [`OpenOrdersAtSplit`](Self::OpenOrdersAtSplit) for each instrument with an order put back.
    SplitUndone {
        /// The equity whose split was undone.
        instrument: InstrumentKey,
        /// The id the split was applied under, not the undo's own.
        id: SmolStr,
        /// The ratio the split was applied with.
        ratio: SplitRatio,
        /// The options the split had adjusted, and which are back on their terms before it.
        options: Vec<InstrumentKey>,
    },
}

/// One order an instrument tracked when a split was applied, carried by an
/// [`EngineOutput::OpenOrdersAtSplit`] observable, with its terms before and after the engine
/// rescaled it.
///
/// `post_split` is `pre_split` with the quantity × the ratio and every price ÷ the ratio, exactly
/// (see "After a split" on [`TrackedOrder`](crate::engine::state::order::TrackedOrder) for what
/// is a price). It is the engine's view, not the venue's: the venue's next report of the order
/// says how it adjusted the order, if it did, and the engine takes that.
///
/// An order with an amend in flight at the split is captured at the values it rested at before
/// the amend. The engine rescales the amend's new values too, but the venue answers the amend it
/// was sent, on the old scale, so wait for that answer, or cancel the order, before re-pricing it
/// for the split.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller; build one with
/// [`OpenOrderAtSplit::new`].
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
#[non_exhaustive]
pub struct OpenOrderAtSplit {
    /// Client order id of the order.
    pub cid: ClientOrderId,
    /// The order's terms before the split.
    pub pre_split: OrderTerms,
    /// The order's terms after the engine rescaled them for the split.
    pub post_split: OrderTerms,
}

/// Reason a [`ContractExpiry`](crate::EngineEvent::ContractExpiry) was not settled, carried by
/// [`EngineOutput::ContractExpiryNotSettled`].
///
/// `#[non_exhaustive]`: further causes can be added without breaking downstream exhaustive
/// matches.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum ContractExpiryNotSettledReason {
    /// The instrument never expires (`Spot`, `Perpetual`, `Cfd`), so the event is a caller error.
    /// It was rejected before anything was touched: no order was cancelled, no position closed.
    /// **Not** retryable — the same event is rejected every time.
    InstrumentNeverExpires,
    /// The price settlement is computed from was unavailable: for an option, the last price of
    /// its underlying `Spot` instrument on the same exchange; for a future, its own last price.
    ///
    /// The instrument's open orders **were** cancelled (that step precedes the price lookup), but
    /// its positions are untouched. **Retryable**: re-inject the `ContractExpiry` once that price
    /// has arrived.
    SettlementPriceUnavailable,
    /// More than one `Spot` instrument matches the option's underlying `(base, quote, exchange)`,
    /// so nothing says which one's last price settlement should be computed from. Settling
    /// against either would be a guess; a [`CorporateAction`](crate::EngineEvent::CorporateAction)
    /// split on the same identity is rejected for the same reason
    /// ([`UnsupportedCorporateActionReason::AmbiguousSplitTarget`]).
    ///
    /// As for `SettlementPriceUnavailable`, the instrument's open orders **were** cancelled, but
    /// its positions are untouched and `expiration_processed` stays unset. **Not** retryable: the
    /// instrument set is fixed at construction, so the same event is rejected every time until
    /// the engine is constructed with one `Spot` instrument per underlying.
    ///
    /// Raised only when a position needs settling. An option expiring with no position open needs
    /// no price, so its expiry completes whatever the underlying.
    AmbiguousUnderlying,
    /// The event's `InstrumentIndex` is not an instrument this engine was built with: for
    /// example one taken from another `IndexedInstruments`. It was rejected before anything was
    /// touched. **Not** retryable — the same event is rejected every time.
    ///
    /// The output's `instrument` is that unresolved index: look it up, if at all, with
    /// [`InstrumentStates::get_index`](crate::engine::state::instrument::InstrumentStates::get_index),
    /// since `instrument_index` would panic on it.
    UnknownInstrument,
}

/// How a [`ContractExpiry`](crate::EngineEvent::ContractExpiry) settles an expiring contract.
#[derive(Debug, Clone, Copy)]
enum ExpirySettlement {
    /// An option settles at intrinsic value against the last price of its deliverable underlying,
    /// the `Spot` instrument on the option's `(base, quote, exchange)`.
    OptionIntrinsic {
        kind: OptionKind,
        strike: Decimal,
        base: AssetIndex,
        quote: AssetIndex,
        exchange: ExchangeIndex,
    },
    /// A future settles at its own last price.
    OwnLastPrice,
}

impl ExpirySettlement {
    /// The instrument's expiry and how it settles, or `None` for an instrument that never expires.
    ///
    /// Matches every [`InstrumentKind`] explicitly, so a new kind must decide here whether and how
    /// it settles rather than fall through to a default.
    fn of(instrument: &Instrument<ExchangeIndex, AssetIndex>) -> Option<(Timestamp, Self)> {
        match &instrument.kind {
            InstrumentKind::Option(contract) => Some((
                contract.expiry,
                Self::OptionIntrinsic {
                    kind: contract.kind,
                    strike: contract.strike,
                    base: instrument.underlying.base,
                    quote: instrument.underlying.quote,
                    exchange: instrument.exchange,
                },
            )),
            InstrumentKind::Future(contract) => Some((contract.expiry, Self::OwnLastPrice)),
            InstrumentKind::Spot | InstrumentKind::Perpetual(_) | InstrumentKind::Cfd(_) => None,
        }
    }

    /// Whether a position on `side` lapses, settling at zero with no reference price: a long
    /// option when the engine settles with [`LongOptionExpiry::Lapse`]. `long_options` is `None`
    /// when the venue settles.
    fn lapses(self, long_options: Option<LongOptionExpiry>, side: Side) -> bool {
        matches!(self, Self::OptionIntrinsic { .. })
            && long_options == Some(LongOptionExpiry::Lapse)
            && side == Side::Buy
    }

    /// The settlement price, given the reference price: the underlying's last price for
    /// [`Self::OptionIntrinsic`], the contract's own for [`Self::OwnLastPrice`].
    fn price(self, reference: Decimal) -> Decimal {
        match self {
            // ITM call: intrinsic = underlying_spot - strike (per-share).
            // ATM (spot == strike): intrinsic = 0 by cash-settlement convention.
            Self::OptionIntrinsic {
                kind: OptionKind::Call,
                strike,
                ..
            } => (reference - strike).max(Decimal::ZERO),
            // ITM put: intrinsic = strike - underlying_spot (per-share).
            // ATM (spot == strike): intrinsic = 0 by cash-settlement convention.
            Self::OptionIntrinsic {
                kind: OptionKind::Put,
                strike,
                ..
            } => (strike - reference).max(Decimal::ZERO),
            Self::OwnLastPrice => reference,
        }
    }
}

/// Reason a [`CorporateAction`](crate::EngineEvent::CorporateAction) could not be processed,
/// carried by [`EngineOutput::UnsupportedCorporateAction`].
///
/// `#[non_exhaustive]`: further rejection causes (e.g. a non-standard option split requiring a
/// symbol-identity change) can be added without breaking downstream exhaustive matches.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum UnsupportedCorporateActionReason {
    /// The target instrument is not the deliverable equity (e.g. an option, perpetual, future, or
    /// **CFD**). Equity-split arithmetic is invalid for these; option splits are handled
    /// separately, as part of processing the underlying equity's action.
    ///
    /// The eligibility rule is `InstrumentKind::is_split_eligible`; `Spot` is its only current
    /// spelling, but the rule is the deliverable equity, so judge a new `InstrumentKind` against
    /// the rule rather than against today's arm.
    InstrumentKindNotSupported,
    /// The corporate-action kind is not handled by this engine version (only stock splits are
    /// supported). Reachable once non-split kinds (dividends, spin-offs, …) are delivered.
    ActionKindNotSupported,
    /// A position the split would mutate is in an invalid state that pre-validation rejected
    /// **before any mutation** — specifically a **held option position with a non-integer contract
    /// count** facing a standard (whole-number) split. Option contracts are whole; a fractional
    /// count is state corruption, so the action is rejected atomically rather than silently floored
    /// (under `Floor`) or carried (under `Fractional`). **Not** self-healing on retry: the
    /// corrupted position must be reconciled before the action can succeed.
    PositionStateInvalid,
    /// The split arithmetic would overflow `Decimal` for at least one affected position, option
    /// strike or tracked order — an extreme ratio, quantity or price driving a rescaled field past
    /// `Decimal::MAX`. Detected by the read-only pre-validation pass, so **nothing** was mutated. Indicates a corrupt or
    /// adversarial feed rather than a transient condition.
    ArithmeticOverflow,
    /// The action's target is **not the unique split-eligible instrument** on its
    /// `(base, quote, exchange)` underlying identity — at least one other registered instrument is
    /// also split-eligible on the same identity.
    ///
    /// The option chain a split must adjust is resolved by that identity alone — every
    /// [`InstrumentState`](crate::engine::state::instrument::InstrumentState) whose underlying pair
    /// and exchange match the target's — so a second eligible instrument is an equally valid
    /// trigger for adjusting the *same* chain:
    /// nothing in the engine state can say which of the two the options are actually written on.
    /// Applying the split anyway would divide every strike on the chain once per trigger, silently
    /// for unheld options. The action is rejected before any mutation and the `id` is not recorded.
    ///
    /// **Not** self-healing on retry: the instrument set is fixed at construction, so resolving it
    /// means constructing the engine with one deliverable instrument per underlying identity — the
    /// registry is wrong, not the action.
    AmbiguousSplitTarget,
    /// The action's `InstrumentIndex` is not an instrument this engine was built with: for
    /// example one taken from another `IndexedInstruments`. It was rejected before anything was
    /// touched and the `id` is not recorded. **Not** self-healing on retry: the same event is
    /// rejected every time.
    ///
    /// The output's `instrument` is that unresolved index: look it up, if at all, with
    /// [`InstrumentStates::get_index`](crate::engine::state::instrument::InstrumentStates::get_index),
    /// since `instrument_index` would panic on it.
    UnknownInstrument,
    /// An [`UndoStockSplit`](CorporateActionKind::UndoStockSplit) names an id no action on the
    /// instrument was applied under.
    SplitNotApplied,
    /// An [`UndoStockSplit`](CorporateActionKind::UndoStockSplit) names a split that is not the
    /// last one applied to the instrument: another was applied after it, or it was already undone.
    /// Also one applied by a release that kept no record of what a split changed, in a state
    /// restored from its snapshot.
    SplitNotLast,
    /// An [`UndoStockSplit`](CorporateActionKind::UndoStockSplit) names a split since which the
    /// equity, or an option the split adjusted, has traded, or a position in one has changed
    /// otherwise, as at an expiry. Such a fill is on the market's own scale and the position is
    /// not, so neither the position nor the PnL it realised can be put right by undoing the split:
    /// reconcile the position with the venue's. In a backtest, correct the split and run again.
    TradedSinceSplit,
    /// An [`UndoStockSplit`](CorporateActionKind::UndoStockSplit) names a split that rounded a
    /// fraction of a share off a position, under [`SplitRoundingPolicy::Floor`]: the
    /// [`SplitRemainder`](EngineOutput::SplitRemainder) it reported may have been paid out since.
    SplitDisposedFraction,
}

/// Output produced by the [`Engine`] updating from an [`TradingState`], used to construct
/// an `Engine` [`EngineAudit`].
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum UpdateTradingStateOutput<OnTradingDisabled> {
    None,
    OnTradingDisabled(OnTradingDisabled),
}

/// Output produced by the [`Engine`] updating from an [`AccountStreamEvent`], used to construct
/// an `Engine` [`EngineAudit`].
///
/// `#[non_exhaustive]`: matches [`EngineOutput`], which this feeds — engine-driven observables can
/// be added without breaking downstream exhaustive matches.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[allow(clippy::large_enum_variant)] // PositionExit is rare; avoiding Box keeps API simple
#[non_exhaustive]
pub enum UpdateFromAccountOutput<OnDisconnect, InstrumentKey = InstrumentIndex> {
    None,
    OnDisconnect(OnDisconnect),

    /// The event booked a fill, one closed a position, the engine cut a reduce-only fill, it
    /// valued a third-asset fee, the event's order report followed a replace, changed an order's
    /// terms, left them diverged, or reported an untracked order the engine adopted or refused, or
    /// the event was a cash flow, routed to an instrument or left on the account. Never empty, and
    /// never for an account snapshot, which is [`AccountSnapshot`](Self::AccountSnapshot). Each
    /// becomes an [`EngineOutput`]:
    /// [`OrderReplaced`](EngineOutput::OrderReplaced),
    /// [`OrderTermsChanged`](EngineOutput::OrderTermsChanged),
    /// [`OrderTermsDiverged`](EngineOutput::OrderTermsDiverged),
    /// [`OrderAdopted`](EngineOutput::OrderAdopted) and
    /// [`OrderNotAdopted`](EngineOutput::OrderNotAdopted), then
    /// [`CashFlowRouted`](EngineOutput::CashFlowRouted), then
    /// [`FeeConversion`](EngineOutput::FeeConversion), then
    /// [`ReduceOnlyCapped`](EngineOutput::ReduceOnlyCapped) for each cut, then
    /// [`FillBooked`](EngineOutput::FillBooked) for each fill, then
    /// [`PositionExit`](EngineOutput::PositionExit). A cash flow carries only its
    /// [`CashFlowRouted`](EngineOutput::CashFlowRouted).
    ///
    /// Named `FillsApplied` before it carried more than fills. `#[serde(alias)]` so an output a
    /// caller serialised under that name still loads. The engine's audit never stores this
    /// output: it carries the [`EngineOutput`]s made from it.
    #[serde(alias = "FillsApplied")]
    Applied(AccountEventApplied<AssetIndex, InstrumentKey>),

    /// The event named an exchange the engine does not track; nothing was updated, and
    /// `on_disconnect` was **not** called. See [`UntrackedExchange`].
    UntrackedExchange(UntrackedExchange),

    /// An account snapshot reported positions that differ from the engine's, orders it followed
    /// across a replace, orders whose terms the engine adopted or left diverged, or untracked
    /// orders it adopted or refused, or let the engine book fills that were waiting for a report
    /// naming their order. Never both empty.
    ///
    /// Each becomes an [`EngineOutput`]: those of `applied`, in the order
    /// [`Applied`](Self::Applied) gives, then
    /// [`PositionDrift`](EngineOutput::PositionDrift) for each instrument.
    AccountSnapshot {
        /// The positions that differ from the engine's, one per instrument. See
        /// [`EngineOutput::PositionDrift`].
        drift: Vec<PositionDrift<InstrumentKey>>,
        /// What the snapshot's order reports did: the replaces followed, the terms they changed
        /// or left diverged, the untracked orders adopted or refused, and what the waiting fills
        /// they let the engine book did.
        ///
        /// When those fills closed several positions, only the last is in
        /// [`AccountEventApplied::exited`], and a warning says so.
        applied: AccountEventApplied<AssetIndex, InstrumentKey>,
    },

    /// A simulated venue's checkpoint, answered with the engine's positions and applied corporate
    /// actions. See
    /// [`EngineOutput::Checkpoint`].
    Checkpoint(Box<EngineCheckpoint>),

    /// The venue announced a corporate action, which is **not yet applied**: pass it to
    /// [`Engine::process_venue_corporate_action`], as [`Engine::process`](Processor::process) does.
    /// It becomes no [`EngineOutput`] itself; that call returns them.
    CorporateAction(VenueCorporateAction<InstrumentKey>),
}

/// Output produced by the [`Engine`] updating from an [`MarketStreamEvent`], used to construct
/// an `Engine` [`EngineAudit`].
///
/// `#[non_exhaustive]`: see [`UpdateFromAccountOutput`].
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum UpdateFromMarketOutput<OnDisconnect> {
    None,
    OnDisconnect(OnDisconnect),

    /// The event named an exchange the engine does not track; nothing was updated, and neither
    /// `on_disconnect` nor any instrument state was touched. See [`UntrackedExchange`].
    UntrackedExchange(UntrackedExchange),
}

impl<OnTradingDisabled, OnDisconnect, ExchangeKey, InstrumentKey>
    From<ActionOutput<ExchangeKey, InstrumentKey>>
    for EngineOutput<OnTradingDisabled, OnDisconnect, ExchangeKey, InstrumentKey>
{
    fn from(value: ActionOutput<ExchangeKey, InstrumentKey>) -> Self {
        Self::Commanded(value)
    }
}

impl<OnTradingDisabled, OnDisconnect, ExchangeKey, InstrumentKey>
    From<PositionExited<AssetIndex, InstrumentKey>>
    for EngineOutput<OnTradingDisabled, OnDisconnect, ExchangeKey, InstrumentKey>
{
    fn from(value: PositionExited<AssetIndex, InstrumentKey>) -> Self {
        Self::PositionExit(Box::new(value))
    }
}

impl<OnTradingDisabled, OnDisconnect, ExchangeKey, InstrumentKey>
    From<GenerateAlgoOrdersOutput<ExchangeKey, InstrumentKey>>
    for EngineOutput<OnTradingDisabled, OnDisconnect, ExchangeKey, InstrumentKey>
{
    fn from(value: GenerateAlgoOrdersOutput<ExchangeKey, InstrumentKey>) -> Self {
        Self::AlgoOrders(value)
    }
}

#[cfg(test)]
mod size_guard {
    use super::*;

    /// Regression guard: `EngineOutput` stays small so the per-tick `ProcessAudit` copy is cheap. Its
    /// floor is the largest inline variant, `AlgoOrders` (`GenerateAlgoOrdersOutput`, ~152 B). The
    /// order payloads of `AlgoOrders`/`Commanded` are boxed at the root (#195), and `PositionExit`
    /// is boxed because a `PositionExited` is large and a close is rare. This bound (<= 192 B)
    /// catches a large regression — a new big inline variant, a re-inlined payload, or an unboxed
    /// `PositionExited` — while leaving headroom for unrelated growth.
    #[test]
    fn engine_output_stays_small() {
        // Measured 176 B, floored by the AlgoOrders variant.
        let size = std::mem::size_of::<EngineOutput<(), (), ExchangeIndex, InstrumentIndex>>();
        assert!(
            size <= 192,
            "EngineOutput grew to {size} B (expected <= 192): a variant gained a large inline \
             payload. AlgoOrders/Commanded order payloads must stay root-boxed (#195), and \
             PositionExit must stay boxed."
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod serde_compat {
    use super::*;

    /// The account-event output was named `FillsApplied`: it now writes `Applied`, and an output
    /// serialised under the old name still loads.
    #[test]
    fn an_applied_output_written_as_fills_applied_still_loads() {
        let output = UpdateFromAccountOutput::<(), InstrumentIndex>::Applied(AccountEventApplied {
            cash_flow: Some(CashFlowRouted::Account),
            ..AccountEventApplied::default()
        });

        let json = serde_json::to_value(&output).unwrap();
        let tags: Vec<&String> = json.as_object().unwrap().keys().collect();
        assert_eq!(tags, ["Applied"]);

        let old = serde_json::json!({ "FillsApplied": json["Applied"] });
        let loaded: UpdateFromAccountOutput<(), InstrumentIndex> =
            serde_json::from_value(old).unwrap();
        assert_eq!(loaded, output);
    }
}
