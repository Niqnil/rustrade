//! Turns what an engine processed, and the state it left, into the [`Record`]s of a run.
//!
//! Three steps, which the hooks call in this order for each instant:
//! 1. [`Recorder::observe`] keeps what an event's audit reports, and notes which instruments and
//!    assets the event may have changed.
//! 2. [`Recorder::read`] reads those from the engine's state, once every event of the instant is
//!    processed.
//! 3. [`Recorder::advance`] moves to a later instant, writing what the last one changed.

use super::{
    BalanceSample, OpeningPnl, OpeningPosition, PnlRange, PnlSample, PositionSample,
    RECORDING_FORMAT, Record, RecordKind, RecordSink, RecordedCashFlow, RecordedMark,
    RecordedMarkKind, Recording, RecordingOptions, RecordingStart, RunId, signed_quantity,
};
use crate::{
    EngineEvent,
    engine::{
        Engine, EngineOutput,
        audit::EngineAudit,
        clock::EngineClock,
        state::{
            EngineState,
            connectivity::ConnectivityDimension,
            instrument::{CashFlowRouted, InstrumentState, data::InstrumentDataState},
            position::Position,
        },
    },
    execution::AccountStreamEvent,
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_data::streams::consumer::MarketStreamEvent;
use rustrade_execution::{AccountConnection, AccountEvent, AccountEventKind, balance::Balance};
use rustrade_instrument::{
    asset::AssetIndex,
    exchange::{ExchangeId, ExchangeIndex},
    instrument::InstrumentIndex,
};
use std::time::Duration;
use tracing::warn;

/// Records a run from what each call on the engine, or on what drives it, returns.
///
/// For a [`SimStepper`](crate::execution::sim::SimStepper):
///
/// ```ignore
/// let mut recorder = Recorder::new(RecordingOptions::default(), &engine);
/// for (time, bars) in steps {
///     let audits = stepper.step(&mut engine, time, bars)?;
///     recorder.record(&engine, &audits);
///     // ... act on the engine, then book it at this instant:
///     let audits = stepper.settle(&mut engine)?;
///     recorder.record(&engine, &audits);
/// }
/// let audits = stepper.finish(&mut engine)?;
/// recorder.record(&engine, &audits);
/// let recording = recorder.finish();
/// ```
///
/// For a live or paper engine driven by a loop of your own, record each call as it returns. One to
/// [`Engine::update_from_account_stream`] returns no audit, but
/// [`ProcessAudit::with_account_update`](crate::engine::audit::ProcessAudit::with_account_update)
/// makes the one wanted:
///
/// ```ignore
/// let audit = engine.process(EngineEvent::Market(event));
/// recorder.record(&engine, &[audit]);
///
/// // Before the update, or a cash flow the strategy would give a position stays on the account:
/// if let AccountStreamEvent::Item(event) = &mut event {
///     engine.attribute_cash_flow(event);
/// }
/// let output = engine.update_from_account_stream(&event);
/// // ... act on the output, then hand it over:
/// let audit = ProcessAudit::with_account_update(EngineEvent::Account(event), output);
/// recorder.record(&engine, &[EngineAudit::Process(audit)]);
/// ```
///
/// That call does not move a clock driven by events, such as a
/// [`HistoricalClock`](crate::engine::clock::HistoricalClock): have the clock process the event
/// first. And a corporate action a venue announces is not applied by it: add the outputs of
/// [`Engine::process_venue_corporate_action`] to the audit before recording it.
///
/// For a run loop, use a [`RecordingEngine`](super::RecordingEngine).
///
/// What it records goes to its `Sink`: a [`Recording`] in memory, or with
/// [`with_sink`](Self::with_sink) one of your own.
#[derive(Debug)]
pub struct Recorder<Sink = Recording> {
    output: Output<Sink>,
    options: RecordingOptions,
    /// The engine's exchanges, each at its index.
    exchanges: Vec<ExchangeId>,
    time_start: Timestamp,
    /// Whether what the account opened with is known, for each asset by its index.
    opening_known: Vec<bool>,
    /// The instant being recorded. Everything before it is written, or held in `instruments` and
    /// `quotes` for the interval it is in.
    instant: Timestamp,
    /// The clock's last reading: `instant`, or earlier once the clock was set back.
    clock: Timestamp,
    /// The instruments and assets the instant's events may have changed, to read.
    dirty_instruments: DirtySet,
    dirty_assets: DirtySet,
    /// The last balance written of each asset, by its index.
    balances: Vec<Option<Balance>>,
    /// The balances read at `instant` that differ from those.
    changed_balances: Vec<BalanceSample>,
    instruments: Vec<InstrumentTrack>,
    /// The instruments read at `instant`, to compare with what was written.
    fresh: DirtySet,
    quotes: Vec<QuoteTrack>,
    /// The instruments with a held sample.
    holding: Vec<usize>,
    /// Empty but while the held samples of the quote assets are written. Kept for its memory.
    writing: Vec<PnlSample>,
    /// The interval the held samples are in.
    interval: Option<i128>,
    /// Whether a fill was booked at `instant`.
    filled: bool,
    /// The streams that went down and have sent nothing since.
    down: Vec<(ExchangeIndex, ConnectivityDimension)>,
}

/// Numbers the records, and hands them to the sink.
#[derive(Debug)]
struct Output<Sink> {
    sink: Sink,
    run_id: Option<RunId>,
    /// The next record's.
    sequence: u64,
    refused: u64,
}

impl<Sink> Output<Sink>
where
    Sink: RecordSink,
{
    fn write(&mut self, time: Timestamp, kind: RecordKind) {
        let record = Record {
            run_id: self.run_id.clone(),
            sequence: self.sequence,
            time,
            kind,
        };
        self.sequence += 1;
        if self.sink.take_record(record).is_err() {
            if self.refused == 0 {
                let sequence = self.sequence - 1;
                warn!(
                    sequence,
                    "the sink refused a record - going on without it, and counting any more"
                );
            }
            self.refused += 1;
        }
    }
}

/// One instrument's PnL over time.
#[derive(Debug)]
struct InstrumentTrack {
    /// Its quote asset's place in [`Recorder::quotes`].
    quote: usize,
    /// As last read from the engine.
    value: PositionValue,
    /// As of the last instant advanced past. `None` while what it opened with is not written.
    written: Option<PositionValue>,
    /// `written`'s [`PositionValue::net`].
    written_net: Decimal,
    /// Whether it opened with a position that has had no price yet.
    unvalued_opening: bool,
    /// Whether it is in its quote's [`QuoteTrack::instruments`].
    listed: bool,
    /// Whether its last reading could not be represented, which is warned of once.
    unreadable: bool,
    range: RangeTrack,
    held: Option<PositionSample>,
}

/// The PnL of the instruments quoted in one asset, over time.
#[derive(Debug)]
struct QuoteTrack {
    asset: AssetIndex,
    /// Those that ever had any PnL or position: no other adds to the total.
    instruments: Vec<usize>,
    /// Whether one of them changed at the instant being written.
    changed: bool,
    /// Whether its last total could not be represented, which is warned of once.
    unreadable: bool,
    range: RangeTrack,
    held: Option<PnlSample>,
}

impl QuoteTrack {
    /// The PnL there already was when the recording began, as far as it is known.
    fn opening(&self) -> OpeningPnl {
        OpeningPnl {
            asset: self.asset,
            net: self.range.opening,
        }
    }
}

/// An instrument's position and PnL at one instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PositionValue {
    quantity: Decimal,
    realised: Decimal,
    carry: Decimal,
    /// `None` while a position is held and has no price.
    unrealised: Option<Decimal>,
    price: Option<Decimal>,
}

impl PositionValue {
    /// An instrument never traded.
    const FLAT: Self = Self {
        quantity: Decimal::ZERO,
        realised: Decimal::ZERO,
        carry: Decimal::ZERO,
        unrealised: Some(Decimal::ZERO),
        price: None,
    };

    /// Read `state`'s, or `None` if a figure does not fit a `Decimal`.
    ///
    /// What closed positions made is read from the tear sheet, which counts every one, where the
    /// engine's outputs can leave out some of several closed by one event.
    fn read<InstrumentData>(state: &InstrumentState<InstrumentData>) -> Option<Self>
    where
        InstrumentData: InstrumentDataState,
    {
        let closed = &state.tear_sheet.pnl_returns;
        let mut value = Self {
            realised: closed.pnl_raw.checked_sub(closed.carry)?,
            carry: closed.carry,
            ..Self::FLAT
        };
        if state.position.positions.is_empty() {
            return Some(value);
        }
        value.price = state.data.price();
        for position in state.position.positions.values() {
            value.add(position)?;
        }
        Some(value)
    }

    /// Add an open position's, `None` on overflow.
    fn add(&mut self, position: &Position) -> Option<()> {
        let quantity = signed_quantity(position);
        self.quantity = self.quantity.checked_add(quantity)?;
        self.realised = self.realised.checked_add(position.pnl_realised)?;
        self.carry = self.carry.checked_add(position.carry)?;
        self.unrealised = match (self.price, self.unrealised) {
            (Some(price), Some(unrealised)) => {
                let base = position.carry_assets.base_value_at(price)?;
                self.carry = self.carry.checked_add(base)?;
                let gain = price
                    .checked_sub(position.price_entry_average)?
                    .checked_mul(quantity)?
                    .checked_mul(position.contract_size)?;
                Some(unrealised.checked_add(gain)?)
            }
            _ => None,
        };
        Some(())
    }

    /// The whole PnL, `None` on overflow.
    fn net(&self) -> Option<Decimal> {
        self.realised
            .checked_add(self.carry)?
            .checked_add(self.unrealised.unwrap_or_default())
    }

    /// Whether it is worth a sample after `written`: a price alone is not.
    fn differs(&self, written: &Self) -> bool {
        let price = None;
        Self { price, ..*self } != Self { price, ..*written }
    }
}

/// What a drawdown is measured from.
#[derive(Debug, Clone, Copy)]
struct RangeTrack {
    /// The value when the recording began.
    opening: Decimal,
    /// The highest value since.
    peak: Decimal,
}

impl RangeTrack {
    fn new(opening: Decimal) -> Self {
        Self {
            opening,
            peak: opening,
        }
    }

    /// Take `gained` as made before the recording began, learned of only now.
    fn gained_before(&mut self, gained: Decimal) {
        self.opening = self.opening.saturating_add(gained);
        self.peak = self.peak.saturating_add(gained);
    }

    /// Take the next `value`, giving the range of the interval so far: `held`'s, when there is one,
    /// with it added.
    fn take(&mut self, value: Decimal, held: Option<PnlRange>) -> PnlRange {
        self.peak = self.peak.max(value);
        // The fall is no further than from the highest to the lowest `Decimal`.
        let drawdown = self.peak.saturating_sub(value);
        let now = PnlRange {
            close: value,
            high: value,
            low: value,
            drawdown,
            drawdown_from: self.peak.saturating_sub(self.opening),
        };
        let Some(held) = held else { return now };
        // Of two equal falls the first is from the lower peak, and so the larger as a fraction.
        let fell = !held.drawdown.is_zero();
        let worst = if fell && held.drawdown >= drawdown {
            held
        } else {
            now
        };
        PnlRange {
            close: value,
            high: held.high.max(value),
            low: held.low.min(value),
            drawdown: worst.drawdown,
            drawdown_from: worst.drawdown_from,
        }
    }
}

/// Indices below a fixed bound, each at most once, in the order they were added.
#[derive(Debug)]
struct DirtySet {
    added: Vec<bool>,
    order: Vec<usize>,
}

impl DirtySet {
    /// Every index below `len`.
    fn all(len: usize) -> Self {
        Self {
            added: vec![true; len],
            order: (0..len).collect(),
        }
    }

    fn none(len: usize) -> Self {
        Self {
            added: vec![false; len],
            order: Vec::new(),
        }
    }

    /// Add `index`, unless it is out of bounds.
    fn add(&mut self, index: usize) {
        if let Some(added) = self.added.get_mut(index)
            && !std::mem::replace(added, true)
        {
            self.order.push(index);
        }
    }

    fn add_all(&mut self) {
        (0..self.added.len()).for_each(|index| self.add(index));
    }

    /// Remove the last index added.
    fn pop(&mut self) -> Option<usize> {
        let index = self.order.pop()?;
        self.added[index] = false;
        Some(index)
    }
}

impl Recorder {
    /// Record what `engine` does from here on, starting at its clock's instant, in memory.
    ///
    /// Before a [`SimStepper`](crate::execution::sim::SimStepper)'s first call: the account's
    /// opening balances reach the engine in that one.
    pub fn new<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk>(
        options: RecordingOptions,
        engine: &Engine<
            Clock,
            EngineState<GlobalData, InstrumentData>,
            ExecutionTxs,
            Strategy,
            Risk,
        >,
    ) -> Self
    where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState,
    {
        // Replaced by the recording's first record.
        let empty = Recording::from(RecordingStart {
            format: RECORDING_FORMAT,
            time_start: engine.clock.time(),
            options: RecordingOptions::default(),
            exchanges: Vec::new(),
            assets: Vec::new(),
            instruments: Vec::new(),
            opening_balances: Vec::new(),
            opening_positions: Vec::new(),
            opening_pnl: Vec::new(),
        });
        Self::with_sink(options, engine, empty)
    }
}

impl<Sink> Recorder<Sink>
where
    Sink: RecordSink,
{
    /// As [`new`](Recorder::new), but hand each [`Record`] to `sink` as it is made, the run's
    /// [`Started`](RecordKind::Started) in this call: if the sink refuses that one, no recording
    /// can be made of the others. See [Records as they happen](super#records-as-they-happen).
    pub fn with_sink<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk>(
        options: RecordingOptions,
        engine: &Engine<
            Clock,
            EngineState<GlobalData, InstrumentData>,
            ExecutionTxs,
            Strategy,
            Risk,
        >,
        sink: Sink,
    ) -> Self
    where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState,
    {
        let time = engine.clock.time();
        let state = &engine.state;

        // What a drawdown is first measured from.
        let mut quotes = Vec::<QuoteTrack>::new();
        let tracks = state
            .instruments
            .0
            .values()
            .map(|state| {
                let asset = state.instrument.underlying.quote;
                let quote = quotes
                    .iter()
                    .position(|quote| quote.asset == asset)
                    .unwrap_or_else(|| {
                        quotes.push(QuoteTrack {
                            asset,
                            instruments: Vec::new(),
                            changed: false,
                            unreadable: false,
                            range: RangeTrack::new(Decimal::ZERO),
                            held: None,
                        });
                        quotes.len() - 1
                    });
                let held = PositionValue::read(state).and_then(|value| Some((value, value.net()?)));
                // One that cannot be represented is warned of when it is read below.
                let (value, net) = held.unwrap_or((PositionValue::FLAT, Decimal::ZERO));
                quotes[quote].range.gained_before(net);
                InstrumentTrack {
                    quote,
                    value,
                    written: (value == PositionValue::FLAT).then_some(value),
                    written_net: Decimal::ZERO,
                    unvalued_opening: value.unrealised.is_none(),
                    listed: false,
                    unreadable: false,
                    range: RangeTrack::new(net),
                    held: None,
                }
            })
            .collect::<Vec<_>>();
        let assets = state.assets.0.keys().cloned().collect::<Vec<_>>();
        let opening_balances = state
            .assets
            .assets()
            .enumerate()
            .filter_map(|(index, asset)| {
                Some(BalanceSample {
                    time,
                    asset: AssetIndex(index),
                    balance: asset.balance.as_ref()?.value,
                })
            })
            .collect();
        let mut opening_positions = state
            .instruments
            .0
            .values()
            .enumerate()
            .flat_map(|(index, state)| {
                let held = state.position.positions.iter();
                held.map(move |(id, position)| {
                    OpeningPosition::new(InstrumentIndex(index), id.clone(), position)
                })
            })
            .collect::<Vec<_>>();
        opening_positions
            .sort_by(|a, b| (a.instrument, &a.position_id).cmp(&(b.instrument, &b.position_id)));

        let start = RecordingStart {
            format: RECORDING_FORMAT,
            time_start: time,
            options: options.clone(),
            exchanges: state.connectivity.exchange_ids().copied().collect(),
            assets,
            instruments: state
                .instruments
                .0
                .values()
                .map(|state| state.instrument.clone())
                .collect(),
            opening_balances,
            opening_positions,
            opening_pnl: quotes.iter().map(QuoteTrack::opening).collect(),
        };
        let mut recorder = Self {
            output: Output {
                sink,
                run_id: options.run_id.clone(),
                sequence: 0,
                refused: 0,
            },
            options,
            exchanges: start.exchanges.clone(),
            time_start: time,
            opening_known: state
                .assets
                .assets()
                .map(|asset| asset.balance.is_some())
                .collect(),
            instant: time,
            clock: time,
            dirty_instruments: DirtySet::all(tracks.len()),
            dirty_assets: DirtySet::all(start.assets.len()),
            balances: vec![None; start.assets.len()],
            changed_balances: Vec::new(),
            fresh: DirtySet::none(tracks.len()),
            instruments: tracks,
            quotes,
            holding: Vec::new(),
            writing: Vec::new(),
            interval: None,
            filled: false,
            down: Vec::new(),
        };
        recorder.write(RecordKind::Started(Box::new(start)));
        recorder.read(state);
        recorder
    }

    /// Hand the sink a record of the instant.
    fn write(&mut self, kind: RecordKind) {
        self.output.write(self.instant, kind);
    }

    /// How many records the sink has refused so far. The first is logged as a warning, and
    /// [`finish`](Self::finish) logs the total.
    ///
    /// Any [`finish`](Self::finish) itself writes are not in it: the sink, which that gives back,
    /// knows of those.
    pub fn refused(&self) -> u64 {
        self.output.refused
    }

    /// Record what one call did, given the audits of what it returned and the `engine` as it left
    /// it.
    ///
    /// It reads the engine and its clock, and does no I/O but what its sink does, so it can be
    /// called under a lock that guards the engine.
    ///
    /// Pass every call's audits, once each, before making the next call: the PnL is read from the
    /// engine as it stands now, and written at the engine clock's instant. Several calls at one
    /// instant, such as a step and the settles after it, give one sample, of the last.
    ///
    /// A `SimStepper`'s call can deliver account events of instants before its own: with a venue
    /// latency, for an order sent after the last call and not booked with
    /// [`settle`](crate::execution::sim::SimStepper::settle), for an order that expired, or for a
    /// fill against a venue event between two steps. Each fill keeps its own time, but the engine
    /// is read once, after them all, so the PnL, balances and cash flows are dated at the call's
    /// instant. With no latency, settle after acting and record that call, to have an action's
    /// fills sampled when they happened. With one, they are sampled at the step that delivers them.
    ///
    /// Nothing checks the order of calls. The fills, exits and cash flows of audits not passed are
    /// missing, those passed twice are there twice, and the PnL and balances they changed are read
    /// only when a later event concerns the same instrument or asset.
    ///
    /// # Panics
    ///
    /// May panic if `engine` has fewer instruments or assets than the one given to
    /// [`new`](Self::new). With any other engine but that one the recording is meaningless.
    pub fn record<
        Clock,
        GlobalData,
        InstrumentData,
        ExecutionTxs,
        Strategy,
        Risk,
        OnTradingDisabled,
        OnDisconnect,
    >(
        &mut self,
        engine: &Engine<
            Clock,
            EngineState<GlobalData, InstrumentData>,
            ExecutionTxs,
            Strategy,
            Risk,
        >,
        audits: &[EngineAudit<
            EngineEvent<InstrumentData::MarketEventKind>,
            EngineOutput<OnTradingDisabled, OnDisconnect>,
        >],
    ) where
        Clock: EngineClock,
        InstrumentData: InstrumentDataState,
    {
        self.advance(engine.clock.time());
        for audit in audits {
            self.observe(audit);
        }
        self.read(&engine.state);
    }

    /// Stop recording at the last instant recorded: write what is left, the samples of that instant
    /// or interval and then a [`Finished`](RecordKind::Finished), and give back the sink. That is
    /// the [`Recording`], unless the recorder was made [`with_sink`](Self::with_sink).
    ///
    /// A recorder dropped without this leaves those records out.
    pub fn finish(mut self) -> Sink {
        self.write_instant();
        self.write_held();
        self.write(RecordKind::Finished);
        let (refused, records) = (self.output.refused, self.output.sequence);
        if refused > 0 {
            warn!(
                refused,
                records, "the sink refused some of the run's records"
            );
        }
        self.output.sink
    }

    /// Keep what `audit` reports, and note what its event may have changed.
    pub(super) fn observe<MarketKind, OnTradingDisabled, OnDisconnect>(
        &mut self,
        audit: &EngineAudit<EngineEvent<MarketKind>, EngineOutput<OnTradingDisabled, OnDisconnect>>,
    ) {
        let EngineAudit::Process(audit) = audit else {
            return;
        };
        match &audit.event {
            EngineEvent::Market(MarketStreamEvent::Item(event)) => {
                // Almost always none is down: the exchange is not looked up for every event.
                if !self.down.is_empty()
                    && let Some(exchange) = self.exchange_index(event.exchange)
                {
                    self.mark_up(ConnectivityDimension::MarketData, exchange);
                }
                self.dirty_instruments.add(event.instrument.index());
            }
            EngineEvent::Account(AccountStreamEvent::Item(event)) => {
                // A stream opened again starts with a snapshot, and a client that restored its own
                // connection says so. No other event shows that it is up: a failed attempt to open
                // it is one, and so is the answer to an order request, which does not travel on it.
                match event.kind {
                    AccountEventKind::Snapshot(_)
                    | AccountEventKind::Connection(AccountConnection::Restored) => {
                        self.mark_up(ConnectivityDimension::Account, event.exchange);
                    }
                    AccountEventKind::Connection(AccountConnection::Lost) => {
                        self.mark_down(ConnectivityDimension::Account, event.exchange);
                    }
                    _ => {}
                }
                self.observe_account(event);
            }
            EngineEvent::Market(MarketStreamEvent::Reconnecting(exchange)) => {
                if let Some(exchange) = self.exchange_index(*exchange) {
                    self.mark_down(ConnectivityDimension::MarketData, exchange);
                }
            }
            EngineEvent::Account(AccountStreamEvent::Reconnecting(exchange)) => {
                if let Some(exchange) = self.exchange_index(*exchange) {
                    self.mark_down(ConnectivityDimension::Account, exchange);
                }
            }
            EngineEvent::ContractExpiry(key) => self.dirty_instruments.add(key.index()),
            // A split changes the options on the instrument too.
            EngineEvent::CorporateAction { .. } => self.dirty_instruments.add_all(),
            EngineEvent::Shutdown(_)
            | EngineEvent::Command(_)
            | EngineEvent::TradingStateUpdate(_) => {}
        }
        for output in audit.outputs.iter() {
            match output {
                EngineOutput::FillBooked(fill) => {
                    self.filled = true;
                    self.dirty_instruments.add(fill.trade.instrument.index());
                    self.write(RecordKind::Fill(fill.clone()));
                }
                EngineOutput::PositionExit(exited) => {
                    self.dirty_instruments.add(exited.instrument.index());
                    self.write(RecordKind::Exit(exited.clone()));
                }
                EngineOutput::CashFlowRouted(routed) => {
                    if let CashFlowRouted::Instrument { instrument, .. } = routed {
                        self.dirty_instruments.add(instrument.index());
                    }
                    if let EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                        exchange,
                        kind: AccountEventKind::CashFlow(flow),
                    })) = &audit.event
                    {
                        self.write(RecordKind::CashFlow(Box::new(RecordedCashFlow {
                            time: self.instant,
                            exchange: *exchange,
                            flow: flow.clone(),
                            routed: *routed,
                        })));
                    }
                }
                EngineOutput::PositionDrift(drift) => {
                    self.mark(RecordedMarkKind::PositionDrift(drift.clone()));
                }
                _ => {}
            }
        }
    }

    fn mark(&mut self, kind: RecordedMarkKind) {
        let time = self.instant;
        self.write(RecordKind::Mark(Box::new(RecordedMark { time, kind })));
    }

    /// The index of `exchange`, `None` when it is not one of the engine's.
    fn exchange_index(&self, exchange: ExchangeId) -> Option<ExchangeIndex> {
        let index = self.exchanges.iter().position(|id| *id == exchange);
        index.map(ExchangeIndex)
    }

    /// Mark the `stream` of `exchange` as down, unless it already is.
    fn mark_down(&mut self, stream: ConnectivityDimension, exchange: ExchangeIndex) {
        if !self.down.contains(&(exchange, stream)) {
            self.down.push((exchange, stream));
            self.mark(RecordedMarkKind::StreamDown { exchange, stream });
        }
    }

    /// Mark the `stream` of `exchange` as up again, if it was down.
    fn mark_up(&mut self, stream: ConnectivityDimension, exchange: ExchangeIndex) {
        let down = self
            .down
            .iter()
            .position(|down| *down == (exchange, stream));
        if let Some(down) = down {
            self.down.swap_remove(down);
            self.mark(RecordedMarkKind::StreamUp { exchange, stream });
        }
    }

    fn observe_account(&mut self, event: &AccountEvent) {
        match &event.kind {
            AccountEventKind::Snapshot(snapshot) => {
                self.dirty_instruments.add_all();
                self.dirty_assets.add_all();
                // The first balance an account snapshot states for an asset, before anything else
                // has, is what the account opened with.
                for stated in &snapshot.balances {
                    let asset = stated.asset;
                    let unseen = self.balances.get(asset.index()) == Some(&None);
                    if unseen && !std::mem::replace(&mut self.opening_known[asset.index()], true) {
                        self.write(RecordKind::OpeningBalance(BalanceSample {
                            time: self.time_start,
                            asset,
                            balance: stated.balance,
                        }));
                    }
                }
            }
            AccountEventKind::BalanceSnapshot(balance) => {
                self.dirty_assets.add(balance.0.asset.index());
            }
            AccountEventKind::BalanceStreamUpdate(update) => {
                self.dirty_assets.add(update.0.asset.index());
            }
            AccountEventKind::MarginDebt(update) => self.dirty_assets.add(update.asset.index()),
            // A split changes the options on the instrument too.
            AccountEventKind::CorporateAction(_) => self.dirty_instruments.add_all(),
            AccountEventKind::FillRecoveryGaveUp(gap) => {
                self.mark(RecordedMarkKind::FillRecoveryGaveUp {
                    exchange: event.exchange,
                    gap: gap.clone(),
                });
            }
            // A trade that changes a position or its PnL is reported as an `EngineOutput::FillBooked`.
            _ => {}
        }
    }

    /// Read from `state` what the instant's events may have changed.
    pub(super) fn read<GlobalData, InstrumentData>(
        &mut self,
        state: &EngineState<GlobalData, InstrumentData>,
    ) where
        InstrumentData: InstrumentDataState,
    {
        while let Some(index) = self.dirty_instruments.pop() {
            let key = InstrumentIndex(index);
            let value = PositionValue::read(state.instruments.instrument_index(&key));
            let track = &mut self.instruments[index];
            match value.and_then(|value| Some((value, value.net()?))) {
                Some((value, net)) => {
                    if track.unvalued_opening && value.unrealised.is_some() {
                        // What the position had gained before the recording is known only now.
                        track.unvalued_opening = false;
                        let gained = net.saturating_sub(track.value.net().unwrap_or_default());
                        track.range.gained_before(gained);
                        let quote = &mut self.quotes[track.quote];
                        quote.range.gained_before(gained);
                        let opening = RecordKind::OpeningPnl(quote.opening());
                        self.output.write(self.instant, opening);
                    }
                    track.value = value;
                    track.unreadable = false;
                    self.fresh.add(index);
                }
                None if track.unreadable => {}
                None => {
                    track.unreadable = true;
                    warn!(instrument = ?key, "Recorder cannot represent an instrument's PnL as a Decimal - keeping the last one");
                }
            }
        }
        while let Some(index) = self.dirty_assets.pop() {
            let asset = AssetIndex(index);
            let Some(balance) = &state.assets.asset_index(&asset).balance else {
                continue;
            };
            let sample = BalanceSample {
                time: self.instant,
                asset,
                balance: balance.value,
            };
            // Read more than once at an instant, the last reading is the instant's.
            self.changed_balances.retain(|read| read.asset != asset);
            if self.balances[index] != Some(sample.balance) {
                self.changed_balances.push(sample);
            }
        }
    }

    /// Move to `time`, writing what the instant left changed. Does nothing when the clock has not
    /// moved.
    ///
    /// A `time` no later than the instant, which only a wall clock set back gives, leaves the
    /// instant where it is, so that the series stay in time order. What was read since still
    /// counts: it is held for the instant's sample, which is written once the clock is past it.
    pub(super) fn advance(&mut self, time: Timestamp) {
        if time == self.clock {
            return;
        }
        self.clock = time;
        if time > self.instant {
            self.write_instant();
            self.instant = time;
            // Not left until the next change, which can be hours away.
            if !self.holding.is_empty() {
                self.enter_interval();
            }
        } else {
            self.hold_instant();
        }
    }

    /// Write what was read at the current instant, as far as it changed anything.
    fn write_instant(&mut self) {
        // Dirty sets give their indices last first.
        self.changed_balances
            .sort_unstable_by_key(|sample| sample.asset);
        for sample in self.changed_balances.drain(..) {
            self.balances[sample.asset.index()] = Some(sample.balance);
            let balance = RecordKind::Balance(sample);
            self.output.write(self.instant, balance);
        }

        self.hold_instant();
        let filled = std::mem::take(&mut self.filled);
        if self.options.interval.is_none() || (filled && self.options.fill_samples) {
            self.write_held();
        }
    }

    /// Hold what was read at the current instant for its sample, as far as it changed anything.
    fn hold_instant(&mut self) {
        let mut changed = false;
        while let Some(index) = self.fresh.pop() {
            let track = &self.instruments[index];
            let written = track.written.as_ref();
            if written.is_some_and(|written| !track.value.differs(written)) {
                continue;
            }
            if !changed {
                changed = true;
                self.enter_interval();
            }
            self.hold_instrument(index);
        }
        if !changed {
            return;
        }
        for index in 0..self.quotes.len() {
            if std::mem::take(&mut self.quotes[index].changed) {
                self.hold_quote(index);
            }
        }
    }

    /// Hold the instrument's value at the instant for the interval's sample.
    fn hold_instrument(&mut self, index: usize) {
        let track = &mut self.instruments[index];
        let value = track.value;
        // Checked when it was read.
        let net = value.net().unwrap_or_default();
        let quote = &mut self.quotes[track.quote];
        track.written = Some(value);
        track.written_net = net;
        if track.held.is_none() {
            self.holding.push(index);
        }
        let held = track.held.map(|held| held.net);
        track.held = Some(PositionSample {
            time: self.instant,
            instrument: InstrumentIndex(index),
            quantity: value.quantity,
            price: value.price,
            realised: value.realised,
            carry: value.carry,
            unrealised: value.unrealised,
            net: track.range.take(net, held),
        });
        quote.changed = true;
        if !track.listed {
            track.listed = true;
            quote.instruments.push(index);
        }
    }

    /// Hold the quote asset's total at the instant for the interval's sample.
    fn hold_quote(&mut self, index: usize) {
        let quote = &mut self.quotes[index];
        let tracks = &self.instruments;
        // Summed afresh rather than moved by each change, so that rounding does not accumulate.
        let mut net = Some(Decimal::ZERO);
        let mut unvalued = quote.held.is_some_and(|held| held.unvalued);
        for track in quote.instruments.iter().map(|index| &tracks[*index]) {
            net = net.and_then(|net| net.checked_add(track.written_net));
            unvalued |= track.value.unrealised.is_none();
        }
        let Some(net) = net else {
            if !std::mem::replace(&mut quote.unreadable, true) {
                warn!(asset = ?quote.asset, "Recorder cannot represent the total PnL in an asset as a Decimal - keeping the last one");
            }
            return;
        };
        quote.unreadable = false;
        let held = quote.held.map(|held| held.net);
        quote.held = Some(PnlSample {
            time: self.instant,
            asset: quote.asset,
            net: quote.range.take(net, held),
            unvalued,
        });
    }

    /// Write the samples held for an interval that ended before the instant.
    fn enter_interval(&mut self) {
        let interval = self
            .options
            .interval
            .map(|length| interval_of(self.instant, length));
        if self.interval != interval {
            self.write_held();
            self.interval = interval;
        }
    }

    /// Write every held sample, in time order.
    fn write_held(&mut self) {
        if self.holding.is_empty() {
            return;
        }
        let tracks = &mut self.instruments;
        self.holding
            .sort_unstable_by_key(|index| (tracks[*index].held.map(|held| held.time), *index));
        for index in self.holding.drain(..) {
            if let Some(held) = tracks[index].held.take() {
                let position = RecordKind::Position(held);
                self.output.write(self.instant, position);
            }
        }

        let held = self.quotes.iter_mut();
        self.writing
            .extend(held.filter_map(|quote| quote.held.take()));
        self.writing.sort_by_key(|sample| sample.time);
        for held in self.writing.drain(..) {
            self.output.write(self.instant, RecordKind::Pnl(held));
        }
    }
}

/// The interval of `length` that `time` is in, counted from the Unix epoch, each including its end
/// and not its start.
fn interval_of(time: Timestamp, length: Duration) -> i128 {
    // The longest `Duration` is under 2^94 nanoseconds.
    let length = length.as_nanos().max(1) as i128;
    (time.as_nanosecond() - 1).div_euclid(length)
}
