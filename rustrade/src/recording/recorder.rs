//! Turns what an engine processed, and the state it left, into a [`Recording`].
//!
//! Three steps, which the hooks call in this order for each instant:
//! 1. [`Recorder::observe`] keeps what an event's audit reports, and notes which instruments and
//!    assets the event may have changed.
//! 2. [`Recorder::read`] reads those from the engine's state, once every event of the instant is
//!    processed.
//! 3. [`Recorder::advance`] moves to a later instant, writing what the last one changed.

use super::{
    BalanceSample, CashFlowRecorded, PnlRange, PnlSample, PositionSample, RECORDING_FORMAT,
    Recording, RecordingOptions,
};
use crate::{
    EngineEvent,
    engine::{
        EngineOutput,
        audit::EngineAudit,
        clock::EngineClock,
        state::{
            EngineState,
            instrument::{CashFlowRouted, InstrumentState, data::InstrumentDataState},
            position::Position,
        },
    },
    execution::{AccountStreamEvent, sim::SimEngine},
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_data::streams::consumer::MarketStreamEvent;
use rustrade_execution::{AccountEvent, AccountEventKind, balance::Balance};
use rustrade_instrument::{
    Side,
    asset::AssetIndex,
    instrument::{Instrument, InstrumentIndex},
};
use std::time::Duration;
use tracing::warn;

/// Records a [`SimStepper`](crate::execution::sim::SimStepper)'s run, from what each of its calls
/// returns.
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
/// For a run loop, use a [`RecordingEngine`](super::RecordingEngine).
#[derive(Debug)]
pub struct Recorder {
    recording: Recording,
    /// The instant being recorded. Everything before it is written, or held in `instruments` and
    /// `quotes` for the interval it is in.
    instant: Timestamp,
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
    /// The interval the held samples are in.
    interval: Option<i128>,
}

/// One instrument's PnL over time.
#[derive(Debug)]
struct InstrumentTrack {
    /// Its quote asset's place in [`Recorder::quotes`].
    quote: usize,
    /// As last read from the engine.
    value: PositionValue,
    /// As of the last instant advanced past.
    written: PositionValue,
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
    range: RangeTrack,
    held: Option<PnlSample>,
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
        let quantity = match position.side {
            Side::Buy => position.quantity_abs,
            Side::Sell => -position.quantity_abs,
        };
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

/// The highest value so far, which a drawdown is measured from.
#[derive(Debug, Clone, Copy, Default)]
struct RangeTrack {
    /// `None` before the first value, which is where a drawdown is first measured from.
    peak: Option<Decimal>,
}

impl RangeTrack {
    /// Take the next `value`, giving the range of the interval so far: `held`'s, when there is one,
    /// with it added.
    fn take(&mut self, value: Decimal, held: Option<PnlRange>) -> PnlRange {
        let peak = self.peak.map_or(value, |peak| peak.max(value));
        self.peak = Some(peak);
        // The fall is no further than from the highest to the lowest `Decimal`.
        let drawdown = peak.saturating_sub(value);
        let now = PnlRange {
            close: value,
            high: value,
            low: value,
            drawdown,
            peak,
        };
        let Some(held) = held else { return now };
        // Of two equal falls the first is from the lower peak, and so the larger as a fraction.
        let worst = if held.drawdown >= drawdown { held } else { now };
        PnlRange {
            close: value,
            high: held.high.max(value),
            low: held.low.min(value),
            drawdown: worst.drawdown,
            peak: worst.peak,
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
    /// Record what `engine` does from here on, starting at its clock's instant.
    ///
    /// Before a [`SimStepper`](crate::execution::sim::SimStepper)'s first call: the account's
    /// opening balances reach the engine in that one.
    pub fn new<GlobalData, InstrumentData, Strategy, Risk>(
        options: RecordingOptions,
        engine: &SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
    ) -> Self
    where
        InstrumentData: InstrumentDataState,
    {
        let time = engine.clock.time();
        let state = &engine.state;
        let instruments: Vec<Instrument<_, _>> = state
            .instruments
            .0
            .values()
            .map(|state| state.instrument.clone())
            .collect();

        let mut quotes = Vec::<QuoteTrack>::new();
        let tracks = instruments
            .iter()
            .map(|instrument| {
                let asset = instrument.underlying.quote;
                let quote = quotes
                    .iter()
                    .position(|quote| quote.asset == asset)
                    .unwrap_or_else(|| {
                        quotes.push(QuoteTrack {
                            asset,
                            instruments: Vec::new(),
                            changed: false,
                            range: RangeTrack::default(),
                            held: None,
                        });
                        quotes.len() - 1
                    });
                InstrumentTrack {
                    quote,
                    value: PositionValue::FLAT,
                    written: PositionValue::FLAT,
                    range: RangeTrack::default(),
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
        let opened_with_positions = state
            .instruments
            .0
            .values()
            .any(|state| !state.position.positions.is_empty());

        let mut recorder = Self {
            instant: time,
            dirty_instruments: DirtySet::all(instruments.len()),
            dirty_assets: DirtySet::all(assets.len()),
            balances: vec![None; assets.len()],
            changed_balances: Vec::new(),
            fresh: DirtySet::none(instruments.len()),
            instruments: tracks,
            quotes,
            interval: None,
            recording: Recording {
                format: RECORDING_FORMAT,
                time_start: time,
                time_end: time,
                options,
                exchanges: state.connectivity.exchange_ids().copied().collect(),
                assets,
                instruments,
                opening_balances,
                opened_with_positions,
                fills: Vec::new(),
                exits: Vec::new(),
                cash_flows: Vec::new(),
                balances: Vec::new(),
                positions: Vec::new(),
                pnl: Vec::new(),
            },
        };
        // What a drawdown is first measured from.
        recorder.read(state);
        for track in &mut recorder.instruments {
            track.range.peak = track.value.net();
        }
        for (index, quote) in recorder.quotes.iter_mut().enumerate() {
            let opening = recorder
                .instruments
                .iter()
                .filter(|track| track.quote == index)
                .filter_map(|track| track.value.net())
                .try_fold(Decimal::ZERO, Decimal::checked_add);
            quote.range.peak = opening;
        }
        recorder
    }

    /// Record what one call to a [`SimStepper`](crate::execution::sim::SimStepper) did, given what
    /// it returned and the `engine` it drove.
    ///
    /// Pass every call's audits, once each, before making the next call: the PnL is read from the
    /// engine as it stands now, and written at the engine clock's instant. Several calls at one
    /// instant, such as a step and the settles after it, give one sample, of the last.
    ///
    /// With a venue latency, one step can deliver account events of several instants. Each fill
    /// keeps its own time, and the PnL and balances are sampled once, at the step's.
    pub fn record<GlobalData, InstrumentData, Strategy, Risk, OnTradingDisabled, OnDisconnect>(
        &mut self,
        engine: &SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
        audits: &[EngineAudit<
            EngineEvent<InstrumentData::MarketEventKind>,
            EngineOutput<OnTradingDisabled, OnDisconnect>,
        >],
    ) where
        InstrumentData: InstrumentDataState,
    {
        self.advance(engine.clock.time());
        for audit in audits {
            self.observe(audit);
        }
        self.read(&engine.state);
    }

    /// The recording, up to the last instant recorded.
    pub fn finish(mut self) -> Recording {
        self.write_instant();
        self.write_interval();
        self.recording.time_end = self.instant;
        self.recording
    }

    /// The instant being recorded.
    pub(super) fn instant(&self) -> Timestamp {
        self.instant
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
                self.dirty_instruments.add(event.instrument.index());
            }
            EngineEvent::Account(AccountStreamEvent::Item(event)) => self.observe_account(event),
            EngineEvent::ContractExpiry(key) => self.dirty_instruments.add(key.index()),
            // A split changes the options on the instrument too.
            EngineEvent::CorporateAction { .. } => self.dirty_instruments.add_all(),
            EngineEvent::Market(MarketStreamEvent::Reconnecting(_))
            | EngineEvent::Account(AccountStreamEvent::Reconnecting(_))
            | EngineEvent::Shutdown(_)
            | EngineEvent::Command(_)
            | EngineEvent::TradingStateUpdate(_) => {}
        }
        for output in audit.outputs.iter() {
            match output {
                EngineOutput::FillBooked(fill) => {
                    self.dirty_instruments.add(fill.trade.instrument.index());
                    self.recording.fills.push((**fill).clone());
                }
                EngineOutput::PositionExit(exited) => {
                    self.dirty_instruments.add(exited.instrument.index());
                    self.recording.exits.push((**exited).clone());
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
                        self.recording.cash_flows.push(CashFlowRecorded {
                            exchange: *exchange,
                            flow: flow.clone(),
                            routed: *routed,
                        });
                    }
                }
                _ => {}
            }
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
                    let known = |opening: &BalanceSample| opening.asset == asset;
                    let unseen = self.balances.get(asset.index()) == Some(&None);
                    if unseen && !self.recording.opening_balances.iter().any(known) {
                        self.recording.opening_balances.push(BalanceSample {
                            time: self.recording.time_start,
                            asset,
                            balance: stated.balance,
                        });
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
            match value.filter(|value| value.net().is_some()) {
                Some(value) => {
                    self.instruments[index].value = value;
                    self.fresh.add(index);
                }
                None => {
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

    /// Move to `time`, writing what the instant left changed. Does nothing unless `time` is later.
    pub(super) fn advance(&mut self, time: Timestamp) {
        if time <= self.instant {
            return;
        }
        self.write_instant();
        self.instant = time;
    }

    /// Write what was read at the current instant, as far as it changed anything.
    fn write_instant(&mut self) {
        // Dirty sets give their indices last first.
        self.changed_balances
            .sort_unstable_by_key(|sample| sample.asset);
        for sample in self.changed_balances.drain(..) {
            self.balances[sample.asset.index()] = Some(sample.balance);
            self.recording.balances.push(sample);
        }

        let mut changed = false;
        while let Some(index) = self.fresh.pop() {
            let track = &self.instruments[index];
            if !track.value.differs(&track.written) {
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
        if self.recording.options.interval.is_none() {
            self.write_interval();
        }
    }

    /// Hold the instrument's value at the instant for the interval's sample.
    fn hold_instrument(&mut self, index: usize) {
        let track = &mut self.instruments[index];
        let value = track.value;
        // Checked when it was read.
        let net = value.net().unwrap_or_default();
        track.written = value;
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
        let quote = &mut self.quotes[track.quote];
        quote.changed = true;
        if !quote.instruments.contains(&index) {
            quote.instruments.push(index);
        }
    }

    /// Hold the quote asset's total at the instant for the interval's sample.
    fn hold_quote(&mut self, index: usize) {
        let quote = &mut self.quotes[index];
        let tracks = &self.instruments;
        // Summed afresh rather than moved by each change, so that rounding does not accumulate.
        let net = quote
            .instruments
            .iter()
            .filter_map(|index| tracks[*index].written.net())
            .try_fold(Decimal::ZERO, Decimal::checked_add);
        let Some(net) = net else {
            warn!(asset = ?quote.asset, "Recorder cannot represent the total PnL in an asset as a Decimal - keeping the last one");
            return;
        };
        let unvalued = quote
            .instruments
            .iter()
            .any(|index| tracks[*index].written.unrealised.is_none());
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
            .recording
            .options
            .interval
            .map(|length| interval_of(self.instant, length));
        if self.interval != interval {
            self.write_interval();
            self.interval = interval;
        }
    }

    /// Write every held sample, in time order.
    fn write_interval(&mut self) {
        let recording = &mut self.recording;
        let from = recording.positions.len();
        let held = self.instruments.iter_mut();
        recording
            .positions
            .extend(held.filter_map(|track| track.held.take()));
        recording.positions[from..].sort_by_key(|sample| sample.time);

        let from = recording.pnl.len();
        let held = self.quotes.iter_mut();
        recording
            .pnl
            .extend(held.filter_map(|quote| quote.held.take()));
        recording.pnl[from..].sort_by_key(|sample| sample.time);
    }
}

/// The interval of `length` that `time` is in, counted from the Unix epoch, each including its end
/// and not its start.
fn interval_of(time: Timestamp, length: Duration) -> i128 {
    let length = i128::try_from(length.as_nanos())
        .unwrap_or(i128::MAX)
        .max(1);
    (time.as_nanosecond() - 1).div_euclid(length)
}
