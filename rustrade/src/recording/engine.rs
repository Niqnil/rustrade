//! The hook a run loop records through: an engine that records what it processes.

use super::{Recorder, Recording, RecordingOptions};
use crate::{
    EngineEvent,
    engine::{
        EngineOutput, Processor,
        audit::{AuditTick, Auditor, EngineAudit, context::EngineContext},
        clock::{EngineClock, TimeExchange},
        state::{EngineState, instrument::data::InstrumentDataState},
    },
    execution::sim::SimEngine,
    shutdown::SyncShutdown,
};

/// A simulated `Engine` that records each event it processes, to give a run loop such as
/// [`async_run`](crate::engine::run::async_run) in the `Engine`'s place, over a
/// [`SimRunner`](crate::execution::sim::SimRunner).
///
/// The `Engine` inside sees the same events in the same order as it would alone, and its audits are
/// passed on unchanged, so a run trades the same recorded or not. The recorder only reads the
/// engine's state.
///
/// [`backtest`](crate::backtest::backtest) does this itself when asked to
/// ([`BacktestArgsConstant::with_recording`](crate::backtest::BacktestArgsConstant::with_recording)).
/// A [`SimStepper`](crate::execution::sim::SimStepper) drives a plain `Engine`: hand its audits to
/// a [`Recorder`] instead.
#[derive(Debug)]
pub struct RecordingEngine<GlobalData, InstrumentData, Strategy, Risk> {
    engine: SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
    recorder: Recorder,
}

impl<GlobalData, InstrumentData, Strategy, Risk>
    RecordingEngine<GlobalData, InstrumentData, Strategy, Risk>
where
    InstrumentData: InstrumentDataState,
{
    /// Record what `engine` does from here on, starting at its clock's instant.
    pub fn new(
        engine: SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
        options: RecordingOptions,
    ) -> Self {
        let recorder = Recorder::new(options, &engine);
        Self { engine, recorder }
    }

    /// The engine being recorded.
    pub fn engine(&self) -> &SimEngine<GlobalData, InstrumentData, Strategy, Risk> {
        &self.engine
    }

    /// Stop recording, and give back the engine with what it did.
    pub fn finish(
        mut self,
    ) -> (
        SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
        Recording,
    ) {
        self.recorder.read(&self.engine.state);
        (self.engine, self.recorder.finish())
    }
}

impl<GlobalData, InstrumentData, Strategy, Risk, OnTradingDisabled, OnDisconnect>
    Processor<EngineEvent<InstrumentData::MarketEventKind>>
    for RecordingEngine<GlobalData, InstrumentData, Strategy, Risk>
where
    InstrumentData: InstrumentDataState,
    EngineEvent<InstrumentData::MarketEventKind>: TimeExchange,
    SimEngine<GlobalData, InstrumentData, Strategy, Risk>: Processor<
            EngineEvent<InstrumentData::MarketEventKind>,
            Audit = EngineAudit<
                EngineEvent<InstrumentData::MarketEventKind>,
                EngineOutput<OnTradingDisabled, OnDisconnect>,
            >,
        >,
{
    type Audit = EngineAudit<
        EngineEvent<InstrumentData::MarketEventKind>,
        EngineOutput<OnTradingDisabled, OnDisconnect>,
    >;

    fn process(&mut self, event: EngineEvent<InstrumentData::MarketEventKind>) -> Self::Audit {
        // The event may be the first of a later instant. What the state holds until it is
        // processed is then the last instant's final word.
        let time = time_after(&self.engine, &event);
        if time > self.recorder.instant() {
            self.recorder.read(&self.engine.state);
            self.recorder.advance(time);
        }
        let audit = self.engine.process(event);
        self.recorder.observe(&audit);
        audit
    }
}

/// The time `engine`'s clock will read once it has processed `event`, which only moves it forward.
fn time_after<GlobalData, InstrumentData, Strategy, Risk>(
    engine: &SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
    event: &EngineEvent<InstrumentData::MarketEventKind>,
) -> jiff::Timestamp
where
    InstrumentData: InstrumentDataState,
    EngineEvent<InstrumentData::MarketEventKind>: TimeExchange,
{
    let stamp = match event {
        // Carries no time: the engine advances its clock to the instrument's expiry.
        EngineEvent::ContractExpiry(key) => engine
            .state
            .instruments
            .get_index(key)
            .and_then(|state| state.instrument.kind.expiry()),
        event => event.time_exchange(),
    };
    let now = engine.clock.time();
    stamp.map_or(now, |stamp| stamp.max(now))
}

impl<GlobalData, InstrumentData, Strategy, Risk, Audit> Auditor<Audit>
    for RecordingEngine<GlobalData, InstrumentData, Strategy, Risk>
where
    SimEngine<GlobalData, InstrumentData, Strategy, Risk>:
        Auditor<Audit, Snapshot = EngineState<GlobalData, InstrumentData>, Context = EngineContext>,
{
    type Snapshot = EngineState<GlobalData, InstrumentData>;
    type Context = EngineContext;

    fn audit_snapshot(&mut self) -> AuditTick<Self::Snapshot, Self::Context> {
        self.engine.audit_snapshot()
    }

    fn audit<Kind>(&mut self, kind: Kind) -> AuditTick<Audit, Self::Context>
    where
        Audit: From<Kind>,
    {
        self.engine.audit(kind)
    }
}

impl<GlobalData, InstrumentData, Strategy, Risk> SyncShutdown
    for RecordingEngine<GlobalData, InstrumentData, Strategy, Risk>
where
    SimEngine<GlobalData, InstrumentData, Strategy, Risk>: SyncShutdown,
{
    type Result = <SimEngine<GlobalData, InstrumentData, Strategy, Risk> as SyncShutdown>::Result;

    fn shutdown(&mut self) -> Self::Result {
        self.engine.shutdown()
    }
}
