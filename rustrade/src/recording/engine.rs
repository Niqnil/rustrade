//! The hook a run loop records through: an engine that records what it processes.

use super::{RecordSink, Recorder, Recording, RecordingOptions};
use crate::{
    EngineEvent,
    engine::{
        Engine, EngineOutput, Processor,
        audit::{AuditTick, Auditor, EngineAudit, context::EngineContext},
        clock::EngineClock,
        state::{EngineState, instrument::data::InstrumentDataState},
    },
    shutdown::SyncShutdown,
};

/// An `Engine` that records each event it processes, to give a run loop such as
/// [`async_run`](crate::engine::run::async_run) in the `Engine`'s place: over a
/// [`SimRunner`](crate::execution::sim::SimRunner), or the feed of a live or paper run.
///
/// The `Engine` inside sees the same events in the same order as it would alone, and its audits are
/// passed on unchanged, so a run trades the same recorded or not. The recorder only reads the
/// engine's state.
///
/// [`backtest`](crate::backtest::backtest) does this itself when asked to
/// ([`BacktestArgsConstant::with_recording`](crate::backtest::BacktestArgsConstant::with_recording)).
/// A [`System`](crate::system::System) does it for
/// [`SystemBuild::with_recording`](crate::system::builder::SystemBuild::with_recording).
///
/// Only what goes through [`process`](Processor::process) is recorded. A
/// [`SimStepper`](crate::execution::sim::SimStepper), and a loop that calls
/// [`Engine::update_from_account_stream`] or another of the engine's methods itself, drive a plain
/// `Engine`: hand their audits to a [`Recorder`] instead.
///
/// What is recorded goes to its `Sink`: a [`Recording`] in memory, or with
/// [`with_sink`](Self::with_sink) one of your own.
#[derive(Debug)]
pub struct RecordingEngine<Clock, State, ExecutionTxs, Strategy, Risk, Sink = Recording> {
    engine: Engine<Clock, State, ExecutionTxs, Strategy, Risk>,
    recorder: Recorder<Sink>,
}

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk>
    RecordingEngine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>
where
    Clock: EngineClock,
    InstrumentData: InstrumentDataState,
{
    /// Record what `engine` does from here on, starting at its clock's instant, in memory.
    pub fn new(
        engine: Engine<
            Clock,
            EngineState<GlobalData, InstrumentData>,
            ExecutionTxs,
            Strategy,
            Risk,
        >,
        options: RecordingOptions,
    ) -> Self {
        let recorder = Recorder::new(options, &engine);
        Self { engine, recorder }
    }
}

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk, Sink>
    RecordingEngine<
        Clock,
        EngineState<GlobalData, InstrumentData>,
        ExecutionTxs,
        Strategy,
        Risk,
        Sink,
    >
where
    Clock: EngineClock,
    InstrumentData: InstrumentDataState,
    Sink: RecordSink,
{
    /// As [`new`](RecordingEngine::new), but hand each [`Record`](super::Record) to `sink` as it is
    /// made. See [`Recorder::with_sink`].
    pub fn with_sink(
        engine: Engine<
            Clock,
            EngineState<GlobalData, InstrumentData>,
            ExecutionTxs,
            Strategy,
            Risk,
        >,
        options: RecordingOptions,
        sink: Sink,
    ) -> Self {
        let recorder = Recorder::with_sink(options, &engine, sink);
        Self { engine, recorder }
    }

    /// The recorder, for what its sink has [refused](Recorder::refused).
    pub fn recorder(&self) -> &Recorder<Sink> {
        &self.recorder
    }

    /// The engine being recorded.
    pub fn engine(
        &self,
    ) -> &Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk> {
        &self.engine
    }

    /// Stop recording, and give back the engine with the sink: what it did, as a [`Recording`],
    /// unless one was given [`with_sink`](Self::with_sink). See [`Recorder::finish`].
    pub fn finish(
        mut self,
    ) -> (
        Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>,
        Sink,
    ) {
        self.recorder.read(&self.engine.state);
        (self.engine, self.recorder.finish())
    }
}

impl<
    Clock,
    GlobalData,
    InstrumentData,
    ExecutionTxs,
    Strategy,
    Risk,
    Sink,
    OnTradingDisabled,
    OnDisconnect,
> Processor<EngineEvent<InstrumentData::MarketEventKind>>
    for RecordingEngine<
        Clock,
        EngineState<GlobalData, InstrumentData>,
        ExecutionTxs,
        Strategy,
        Risk,
        Sink,
    >
where
    Clock: EngineClock,
    InstrumentData: InstrumentDataState,
    Sink: RecordSink,
    Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>: Processor<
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
        // Read what the last event left before this one changes it: only once the engine has
        // processed this one does its clock say whether it began a later instant.
        self.recorder.read(&self.engine.state);
        let audit = self.engine.process(event);
        self.recorder.advance(self.engine.clock.time());
        self.recorder.observe(&audit);
        audit
    }
}

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk, Sink, Audit> Auditor<Audit>
    for RecordingEngine<
        Clock,
        EngineState<GlobalData, InstrumentData>,
        ExecutionTxs,
        Strategy,
        Risk,
        Sink,
    >
where
    Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>:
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

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk, Sink> SyncShutdown
    for RecordingEngine<
        Clock,
        EngineState<GlobalData, InstrumentData>,
        ExecutionTxs,
        Strategy,
        Risk,
        Sink,
    >
where
    Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>:
        SyncShutdown,
{
    type Result = <Engine<
        Clock,
        EngineState<GlobalData, InstrumentData>,
        ExecutionTxs,
        Strategy,
        Risk,
    > as SyncShutdown>::Result;

    fn shutdown(&mut self) -> Self::Result {
        self.engine.shutdown()
    }
}
