use crate::{
    engine::{
        Engine, Processor,
        audit::{Auditor, context::EngineContext},
        clock::EngineClock,
        execution_tx::MultiExchangeTxMap,
        in_flight::{InFlightDeadlineError, InFlightDeadlines},
        run::{async_run, async_run_with_audit, sync_run, sync_run_with_audit},
        state::{
            EngineState,
            builder::EngineStateBuilder,
            instrument::{ExpiryHandling, data::InstrumentDataState},
            position::PositionSeed,
            trading::TradingState,
        },
    },
    error::RustradeError,
    execution::{
        AccountStreamEvent,
        builder::{ExecutionBuildFutures, ExecutionBuilder},
        paper::{PaperMarketFeed, PaperOptions, PaperVenue},
    },
    recording::{RecordSink, RecordingEngine, RecordingOptions},
    shutdown::SyncShutdown,
    system::{System, SystemAuxillaryHandles, config::ExecutionConfig},
};
use derive_more::Constructor;
use fnv::FnvHashMap;
use futures::Stream;
use rustrade_data::streams::reconnect::stream::ReconnectingStream;
use rustrade_execution::{balance::Balance, client::mock::MockExecutionConfig};
use rustrade_instrument::{
    Keyed,
    asset::{AssetIndex, ExchangeAsset, name::AssetNameInternal},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{Instrument, InstrumentIndex},
};
use rustrade_integration::{
    FeedEnded, Terminal,
    channel::{Channel, ChannelTxDroppable, mpsc_unbounded},
    collection::snapshot::SnapUpdates,
};
use serde::{Deserialize, Serialize};
use std::{fmt::Debug, marker::PhantomData, time::Duration};

/// Defines how the `Engine` processes input events.
///
/// Use this to control whether the `Engine` runs in a synchronous blocking thread
/// with an `Iterator` or asynchronously with a `Stream`.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Default)]
pub enum EngineFeedMode {
    /// Process events synchronously with an `Iterator` in a blocking thread (default).
    #[default]
    Iterator,

    /// Process events asynchronously with a `Stream` and tokio tasks.
    ///
    /// Useful when running concurrent backtests at scale.
    Stream,
}

/// Defines if the `Engine` sends the audit events it produces on the audit channel.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Default)]
pub enum AuditMode {
    /// Enable audit event sending.
    Enabled,

    /// Disable audit event sending (default).
    #[default]
    Disabled,
}

/// Arguments required for building a full trading system.
///
/// Contains all the required components to build and initialise a full trading system,
/// including the `Engine` and all supporting infrastructure.
#[derive(Debug, Clone, PartialEq, PartialOrd, Constructor)]
pub struct SystemArgs<'a, Clock, Strategy, Risk, MarketStream, GlobalData, FnInstrumentData> {
    /// Indexed collection of instruments the system will track.
    pub instruments: &'a IndexedInstruments,

    /// Execution configurations for exchange execution links.
    pub executions: Vec<ExecutionConfig>,

    /// `EngineClock` implementation for time keeping.
    ///
    /// For example, `HistoricalClock` for backtesting and `LiveClock` for live/paper trading.
    pub clock: Clock,

    /// Engine `Strategy` implementation.
    pub strategy: Strategy,

    /// Engine `RiskManager` implementation.
    pub risk: Risk,

    /// `Stream` of `MarketStreamEvent`s.
    pub market_stream: MarketStream,

    /// `EngineState` `GlobalData`
    pub global_data: GlobalData,

    /// Closure used when building the `EngineState` to initialise every
    /// instrument's `InstrumentDataState`.
    pub instrument_data_init: FnInstrumentData,
}

/// Builder for constructing a full trading system.
#[derive(Debug)]
pub struct SystemBuilder<'a, Clock, Strategy, Risk, MarketStream, GlobalData, FnInstrumentData> {
    args: SystemArgs<'a, Clock, Strategy, Risk, MarketStream, GlobalData, FnInstrumentData>,
    engine_feed_mode: Option<EngineFeedMode>,
    audit_mode: Option<AuditMode>,
    trading_state: Option<TradingState>,
    in_flight_deadline_overrides: Vec<(ExchangeId, Option<Duration>)>,
    balances: FnvHashMap<ExchangeAsset<AssetNameInternal>, Balance>,
    positions: Vec<PositionSeed>,
    expiry_handling: FnvHashMap<ExchangeId, ExpiryHandling>,
    paper_venues: Vec<(MockExecutionConfig, PaperOptions, PaperMarketFeed)>,
}

impl<'a, Clock, Strategy, Risk, MarketStream, GlobalData, FnInstrumentData>
    SystemBuilder<'a, Clock, Strategy, Risk, MarketStream, GlobalData, FnInstrumentData>
{
    /// Create a new `SystemBuilder` with the provided `SystemArguments`.
    ///
    /// Initialises a builder with default values for optional configurations.
    pub fn new(
        config: SystemArgs<'a, Clock, Strategy, Risk, MarketStream, GlobalData, FnInstrumentData>,
    ) -> Self {
        Self {
            args: config,
            engine_feed_mode: None,
            audit_mode: None,
            trading_state: None,
            in_flight_deadline_overrides: Vec::new(),
            balances: FnvHashMap::default(),
            positions: Vec::new(),
            expiry_handling: FnvHashMap::default(),
            paper_venues: Vec::new(),
        }
    }

    /// Optionally configure the [`EngineFeedMode`] (`Iterator` or `Stream`).
    ///
    /// Controls whether the engine processes events synchronously or asynchronously.
    pub fn engine_feed_mode(self, value: EngineFeedMode) -> Self {
        Self {
            engine_feed_mode: Some(value),
            ..self
        }
    }

    /// Optionally configure the [`AuditMode`] (enabled or disabled).
    ///
    /// Controls whether the engine sends the audit events it produces.
    pub fn audit_mode(self, value: AuditMode) -> Self {
        Self {
            audit_mode: Some(value),
            ..self
        }
    }

    /// Optionally configure the initial [`TradingState`] (enabled or disabled).
    ///
    /// Sets whether algorithmic trading is initially enabled when the system starts.
    pub fn trading_state(self, value: TradingState) -> Self {
        Self {
            trading_state: Some(value),
            ..self
        }
    }

    /// Override the in-flight deadline the engine flags `exchange`'s overdue orders by (see
    /// [`InFlightDeadlines`]).
    ///
    /// `Some` sets the deadline and `None` removes it, so the exchange is never checked. Exchanges
    /// not overridden keep the deadline
    /// [`ExecutionBuild`](crate::execution::builder::ExecutionBuild) derives for them, and for the
    /// same exchange the last override wins.
    ///
    /// Mock exchanges get no deadline by default (see
    /// [`ExecutionBuilder::add_mock`]). Set one here to check a mock run on a live clock, as in
    /// paper trading. The deadline is measured on the engine clock's
    /// [`instant`](crate::engine::clock::EngineClock::instant), so on a simulated clock it is in
    /// simulated time.
    ///
    /// # Errors
    /// [`build`](Self::build) returns [`RustradeError::InFlightDeadline`] if `exchange` has no
    /// execution client in the system, or the deadline is zero.
    pub fn in_flight_deadline(mut self, exchange: ExchangeId, deadline: Option<Duration>) -> Self {
        self.in_flight_deadline_overrides.push((exchange, deadline));
        self
    }

    /// Add a paper-trading venue: the simulated venue a backtest uses, trading on a live market.
    ///
    /// Registered after [`SystemArgs::executions`], with the system's own clock, through
    /// [`ExecutionBuilder::add_paper`], which describes the venue. Paper options hold models that
    /// cannot be serialised, so a paper venue is not an [`ExecutionConfig`] variant: load the
    /// configuration, then call this.
    ///
    /// # Caller obligation
    /// `feed` must come from [`PaperMarketFeed::tap`] on the very stream passed as
    /// [`SystemArgs::market_stream`]. The venue sees only the market that tap observes. With
    /// another stream, or an untapped one, the venue never sees a price, and nothing reports it.
    ///
    /// For the same exchange, a second paper venue, or one beside an [`ExecutionConfig`] venue,
    /// fails the build.
    ///
    /// # Restoring from a checkpoint
    /// When `options` carry a [`checkpoint`](PaperOptions::with_checkpoint), the engine built here
    /// starts with that checkpoint's positions and corporate actions, restored as
    /// [`EngineStateBuilder::restored_checkpoint`] restores them, so the venue and the engine start
    /// from the same point. Seed nothing else for that venue's instruments.
    ///
    /// # Errors
    /// [`build`](Self::build) returns the errors of [`ExecutionBuilder::add_paper`], such as
    /// `MarketOrderTiming::NextBar` or a zero `options.account_stream_capacity`.
    pub fn paper_venue(
        mut self,
        config: MockExecutionConfig,
        options: PaperOptions,
        feed: &PaperMarketFeed,
    ) -> Self {
        self.paper_venues.push((config, options, feed.clone()));
        self
    }

    /// Optionally set who settles expiring contracts on `exchange`'s instruments.
    ///
    /// See [`EngineStateBuilder::expiry_handling`]. For the same exchange the last call wins. An
    /// exchange none of the instruments trades on makes [`Self::build`] return
    /// [`RustradeError::EngineStateBuild`].
    pub fn expiry_handling(mut self, exchange: ExchangeId, handling: ExpiryHandling) -> Self {
        self.expiry_handling.insert(exchange, handling);
        self
    }

    /// Optionally provide initial exchange asset `Balance`s.
    ///
    /// Useful for back-test scenarios where seeding EngineState with initial `Balance`s is
    /// required.
    ///
    /// Note the internal implementation uses a `HashMap`, so duplicate
    /// `ExchangeAsset<AssetNameInternal>` keys are overwritten.
    ///
    /// A balance for an exchange asset the instruments do not include makes [`Self::build`]
    /// return [`RustradeError::EngineStateBuild`].
    pub fn balances<BalanceIter, KeyedBalance>(mut self, balances: BalanceIter) -> Self
    where
        BalanceIter: IntoIterator<Item = KeyedBalance>,
        KeyedBalance: Into<Keyed<ExchangeAsset<AssetNameInternal>, Balance>>,
    {
        self.balances.extend(balances.into_iter().map(|keyed| {
            let Keyed { key, value } = keyed.into();

            (key, value)
        }));
        self
    }

    /// Optionally provide open positions the engine starts with, such as those held across a
    /// process restart.
    ///
    /// See [`EngineStateBuilder::positions`]. The engine built here uses
    /// [`OmsMode::Netting`](crate::engine::state::position::OmsMode::Netting), so a seed may name
    /// only the netting slot. An invalid seed makes [`Self::build`] return
    /// [`RustradeError::EngineStateBuild`]. Repeated calls append.
    pub fn positions<Iter>(mut self, positions: Iter) -> Self
    where
        Iter: IntoIterator<Item = PositionSeed>,
    {
        self.positions.extend(positions);
        self
    }

    /// Build the [`SystemBuild`] with the configured builder settings.
    ///
    /// This constructs all the system components but does not start any tasks or streams.
    ///
    /// Initialise the `SystemBuild` instance to start the system.
    ///
    /// # Errors
    /// Each setter documents the errors its settings can cause. They come back here, in the order
    /// `build` checks them:
    /// - [`RustradeError::ExecutionBuilder`] if a venue is refused: one of
    ///   [`ExecutionBuilder::add_mock`]'s errors for an entry of [`SystemArgs::executions`], then
    ///   one of [`ExecutionBuilder::add_paper`]'s for a [`paper_venue`](Self::paper_venue). Two
    ///   venues on one exchange are refused too.
    /// - [`RustradeError::IndexError`], at the same step, if an entry of [`SystemArgs::executions`]
    ///   or a [`paper_venue`](Self::paper_venue) names an exchange none of the instruments trades
    ///   on.
    /// - [`RustradeError::InFlightDeadline`] if an
    ///   [`in_flight_deadline`](Self::in_flight_deadline) override names an exchange with no
    ///   execution client, or sets a zero deadline.
    /// - [`RustradeError::EngineStateBuild`] if [`EngineStateBuilder::try_build`] refuses the
    ///   engine's starting state. It looks for these faults in this order and reports the first it
    ///   finds: a [`balances`](Self::balances) entry for an exchange asset the instruments do not
    ///   include, an [`expiry_handling`](Self::expiry_handling) exchange none of them trades on, an
    ///   invalid [`positions`](Self::positions) seed, or a paper venue's checkpoint position, then
    ///   corporate actions, the engine cannot restore.
    pub fn build<Event, InstrumentData>(
        self,
    ) -> Result<
        SystemBuild<
            Engine<
                Clock,
                EngineState<GlobalData, InstrumentData>,
                MultiExchangeTxMap,
                Strategy,
                Risk,
            >,
            Event,
            MarketStream,
        >,
        RustradeError,
    >
    where
        Clock: EngineClock + Clone + Send + Sync + 'static,
        FnInstrumentData: Fn(
            &'a Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>,
        ) -> InstrumentData,
    {
        let Self {
            args:
                SystemArgs {
                    instruments,
                    executions,
                    clock,
                    strategy,
                    risk,
                    market_stream,
                    global_data,
                    instrument_data_init,
                },
            engine_feed_mode,
            audit_mode,
            trading_state,
            in_flight_deadline_overrides,
            balances,
            positions,
            expiry_handling,
            paper_venues,
        } = self;

        // Default if not provided
        let engine_feed_mode = engine_feed_mode.unwrap_or_default();
        let audit_mode = audit_mode.unwrap_or_default();
        let trading_state = trading_state.unwrap_or_default();

        // Build Execution infrastructure
        let execution = executions.into_iter().try_fold(
            ExecutionBuilder::new(instruments),
            |builder, config| match config {
                ExecutionConfig::Mock(mock_config) => builder.add_mock(mock_config, clock.clone()),
            },
        )?;
        // Each restored paper venue's engine half, taken before its options move into the builder.
        let state = paper_venues
            .iter()
            .filter_map(|(_, options, _)| options.checkpoint.as_ref())
            .fold(
                EngineStateBuilder::new(instruments, global_data, instrument_data_init),
                EngineStateBuilder::restored_checkpoint,
            );
        let execution = paper_venues
            .into_iter()
            .try_fold(execution, |builder, (config, options, feed)| {
                builder.add_paper(config, options, clock.clone(), &feed)
            })?
            .build();

        // Read before `execution_tx_map` is moved into the Engine below.
        let execution_venues = execution
            .execution_tx_map
            .execution_venues()
            .collect::<Vec<_>>();

        let in_flight_deadlines = override_in_flight_deadlines(
            execution.in_flight_deadlines,
            in_flight_deadline_overrides,
            instruments,
            &execution_venues,
        )?;

        // Build EngineState
        let state = state
            .time_engine_start(clock.time())
            .trading_state(trading_state)
            .execution_venues(execution_venues)
            .balances(
                balances
                    .into_iter()
                    .map(|(key, value)| Keyed::new(key, value)),
            )
            .positions(positions);
        let state = expiry_handling
            .into_iter()
            .fold(state, |state, (exchange, handling)| {
                state.expiry_handling(exchange, handling)
            })
            .try_build()?;

        // Construct Engine
        let engine = Engine::new(
            clock,
            state,
            execution.execution_tx_map,
            in_flight_deadlines,
            strategy,
            risk,
        );

        Ok(SystemBuild {
            engine,
            engine_feed_mode,
            audit_mode,
            market_stream,
            account_channel: execution.account_channel,
            execution_build_futures: execution.futures,
            paper_venues: execution.paper_venues,
            phantom_event: PhantomData,
        })
    }
}

/// Apply [`SystemBuilder::in_flight_deadline`] overrides, in order, over the derived `deadlines`.
fn override_in_flight_deadlines(
    mut deadlines: InFlightDeadlines,
    overrides: Vec<(ExchangeId, Option<Duration>)>,
    instruments: &IndexedInstruments,
    execution_venues: &[ExchangeId],
) -> Result<InFlightDeadlines, InFlightDeadlineError> {
    for (exchange, deadline) in overrides {
        // A venue with an execution client is always indexed, so a failed lookup is the same case.
        let index = instruments
            .find_exchange_index(exchange)
            .ok()
            .filter(|_| execution_venues.contains(&exchange))
            .ok_or(InFlightDeadlineError::NoExecution(exchange))?;

        match deadline {
            Some(deadline) if deadline.is_zero() => {
                return Err(InFlightDeadlineError::Zero(exchange));
            }
            Some(deadline) => deadlines.insert(index, deadline),
            None => {
                deadlines.remove(index);
            }
        }
    }
    Ok(deadlines)
}

/// Fully constructed `SystemBuild` ready to be initialised.
///
/// This is an intermediate step before spawning tasks and running the system.
#[allow(missing_debug_implementations)]
pub struct SystemBuild<Engine, Event, MarketStream> {
    /// Constructed `Engine` instance.
    pub engine: Engine,

    /// Selected [`EngineFeedMode`].
    pub engine_feed_mode: EngineFeedMode,

    /// Selected [`AuditMode`].
    pub audit_mode: AuditMode,

    /// `Stream` of `MarketStreamEvent`s.
    pub market_stream: MarketStream,

    /// Channel for `AccountStreamEvent`.
    pub account_channel: Channel<AccountStreamEvent>,

    /// Futures for initialising `ExecutionBuild` components.
    pub execution_build_futures: ExecutionBuildFutures,

    /// A handle to each paper venue, by exchange: see
    /// [`ExecutionBuild::paper_venues`](crate::execution::builder::ExecutionBuild::paper_venues).
    pub paper_venues: FnvHashMap<ExchangeId, PaperVenue>,

    phantom_event: PhantomData<Event>,
}

impl<Clock, GlobalData, InstrumentData, ExecutionTxs, Strategy, Risk, Event, MarketStream>
    SystemBuild<
        Engine<Clock, EngineState<GlobalData, InstrumentData>, ExecutionTxs, Strategy, Risk>,
        Event,
        MarketStream,
    >
where
    Clock: EngineClock,
    InstrumentData: InstrumentDataState,
{
    /// Record the system's run: see [`recording`](crate::recording).
    ///
    /// The [`System`] then hands back a [`RecordingEngine`] when it is shut down or aborted, whose
    /// [`finish`](RecordingEngine::finish) gives the engine and the recording. Until then the
    /// recording is held in memory, so a panic of the `Engine`'s task loses it, and a long run
    /// wants a [`RecordingOptions::with_interval`], or
    /// [`with_recording_sink`](Self::with_recording_sink).
    #[must_use]
    pub fn with_recording(
        self,
        options: RecordingOptions,
    ) -> SystemBuild<
        RecordingEngine<
            Clock,
            EngineState<GlobalData, InstrumentData>,
            ExecutionTxs,
            Strategy,
            Risk,
        >,
        Event,
        MarketStream,
    > {
        self.map_engine(|engine| RecordingEngine::new(engine, options))
    }

    /// As [`with_recording`](Self::with_recording), but hand each
    /// [`Record`](crate::recording::Record) to `sink` as it is made, so that what was recorded
    /// outlives the engine's task. See
    /// [Records as they happen](crate::recording#records-as-they-happen).
    ///
    /// Call [`finish`](RecordingEngine::finish) here too, on what the [`System`] hands back: it
    /// writes the last records, and gives back the sink.
    #[must_use]
    pub fn with_recording_sink<Sink>(
        self,
        options: RecordingOptions,
        sink: Sink,
    ) -> SystemBuild<
        RecordingEngine<
            Clock,
            EngineState<GlobalData, InstrumentData>,
            ExecutionTxs,
            Strategy,
            Risk,
            Sink,
        >,
        Event,
        MarketStream,
    >
    where
        Sink: RecordSink,
    {
        self.map_engine(|engine| RecordingEngine::with_sink(engine, options, sink))
    }
}

impl<Engine, Event, MarketStream> SystemBuild<Engine, Event, MarketStream> {
    /// The same system with another engine, made of its own.
    fn map_engine<Mapped>(
        self,
        map: impl FnOnce(Engine) -> Mapped,
    ) -> SystemBuild<Mapped, Event, MarketStream> {
        SystemBuild {
            engine: map(self.engine),
            engine_feed_mode: self.engine_feed_mode,
            audit_mode: self.audit_mode,
            market_stream: self.market_stream,
            account_channel: self.account_channel,
            execution_build_futures: self.execution_build_futures,
            paper_venues: self.paper_venues,
            phantom_event: PhantomData,
        }
    }
}

impl<Engine, Event, MarketStream> SystemBuild<Engine, Event, MarketStream>
where
    Engine: Processor<Event>
        + Auditor<Engine::Audit, Context = EngineContext>
        + SyncShutdown
        + Send
        + 'static,
    Engine::Audit: From<FeedEnded> + Terminal + Debug + Clone + Send + 'static,
    Event: From<MarketStream::Item> + From<AccountStreamEvent> + Debug + Clone + Send + 'static,
    MarketStream: Stream + Send + 'static,
{
    /// Construct a new `SystemBuild` from the provided components.
    ///
    /// `account_channel`, `execution_build_futures` and `paper_venues` are the parts of one
    /// [`ExecutionBuild`](crate::execution::builder::ExecutionBuild): its `account_channel`,
    /// `futures` and `paper_venues`. [`init`](Self::init) carries `paper_venues` on to the
    /// [`System`].
    pub fn new(
        engine: Engine,
        engine_feed_mode: EngineFeedMode,
        audit_mode: AuditMode,
        market_stream: MarketStream,
        account_channel: Channel<AccountStreamEvent>,
        execution_build_futures: ExecutionBuildFutures,
        paper_venues: FnvHashMap<ExchangeId, PaperVenue>,
    ) -> Self {
        Self {
            engine,
            engine_feed_mode,
            audit_mode,
            market_stream,
            account_channel,
            execution_build_futures,
            paper_venues,
            phantom_event: Default::default(),
        }
    }

    /// Initialise the system using the current tokio runtime.
    ///
    /// Spawns all necessary tasks and returns the running `System` instance.
    pub async fn init(self) -> Result<System<Engine, Event>, RustradeError> {
        self.init_internal(tokio::runtime::Handle::current()).await
    }

    /// Initialise the system using the provided tokio runtime.
    ///
    /// Allows specifying a custom runtime for spawning tasks.
    pub async fn init_with_runtime(
        self,
        runtime: tokio::runtime::Handle,
    ) -> Result<System<Engine, Event>, RustradeError> {
        self.init_internal(runtime).await
    }

    async fn init_internal(
        self,
        runtime: tokio::runtime::Handle,
    ) -> Result<System<Engine, Event>, RustradeError> {
        let Self {
            mut engine,
            engine_feed_mode,
            audit_mode,
            market_stream,
            account_channel,
            execution_build_futures,
            paper_venues,
            phantom_event: _,
        } = self;

        // Initialise all execution components
        let execution = execution_build_futures
            .init_with_runtime(runtime.clone())
            .await?;

        // Initialise central Engine channel
        let (feed_tx, mut feed_rx) = super::feed::feed();

        // Forward MarketStreamEvents to Engine feed
        let market_to_engine = runtime
            .clone()
            .spawn(market_stream.forward_to(feed_tx.clone()));

        // Forward AccountStreamEvents to Engine feed
        let account_stream = account_channel.rx.into_stream();
        let account_to_engine = runtime.spawn(account_stream.forward_to(feed_tx.clone()));

        // Run Engine in configured mode
        let (engine, audit) = match (engine_feed_mode, audit_mode) {
            (EngineFeedMode::Iterator, AuditMode::Enabled) => {
                // Initialise Audit channel
                let (audit_tx, audit_rx) = mpsc_unbounded();
                let mut audit_tx = ChannelTxDroppable::new(audit_tx);

                let audit = SnapUpdates {
                    snapshot: engine.audit_snapshot(),
                    updates: audit_rx,
                };

                let handle = runtime.spawn_blocking(move || {
                    let shutdown_audit =
                        sync_run_with_audit(&mut feed_rx, &mut engine, &mut audit_tx);

                    (engine, shutdown_audit)
                });

                (handle, Some(audit))
            }
            (EngineFeedMode::Iterator, AuditMode::Disabled) => {
                let handle = runtime.spawn_blocking(move || {
                    let shutdown_audit = sync_run(&mut feed_rx, &mut engine);
                    (engine, shutdown_audit)
                });

                (handle, None)
            }
            (EngineFeedMode::Stream, AuditMode::Enabled) => {
                // Initialise Audit channel
                let (audit_tx, audit_rx) = mpsc_unbounded();
                let mut audit_tx = ChannelTxDroppable::new(audit_tx);

                let audit = SnapUpdates {
                    snapshot: engine.audit_snapshot(),
                    updates: audit_rx,
                };

                let handle = runtime.spawn(async move {
                    let shutdown_audit =
                        async_run_with_audit(&mut feed_rx, &mut engine, &mut audit_tx).await;
                    (engine, shutdown_audit)
                });

                (handle, Some(audit))
            }
            (EngineFeedMode::Stream, AuditMode::Disabled) => {
                let handle = runtime.spawn(async move {
                    let shutdown_audit = async_run(&mut feed_rx, &mut engine).await;
                    (engine, shutdown_audit)
                });

                (handle, None)
            }
        };

        Ok(System {
            engine,
            handles: SystemAuxillaryHandles {
                execution,
                market_to_engine,
                account_to_engine,
            },
            feed_tx,
            audit,
            paper_venues,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panicking on a bad fixture is acceptable
mod tests {
    use super::*;
    use crate::engine::state::{
        builder::EngineStateBuildError,
        position::{PositionId, PositionSeedError},
    };
    use crate::{
        EngineEvent,
        engine::{
            clock::HistoricalClock,
            state::{
                connectivity::VenueRole, global::DefaultGlobalData,
                instrument::data::DefaultInstrumentMarketData,
            },
        },
        risk::DefaultRiskManager,
        strategy::DefaultStrategy,
    };
    use jiff::Timestamp;
    use rust_decimal::Decimal;
    use rustrade_execution::{
        AccountSnapshot,
        client::mock::MockExecutionConfig,
        fill::{MarketOrderTiming, NextBarPrice},
    };
    use rustrade_instrument::{Side, test_utils::instrument};

    /// Prices an instrument nothing is traded on, and has no execution client.
    const DATA: ExchangeId = ExchangeId::BinanceSpot;

    /// Trades a different instrument, via the registered mock client.
    const EXECUTION: ExchangeId = ExchangeId::Coinbase;

    type TestState = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn mock_config(exchange: ExchangeId) -> ExecutionConfig {
        ExecutionConfig::Mock(mock_execution_config(exchange))
    }

    fn mock_execution_config(exchange: ExchangeId) -> MockExecutionConfig {
        MockExecutionConfig::new(
            exchange,
            AccountSnapshot {
                exchange,
                balances: vec![],
                instruments: vec![],
            },
            rustrade_execution::client::mock::VenueLatency::ZERO,
        )
    }

    /// A feed tapped from a market stream that yields nothing.
    fn paper_feed() -> PaperMarketFeed {
        let (_tap, feed) = PaperMarketFeed::tap(futures::stream::empty::<
            rustrade_data::streams::consumer::MarketStreamEvent<
                InstrumentIndex,
                rustrade_data::event::DataKind,
            >,
        >());
        feed
    }

    /// A function pointer rather than a closure, so [`system_args`] can name its type.
    type MarketDataInit = fn(
        &Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>,
    ) -> DefaultInstrumentMarketData;

    /// Arguments for a system trading on `EXECUTION` through one mock client.
    fn system_args(
        instruments: &IndexedInstruments,
    ) -> SystemArgs<
        '_,
        HistoricalClock,
        DefaultStrategy<TestState>,
        DefaultRiskManager<TestState>,
        futures::stream::Empty<EngineEvent>,
        DefaultGlobalData,
        MarketDataInit,
    > {
        SystemArgs::new(
            instruments,
            vec![mock_config(EXECUTION)],
            HistoricalClock::new(Timestamp::MIN),
            DefaultStrategy::<TestState>::default(),
            DefaultRiskManager::<TestState>::default(),
            futures::stream::empty::<EngineEvent>(),
            DefaultGlobalData,
            |_| DefaultInstrumentMarketData::default(),
        )
    }

    /// `SystemBuilder::positions` reaches the engine's starting state, and an invalid seed is
    /// returned as [`RustradeError::EngineStateBuild`] rather than panicking.
    #[test]
    fn position_seeds_reach_the_engine_state_or_fail_the_build() {
        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);
        let name = instruments.instruments()[0].value.name_internal.clone();
        let seed = |quantity_abs| {
            PositionSeed::new(
                name.clone(),
                Side::Buy,
                quantity_abs,
                Decimal::ONE,
                Timestamp::MIN,
            )
        };

        let system = SystemBuilder::new(system_args(&instruments))
            .positions([seed(Decimal::TWO)])
            .build::<EngineEvent, _>()
            .expect("a valid seed must build");
        let positions = &system.engine.state.instruments.instrument(&name).position;
        assert_eq!(
            positions.positions[&PositionId::NETTING].quantity_abs,
            Decimal::TWO
        );

        let error = SystemBuilder::new(system_args(&instruments))
            .positions([seed(Decimal::ZERO)])
            .build::<EngineEvent, _>()
            .err()
            .expect("a zero-quantity seed must fail the build");
        assert_eq!(
            error,
            RustradeError::EngineStateBuild(EngineStateBuildError::Position(
                PositionSeedError::NonPositiveQuantity {
                    instrument: name,
                    quantity_abs: Decimal::ZERO,
                }
            ))
        );
    }

    /// A balance for an asset the instruments do not include fails the build with
    /// [`RustradeError::EngineStateBuild`] rather than panicking.
    #[test]
    fn a_balance_for_an_unindexed_asset_fails_the_build() {
        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);
        let eth = ExchangeAsset::new(EXECUTION, AssetNameInternal::new("eth"));

        let error = SystemBuilder::new(system_args(&instruments))
            .balances([Keyed::new(
                eth.clone(),
                Balance::new(Decimal::ONE, Decimal::ONE),
            )])
            .build::<EngineEvent, _>()
            .err()
            .expect("a balance for an unindexed asset must fail the build");
        assert_eq!(
            error,
            RustradeError::EngineStateBuild(EngineStateBuildError::UnknownBalanceAsset(eth))
        );
    }

    /// Expiry handling for an exchange none of the instruments trades on fails the build with
    /// [`RustradeError::EngineStateBuild`] rather than being ignored.
    #[test]
    fn expiry_handling_for_an_exchange_without_instruments_fails_the_build() {
        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);

        let error = SystemBuilder::new(system_args(&instruments))
            .expiry_handling(DATA, ExpiryHandling::Venue)
            .build::<EngineEvent, _>()
            .err()
            .expect("expiry handling for an exchange without instruments must fail the build");
        assert_eq!(
            error,
            RustradeError::EngineStateBuild(EngineStateBuildError::UnknownExpiryExchange(DATA))
        );
    }

    /// A venue account snapshot, converted by [`VenuePositionSeeds::from_account_snapshot`], seeds
    /// the engine with the venue's position under the engine's instrument name.
    #[test]
    fn venue_snapshot_positions_seed_the_engine_state() {
        use crate::engine::state::position::VenuePositionSeeds;
        use rust_decimal_macros::dec;
        use rustrade_execution::{
            InstrumentAccountSnapshot,
            position::{Position as VenuePosition, PositionReport},
        };

        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);
        let name = instruments.instruments()[0].value.name_internal.clone();
        let position = VenuePosition::new(
            dec!(-0.5),
            Some(dec!(30000)),
            None,
            None,
            None,
            None,
            None,
            Timestamp::MIN,
        );
        let snapshot = AccountSnapshot::new(
            EXECUTION,
            vec![],
            vec![InstrumentAccountSnapshot::new(
                "btc_usdt".into(),
                vec![],
                false,
                PositionReport::from_position(position),
                None,
            )],
        );

        let seeds = VenuePositionSeeds::from_account_snapshot(&instruments, &snapshot);
        assert!(seeds.skipped.is_empty(), "{:?}", seeds.skipped);

        let system = SystemBuilder::new(system_args(&instruments))
            .positions(seeds.seeds)
            .build::<EngineEvent, _>()
            .expect("a venue seed must build");
        let seeded = &system
            .engine
            .state
            .instruments
            .instrument(&name)
            .position
            .positions[&PositionId::NETTING];
        assert_eq!(
            (seeded.side, seeded.quantity_abs, seeded.price_entry_average),
            (Side::Sell, dec!(0.5), dec!(30000))
        );
    }

    /// Overrides apply in order over the derived deadlines: `Some` sets one, `None` removes one, the
    /// last for an exchange wins, and exchanges not named keep theirs.
    #[test]
    fn in_flight_deadline_overrides_merge_over_the_derived_deadlines() {
        const OTHER: ExchangeId = ExchangeId::Kraken;
        let instruments = IndexedInstruments::new([
            instrument(DATA, "xau", "usd"),
            instrument(EXECUTION, "btc", "usdt"),
            instrument(OTHER, "eth", "usd"),
        ]);
        let index = |exchange| instruments.find_exchange_index(exchange).unwrap();
        let secs = Duration::from_secs;
        let derived =
            InFlightDeadlines::from_iter([(index(EXECUTION), secs(10)), (index(OTHER), secs(20))]);
        let venues = [EXECUTION, OTHER];

        let deadlines = override_in_flight_deadlines(
            derived.clone(),
            vec![(EXECUTION, Some(secs(30))), (EXECUTION, Some(secs(40)))],
            &instruments,
            &venues,
        )
        .unwrap();
        assert_eq!(deadlines.get(index(EXECUTION)), Some(secs(40)), "last wins");
        assert_eq!(deadlines.get(index(OTHER)), Some(secs(20)), "kept");
        assert_eq!(deadlines.get(index(DATA)), None);

        let deadlines = override_in_flight_deadlines(
            derived.clone(),
            vec![(OTHER, None)],
            &instruments,
            &venues,
        )
        .unwrap();
        assert_eq!(deadlines.get(index(OTHER)), None, "removed");
        assert_eq!(deadlines.get(index(EXECUTION)), Some(secs(10)), "kept");

        let rejected = |overrides| {
            override_in_flight_deadlines(derived.clone(), overrides, &instruments, &venues)
                .unwrap_err()
        };
        assert_eq!(
            rejected(vec![(DATA, Some(secs(1)))]),
            InFlightDeadlineError::NoExecution(DATA),
            "indexed, but only prices instruments"
        );
        assert_eq!(
            rejected(vec![(ExchangeId::Bitfinex, None)]),
            InFlightDeadlineError::NoExecution(ExchangeId::Bitfinex),
            "not indexed at all"
        );
        assert_eq!(
            rejected(vec![(EXECUTION, Some(Duration::ZERO))]),
            InFlightDeadlineError::Zero(EXECUTION)
        );
    }

    /// A mock exchange has no in-flight deadline unless one is set, and an override for an exchange
    /// without an execution client fails the build.
    #[test]
    fn a_mock_exchange_is_checked_only_with_an_in_flight_deadline_override() {
        let instruments = IndexedInstruments::new([
            instrument(DATA, "xau", "usd"),
            instrument(EXECUTION, "btc", "usdt"),
        ]);
        let execution = instruments.find_exchange_index(EXECUTION).unwrap();

        let system = SystemBuilder::new(system_args(&instruments))
            .build::<EngineEvent, _>()
            .unwrap();
        assert!(system.engine.in_flight_deadlines().is_empty());

        let system = SystemBuilder::new(system_args(&instruments))
            .in_flight_deadline(EXECUTION, Some(Duration::from_secs(30)))
            .build::<EngineEvent, _>()
            .unwrap();
        assert_eq!(
            system.engine.in_flight_deadlines().get(execution),
            Some(Duration::from_secs(30))
        );

        let error = SystemBuilder::new(system_args(&instruments))
            .in_flight_deadline(DATA, Some(Duration::from_secs(30)))
            .build::<EngineEvent, _>()
            .err()
            .expect("an exchange without an execution client must fail the build");
        assert_eq!(
            error,
            RustradeError::InFlightDeadline(InFlightDeadlineError::NoExecution(DATA))
        );
    }

    /// Asserts a failed build is an `ExecutionBuilder` error whose message contains `expected`.
    fn assert_builder_error<T>(result: Result<T, RustradeError>, expected: &str) {
        match result {
            Err(RustradeError::ExecutionBuilder(message)) => {
                assert!(message.contains(expected), "{message}");
            }
            Err(other) => panic!("expected an ExecutionBuilder error, got {other}"),
            Ok(_) => panic!("expected the build to fail"),
        }
    }

    /// A paper venue is registered like an execution client: its exchange is derived as an
    /// account-holding venue, and the deadline-free default of the mock clients applies to it.
    #[test]
    fn a_paper_venue_registers_an_execution_client() {
        let instruments = IndexedInstruments::new([
            instrument(DATA, "xau", "usd"),
            instrument(EXECUTION, "btc", "usdt"),
        ]);
        let paper = instruments.find_exchange_index(DATA).unwrap();

        let system = SystemBuilder::new(system_args(&instruments))
            .paper_venue(
                mock_execution_config(DATA),
                PaperOptions::default(),
                &paper_feed(),
            )
            .build::<EngineEvent, _>()
            .expect("a paper venue beside a mock one must build");

        let connectivity = &system.engine.state.connectivity;
        assert_eq!(connectivity.connectivity(&DATA).role(), VenueRole::Both);
        assert_eq!(
            connectivity.connectivity(&EXECUTION).role(),
            VenueRole::Both
        );
        assert!(system.engine.in_flight_deadlines().get(paper).is_none());
        assert_eq!(
            system.paper_venues.keys().collect::<Vec<_>>(),
            [&DATA],
            "only the paper venue has a handle"
        );
    }

    /// [`SystemBuild::new`] keeps the handles it is given, which the build carries to its system.
    #[test]
    fn a_build_holds_the_paper_venues_it_is_given() {
        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);
        let mut system = SystemBuilder::new(SystemArgs {
            executions: vec![],
            ..system_args(&instruments)
        })
        .paper_venue(
            mock_execution_config(EXECUTION),
            PaperOptions::default(),
            &paper_feed(),
        )
        .build::<EngineEvent, _>()
        .expect("a paper venue must build");
        let paper_venues = std::mem::take(&mut system.paper_venues);
        assert_eq!(paper_venues.len(), 1);

        let system = SystemBuild::<_, EngineEvent, _>::new(
            system.engine,
            system.engine_feed_mode,
            system.audit_mode,
            system.market_stream,
            system.account_channel,
            system.execution_build_futures,
            paper_venues,
        );

        assert_eq!(system.paper_venues.keys().collect::<Vec<_>>(), [&EXECUTION]);
    }

    /// A paper venue on an exchange that already has a venue, paper or mock, fails the build
    /// rather than replacing it.
    #[test]
    fn a_paper_venue_on_an_exchange_with_a_venue_fails_the_build() {
        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);
        let feed = paper_feed();

        let beside_mock = SystemBuilder::new(system_args(&instruments))
            .paper_venue(
                mock_execution_config(EXECUTION),
                PaperOptions::default(),
                &feed,
            )
            .build::<EngineEvent, _>();
        assert_builder_error(beside_mock, "duplicate mocked or paper");

        let twice = SystemBuilder::new(SystemArgs {
            executions: vec![],
            ..system_args(&instruments)
        })
        .paper_venue(
            mock_execution_config(EXECUTION),
            PaperOptions::default(),
            &feed,
        )
        .paper_venue(
            mock_execution_config(EXECUTION),
            PaperOptions::default(),
            &feed,
        )
        .build::<EngineEvent, _>();
        assert_builder_error(twice, "duplicate mocked or paper");
    }

    /// `add_paper`'s refusals surface from [`SystemBuilder::build`].
    #[test]
    fn a_refused_paper_venue_fails_the_build() {
        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);
        let system_args = || SystemArgs {
            executions: vec![],
            ..system_args(&instruments)
        };

        let mut next_bar = mock_execution_config(EXECUTION);
        next_bar.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
        let result = SystemBuilder::new(system_args())
            .paper_venue(next_bar, PaperOptions::default(), &paper_feed())
            .build::<EngineEvent, _>();
        assert_builder_error(result, "NextBar");

        let options = PaperOptions {
            account_stream_capacity: 0,
            ..PaperOptions::default()
        };
        let result = SystemBuilder::new(system_args())
            .paper_venue(mock_execution_config(EXECUTION), options, &paper_feed())
            .build::<EngineEvent, _>();
        assert_builder_error(result, "account_stream_capacity");
    }

    /// `SystemBuilder` derives the account dimension from the execution clients it registers, so a
    /// venue that prices instruments without being traded on is not given an account connection to
    /// wait on.
    ///
    /// The derivation itself is three lines with no other observer: invert the
    /// `execution_tx_map` filter and every venue silently reverts to
    /// [`VenueRole::Both`] — reinstating a run whose global connectivity never leaves
    /// `Reconnecting`, on the live path.
    #[test]
    fn execution_venues_are_derived_from_the_registered_execution_clients() {
        // Two-instrument pattern: `DATA` prices one instrument that is never traded, `EXECUTION`
        // trades another. Both are some instrument's `exchange`, so only the registered clients can
        // tell them apart.
        let instruments = IndexedInstruments::new([
            instrument(DATA, "xau", "usd"),
            instrument(EXECUTION, "btc", "usdt"),
        ]);

        let system = SystemBuilder::new(system_args(&instruments))
            .build::<EngineEvent, _>()
            .expect("a system with one mock execution client must build");

        let connectivity = &system.engine.state.connectivity;

        assert_eq!(
            connectivity.connectivity(&DATA).role(),
            VenueRole::DataOnly,
            "no execution client was registered for the pricing venue, so it holds no account"
        );
        assert_eq!(
            connectivity.connectivity(&EXECUTION).role(),
            VenueRole::Both
        );
    }

    /// [`System::feed_depth`] counts what the market forwarder and `feed_tx` put in the feed, and
    /// what the `Engine` takes out of it.
    ///
    /// Relies on `EngineFeedMode::Stream` on `#[tokio::test]`'s current-thread runtime: the spawned
    /// forwarder and `Engine` tasks cannot run until this test yields, so the two direct sends are
    /// the only events queued when it first reads the depth. (`EngineFeedMode::Iterator` would run
    /// the `Engine` on a blocking thread at once.) A send that bypassed the count would make the
    /// `Engine`'s take wrap the count below zero, so it could never settle at zero.
    #[tokio::test]
    async fn feed_depth_counts_queued_events_until_the_engine_takes_them() {
        use crate::engine::state::trading::TradingState;

        const MARKET_EVENTS: usize = 3;

        let instruments = IndexedInstruments::new([instrument(EXECUTION, "btc", "usdt")]);
        let args = system_args(&instruments);
        let args = SystemArgs::new(
            args.instruments,
            args.executions,
            args.clock,
            args.strategy,
            args.risk,
            futures::stream::iter(vec![
                EngineEvent::from(TradingState::Disabled);
                MARKET_EVENTS
            ]),
            args.global_data,
            args.instrument_data_init,
        );
        let system = SystemBuilder::new(args)
            .engine_feed_mode(EngineFeedMode::Stream)
            .build::<EngineEvent, _>()
            .unwrap()
            .init()
            .await
            .unwrap();

        let depth = system.feed_depth();
        system.trading_state(TradingState::Disabled);
        system.trading_state(TradingState::Disabled);
        assert_eq!(depth.current(), 2);

        // Settles once the forwarder has sent every market event and the `Engine` has taken them.
        let mut drained = false;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            if system.handles.market_to_engine.is_finished() && depth.current() == 0 {
                drained = true;
                break;
            }
        }
        assert!(drained, "{} events were never taken", depth.current());

        system.abort().await.unwrap();
    }
}
