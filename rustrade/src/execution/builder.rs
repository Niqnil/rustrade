use crate::{
    engine::{
        clock::EngineClock, execution_tx::MultiExchangeTxMap, in_flight::InFlightDeadlines,
        state::position::EngineCheckpoint,
    },
    error::RustradeError,
    execution::{
        AccountStreamEvent, Execution,
        error::ExecutionError,
        manager::{AccountStreamOptions, Clock as ManagerClock, ExecutionManager},
        paper::{BookedSplits, PaperMarketFeed, PaperMarketUpdate, PaperOptions, PaperVenue},
        request::ExecutionRequest,
        sim::builder::market_driven_venue,
    },
    shutdown::AsyncShutdown,
};
use fnv::FnvHashMap;
use futures::{FutureExt, StreamExt, future::try_join_all, stream::BoxStream};
use rustrade_data::streams::reconnect::stream::ReconnectingStream;
use rustrade_execution::{
    UnindexedAccountEvent,
    client::{
        ClientInstrument, ExecutionClient, OrderStatusClient,
        mock::{MockExecution, MockExecutionClientConfig, MockExecutionConfig},
    },
    exchange::mock::{
        MarketFeedEvent, MockExchange, MockExchangeClock, request::MockExchangeRequest,
    },
    fill::MarketOrderTiming,
    indexer::AccountEventIndexer,
    map::{ExecutionInstrumentMap, generate_execution_instrument_map},
};
use rustrade_instrument::{
    Keyed, Underlying,
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        kind::{
            InstrumentKind, InstrumentKindDiscriminant, cfd::CfdContract, option::OptionContract,
        },
        name::InstrumentNameExchange,
        spec::{InstrumentSpec, InstrumentSpecQuantity, OrderQuantityUnits},
    },
};
use rustrade_integration::channel::{Channel, UnboundedTx, mpsc_unbounded};
use std::{collections::BTreeSet, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    sync::{broadcast, mpsc},
    task::{JoinError, JoinHandle},
};
use tracing::warn;

type ExecutionInitFuture =
    Pin<Box<dyn Future<Output = Result<(RunFuture, RunFuture), ExecutionError>> + Send>>;
type RunFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Full execution infrastructure builder.
///
/// Add Mock and Live [`ExecutionClient`] configurations and let the builder set up the required
/// infrastructure.
///
/// Once you have added all the configurations, call [`ExecutionBuilder::build`] to return the
/// full [`ExecutionBuild`]. Then calling [`ExecutionBuild::init`] will then initialise
/// the built infrastructure.
///
/// Handles:
/// - Building mock execution managers (mocks a specific exchange internally via the [`MockExchange`]).
/// - Building live execution managers, setting up an external connection to each exchange.
/// - Constructs a [`MultiExchangeTxMap`] with an entry for each mock/live execution manager.
/// - Combines all exchange account streams into a unified [`AccountStreamEvent`] `Stream`.
// `mock_exchange_futures` and `execution_init_futures` hold `Pin<Box<dyn Future>>`, which has no
// `Debug` to delegate to. A hand-written impl could only print a placeholder for the two fields
// that carry the builder's actual pending work, so it would say less than the type's name already does.
#[allow(missing_debug_implementations)]
pub struct ExecutionBuilder<'a> {
    instruments: &'a IndexedInstruments,
    execution_txs: FnvHashMap<ExchangeId, (ExchangeIndex, UnboundedTx<ExecutionRequest>)>,
    merged_channel: Channel<AccountStreamEvent<ExchangeIndex, AssetIndex, InstrumentIndex>>,
    mock_exchange_futures: Vec<RunFuture>,
    execution_init_futures: Vec<ExecutionInitFuture>,
    in_flight_deadlines: InFlightDeadlines,
    paper_venues: FnvHashMap<ExchangeId, PaperVenue>,
}

impl<'a> ExecutionBuilder<'a> {
    /// Construct a new `ExecutionBuilder` using the provided `IndexedInstruments`.
    pub fn new(instruments: &'a IndexedInstruments) -> Self {
        Self {
            instruments,
            execution_txs: FnvHashMap::default(),
            merged_channel: Channel::default(),
            mock_exchange_futures: Vec::default(),
            execution_init_futures: Vec::default(),
            in_flight_deadlines: InFlightDeadlines::default(),
            paper_venues: FnvHashMap::default(),
        }
    }

    /// Adds an [`ExecutionManager`] for a mocked exchange, setting up a [`MockExchange`]
    /// internally.
    ///
    /// The provided [`MockExecutionConfig`] is used to configure the [`MockExchange`] and provide
    /// the initial account state.
    ///
    /// The exchange gets no in-flight deadline (see [`ExecutionBuild::in_flight_deadlines`]): the
    /// engine measures one on its own clock, which in a backtest is simulated time, while the
    /// mock's [`latency`](MockExecutionConfig::latency) is real time. To check a mock run on a live
    /// clock, as in paper trading, set one with
    /// [`SystemBuilder::in_flight_deadline`](crate::system::builder::SystemBuilder::in_flight_deadline),
    /// or with [`InFlightDeadlines::insert`] before [`Engine::new`](crate::engine::Engine::new).
    ///
    /// # Errors
    /// - [`RustradeError::ExecutionBuilder`] if any indexed instrument executed on
    ///   `mocked_exchange` has an [`InstrumentKind`] other than `Spot`, `Cfd` or `Option`, per
    ///   [`MockExecution::SUPPORTED_KINDS`]. `MockExchange` models no funding or futures contract
    ///   chain, so a `Perpetual` or `Future` has no faithful projection. This is rejected here, at
    ///   build time, rather than at first order — an unbacktestable instrument set is a
    ///   configuration error, and deferring it would surface as a rejected order mid-run.
    /// - [`RustradeError::ExecutionBuilder`] if a latency leg is longer than
    ///   [`MockExchange::MAX_LATENCY_LEG`].
    /// - [`RustradeError::ExecutionBuilder`] if a mocked or paper manager was already added for
    ///   `mocked_exchange`.
    /// - [`RustradeError::IndexError`] if none of the indexed instruments trades on
    ///   `mocked_exchange`.
    ///
    /// # Panics
    /// Panics if an instrument references a settlement asset absent from the index, which
    /// [`IndexedInstruments`] construction already rules out.
    ///
    /// [`InstrumentKind`]: rustrade_instrument::instrument::kind::InstrumentKind
    /// [`MockExecution::SUPPORTED_KINDS`]: rustrade_execution::client::ExecutionClient::SUPPORTED_KINDS
    /// [`IndexedInstruments`]: rustrade_instrument::index::IndexedInstruments
    ///
    /// # Missed fills
    ///
    /// The manager reads the fills the mock's account stream missed, should it end, on `clock`:
    /// the clock the mock stamps its fills with, so a backtest's read spans simulated time. The
    /// read's [`read_timeout`](crate::execution::backfill::FillRecoveryConfig::read_timeout) is
    /// still real time.
    ///
    /// To trade on a live market instead of the request's own price, see
    /// [`add_paper`](Self::add_paper).
    pub fn add_mock<Clock>(
        self,
        config: MockExecutionConfig,
        clock: Clock,
    ) -> Result<Self, RustradeError>
    where
        Clock: EngineClock + Clone + Send + Sync + 'static,
    {
        const ACCOUNT_STREAM_CAPACITY: usize = 256;
        const DUMMY_EXECUTION_REQUEST_TIMEOUT: Duration = Duration::from_secs(1);

        check_latency_fits(&config)?;
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = broadcast::channel(ACCOUNT_STREAM_CAPACITY);

        let options = mock_account_stream_options(clock.clone());
        let mock_execution_client_config = MockExecutionClientConfig {
            mocked_exchange: config.mocked_exchange,
            clock: move || clock.time(),
            request_tx,
            event_rx,
            amend_support: config.amend.support(),
        };

        // `add_execution` runs first so its supported-kind check rejects an unbacktestable
        // instrument set before `init_mock_exchange` projects it. The projection panics on a kind
        // the mock cannot model, so building it first would turn a returnable `Err` into an abort.
        // The two futures are collected into separate queues, so their relative order is
        // immaterial to the built infrastructure.
        let mut this = self.add_execution::<MockExecution<_>>(
            mock_execution_client_config.mocked_exchange,
            mock_execution_client_config,
            DUMMY_EXECUTION_REQUEST_TIMEOUT,
            None,
            options,
        )?;

        // Register MockExchange init Future
        let mock_exchange_future = this.init_mock_exchange(config, request_rx, event_tx);
        this.mock_exchange_futures.push(mock_exchange_future);

        Ok(this)
    }

    fn init_mock_exchange(
        &self,
        config: MockExecutionConfig,
        request_rx: mpsc::UnboundedReceiver<MockExchangeRequest>,
        event_tx: broadcast::Sender<UnindexedAccountEvent>,
    ) -> RunFuture {
        let instruments =
            generate_mock_exchange_instruments(self.instruments, config.mocked_exchange);
        Box::pin(MockExchange::new(config, request_rx, event_tx, instruments).run())
    }

    /// Adds an [`ExecutionManager`] for a paper venue: the market-driven simulated venue a backtest
    /// uses, run by a [`MockExchange::new_market_driven`] on the market `feed` observes and on
    /// `clock`.
    ///
    /// The venue is the one [`SimExecutionBuilder::add_venue_with_options`] builds from the same
    /// `config` and [`PaperOptions::venue`], so limit orders rest and fill as the market crosses
    /// them, and spot margin, interest, fees and the stale-market policies apply as in a backtest.
    /// See [`MockExchange::new_market_driven`] for how time, latency and the feed drive it, and
    /// [`PaperMarketFeed::tap`](super::paper::PaperMarketFeed::tap) for what the feed observes.
    ///
    /// `clock` should be the `Engine`'s: the venue stamps everything with it, held so it never
    /// moves backwards, and the manager measures its [`AccountStreamOptions`] on it, as for
    /// [`add_mock`](Self::add_mock). Live paper trading wants
    /// [`LiveClock`](crate::engine::clock::LiveClock); a test under tokio's paused time,
    /// [`TokioClock`](crate::engine::clock::TokioClock).
    ///
    /// The venue holds its state in memory. It starts from `config.initial_state`, unless `options`
    /// carry a [`checkpoint`](PaperOptions::with_checkpoint) taken with [`PaperVenue::checkpoint`],
    /// when it carries on from that checkpoint's venue half. Restore the `Engine`'s half from the
    /// same checkpoint, with
    /// [`EngineStateBuilder::restored_checkpoint`](crate::engine::state::builder::EngineStateBuilder::restored_checkpoint).
    /// [`SystemBuilder::paper_venue`](crate::system::builder::SystemBuilder::paper_venue) does so
    /// itself.
    ///
    /// The exchange gets no in-flight deadline, as for [`add_mock`](Self::add_mock).
    ///
    /// [`build`](Self::build) returns a [`PaperVenue`] handle to the venue, in
    /// [`ExecutionBuild::paper_venues`], for queries outside the `Engine`'s order flow, such as how
    /// much the paper account can borrow.
    ///
    /// # Errors
    /// Returns [`RustradeError::ExecutionBuilder`] if:
    /// - `config.market_order_timing` is [`MarketOrderTiming::NextBar`]. A backtest delivers the
    ///   fill a bar releases ahead of the bar itself, which a live feed shared with a running
    ///   `Engine` cannot do, so the venue would not behave as its backtest does.
    /// - `options.account_stream_capacity` is zero.
    /// - `options` carry a checkpoint in another
    ///   [format version](crate::engine::state::position::EngineCheckpoint::version), or of another
    ///   exchange, or one whose engine and venue halves hold
    ///   different positions on a cash-settled instrument (see
    ///   [`EngineCheckpoint::check_positions_agree`](crate::engine::state::position::EngineCheckpoint::check_positions_agree)),
    ///   or one [`SimulatedVenue::from_snapshot`](rustrade_execution::exchange::mock::SimulatedVenue::from_snapshot)
    ///   refuses.
    /// - a latency leg is longer than [`MockExchange::MAX_LATENCY_LEG`].
    /// - `options` carry a [`MarketHistory`](crate::execution::sim::MarketHistory) with a bar that
    ///   ended after `clock`'s instant, as the bar still under way does, or a trade at it or later.
    ///
    /// Any of [`add_mock`](Self::add_mock)'s and
    /// [`SimExecutionBuilder::add_venue_with_options`]'s errors apply too, among them
    /// [`RustradeError::IndexError`] if none of the indexed instruments trades on
    /// `config.mocked_exchange`.
    ///
    /// [`SimExecutionBuilder::add_venue_with_options`]: crate::execution::sim::SimExecutionBuilder::add_venue_with_options
    pub fn add_paper<Clock>(
        self,
        config: MockExecutionConfig,
        options: PaperOptions,
        clock: Clock,
        feed: &PaperMarketFeed,
    ) -> Result<Self, RustradeError>
    where
        Clock: EngineClock + Clone + Send + Sync + 'static,
    {
        const DUMMY_EXECUTION_REQUEST_TIMEOUT: Duration = Duration::from_secs(1);

        let exchange = config.mocked_exchange;
        check_latency_fits(&config)?;
        if matches!(config.market_order_timing, MarketOrderTiming::NextBar(_)) {
            return Err(RustradeError::ExecutionBuilder(format!(
                "paper venue {exchange} cannot use MarketOrderTiming::NextBar: a live feed cannot \
                 deliver a bar's fills ahead of the bar, as a backtest does"
            )));
        }
        let PaperOptions {
            venue: venue_options,
            account_stream_capacity,
            checkpoint,
        } = options;
        if let Some(checkpoint) = &checkpoint {
            if checkpoint.version() != EngineCheckpoint::VERSION {
                return Err(RustradeError::ExecutionBuilder(format!(
                    "paper venue {exchange} given a checkpoint in format version {}; this release \
                     restores version {}",
                    checkpoint.version(),
                    EngineCheckpoint::VERSION
                )));
            }
            if checkpoint.exchange() != exchange {
                return Err(RustradeError::ExecutionBuilder(format!(
                    "paper venue {exchange} given a checkpoint of {}",
                    checkpoint.exchange()
                )));
            }
        }
        if account_stream_capacity == 0 {
            return Err(RustradeError::ExecutionBuilder(format!(
                "paper venue {exchange} has an account_stream_capacity of zero"
            )));
        }

        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = broadcast::channel(account_stream_capacity);

        let options = mock_account_stream_options(clock.clone());
        let venue_clock: MockExchangeClock = {
            let clock = clock.clone();
            Arc::new(move || clock.time())
        };
        let listed = Arc::new(generate_execution_instrument_map(
            self.instruments,
            exchange,
        )?);
        let (booked_tx, booked) = BookedSplits::new(feed);
        let paper_venue = PaperVenue::new(
            exchange,
            &request_tx,
            Arc::clone(&venue_clock),
            Arc::clone(&listed),
            feed,
            booked_tx,
        );
        let mock_execution_client_config = MockExecutionClientConfig {
            mocked_exchange: exchange,
            clock: move || clock.time(),
            request_tx,
            event_rx,
            amend_support: config.amend.support(),
        };

        // As in `add_mock`: the supported-kind check runs before the venue projects the
        // instruments, which panics on a kind it cannot model.
        let mut this = self.add_execution::<MockExecution<_>>(
            exchange,
            mock_execution_client_config,
            DUMMY_EXECUTION_REQUEST_TIMEOUT,
            None,
            options,
        )?;

        let restore = match checkpoint {
            None => None,
            Some(checkpoint) => {
                checkpoint
                    .check_positions_agree(this.instruments)
                    .map_err(|error| {
                        RustradeError::ExecutionBuilder(format!(
                            "paper venue {exchange} cannot be restored: {error}"
                        ))
                    })?;
                Some(checkpoint.venue.snapshot)
            }
        };
        let market_history = venue_options.market_history.clone();
        let mut venue = market_driven_venue(&config, venue_options, this.instruments, restore)?;
        if let Some(history) = market_history {
            venue = history
                .fill(venue, &listed, venue_clock())
                .map_err(|error| {
                    RustradeError::ExecutionBuilder(format!("paper venue {exchange}: {error}"))
                })?;
        }
        let market = paper_market(listed, feed, booked);
        let mock_exchange = MockExchange::new_market_driven(
            venue,
            config.latency,
            request_rx,
            event_tx,
            market,
            venue_clock,
        );
        this.mock_exchange_futures
            .push(Box::pin(mock_exchange.run()));
        this.paper_venues.insert(exchange, paper_venue);

        Ok(this)
    }

    /// Adds an [`ExecutionManager`] for a live exchange, with the default
    /// [`AccountStreamOptions`]. See [`add_live_with`](Self::add_live_with).
    pub fn add_live<Client>(
        self,
        config: Client::Config,
        request_timeout: Duration,
    ) -> Result<Self, RustradeError>
    where
        Client: ExecutionClient + OrderStatusClient + Send + Sync + 'static,
        Client::AccountStream: Send,
        Client::Config: Send,
    {
        self.add_live_with::<Client>(config, request_timeout, AccountStreamOptions::default())
    }

    /// Adds an [`ExecutionManager`] for a live exchange, whose account stream reconnects and reads
    /// the fills it missed as `options` says.
    ///
    /// Venues differ in how many fills one call returns and how long they keep them, so the
    /// budget for reading missed fills
    /// ([`FillRecoveryConfig`](crate::execution::backfill::FillRecoveryConfig)) is set per venue.
    ///
    /// The exchange's in-flight deadline (see [`ExecutionBuild::in_flight_deadlines`]) is derived
    /// from `request_timeout` and `options`'s
    /// [`unknown_outcome`](AccountStreamOptions::unknown_outcome) by
    /// [`InFlightDeadlines::deadline_for`].
    pub fn add_live_with<Client>(
        self,
        config: Client::Config,
        request_timeout: Duration,
        options: AccountStreamOptions,
    ) -> Result<Self, RustradeError>
    where
        Client: ExecutionClient + OrderStatusClient + Send + Sync + 'static,
        Client::AccountStream: Send,
        Client::Config: Send,
    {
        self.add_execution::<Client>(
            Client::EXCHANGE,
            config,
            request_timeout,
            Some(InFlightDeadlines::deadline_for(
                request_timeout,
                &options.unknown_outcome,
            )),
            options,
        )
    }

    /// Register an [`ExecutionManager`] for `exchange`, and its in-flight deadline if it has one.
    fn add_execution<Client>(
        mut self,
        exchange: ExchangeId,
        config: Client::Config,
        request_timeout: Duration,
        in_flight_deadline: Option<Duration>,
        options: AccountStreamOptions,
    ) -> Result<Self, RustradeError>
    where
        Client: ExecutionClient + OrderStatusClient + Send + Sync + 'static,
        Client::AccountStream: Send,
        Client::Config: Send,
    {
        validate_supported_instrument_kinds(self.instruments, exchange, Client::SUPPORTED_KINDS)?;
        validate_client_config(self.instruments, exchange, |instruments| {
            Client::validate_config(&config, instruments)
        })?;

        let instrument_map = generate_execution_instrument_map(self.instruments, exchange)?;

        let (execution_tx, execution_rx) = mpsc_unbounded();

        if self
            .execution_txs
            .insert(exchange, (instrument_map.exchange.key, execution_tx))
            .is_some()
        {
            return Err(RustradeError::ExecutionBuilder(format!(
                "ExecutionBuilder does not support duplicate mocked or paper ExecutionManagers: {exchange}"
            )));
        }

        if let Some(deadline) = in_flight_deadline {
            self.in_flight_deadlines
                .insert(instrument_map.exchange.key, deadline);
        }

        let merged_tx = self.merged_channel.tx.clone();

        // Init ExecutionManager Future
        let future_result = ExecutionManager::init(
            execution_rx.into_stream(),
            request_timeout,
            Arc::new(Client::new(config)),
            AccountEventIndexer::new(Arc::new(instrument_map)),
            options,
        );

        let future_result = future_result.map(|result| {
            result.map(|(manager, account_stream)| {
                let manager_future: RunFuture = Box::pin(manager.run());
                let stream_future: RunFuture = Box::pin(account_stream.forward_to(merged_tx));

                (manager_future, stream_future)
            })
        });

        self.execution_init_futures.push(Box::pin(future_result));

        Ok(self)
    }

    /// Consume this `ExecutionBuilder` and build a full [`ExecutionBuild`] containing all the
    /// [`ExecutionManager`] (mock & live) and [`MockExchange`] futures.
    ///
    /// **For most users, calling [`ExecutionBuild::init`] after this is satisfactory.**
    ///
    /// If you want more control over what runtime drives the futures to completion, you can
    /// call [`ExecutionBuild::init_with_runtime`].
    pub fn build(mut self) -> ExecutionBuild {
        // Construct indexed ExecutionTx map
        let execution_tx_map = self
            .instruments
            .exchanges()
            .iter()
            .map(|exchange| {
                // If IndexedInstruments execution not used for execution, add None to map
                let Some((added_execution_exchange_index, added_execution_exchange_tx)) =
                    self.execution_txs.remove(&exchange.value)
                else {
                    return (exchange.value, None);
                };

                assert_eq!(
                    exchange.key, added_execution_exchange_index,
                    "execution ExchangeIndex != IndexedInstruments Keyed<ExchangeIndex, ExchangeId>"
                );

                // If execution has been added, add Some(ExecutionTx) to map
                (exchange.value, Some(added_execution_exchange_tx))
            })
            .collect();

        ExecutionBuild {
            execution_tx_map,
            in_flight_deadlines: self.in_flight_deadlines,
            account_channel: self.merged_channel,
            paper_venues: self.paper_venues,
            futures: ExecutionBuildFutures {
                mock_exchange_run_futures: self.mock_exchange_futures,
                execution_init_futures: self.execution_init_futures,
            },
        }
    }
}

/// Container holding execution infrastructure components ready to be initialised.
///
/// Call [`ExecutionBuild::init`] to run all the required execution component futures on tokio
/// tasks - returns the [`MultiExchangeTxMap`] and multi-exchange [`AccountStreamEvent`] stream.
// Holds an `ExecutionBuildFutures`, whose boxed futures have no `Debug` — see below.
#[allow(missing_debug_implementations)]
pub struct ExecutionBuild {
    pub execution_tx_map: MultiExchangeTxMap,
    /// An in-flight deadline for each live exchange, derived from its `request_timeout`, for
    /// [`Engine::new`](crate::engine::Engine::new). Mock exchanges have none; see
    /// [`ExecutionBuilder::add_mock`].
    pub in_flight_deadlines: InFlightDeadlines,
    pub account_channel: Channel<AccountStreamEvent>,
    /// A handle to each venue [`ExecutionBuilder::add_paper`] added, by exchange. A handle works
    /// before [`init`](Self::init) too: a query sent then waits for the venue to start.
    pub paper_venues: FnvHashMap<ExchangeId, PaperVenue>,
    pub futures: ExecutionBuildFutures,
}

impl ExecutionBuild {
    /// Initialises all execution components on the current tokio runtime.
    ///
    /// This method:
    /// - Spawns [`MockExchange`] runners tokio tasks.
    /// - Initialises all [`ExecutionManager`]s and their AccountStreams.
    /// - Returns the `MultiExchangeTxMap` and multi-exchange AccountStream.
    pub async fn init(self) -> Result<Execution, RustradeError> {
        self.init_internal(tokio::runtime::Handle::current()).await
    }

    /// Initialises all execution components on the provided tokio runtime.
    ///
    /// Use this method if you want more control over which tokio runtime handles running
    /// execution components.
    ///
    /// This method:
    /// - Spawns [`MockExchange`] runners tokio tasks.
    /// - Initialises all [`ExecutionManager`]s and their AccountStreams.
    /// - Returns the `MultiExchangeTxMap` and multi-exchange AccountStream.
    pub async fn init_with_runtime(
        self,
        runtime: tokio::runtime::Handle,
    ) -> Result<Execution, RustradeError> {
        self.init_internal(runtime).await
    }

    async fn init_internal(
        self,
        runtime: tokio::runtime::Handle,
    ) -> Result<Execution, RustradeError> {
        let handles = self.futures.init_with_runtime(runtime).await?;

        Ok(Execution {
            execution_txs: self.execution_tx_map,
            in_flight_deadlines: self.in_flight_deadlines,
            account_channel: self.account_channel,
            paper_venues: self.paper_venues,
            handles,
        })
    }
}

// Both fields are collections of `Pin<Box<dyn Future>>`, which has no `Debug` to delegate to.
#[allow(missing_debug_implementations)]
pub struct ExecutionBuildFutures {
    pub mock_exchange_run_futures: Vec<RunFuture>,
    pub execution_init_futures: Vec<ExecutionInitFuture>,
}

impl ExecutionBuildFutures {
    /// Initialises all execution components on the current tokio runtime.
    ///
    /// This method:
    /// - Spawns [`MockExchange`] runner tokio tasks.
    /// - Initialises all [`ExecutionManager`]s and their AccountStreams.
    /// - Spawns tokio tasks to forward AccountStreams to multi-exchange AccountStream
    pub async fn init(self) -> Result<ExecutionHandles, RustradeError> {
        self.init_internal(tokio::runtime::Handle::current()).await
    }

    /// Initialises all execution components on the provided tokio runtime.
    ///
    /// Use this method if you want more control over which tokio runtime handles running
    /// execution components.
    ///
    /// This method:
    /// - Spawns [`MockExchange`] runner tokio tasks.
    /// - Initialises all [`ExecutionManager`]s and their AccountStreams.
    /// - Spawns tokio tasks to forward AccountStreams to multi-exchange AccountStream
    pub async fn init_with_runtime(
        self,
        runtime: tokio::runtime::Handle,
    ) -> Result<ExecutionHandles, RustradeError> {
        self.init_internal(runtime).await
    }

    async fn init_internal(
        self,
        runtime: tokio::runtime::Handle,
    ) -> Result<ExecutionHandles, RustradeError> {
        // Spawned first: the ExecutionManager build futures below connect to them.
        let mock_exchanges: Vec<_> = self
            .mock_exchange_run_futures
            .into_iter()
            .map(|mock_exchange_run_future| runtime.spawn(mock_exchange_run_future))
            .collect();

        // Await ExecutionManager build futures and ensure success. On failure, abort the mock
        // exchanges spawned above: dropping a `JoinHandle` only detaches its task, which would
        // leave each one running with nothing able to stop it.
        let execution_inits = match try_join_all(self.execution_init_futures).await {
            Ok(execution_inits) => execution_inits,
            Err(error) => {
                mock_exchanges.iter().for_each(JoinHandle::abort);
                return Err(error.into());
            }
        };

        let (managers, account_to_engines) = execution_inits
            .into_iter()
            .map(|(manager_run_future, account_event_forward_future)| {
                (
                    runtime.spawn(manager_run_future),
                    runtime.spawn(account_event_forward_future),
                )
            })
            .unzip();

        Ok(ExecutionHandles {
            mock_exchanges,
            managers,
            account_to_engines,
        })
    }
}

#[derive(Debug)]
pub struct ExecutionHandles {
    pub mock_exchanges: Vec<JoinHandle<()>>,
    pub managers: Vec<JoinHandle<()>>,
    pub account_to_engines: Vec<JoinHandle<()>>,
}

impl AsyncShutdown for ExecutionHandles {
    type Result = Result<(), JoinError>;

    async fn shutdown(&mut self) -> Self::Result {
        let handles = self
            .mock_exchanges
            .drain(..)
            .chain(self.managers.drain(..))
            .chain(self.account_to_engines.drain(..));

        try_join_all(handles).await?;
        Ok(())
    }
}

impl IntoIterator for ExecutionHandles {
    type Item = JoinHandle<()>;
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.mock_exchanges
            .into_iter()
            .chain(self.managers)
            .chain(self.account_to_engines)
            .collect::<Vec<_>>()
            .into_iter()
    }
}

/// Refuses a latency leg too long for a [`MockExchange`] to drive, which its constructors would
/// otherwise panic on.
fn check_latency_fits(config: &MockExecutionConfig) -> Result<(), RustradeError> {
    if MockExchange::latency_fits(config.latency) {
        Ok(())
    } else {
        Err(RustradeError::ExecutionBuilder(format!(
            "mock venue {} given a latency leg longer than {:?}: {:?}",
            config.mocked_exchange,
            MockExchange::MAX_LATENCY_LEG,
            config.latency
        )))
    }
}

/// Project indexed instruments onto the `MockExchange`'s own instrument representation.
///
/// # Supported [`InstrumentKind`]s
/// `MockExchange` models `Spot`, `Cfd` and `Option`, and **panics** on any other kind. This is a
/// capability limit of the mock — it models no funding or futures contract chain — not a statement
/// about which kinds are executable in general.
///
/// The same limit is declared as `MockExecution::SUPPORTED_KINDS`, which
/// [`ExecutionBuilder::add_mock`] checks first, so through the builder an unsupported kind is a
/// returned error and this panic is unreachable. Keep the two in step: widening `SUPPORTED_KINDS`
/// without widening the match below converts that error back into a panic.
///
/// `Cfd` is supported because the mock accounts for a cash-settled position directly: it applies
/// `contract_size` to the notional and the fee, and debits the **quote** asset in both directions.
/// Without it every CFD-quoted dataset would panic at execution-build time and be unbacktestable.
///
/// `Option` is supported because the mock pays a long option's premium in the quote asset and
/// settles the position itself at expiry; see its `# How an option is accounted`.
///
/// `settlement_asset` is re-resolved to its exchange name so the projected instrument describes
/// itself faithfully, but the mock does not settle in it — see [`MockExchange`]'s limitations for
/// why, and for the balances a caller must fund.
///
/// [`MockExchange`]: rustrade_execution::exchange::mock::MockExchange
// Invariant: IndexedInstruments - all referenced assets exist; panics for unsupported InstrumentKind
#[allow(clippy::unwrap_used)]
pub(crate) fn generate_mock_exchange_instruments(
    instruments: &IndexedInstruments,
    exchange: ExchangeId,
) -> FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>> {
    instruments
        .instruments()
        .iter()
        .filter_map(
            |Keyed {
                 key: _,
                 value: instrument,
             }| {
                if instrument.exchange.value != exchange {
                    return None;
                }

                let Instrument {
                    exchange,
                    name_internal,
                    name_exchange,
                    underlying,
                    quote,
                    kind,
                    spec,
                    // Bound explicitly rather than via `..` so a future `Instrument` field forces a
                    // decision here instead of being silently dropped from the projection. See the
                    // construction below for why this one is.
                    data_venue: _,
                } = instrument;

                let kind = match kind {
                    InstrumentKind::Spot => InstrumentKind::Spot,
                    // A CFD is cash-settled in an account currency that is routinely not the quote
                    // asset, so the settlement asset is re-resolved to its exchange name here
                    // rather than dropped.
                    InstrumentKind::Cfd(contract) => InstrumentKind::Cfd(CfdContract {
                        contract_size: contract.contract_size,
                        settlement_asset: instruments
                            .find_asset(contract.settlement_asset)
                            .unwrap()
                            .asset
                            .name_exchange
                            .clone(),
                    }),
                    // An option's settlement asset is re-resolved to its exchange name, as a
                    // CFD's is; its other terms carry over unchanged.
                    InstrumentKind::Option(contract) => InstrumentKind::Option(OptionContract {
                        contract_size: contract.contract_size,
                        settlement_asset: instruments
                            .find_asset(contract.settlement_asset)
                            .unwrap()
                            .asset
                            .name_exchange
                            .clone(),
                        kind: contract.kind,
                        exercise: contract.exercise,
                        settlement: contract.settlement,
                        expiry: contract.expiry,
                        strike: contract.strike,
                    }),
                    // Unreachable through `ExecutionBuilder`: `add_execution` rejects a kind
                    // outside `MockExecution::SUPPORTED_KINDS` before this projection runs. Kept as
                    // an assertion rather than a silent skip so that a `SUPPORTED_KINDS` widened
                    // past what this match can project fails loudly here instead of dropping the
                    // instrument from the mock exchange, which would look like a venue that simply
                    // never fills it.
                    unsupported => {
                        panic!("MockExchange does not support: {unsupported:?}")
                    }
                };

                let spec = match spec {
                    Some(spec) => {
                        let InstrumentSpec {
                            price,
                            quantity:
                                InstrumentSpecQuantity {
                                    unit,
                                    min,
                                    increment,
                                },
                            notional,
                        } = spec;

                        let unit = match unit {
                            OrderQuantityUnits::Asset(asset) => {
                                let quantity_asset = instruments
                                    .find_asset(*asset)
                                    .unwrap()
                                    .asset
                                    .name_exchange
                                    .clone();
                                OrderQuantityUnits::Asset(quantity_asset)
                            }
                            OrderQuantityUnits::Contract => OrderQuantityUnits::Contract,
                            OrderQuantityUnits::Quote => OrderQuantityUnits::Quote,
                            OrderQuantityUnits::Base => OrderQuantityUnits::Base,
                        };

                        Some(InstrumentSpec {
                            price: *price,
                            quantity: InstrumentSpecQuantity {
                                unit,
                                min: *min,
                                increment: *increment,
                            },
                            notional: *notional,
                        })
                    }
                    None => None,
                };

                let underlying_base = instruments
                    .find_asset(underlying.base)
                    .unwrap()
                    .asset
                    .name_exchange
                    .clone();

                let underlying_quote = instruments
                    .find_asset(underlying.quote)
                    .unwrap()
                    .asset
                    .name_exchange
                    .clone();

                let instrument = Instrument {
                    exchange: exchange.value,
                    name_internal: name_internal.clone(),
                    name_exchange: name_exchange.clone(),
                    underlying: Underlying {
                        base: underlying_base,
                        quote: underlying_quote,
                    },
                    quote: *quote,
                    kind,
                    spec,
                    // Deliberately dropped. This projection describes the instrument to the
                    // `MockExchange`, which fills orders — a `DataVenue` states where *prices* are
                    // sourced from, which the mock neither reads nor can act on. Carrying it here
                    // would imply the mock fills against that venue, which it does not.
                    data_venue: None,
                };

                Some((instrument.name_exchange.clone(), instrument))
            },
        )
        .collect()
}

/// Rejects an instrument set containing a kind the execution client for `exchange` cannot trade.
///
/// An [`ExecutionClient`] addresses instruments by [`InstrumentNameExchange`] and never inspects
/// their [`InstrumentKind`], so an unsupported kind cannot fail at the type level. Left unchecked
/// it surfaces at the first order, as a venue rejection or — where the wrong contract is nameable
/// on the venue — as a fill against something the strategy did not intend to trade. Both are worse
/// than refusing to build.
///
/// Only instruments whose **execution** venue is `exchange` are considered. An instrument merely
/// priced on `exchange` (see [`Instrument::data_exchange`]) is never ordered through this client,
/// so its kind is not this client's concern.
///
/// [`Instrument::data_exchange`]: rustrade_instrument::instrument::Instrument::data_exchange
pub(crate) fn validate_supported_instrument_kinds(
    instruments: &IndexedInstruments,
    exchange: ExchangeId,
    supported: &[InstrumentKindDiscriminant],
) -> Result<(), RustradeError> {
    // BTreeSet so a set with many offending instruments reports each distinct kind once, in a
    // deterministic order.
    let unsupported = instruments
        .instruments()
        .iter()
        .filter(|keyed| keyed.value.exchange.value == exchange)
        .map(|keyed| keyed.value.kind.discriminant())
        .filter(|kind| !supported.contains(kind))
        .collect::<BTreeSet<_>>();

    if unsupported.is_empty() {
        return Ok(());
    }

    Err(RustradeError::ExecutionBuilder(format!(
        "{exchange} execution client cannot trade instrument kind(s): {}. It supports: {}",
        join_kinds(unsupported.iter().copied()),
        join_kinds(supported.iter().copied()),
    )))
}

/// Runs a client's own check of its config (see [`ExecutionClient::validate_config`]) against the
/// instruments registered on `exchange`.
fn validate_client_config(
    instruments: &IndexedInstruments,
    exchange: ExchangeId,
    validate: impl FnOnce(&[ClientInstrument<'_>]) -> Result<(), String>,
) -> Result<(), RustradeError> {
    let instruments = instruments
        .instruments()
        .iter()
        .filter(|keyed| keyed.value.exchange.value == exchange)
        .map(|keyed| {
            ClientInstrument::new(&keyed.value.name_exchange, keyed.value.kind.discriminant())
        })
        .collect::<Vec<_>>();

    validate(&instruments).map_err(|error| {
        RustradeError::ExecutionBuilder(format!(
            "{exchange} execution client config is invalid: {error}"
        ))
    })
}

fn join_kinds(kinds: impl Iterator<Item = InstrumentKindDiscriminant>) -> String {
    kinds
        .map(|kind| kind.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The market the paper venue that `map` belongs to trades on: what `feed` observes of its
/// exchange's instruments, by their names on it, less what `booked` holds back at a split, a
/// [`MarketFeedEvent::Stale`] naming the instruments a reconnection or the end of the stream
/// stopped, and a [`MarketFeedEvent::Lagged`] wherever the venue fell behind.
pub(super) fn paper_market(
    map: Arc<ExecutionInstrumentMap>,
    feed: &PaperMarketFeed,
    booked: BookedSplits,
) -> BoxStream<'static, MarketFeedEvent> {
    let stream = futures::stream::unfold(
        (feed.subscribe(), map, booked),
        |(mut updates, map, mut booked)| async move {
            loop {
                let event = match updates.recv().await {
                    Ok(PaperMarketUpdate::Observation {
                        instrument,
                        observation,
                        restated,
                    }) => {
                        for (split, id) in &restated {
                            booked.restated(*split, id);
                        }
                        // Absent for another exchange's instrument, which this venue does not trade.
                        let Some(name) = map.find_own_instrument_name_exchange(instrument) else {
                            continue;
                        };
                        let Some(observation) = booked.let_through(instrument, observation) else {
                            warn!(
                                exchange = %map.exchange.value,
                                %name,
                                "paper venue skipped a market event taken in as it booked a \
                                 split: its price may be from before the split"
                            );
                            continue;
                        };
                        MarketFeedEvent::Observation {
                            instrument: name.clone(),
                            observation,
                        }
                    }
                    Ok(PaperMarketUpdate::Reconnecting(data_exchange)) => {
                        let instruments = map
                            .own_instruments_priced_from(data_exchange)
                            .cloned()
                            .collect::<Vec<_>>();
                        // Empty for an exchange none of this venue's instruments is priced from.
                        if instruments.is_empty() {
                            continue;
                        }
                        MarketFeedEvent::Stale { instruments }
                    }
                    Ok(PaperMarketUpdate::Ended) => MarketFeedEvent::Stale {
                        instruments: map.exchange_instruments().cloned().collect(),
                    },
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        booked.lagged();
                        MarketFeedEvent::Lagged { missed }
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                };
                return Some((event, (updates, map, booked)));
            }
        },
    );

    stream.boxed()
}

/// The [`AccountStreamOptions`] of a mock venue's manager: the defaults, measured on `clock`, the
/// clock the mock stamps its fills with.
fn mock_account_stream_options<Clock>(clock: Clock) -> AccountStreamOptions
where
    Clock: EngineClock + Send + Sync + 'static,
{
    AccountStreamOptions::default().with_clock(ManagerClock::new(move || clock.time()))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panicking on a bad fixture is acceptable
mod tests {
    use super::*;
    use crate::engine::clock::HistoricalClock;
    use jiff::{SignedDuration, Timestamp};
    use rust_decimal_macros::dec;
    use rustrade_execution::{AccountSnapshot, client::mock::MockExecutionConfig};
    use rustrade_instrument::{
        asset::Asset,
        index::builder::IndexedInstrumentsBuilder,
        instrument::{
            data_venue::DataVenue,
            kind::future::FutureContract,
            quote::InstrumentQuoteAsset,
            spec::{InstrumentSpecNotional, InstrumentSpecPrice},
        },
        test_utils::asset,
    };

    const EXCHANGE: ExchangeId = ExchangeId::LseCfd;

    /// A venue that only ever prices the fixture instrument.
    const DATA_VENUE: ExchangeId = ExchangeId::LseEquities;

    fn at(raw: &str) -> Timestamp {
        raw.parse().unwrap()
    }

    /// A single `spx500_usd` instrument of the given kind, registered on [`EXCHANGE`].
    fn instruments(kind: InstrumentKind<Asset>) -> IndexedInstruments {
        build_instruments(kind, None)
    }

    /// As [`instruments`], but priced on [`DATA_VENUE`] while still executed on [`EXCHANGE`], so
    /// the two venues are distinguishable.
    fn instruments_priced_on_another_venue(kind: InstrumentKind<Asset>) -> IndexedInstruments {
        build_instruments(kind, Some(DATA_VENUE))
    }

    fn build_instruments(
        kind: InstrumentKind<Asset>,
        data_venue: Option<ExchangeId>,
    ) -> IndexedInstruments {
        let instrument = Instrument::new(
            EXCHANGE,
            "spx500_usd",
            "spx500_usd",
            Underlying::new(asset("spx500"), asset("usd")),
            InstrumentQuoteAsset::UnderlyingQuote,
            kind,
            None,
        );

        let instrument = match data_venue {
            Some(exchange) => instrument.with_data_venue(DataVenue::new_same_name(exchange)),
            None => instrument,
        };

        IndexedInstrumentsBuilder::default()
            .add_instrument(instrument)
            .build()
    }

    /// A CFD settling in an asset that is **not** the quote — a GBP-denominated account trading a
    /// USD-quoted index CFD, which is the case that makes re-resolving the settlement asset
    /// load-bearing rather than incidental.
    fn cfd() -> InstrumentKind<Asset> {
        InstrumentKind::Cfd(CfdContract {
            contract_size: dec!(25),
            settlement_asset: asset("gbp"),
        })
    }

    fn mock_config() -> MockExecutionConfig {
        MockExecutionConfig::new(
            EXCHANGE,
            AccountSnapshot {
                exchange: EXCHANGE,
                balances: vec![],
                instruments: vec![],
            },
            rustrade_execution::client::mock::VenueLatency::ZERO,
        )
    }

    /// A CFD survives the projection with its multiplier intact and its settlement asset
    /// re-resolved to the exchange-facing name — not dropped, and not silently replaced by the
    /// quote asset.
    #[test]
    fn mock_instruments_map_a_cfd_preserving_contract_size_and_settlement_asset() {
        let instruments = instruments(cfd());

        let mocked = generate_mock_exchange_instruments(&instruments, EXCHANGE);

        let instrument = mocked
            .get(&InstrumentNameExchange::from("spx500_usd"))
            .expect("the CFD instrument must be projected onto the mock exchange");

        let InstrumentKind::Cfd(contract) = &instrument.kind else {
            panic!("expected a Cfd kind, got {:?}", instrument.kind)
        };
        assert_eq!(contract.contract_size, dec!(25));
        assert_eq!(
            contract.settlement_asset,
            AssetNameExchange::from("gbp"),
            "settlement is the account currency, not the quote asset"
        );
        assert_eq!(instrument.underlying.quote, AssetNameExchange::from("usd"));
    }

    /// The regression that made CFD-quoted datasets unbacktestable: the projection ran during
    /// `add_mock`, so a CFD instrument panicked at execution-build time — before a single event was
    /// replayed. Asserting on `add_mock` rather than the private projection is deliberate; that is
    /// the call site a backtest actually reaches.
    #[test]
    fn add_mock_accepts_a_cfd_instrument() {
        let instruments = instruments(cfd());

        ExecutionBuilder::new(&instruments)
            .add_mock(
                mock_config(),
                HistoricalClock::new(at("2025-03-24T22:00:00Z")),
            )
            .expect("building mock execution over a CFD instrument must succeed");
    }

    #[test]
    fn mock_instruments_map_spot_unchanged() {
        let instruments = instruments(InstrumentKind::Spot);

        let mocked = generate_mock_exchange_instruments(&instruments, EXCHANGE);

        let instrument = mocked
            .get(&InstrumentNameExchange::from("spx500_usd"))
            .unwrap();
        assert_eq!(instrument.kind, InstrumentKind::Spot);
    }

    /// A spec in the instrument's own base stays so on the mock exchange's copy.
    #[test]
    fn mock_instruments_keep_a_spec_in_base() {
        let instrument = Instrument::spot(
            EXCHANGE,
            "spx500_usd",
            "spx500_usd",
            Underlying::new(asset("spx500"), asset("usd")),
            Some(InstrumentSpec::new(
                InstrumentSpecPrice::new(dec!(0.01), dec!(0.01)),
                InstrumentSpecQuantity::new(OrderQuantityUnits::Base, dec!(0.1), dec!(0.1)),
                InstrumentSpecNotional::new(dec!(1)),
            )),
        );
        let instruments = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument)
            .build();

        let mocked = generate_mock_exchange_instruments(&instruments, EXCHANGE);

        let spec = mocked
            .get(&InstrumentNameExchange::from("spx500_usd"))
            .and_then(|instrument| instrument.spec.as_ref())
            .unwrap();
        assert_eq!(spec.quantity.unit, OrderQuantityUnits::Base);
    }

    /// The projection's own assertion, reached here by calling it directly. Through
    /// `ExecutionBuilder` this input is rejected earlier — see
    /// `add_mock_rejects_an_unsupported_kind_without_panicking` — so this pins the inner guard
    /// against a future `SUPPORTED_KINDS` that outgrows what the match can project.
    #[test]
    #[should_panic(expected = "MockExchange does not support")]
    fn mock_instruments_panic_on_an_unsupported_kind() {
        let instruments = instruments(future());

        let _ = generate_mock_exchange_instruments(&instruments, EXCHANGE);
    }

    /// Instruments on another venue are filtered out before the kind match, so an unsupported kind
    /// elsewhere in the registry cannot panic a mock that does not serve it.
    #[test]
    fn mock_instruments_exclude_other_exchanges() {
        let instruments = instruments(cfd());

        let mocked = generate_mock_exchange_instruments(&instruments, ExchangeId::BinanceSpot);

        assert!(mocked.is_empty());
    }

    fn future() -> InstrumentKind<Asset> {
        InstrumentKind::Future(FutureContract {
            contract_size: dec!(1),
            settlement_asset: asset("usd"),
            expiry: at("2025-06-27T00:00:00Z"),
        })
    }

    /// The behaviour `SUPPORTED_KINDS` exists to produce: a kind the mock cannot model is a
    /// returnable configuration error, not an abort. Asserting on `add_mock` rather than the
    /// validator is deliberate — it pins the ordering against `init_mock_exchange`, whose
    /// projection still panics on the same input.
    #[test]
    fn add_mock_rejects_an_unsupported_kind_without_panicking() {
        let instruments = instruments(future());

        // `ExecutionBuilder` has no `Debug`, so the success arm cannot be unwrapped via
        // `expect_err`.
        let Err(error) = ExecutionBuilder::new(&instruments).add_mock(
            mock_config(),
            HistoricalClock::new(at("2025-03-24T22:00:00Z")),
        ) else {
            panic!("a Future instrument is not backtestable on MockExchange")
        };

        let RustradeError::ExecutionBuilder(message) = error else {
            panic!("expected an ExecutionBuilder error, got {error:?}")
        };
        assert!(
            message.contains("future"),
            "the error must name the offending kind, got: {message}"
        );
        // Asserted on the tail alone, after the "It supports: " marker. `EXCHANGE` renders as
        // "lse_cfd" and the message leads with it, so a bare `contains("cfd")` over the whole
        // string passes on the venue name even if the client declared no `Cfd` support at all.
        let supported = message
            .split_once("It supports: ")
            .expect("the error must name the supported kinds")
            .1;
        assert!(
            supported.contains("spot") && supported.contains("cfd"),
            "the error must name the kinds that would work, got: {message}"
        );
    }

    /// Only the *execution* venue's instruments are the client's concern. An instrument executed
    /// elsewhere but priced here must not be judged against this client's capabilities — otherwise
    /// adding a data venue could break an execution setup that trades nothing on it.
    #[test]
    fn validation_ignores_instruments_executed_on_another_exchange() {
        // The instrument is priced on `DATA_VENUE` and executed on `EXCHANGE`, so the two
        // predicates disagree: filtering on `data_exchange()` instead of `exchange` would reject
        // this build. A fixture with no `DataVenue` cannot tell them apart, since its
        // `data_exchange()` IS its execution venue.
        let instruments = instruments_priced_on_another_venue(future());

        validate_supported_instrument_kinds(
            &instruments,
            DATA_VENUE,
            &[InstrumentKindDiscriminant::Spot],
        )
        .expect("the Future is executed on EXCHANGE, not on the venue being validated");

        // The other half of the same rule: at its execution venue it very much is this client's
        // concern, so the filter must not be inert.
        validate_supported_instrument_kinds(
            &instruments,
            EXCHANGE,
            &[InstrumentKindDiscriminant::Spot],
        )
        .expect_err("the Future is executed on EXCHANGE, so it must be judged there");
    }

    /// Each distinct offending kind is reported once, in a deterministic order, rather than once
    /// per instrument.
    #[test]
    fn validation_reports_each_unsupported_kind_once() {
        let instruments = IndexedInstrumentsBuilder::default()
            .add_instrument(Instrument::new(
                EXCHANGE,
                "a",
                "a",
                Underlying::new(asset("spx500"), asset("usd")),
                InstrumentQuoteAsset::UnderlyingQuote,
                future(),
                None,
            ))
            .add_instrument(Instrument::new(
                EXCHANGE,
                "b",
                "b",
                Underlying::new(asset("ftse100"), asset("usd")),
                InstrumentQuoteAsset::UnderlyingQuote,
                future(),
                None,
            ))
            .build();

        let error = validate_supported_instrument_kinds(
            &instruments,
            EXCHANGE,
            &[InstrumentKindDiscriminant::Spot],
        )
        .expect_err("both instruments are Futures on a spot-only client");

        let RustradeError::ExecutionBuilder(message) = error else {
            panic!("expected an ExecutionBuilder error, got {error:?}")
        };
        assert_eq!(
            message.matches("future").count(),
            1,
            "the offending kind must be deduplicated, got: {message}"
        );
    }

    /// A client's config check sees the instruments it executes, with their kinds, and not one
    /// that is merely priced on its venue.
    #[test]
    fn client_config_validation_sees_the_instruments_executed_on_its_exchange() {
        let instruments = instruments_priced_on_another_venue(future());

        let mut seen = Vec::new();
        validate_client_config(&instruments, EXCHANGE, |instruments| {
            seen.extend(
                instruments
                    .iter()
                    .map(|instrument| (instrument.name_exchange.clone(), instrument.kind)),
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            [(
                InstrumentNameExchange::new("spx500_usd"),
                InstrumentKindDiscriminant::Future
            )]
        );

        validate_client_config(&instruments, DATA_VENUE, |instruments| {
            assert!(instruments.is_empty(), "{instruments:?}");
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn a_rejected_client_config_fails_the_build_naming_the_exchange() {
        let error = validate_client_config(&instruments(InstrumentKind::Spot), EXCHANGE, |_| {
            Err("contract \"X\" is wrong".to_owned())
        })
        .unwrap_err();

        let RustradeError::ExecutionBuilder(message) = error else {
            panic!("expected an ExecutionBuilder error, got {error:?}")
        };
        assert!(message.contains(EXCHANGE.as_str()), "{message}");
        assert!(message.contains("contract \"X\" is wrong"), "{message}");
    }

    /// A failed `ExecutionManager` build aborts the mock exchanges spawned before it, rather than
    /// leaving them running detached.
    #[tokio::test]
    async fn init_aborts_spawned_mock_exchanges_when_an_execution_build_fails() {
        /// Sets its flag when dropped, which an aborted task does to the future it was running.
        struct SetOnDrop(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let guard = SetOnDrop(Arc::clone(&dropped));
        let mock_exchange: RunFuture = Box::pin(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        let failing_init: ExecutionInitFuture =
            Box::pin(async { Err(ExecutionError::Config("fixture".to_owned())) });

        let result = ExecutionBuildFutures {
            mock_exchange_run_futures: vec![mock_exchange],
            execution_init_futures: vec![failing_init],
        }
        .init()
        .await;
        assert!(matches!(
            result,
            Err(RustradeError::Execution(ExecutionError::Config(_)))
        ));

        // An abort takes effect when the runtime next reaches the task, so let it run.
        for _ in 0..100 {
            if dropped.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("the mock exchange task was left running after the build failed");
    }

    #[test]
    fn a_mock_venue_reads_missed_fills_on_the_engine_clock() {
        let seed = Timestamp::from_second(1_600_000_000).unwrap();
        let options = mock_account_stream_options(HistoricalClock::new(seed));
        assert_eq!(options.clock.now(), seed);
        assert_eq!(
            options.fill_recovery,
            AccountStreamOptions::default().fill_recovery
        );
        assert_eq!(options.reconnect, AccountStreamOptions::default().reconnect);
    }

    /// The message of the [`RustradeError::ExecutionBuilder`] `result` must be.
    fn builder_error(result: Result<ExecutionBuilder<'_>, RustradeError>) -> String {
        match result {
            Err(RustradeError::ExecutionBuilder(message)) => message,
            Err(error) => panic!("expected an ExecutionBuilder error, got {error:?}"),
            Ok(_) => panic!("expected the paper venue to be refused"),
        }
    }

    fn paper_feed() -> PaperMarketFeed {
        PaperMarketFeed::tap(futures::stream::empty::<
            rustrade_data::streams::consumer::MarketStreamEvent<
                InstrumentIndex,
                rustrade_data::event::DataKind,
            >,
        >())
        .1
    }

    /// A paper venue cannot deliver a bar's fills ahead of the bar, as a backtest does, so it
    /// refuses the timing rather than behaving unlike its backtest.
    #[test]
    fn add_paper_refuses_next_bar_market_orders() {
        let instruments = instruments(InstrumentKind::Spot);
        let config = mock_config().with_market_order_timing(MarketOrderTiming::NextBar(
            rustrade_execution::fill::NextBarPrice::Open,
        ));

        let message = builder_error(ExecutionBuilder::new(&instruments).add_paper(
            config,
            PaperOptions::default(),
            HistoricalClock::new(at("2025-03-24T22:00:00Z")),
            &paper_feed(),
        ));
        assert!(message.contains("NextBar"), "{message}");
    }

    /// A latency leg longer than a `MockExchange` drives is a returned error from both builders,
    /// not a panic from the driver's constructor; a leg of exactly the limit is accepted.
    #[test]
    fn add_mock_and_add_paper_refuse_a_latency_leg_longer_than_the_driver_takes() {
        use rustrade_execution::client::mock::VenueLatency;
        let instruments = instruments(InstrumentKind::Spot);
        let limit = MockExchange::MAX_LATENCY_LEG;
        let too_long = |latency| {
            let mut config = mock_config();
            config.latency = latency;
            config
        };

        for latency in [
            VenueLatency::new(limit + Duration::from_nanos(1), Duration::ZERO),
            VenueLatency::new(Duration::ZERO, limit + Duration::from_nanos(1)),
        ] {
            let message = builder_error(ExecutionBuilder::new(&instruments).add_mock(
                too_long(latency),
                HistoricalClock::new(at("2025-03-24T22:00:00Z")),
            ));
            assert!(message.contains("latency leg"), "{message}");

            let message = builder_error(ExecutionBuilder::new(&instruments).add_paper(
                too_long(latency),
                PaperOptions::default(),
                HistoricalClock::new(at("2025-03-24T22:00:00Z")),
                &paper_feed(),
            ));
            assert!(message.contains("latency leg"), "{message}");
        }

        assert!(
            ExecutionBuilder::new(&instruments)
                .add_mock(
                    too_long(VenueLatency::new(limit, limit)),
                    HistoricalClock::new(at("2025-03-24T22:00:00Z")),
                )
                .is_ok(),
            "a leg of exactly the limit is accepted"
        );
    }

    #[test]
    fn add_paper_refuses_an_account_stream_with_no_capacity() {
        let instruments = instruments(InstrumentKind::Spot);

        let message = builder_error(ExecutionBuilder::new(&instruments).add_paper(
            mock_config(),
            PaperOptions::default().with_account_stream_capacity(0),
            HistoricalClock::new(at("2025-03-24T22:00:00Z")),
            &paper_feed(),
        ));
        assert!(message.contains("account_stream_capacity"), "{message}");
    }

    /// What traded before the venue starts fills its market impact window. The bar still under way
    /// then, whose end is ahead of the clock, is refused.
    #[test]
    fn add_paper_takes_market_history_up_to_its_clock() {
        use crate::execution::sim::{MarketHistory, SimVenueOptions};
        use rustrade_data::{
            event::{DataKind, MarketEvent},
            subscription::candle::Candle,
        };

        let instruments = instruments(InstrumentKind::Spot);
        let start = at("2025-03-24T22:00:00Z");
        let config = mock_config().with_market_impact(
            rustrade_execution::impact::MarketImpactConfig::new(dec!(0.1)).unwrap(),
        );
        let added = |ended: Timestamp| {
            let candle = Candle::new(ended, dec!(1), dec!(1), dec!(1), dec!(1))
                .with_volume(Some(dec!(1)))
                .with_period(Some(Duration::from_secs(60)));
            let history = MarketHistory::new([MarketEvent {
                time_exchange: ended,
                time_received: ended,
                exchange: EXCHANGE,
                instrument: instruments.instruments()[0].key,
                kind: DataKind::Candle(candle),
            }]);
            ExecutionBuilder::new(&instruments).add_paper(
                config.clone(),
                PaperOptions::default()
                    .with_venue(SimVenueOptions::default().with_market_history(history)),
                HistoricalClock::new(start),
                &paper_feed(),
            )
        };
        assert!(added(start).is_ok());
        let message = builder_error(added(start + SignedDuration::from_secs(1)));
        assert!(message.contains("into the session"), "{message}");
    }

    /// The venue is built as the backtest builds it, refusals included.
    #[test]
    fn add_paper_refuses_margin_interest_on_a_cash_account() {
        let instruments = instruments(InstrumentKind::Spot);
        let interest = rustrade_execution::PeriodicMarginInterest::new(
            SignedDuration::from_hours(1),
            rustrade_execution::holding_cost::DayCount::Act365,
        );
        let options = PaperOptions::default().with_venue(
            crate::execution::sim::SimVenueOptions::default()
                .with_margin_interest(Arc::new(interest)),
        );

        let message = builder_error(ExecutionBuilder::new(&instruments).add_paper(
            mock_config(),
            options,
            HistoricalClock::new(at("2025-03-24T22:00:00Z")),
            &paper_feed(),
        ));
        assert!(message.contains("spot_margin"), "{message}");
    }

    /// A paper venue observes only its own exchange's instruments, by their names there, and
    /// hears of every update it missed.
    #[tokio::test]
    async fn a_paper_venue_observes_its_own_instruments_by_name_and_hears_of_a_lag() {
        use rustrade_data::{
            event::{DataKind, MarketEvent},
            streams::reconnect,
            subscription::trade::PublicTrade,
        };
        use rustrade_execution::market::{MarketObservation, MarketSnapshot, MarketTrade};

        let instrument_on = |exchange, base: &str, quote: &str| {
            let name = format!("{base}_{quote}");
            Instrument::new(
                exchange,
                name.as_str(),
                name.as_str(),
                Underlying::new(asset(base), asset(quote)),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        };
        let instruments = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument_on(ExchangeId::BinanceSpot, "btc", "usdt"))
            .add_instrument(instrument_on(EXCHANGE, "spx500", "usd"))
            .build();
        let index_on = |exchange| {
            instruments
                .instruments()
                .iter()
                .find(|instrument| instrument.value.exchange.value == exchange)
                .unwrap()
                .key
        };
        let (ours, other) = (index_on(EXCHANGE), index_on(ExchangeId::BinanceSpot));

        let trade = |seconds: i64, instrument, price| {
            let time = at("2025-03-24T22:00:00Z") + SignedDuration::from_secs(seconds);
            reconnect::Event::Item(MarketEvent {
                time_exchange: time,
                time_received: time,
                exchange: ExchangeId::Simulated,
                instrument,
                kind: DataKind::Trade(PublicTrade {
                    id: seconds.to_string().into(),
                    price,
                    amount: dec!(1),
                    side: None,
                }),
            })
        };
        let (tap, feed) = PaperMarketFeed::tap_with_capacity(
            futures::stream::iter([
                trade(1, ours, dec!(1)),
                trade(2, ours, dec!(2)),
                trade(3, other, dec!(3)),
                trade(4, ours, dec!(4)),
            ]),
            2,
        );
        let listed = generate_execution_instrument_map(&instruments, EXCHANGE).unwrap();
        let market = paper_market(Arc::new(listed), &feed, BookedSplits::new(&feed).1);
        assert_eq!(
            tap.count().await,
            4,
            "the tap yields every event it is given"
        );
        // With the tap and the handle gone, the venue's feed ends once it has read what is left.
        drop(feed);

        assert_eq!(
            market.collect::<Vec<_>>().await,
            vec![
                MarketFeedEvent::Lagged { missed: 3 },
                MarketFeedEvent::Observation {
                    instrument: InstrumentNameExchange::from("spx500_usd"),
                    observation: MarketObservation::new(MarketSnapshot {
                        best_bid: None,
                        best_ask: None,
                        last_price: Some(dec!(4)),
                    })
                    .with_trade(Some(MarketTrade::new(dec!(4)).with_size(Some(dec!(1)))))
                    .with_as_of(Some(at("2025-03-24T22:00:04Z"))),
                },
                MarketFeedEvent::Stale {
                    instruments: vec![InstrumentNameExchange::from("spx500_usd")],
                },
            ],
            "the three oldest are reported missed, the other exchange's update is skipped, and \
             the end of the stream marks only this venue's instruments stale"
        );
    }

    /// A reconnection marks stale the venue's instruments whose market data comes from the
    /// exchange it names, wherever they trade, and nothing for an exchange none of them is priced
    /// from. The end of the stream marks all of them.
    #[tokio::test]
    async fn a_paper_venue_hears_which_of_its_instruments_a_reconnection_stopped() {
        use rustrade_data::{
            event::DataKind,
            streams::{consumer::MarketStreamEvent, reconnect},
        };
        use rustrade_instrument::instrument::data_venue::DataVenue;

        let instrument_on = |exchange, base: &str, quote: &str| {
            let name = format!("{base}_{quote}");
            Instrument::new(
                exchange,
                name.as_str(),
                name.as_str(),
                Underlying::new(asset(base), asset(quote)),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        };
        let instruments = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument_on(EXCHANGE, "spx500", "usd"))
            .add_instrument(
                instrument_on(EXCHANGE, "btc", "usd")
                    .with_data_venue(DataVenue::new(ExchangeId::BinanceSpot, None)),
            )
            .add_instrument(instrument_on(ExchangeId::BinanceSpot, "eth", "usdt"))
            .build();

        let events: [MarketStreamEvent<InstrumentIndex, DataKind>; 3] = [
            reconnect::Event::Reconnecting(ExchangeId::BinanceSpot),
            reconnect::Event::Reconnecting(ExchangeId::Kraken),
            reconnect::Event::Reconnecting(EXCHANGE),
        ];
        let (tap, feed) = PaperMarketFeed::tap(futures::stream::iter(events));
        let listed = generate_execution_instrument_map(&instruments, EXCHANGE).unwrap();
        let market = paper_market(Arc::new(listed), &feed, BookedSplits::new(&feed).1);
        assert_eq!(
            tap.count().await,
            3,
            "the tap yields every event it is given"
        );
        drop(feed);

        // Which instruments, not in what order: the end of the stream lists them unordered.
        let names = |event: MarketFeedEvent| match event {
            MarketFeedEvent::Stale { instruments } => {
                let mut names = instruments
                    .iter()
                    .map(|name| name.name().to_string())
                    .collect::<Vec<_>>();
                names.sort();
                names
            }
            other => panic!("expected a stale mark, got {other:?}"),
        };
        assert_eq!(
            market.map(names).collect::<Vec<_>>().await,
            vec![
                vec!["btc_usd"],
                vec!["spx500_usd"],
                vec!["btc_usd", "spx500_usd"],
            ],
            "BinanceSpot prices btc_usd, which this venue trades, Kraken prices none of them, and \
             the end of the stream stops both"
        );
    }
}
