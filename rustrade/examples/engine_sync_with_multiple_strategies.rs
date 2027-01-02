#![allow(clippy::unwrap_used, clippy::expect_used)] // Example code: panics acceptable for demonstration

use futures::StreamExt;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent,
    engine::{
        Engine, Processor,
        clock::LiveClock,
        state::{
            EngineState,
            global::DefaultGlobalData,
            instrument::{
                data::{DefaultInstrumentMarketData, InstrumentDataState},
                filter::InstrumentFilter,
            },
            order::in_flight_recorder::InFlightRequestRecorder,
            position::{PnlUnrealisedUpdate, PositionId, PositionManager, TradeOutcome},
            trading::TradingState,
        },
    },
    logging::init_logging,
    risk::DefaultRiskManager,
    statistic::{summary::instrument::TearSheetGenerator, time::Daily},
    strategy::{
        algo::AlgoStrategy,
        cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::{ClosePositionsStrategy, build_ioc_market_order_to_close_position},
        on_disconnect::{Disconnect, OnDisconnectStrategy},
        on_trading_disabled::OnTradingDisabled,
    },
    system::{
        builder::{AuditMode, EngineFeedMode, SystemArgs, SystemBuilder},
        config::SystemConfig,
    },
};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::builder::dynamic::indexed::init_indexed_multi_exchange_market_stream,
    subscription::SubKind,
};
use rustrade_execution::{
    AccountEvent, AccountEventKind,
    cash_flow::CashFlow,
    order::{
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestAmend, OrderRequestCancel, OrderRequestOpen},
    },
    trade::Trade,
};
use rustrade_instrument::{
    asset::AssetIndex,
    corporate_action::{SplitRatio, SplitRoundingPolicy},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::InstrumentIndex,
};
use rustrade_integration::Terminal;
use smol_str::SmolStr;
use std::{fs::File, io::BufReader, time::Duration};
use tracing::{debug, warn};

const FILE_PATH_SYSTEM_CONFIG: &str = "rustrade/examples/config/system_config.json";
const RISK_FREE_RETURN: Decimal = dec!(0.05);

#[derive(Debug, Default)]
struct MultiStrategy {
    strategy_a: StrategyA,
    strategy_b: StrategyB,
}

#[derive(Debug, Clone, Default)]
struct MultiStrategyCustomInstrumentData {
    market_data: DefaultInstrumentMarketData,
    strategy_a: StrategyCustomInstrumentData,
    strategy_b: StrategyCustomInstrumentData,
}

impl MultiStrategyCustomInstrumentData {
    pub fn init(time_engine_start: Timestamp) -> Self {
        Self {
            market_data: DefaultInstrumentMarketData::default(),
            strategy_a: StrategyCustomInstrumentData::init(time_engine_start),
            strategy_b: StrategyCustomInstrumentData::init(time_engine_start),
        }
    }
}

#[derive(Debug, Clone)]
struct StrategyCustomInstrumentData {
    tear: TearSheetGenerator,
    position: PositionManager,
}

impl StrategyCustomInstrumentData {
    pub fn init(time_engine_start: Timestamp) -> Self {
        Self {
            tear: TearSheetGenerator::init(time_engine_start),
            position: PositionManager::default(),
        }
    }

    /// Apply a stock split to this strategy's position, closing one it rounds down to nothing.
    fn apply_split(
        &mut self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        price: Option<Decimal>,
        effective_time: Timestamp,
    ) {
        let positions = &mut self.position.positions;
        let Some(position) = positions.get_mut(&PositionId::NETTING) else {
            return;
        };
        if let Err(error) = position.apply_split(ratio, policy, price) {
            warn!(?error, "split not applied to a strategy's position");
            return;
        }
        if position.quantity_abs.is_zero()
            && let Some(position) = positions.swap_remove(&PositionId::NETTING)
        {
            let mut exited = position.into_exited(None);
            exited.time_exit = exited.time_exit.max(effective_time);
            self.tear.update_from_position(&exited);
        }
    }

    /// Take back what a split changed, from this strategy as it was `before`, now that the split is
    /// undone. Nothing has traded since, or the engine would have refused, so it is all put back.
    fn undo_split(&mut self, before: Self, price: Option<Decimal>) {
        *self = before;
        if let Some(price) = price {
            for position in self.position.positions.values_mut() {
                if position.update_pnl_unrealised(price) == PnlUnrealisedUpdate::Overflowed {
                    warn!(%price, "unrealised PnL overflowed at the price an undone split left");
                }
            }
        }
    }

    /// Apply a fill to this strategy's positions, and fold what it did into its tear sheet.
    fn apply_trade(&mut self, trade: &Trade<AssetIndex, InstrumentIndex>, contract_size: Decimal) {
        match self.position.update_from_trade(trade, contract_size) {
            TradeOutcome::Applied { exited } => {
                if let Some(closed) = exited {
                    self.tear.update_from_position(&closed);
                }
            }
            // A fill that moved nothing opened no position, so no position carries its fee. Book
            // its quote equivalent here, as the engine's own tear sheet does.
            TradeOutcome::Unapplied { fees } => self
                .tear
                .record_fee_unattributed(fees.fees_quote.unwrap_or_default(), trade.time_exchange),
            // `TradeOutcome` is non-exhaustive: an outcome added later lands here until handled.
            outcome => debug!(?outcome, "trade outcome this example does not handle"),
        }
    }
}

impl AlgoStrategy for MultiStrategy {
    type State = EngineState<DefaultGlobalData, MultiStrategyCustomInstrumentData>;

    fn generate_algo_orders(
        &self,
        state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let (cancels_a, opens_a) = self.strategy_a.generate_algo_orders(state);
        let (cancels_b, opens_b) = self.strategy_b.generate_algo_orders(state);

        let cancels_all = cancels_a.into_iter().chain(cancels_b);
        let opens_all = opens_a.into_iter().chain(opens_b);

        (cancels_all, opens_all)
    }
}

impl ClosePositionsStrategy for MultiStrategy {
    type State = EngineState<DefaultGlobalData, MultiStrategyCustomInstrumentData>;

    fn close_positions_requests<'a>(
        &'a self,
        state: &'a Self::State,
        filter: &'a InstrumentFilter,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel> + 'a,
        impl IntoIterator<Item = OrderRequestOpen> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        // Generate a MARKET order for each Strategy's open Position
        let open_requests = state
            .instruments
            .instruments(filter)
            .flat_map(move |state| {
                // Only generate orders if we have a market price (sanity check for the instrument).
                if state.data.price().is_none() {
                    return itertools::Either::Left(std::iter::empty());
                }

                // Generate a MARKET order to close StrategyA position
                let close_position_a_request = state
                    .data
                    .strategy_a
                    .position
                    .positions
                    .get(&PositionId::NETTING)
                    .and_then(|position_a| {
                        build_ioc_market_order_to_close_position(
                            state.instrument.exchange,
                            position_a,
                            state.instrument.quantity_step(),
                            StrategyA::ID,
                            ClientOrderId::random,
                        )
                    });

                // Generate a MARKET order to close StrategyB position
                let close_position_b_request = state
                    .data
                    .strategy_b
                    .position
                    .positions
                    .get(&PositionId::NETTING)
                    .and_then(|position_b| {
                        build_ioc_market_order_to_close_position(
                            state.instrument.exchange,
                            position_b,
                            state.instrument.quantity_step(),
                            StrategyB::ID,
                            ClientOrderId::random,
                        )
                    });

                itertools::Either::Right(
                    close_position_a_request
                        .into_iter()
                        .chain(close_position_b_request),
                )
            });

        (std::iter::empty(), open_requests)
    }
}

impl CashFlowAttributionStrategy for MultiStrategy {
    type State = EngineState<DefaultGlobalData, MultiStrategyCustomInstrumentData>;

    fn attribute_cash_flow(
        &mut self,
        _: &Self::State,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        None
    }
}

impl<Clock, State, ExecutionTxs, Risk> OnDisconnectStrategy<Clock, State, ExecutionTxs, Risk>
    for MultiStrategy
{
    type OnDisconnect = ();

    fn on_disconnect(
        _: &mut Engine<Clock, State, ExecutionTxs, Self, Risk>,
        _: ExchangeId,
        _: Disconnect,
    ) -> Self::OnDisconnect {
    }
}

impl<Clock, State, ExecutionTxs, Risk> OnTradingDisabled<Clock, State, ExecutionTxs, Risk>
    for MultiStrategy
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(
        _: &mut Engine<Clock, State, ExecutionTxs, Self, Risk>,
    ) -> Self::OnTradingDisabled {
    }
}

#[derive(Debug, Default)]
struct StrategyA;

impl StrategyA {
    const ID: StrategyId = StrategyId(SmolStr::new_static("strategy_a"));
}

impl AlgoStrategy for StrategyA {
    type State = EngineState<DefaultGlobalData, MultiStrategyCustomInstrumentData>;

    fn generate_algo_orders(
        &self,
        _: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        (std::iter::empty(), std::iter::empty())
    }
}

#[derive(Debug, Default)]
struct StrategyB;

impl StrategyB {
    const ID: StrategyId = StrategyId(SmolStr::new_static("strategy_b"));
}

impl AlgoStrategy for StrategyB {
    type State = EngineState<DefaultGlobalData, MultiStrategyCustomInstrumentData>;

    fn generate_algo_orders(
        &self,
        _: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        (std::iter::empty(), std::iter::empty())
    }
}

impl InstrumentDataState for MultiStrategyCustomInstrumentData {
    type MarketEventKind = DataKind;

    fn price(&self) -> Option<Decimal> {
        self.market_data.price()
    }

    /// Restates the market data, then each strategy's own position at the restated price, as the
    /// engine does with the account's. Under `SplitRoundingPolicy::Floor` each position is rounded
    /// by itself, so the strategies' shares can then add up to something other than the account's.
    fn apply_split(
        &mut self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) {
        self.market_data.apply_split(ratio, policy, effective_time);
        let price = self.market_data.price();
        for strategy in [&mut self.strategy_a, &mut self.strategy_b] {
            strategy.apply_split(ratio, policy, price, effective_time);
        }
    }

    fn undo_split(&mut self, before: Option<Self>, ratio: SplitRatio, effective_time: Timestamp) {
        let Some(before) = before else {
            // This example never restores an engine from a checkpoint. A state that does would
            // scale the positions it was restored with back by `ratio` here.
            warn!("no state from before the split: the strategies' positions stay as they are");
            return self.market_data.undo_split(None, ratio, effective_time);
        };
        self.market_data
            .undo_split(Some(before.market_data), ratio, effective_time);
        let price = self.market_data.price();
        self.strategy_a.undo_split(before.strategy_a, price);
        self.strategy_b.undo_split(before.strategy_b, price);
    }
}

impl<InstrumentKey> Processor<&MarketEvent<InstrumentKey, DataKind>>
    for MultiStrategyCustomInstrumentData
{
    type Audit = ();

    fn process(&mut self, event: &MarketEvent<InstrumentKey, DataKind>) -> Self::Audit {
        self.market_data.process(event)
    }
}

impl Processor<&AccountEvent> for MultiStrategyCustomInstrumentData {
    type Audit = ();

    fn process(&mut self, event: &AccountEvent) -> Self::Audit {
        let AccountEventKind::Trade(trade) = &event.kind else {
            return;
        };

        // For spot instruments, contract_size is always 1
        let contract_size = rust_decimal::Decimal::ONE;

        if trade.strategy == StrategyA::ID {
            self.strategy_a.apply_trade(trade, contract_size);
        }

        if trade.strategy == StrategyB::ID {
            self.strategy_b.apply_trade(trade, contract_size);
        }
    }
}

impl InFlightRequestRecorder for MultiStrategyCustomInstrumentData {
    fn record_in_flight_cancel(
        &mut self,
        _: &OrderRequestCancel<ExchangeIndex, InstrumentIndex>,
        _: Timestamp,
    ) {
    }

    fn record_in_flight_open(
        &mut self,
        _: &OrderRequestOpen<ExchangeIndex, InstrumentIndex>,
        _: Timestamp,
    ) {
    }

    fn record_in_flight_amend(
        &mut self,
        _: &OrderRequestAmend<ExchangeIndex, InstrumentIndex>,
        _: Timestamp,
    ) {
    }
}

impl Default for StrategyCustomInstrumentData {
    fn default() -> Self {
        Self {
            tear: TearSheetGenerator::init(Timestamp::MIN),
            position: Default::default(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialise Tracing
    init_logging();

    // Load SystemConfig
    let SystemConfig {
        instruments,
        executions,
    } = load_config()?;

    // Construct IndexedInstruments
    let instruments = IndexedInstruments::new(instruments);

    // Initialise MarketData Stream
    let market_stream = init_indexed_multi_exchange_market_stream(
        &instruments,
        &[SubKind::PublicTrades, SubKind::OrderBooksL1],
    )
    .await?;

    // Construct System Args
    let args = SystemArgs::new(
        &instruments,
        executions,
        LiveClock,
        MultiStrategy::default(),
        DefaultRiskManager::default(),
        market_stream,
        DefaultGlobalData,
        |_| MultiStrategyCustomInstrumentData::init(Timestamp::now()),
    );

    // Build & run System:
    // See SystemBuilder for all configuration options
    let mut system = SystemBuilder::new(args)
        // Engine feed in Sync mode (Iterator input)
        .engine_feed_mode(EngineFeedMode::Iterator)
        // Audit feed is enabled (Engine sends audits)
        .audit_mode(AuditMode::Enabled)
        // Engine starts with TradingState::Disabled
        .trading_state(TradingState::Disabled)
        // Build System, but don't start spawning tasks yet
        .build::<EngineEvent, _>()?
        // Init System, spawning component tasks on the current runtime
        .init_with_runtime(tokio::runtime::Handle::current())
        .await?;

    // Take ownership of the Engine audit snapshot with updates
    let audit = system.audit.take().unwrap();

    // Run dummy asynchronous AuditStream consumer
    // Note: you probably want to use this Stream to replicate EngineState, or persist events, etc.
    //  --> eg/ see examples/engine_sync_with_audit_replica_engine_state
    let audit_task = tokio::spawn(async move {
        let mut audit_stream = audit.updates.into_stream();
        while let Some(audit) = audit_stream.next().await {
            debug!(?audit, "AuditStream consumed AuditTick");
            if audit.event.is_terminal() {
                break;
            }
        }
        audit_stream
    });

    // Enable trading
    system.trading_state(TradingState::Enabled);

    // Let the example run for 5 seconds...
    tokio::time::sleep(Duration::from_secs(5)).await;

    // Before shutting down, CancelOrders and then ClosePositions
    system.cancel_orders(InstrumentFilter::None);
    system.close_positions(InstrumentFilter::None);

    // Shutdown
    let (engine, _shutdown_audit) = system.shutdown().await?;
    let _audit_stream = audit_task.await?;

    // Generate TradingSummary<Daily>
    let trading_summary = engine
        .trading_summary_generator(RISK_FREE_RETURN)
        .generate(Daily);

    // Print TradingSummary<Daily> to terminal (could save in a file, send somewhere, etc.)
    trading_summary.print_summary();

    Ok(())
}

fn load_config() -> Result<SystemConfig, Box<dyn std::error::Error>> {
    let file = File::open(FILE_PATH_SYSTEM_CONFIG)?;
    let reader = BufReader::new(file);
    let config = serde_json::from_reader(reader)?;
    Ok(config)
}
