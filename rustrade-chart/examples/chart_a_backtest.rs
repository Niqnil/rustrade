// Example code: panics are acceptable for demonstration.
#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Runs a [`backtest`] of a strategy over made-up prices, and writes its chart to an HTML file:
//!
//! ```text
//! cargo run -p rustrade-chart --example chart_a_backtest -- backtest.html
//! ```
//!
//! Two steps turn a backtest into a chart: `BacktestArgsConstant::with_recording` keeps what the
//! run did, and `Chart::new` draws it, on the candles you give it.

mod made_up;

use made_up::State;
use rust_decimal::Decimal;
use rustrade::{
    backtest::{
        BacktestArgsConstant, BacktestArgsDynamic, backtest,
        market_data::{BacktestMarketData, MarketDataInMemory},
    },
    engine::{
        Engine,
        clock::HistoricalClock,
        execution_tx::MultiExchangeTxMap,
        state::{
            builder::EngineStateBuilder,
            global::DefaultGlobalData,
            instrument::{
                data::{DefaultInstrumentMarketData, InstrumentDataState},
                filter::InstrumentFilter,
            },
            order::manager::OrderManager,
            trading::TradingState,
        },
    },
    recording::RecordingOptions,
    risk::DefaultRiskManager,
    statistic::time::Daily,
    strategy::{
        algo::AlgoStrategy, cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::ClosePositionsStrategy, on_disconnect::OnDisconnectStrategy,
        on_trading_disabled::OnTradingDisabled,
    },
    system::config::ExecutionConfig,
};
use rustrade_chart::{Chart, Indicator, Panel};
use rustrade_execution::{
    balance::{AssetBalance, Balance},
    cash_flow::CashFlow,
    order::request::{OrderRequestCancel, OrderRequestOpen},
};
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::InstrumentIndex,
};
use std::sync::Arc;

const AAA: InstrumentIndex = InstrumentIndex(0);
/// Buys at or below the first, and sells at or above the second.
const CHEAP: Decimal = Decimal::from_parts(99, 0, 0, false, 0);
const DEAR: Decimal = Decimal::from_parts(101, 0, 0, false, 0);

#[tokio::main]
async fn main() {
    let path = std::env::args().nth(1);
    let path = path.unwrap_or_else(|| "backtest.html".to_owned());

    let instruments = made_up::instruments(&["aaa"]);
    let candles = made_up::candles(3_000, 7, 100);
    let events = candles.iter().map(|candle| made_up::closed(AAA, *candle));
    let market_data = MarketDataInMemory::new(Arc::new(events.collect()));
    let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(market_data.time_first_event().await.unwrap())
    .trading_state(TradingState::Enabled)
    .build();
    let dollars = AssetBalance {
        asset: AssetNameExchange::new("usd"),
        balance: Balance::new(Decimal::from(100_000), Decimal::from(100_000)),
        time_exchange: candles[0].close_time,
    };
    let constant = BacktestArgsConstant::new(
        instruments,
        vec![ExecutionConfig::Mock(made_up::venue(vec![dollars]))],
        market_data,
        Daily,
        state,
    )
    .with_recording(RecordingOptions::default());
    let dynamic = BacktestArgsDynamic {
        id: "chart-a-backtest".into(),
        risk_free_return: Decimal::ZERO,
        strategy: BuyCheapSellDear,
        risk: DefaultRiskManager::default(),
    };
    let summary = backtest(Arc::new(constant), dynamic).await.unwrap().summary;
    let recording = summary.recording.expect("the run was recorded");

    let level = |name, price| {
        let line = candles.iter().map(|candle| (candle.close_time, price));
        Indicator::new(name, Panel::Price, line).with_colour("#69707d")
    };
    let (cheap, dear) = (level("Cheap", 99.0), level("Dear", 101.0));
    let html = Chart::new(&recording)
        .with_title("Buy cheap, sell dear, made-up prices")
        .with_candles(AAA, candles)
        .with_indicator(AAA, cheap)
        .with_indicator(AAA, dear)
        .to_html()
        .unwrap();
    std::fs::write(&path, html).unwrap();
    println!("Wrote {path}: {} fills", recording.fills.len());
}

/// Holds 100 from when the price is [`CHEAP`] until it is [`DEAR`].
struct BuyCheapSellDear;

impl AlgoStrategy for BuyCheapSellDear {
    type State = State;

    fn generate_algo_orders(
        &self,
        state: &State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let state = state.instruments.instrument_index(&AAA);
        // Nothing while an order is on its way, or it would be sent again.
        let waiting = state.orders.orders().next().is_some();
        let price = state.data.price().filter(|_| !waiting);
        let held = !state.position.quantity_net().is_zero();
        let order = price.and_then(|price| {
            let side = match held {
                false if price <= CHEAP => Side::Buy,
                true if price >= DEAR => Side::Sell,
                _ => return None,
            };
            let id = state.data.candle.map(|candle| candle.close_time)?;
            Some(made_up::market_order(AAA, side, id.to_string()))
        });
        (std::iter::empty(), order)
    }
}

// What follows is what every strategy states, and this one has no use for.

impl ClosePositionsStrategy for BuyCheapSellDear {
    type State = State;

    fn close_positions_requests<'a>(
        &'a self,
        _: &'a State,
        _: &'a InstrumentFilter,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>> + 'a,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        (std::iter::empty(), std::iter::empty())
    }
}

impl CashFlowAttributionStrategy for BuyCheapSellDear {
    type State = State;

    fn attribute_cash_flow(
        &mut self,
        _: &State,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        None
    }
}

type BacktestEngine =
    Engine<HistoricalClock, State, MultiExchangeTxMap, BuyCheapSellDear, DefaultRiskManager<State>>;

impl OnDisconnectStrategy<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for BuyCheapSellDear
{
    type OnDisconnect = ();

    fn on_disconnect(_: &mut BacktestEngine, _: ExchangeId) {}
}

impl OnTradingDisabled<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for BuyCheapSellDear
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(_: &mut BacktestEngine) {}
}
