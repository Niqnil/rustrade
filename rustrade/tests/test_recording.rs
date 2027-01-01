#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

//! What a run records: each instrument's PnL at every instant, open positions included, the totals
//! and drawdowns made from it, and the fills, closes, cash flows and balances beside it.
//!
//! The figures of [`one_round_trip`] are worked out by hand. Elsewhere a recording is checked
//! against what the run reports by another route: the tear sheet, the unrecorded run, and the same
//! data stepped rather than streamed.

use futures::{FutureExt, stream};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent, SplitRoundingPolicy, Timed,
    backtest::{
        BacktestArgsConstant, BacktestArgsDynamic, backtest, market_data::MarketDataInMemory,
        run_backtests, summary::BacktestResult,
    },
    engine::{
        Engine, Processor,
        audit::{EngineAudit, ProcessAudit},
        clock::{EngineClock, HistoricalClock},
        command::Command,
        execution_tx::MultiExchangeTxMap,
        in_flight::InFlightDeadlines,
        run::async_run,
        state::{
            EngineState,
            builder::EngineStateBuilder,
            global::DefaultGlobalData,
            instrument::{
                CashFlowRouted, data::DefaultInstrumentMarketData, filter::InstrumentFilter,
            },
            position::{OmsMode, PositionSeed},
            trading::TradingState,
        },
    },
    execution::{
        AccountStreamEvent,
        sim::{SimEngine, SimExecutionBuild, SimExecutionBuilder, SimRunner, SimStepper},
    },
    recording::{
        BalanceSample, OpeningPosition, PnlRange, PositionSample, RECORDING_FORMAT, Recorder,
        Recording, RecordingEngine, RecordingOptions,
    },
    risk::DefaultRiskManager,
    statistic::time::Daily,
    strategy::{
        algo::AlgoStrategy, cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::ClosePositionsStrategy, on_disconnect::OnDisconnectStrategy,
        on_trading_disabled::OnTradingDisabled,
    },
    system::config::ExecutionConfig,
};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::candle::Candle,
};
use rustrade_execution::{
    AccountEvent, AccountEventKind, AccountSnapshot,
    balance::{AssetBalance, AssetBalanceUpdate, Balance, BalanceUpdate, MarginDetails},
    cash_flow::{CashFlow, CashFlowKind},
    client::mock::{MockExecutionConfig, VenueLatency},
    corporate_action::VenueCorporateAction,
    fee::{FeeModelConfig, PercentageFeeModel},
    margin_debt::{MarginDebtKind, MarginDebtUpdate},
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, PositionId, StrategyId},
        request::{OrderRequestCancel, OrderRequestOpen, RequestOpen},
    },
    trade::{AssetFees, Trade, TradeId},
};
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, name::AssetNameExchange},
    corporate_action::{CorporateActionKind, SplitRatio},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        InstrumentIndex,
        kind::{
            InstrumentKind,
            cfd::CfdContract,
            option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
        },
    },
    test_utils::instrument,
};
use rustrade_integration::collection::{one_or_many::OneOrMany, snapshot::Snapshot};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;
/// Instruments are indexed by name: btc, eth, spx500 (a CFD of 10 a contract), zcall (a call on btc
/// struck at 90) and zeth (eth quoted in btc, where every other is quoted in usdt).
const BTC: usize = 0;
const ETH: usize = 1;
const SPX: usize = 2;
const CALL: usize = 3;
const ETH_BTC: usize = 4;
/// When the call expires.
const EXPIRY: i64 = 5;

type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
type TestEngine =
    SimEngine<DefaultGlobalData, DefaultInstrumentMarketData, Plan, DefaultRiskManager<State>>;

fn at(secs: i64) -> Timestamp {
    Timestamp::from_second(secs).unwrap()
}

fn instruments() -> IndexedInstruments {
    let mut spx = instrument(EXCHANGE, "spx500", "usdt");
    spx.kind = InstrumentKind::Cfd(CfdContract {
        contract_size: dec!(10),
        settlement_asset: spx.underlying.quote.clone(),
    });
    let mut call = instrument(EXCHANGE, "btc", "usdt");
    (call.name_internal, call.name_exchange) = ("zcall".into(), "zcall".into());
    call.kind = InstrumentKind::Option(OptionContract {
        contract_size: dec!(1),
        settlement_asset: call.underlying.quote.clone(),
        kind: OptionKind::Call,
        exercise: OptionExercise::European,
        settlement: OptionSettlement::default(),
        expiry: at(EXPIRY),
        strike: dec!(90),
    });
    let mut eth_btc = instrument(EXCHANGE, "eth", "btc");
    (eth_btc.name_internal, eth_btc.name_exchange) = ("zeth".into(), "zeth".into());
    IndexedInstruments::new([
        instrument(EXCHANGE, "btc", "usdt"),
        instrument(EXCHANGE, "eth", "usdt"),
        spx,
        call,
        eth_btc,
    ])
}

fn usdt() -> AssetIndex {
    instruments().instruments()[BTC].value.underlying.quote
}

/// Opens with 100,000 usdt, and charges 0.1% of each fill.
fn config(latency_ms: u64) -> MockExecutionConfig {
    let balance = AssetBalance {
        asset: AssetNameExchange::new("usdt"),
        balance: Balance::new(dec!(100_000), dec!(100_000)),
        time_exchange: at(0),
    };
    MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![balance],
            instruments: vec![],
        },
        VenueLatency::round_trip(Duration::from_millis(latency_ms)),
    )
    .with_fee_model(FeeModelConfig::Percentage(PercentageFeeModel::new(dec!(
        0.001
    ))))
}

/// One market order, sent on seeing the instrument's bar that closes at `secs`.
#[derive(Debug, Clone, Copy)]
struct Planned {
    secs: i64,
    instrument: usize,
    side: Side,
    quantity: Decimal,
}

/// Sends each planned order once.
#[derive(Debug, Default)]
struct Plan {
    orders: Vec<Planned>,
    sent: Mutex<HashSet<usize>>,
    /// The instrument it attributes every account-level cash flow to.
    flows_to: Option<InstrumentIndex>,
}

impl Plan {
    fn new(orders: &[(i64, usize, Side, Decimal)]) -> Self {
        let orders = orders
            .iter()
            .map(|&(secs, instrument, side, quantity)| Planned {
                secs,
                instrument,
                side,
                quantity,
            })
            .collect();
        Self {
            orders,
            sent: Mutex::default(),
            flows_to: None,
        }
    }
}

impl AlgoStrategy for Plan {
    type State = State;

    fn generate_algo_orders(
        &self,
        state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let mut sent = self.sent.lock().unwrap();
        let mut opens = Vec::new();
        for (index, order) in self.orders.iter().enumerate() {
            let key = InstrumentIndex::new(order.instrument);
            let candle = state.instruments.instrument_index(&key).data.candle;
            let seen = candle.is_some_and(|candle| candle.close_time == at(order.secs));
            if !seen || !sent.insert(index) {
                continue;
            }
            opens.push(OrderRequestOpen {
                key: OrderKey {
                    exchange: ExchangeIndex::new(0),
                    instrument: key,
                    strategy: StrategyId::new("plan"),
                    cid: ClientOrderId::new(format!("order-{index}")),
                },
                state: RequestOpen::new(
                    order.side,
                    None,
                    order.quantity,
                    OrderKind::Market,
                    TimeInForce::ImmediateOrCancel,
                ),
            });
        }
        (std::iter::empty(), opens)
    }
}

impl ClosePositionsStrategy for Plan {
    type State = State;

    fn close_positions_requests<'a>(
        &'a self,
        _: &'a Self::State,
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

impl CashFlowAttributionStrategy for Plan {
    type State = State;

    fn attribute_cash_flow(
        &mut self,
        _: &Self::State,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        self.flows_to
    }
}

impl OnDisconnectStrategy<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for Plan
{
    type OnDisconnect = ();

    fn on_disconnect(_: &mut TestEngine, _: ExchangeId) -> Self::OnDisconnect {}
}

impl OnTradingDisabled<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for Plan
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(_: &mut TestEngine) -> Self::OnTradingDisabled {}
}

/// A one-second bar of `instrument` closing at `secs`, all of it at `price`.
fn market(
    (secs, instrument, price): (i64, usize, Decimal),
) -> MarketStreamEvent<InstrumentIndex, DataKind> {
    MarketStreamEvent::Item(MarketEvent {
        time_exchange: at(secs),
        time_received: at(secs),
        exchange: EXCHANGE,
        instrument: InstrumentIndex::new(instrument),
        kind: DataKind::Candle(
            Candle::new(at(secs), price, price, price, price).with_volume(Some(dec!(1000))),
        ),
    })
}

type Bars = Vec<(i64, usize, Decimal)>;
type Orders = Vec<(i64, usize, Side, Decimal)>;

fn state(seeds: Vec<PositionSeed>) -> State {
    EngineStateBuilder::new(&instruments(), DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(at(0))
    .trading_state(TradingState::Enabled)
    .positions(seeds)
    .build()
}

/// An engine and its venue, both starting at `secs`.
fn venue(
    secs: i64,
    latency_ms: u64,
    orders: &Orders,
    seeds: Vec<PositionSeed>,
) -> (
    TestEngine,
    HistoricalClock,
    rustrade_integration::collection::FnvIndexMap<
        ExchangeIndex,
        rustrade::execution::sim::SimVenue,
    >,
) {
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = SimExecutionBuilder::new(&instruments())
        .add_venue(config(latency_ms))
        .unwrap()
        .build();
    let clock = HistoricalClock::new(at(secs));
    let engine = Engine::new(
        clock.clone(),
        state(seeds),
        execution_tx_map,
        InFlightDeadlines::default(),
        Plan::new(orders),
        DefaultRiskManager::default(),
    );
    (engine, clock, venues)
}

type Result = BacktestResult<Daily, State>;

fn run(
    latency_ms: u64,
    bars: &Bars,
    orders: &Orders,
    recording: Option<RecordingOptions>,
) -> Result {
    let events = bars.iter().copied().map(market).collect::<Vec<_>>();
    let mut args = BacktestArgsConstant::new(
        instruments(),
        vec![ExecutionConfig::Mock(config(latency_ms))],
        MarketDataInMemory::new(Arc::new(events)),
        Daily,
        state(vec![]),
    );
    if let Some(options) = recording {
        args = args.with_recording(options);
    }
    backtest(Arc::new(args), dynamic(orders))
        .now_or_never()
        .expect("data in memory is always ready")
        .unwrap()
}

fn dynamic(orders: &Orders) -> BacktestArgsDynamic<Plan, DefaultRiskManager<State>> {
    BacktestArgsDynamic {
        id: "recorded".into(),
        risk_free_return: Decimal::ZERO,
        strategy: Plan::new(orders),
        risk: DefaultRiskManager::default(),
    }
}

fn record(latency_ms: u64, bars: &Bars, orders: &Orders, options: RecordingOptions) -> Recording {
    let result = run(latency_ms, bars, orders, Some(options));
    result.summary.recording.expect("a recording was asked for")
}

/// Two btc bought at 100 and sold at 105, by way of 110 and 90. The fees are 0.2 and 0.21.
fn one_round_trip() -> (Bars, Orders) {
    let bars = vec![
        (1, BTC, dec!(100)),
        (2, BTC, dec!(110)),
        (3, BTC, dec!(90)),
        (4, BTC, dec!(105)),
    ];
    let orders = vec![(1, BTC, Side::Buy, dec!(2)), (4, BTC, Side::Sell, dec!(2))];
    (bars, orders)
}

/// Long, short and partly closed positions on three instruments, some bars at one instant.
fn several_instruments() -> (Bars, Orders) {
    let bars = vec![
        (1, BTC, dec!(100)),
        (1, SPX, dec!(50)),
        (2, ETH, dec!(20)),
        (2, SPX, dec!(48)),
        (3, BTC, dec!(97)),
        (3, ETH, dec!(23)),
        (4, SPX, dec!(53)),
        (6, BTC, dec!(104)),
        (6, ETH, dec!(19)),
        (6, SPX, dec!(47)),
    ];
    let orders = vec![
        (1, BTC, Side::Buy, dec!(3)),
        (1, SPX, Side::Sell, dec!(2)),
        (2, ETH, Side::Buy, dec!(5)),
        (3, BTC, Side::Sell, dec!(1)),
        (4, SPX, Side::Buy, dec!(2)),
        (6, ETH, Side::Sell, dec!(5)),
        (6, BTC, Side::Sell, dec!(2)),
    ];
    (bars, orders)
}

/// `(close, high, low, drawdown, drawdown_from)`.
fn figures(net: PnlRange) -> [Decimal; 5] {
    [
        net.close,
        net.high,
        net.low,
        net.drawdown,
        net.drawdown_from,
    ]
}

fn of(recording: &Recording, instrument: usize) -> Vec<PositionSample> {
    let key = InstrumentIndex::new(instrument);
    let samples = recording.positions.iter();
    samples
        .filter(|sample| sample.instrument == key)
        .copied()
        .collect()
}

#[test]
fn a_position_is_valued_at_every_instant_until_it_closes() {
    let (bars, orders) = one_round_trip();
    let recording = record(0, &bars, &orders, RecordingOptions::default());

    let samples = of(&recording, BTC);
    let parts = samples
        .iter()
        .map(|s| {
            (
                s.time,
                s.quantity,
                s.realised,
                s.unrealised.unwrap(),
                s.carry,
            )
        })
        .collect::<Vec<_>>();
    let none = Decimal::ZERO;
    assert_eq!(
        parts,
        [
            (at(1), dec!(2), dec!(-0.2), none, none),
            (at(2), dec!(2), dec!(-0.2), dec!(20), none),
            (at(3), dec!(2), dec!(-0.2), dec!(-20), none),
            (at(4), none, dec!(9.59), none, none),
        ]
    );
    let expected = [
        // The first fee is already a fall from where the run began.
        [dec!(-0.2), dec!(-0.2), dec!(-0.2), dec!(0.2), dec!(0)],
        [dec!(19.8), dec!(19.8), dec!(19.8), dec!(0), dec!(19.8)],
        [dec!(-20.2), dec!(-20.2), dec!(-20.2), dec!(40), dec!(19.8)],
        [dec!(9.59), dec!(9.59), dec!(9.59), dec!(10.21), dec!(19.8)],
    ];
    assert_eq!(
        samples.iter().map(|s| figures(s.net)).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        recording
            .pnl
            .iter()
            .map(|s| figures(s.net))
            .collect::<Vec<_>>(),
        expected,
        "the only instrument is the whole total"
    );
    assert!(
        recording
            .pnl
            .iter()
            .all(|s| s.asset == usdt() && !s.unvalued)
    );

    assert_eq!((recording.time_start, recording.time_end), (at(1), at(4)));
    assert_eq!(recording.format, RECORDING_FORMAT);
    let fills = recording.fills.iter();
    assert_eq!(
        fills
            .map(|fill| (fill.trade.time_exchange, fill.quantity_after))
            .collect::<Vec<_>>(),
        [(at(1), dec!(2)), (at(4), none)]
    );
    assert_eq!(recording.exits.len(), 1);
    assert_eq!(recording.exits[0].pnl_realised, dec!(9.59));

    let cash = recording.balances.iter().filter(|s| s.asset == usdt());
    assert_eq!(
        cash.map(|s| (s.time, s.balance.total)).collect::<Vec<_>>(),
        [(at(1), dec!(99_799.8)), (at(4), dec!(100_009.59))],
        "one balance an instant, however many events stated it"
    );
}

/// The recorder's interval ends with a bar's close, as the bar's own period does, and keeps the
/// range of every instant in it.
#[test]
fn an_interval_keeps_the_range_of_every_instant_in_it() {
    let (bars, orders) = one_round_trip();
    let options = RecordingOptions::default().with_interval(Duration::from_secs(2));
    let thinned = record(0, &bars, &orders, options);

    let expected = [
        (
            at(2),
            [dec!(19.8), dec!(19.8), dec!(-0.2), dec!(0.2), dec!(0)],
        ),
        (
            at(4),
            [dec!(9.59), dec!(9.59), dec!(-20.2), dec!(40), dec!(19.8)],
        ),
    ];
    let positions = of(&thinned, BTC);
    assert_eq!(
        positions
            .iter()
            .map(|s| (s.time, figures(s.net)))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        thinned
            .pnl
            .iter()
            .map(|s| (s.time, figures(s.net)))
            .collect::<Vec<_>>(),
        expected
    );

    let whole = record(0, &bars, &orders, RecordingOptions::default());
    assert_eq!(thinned.fills, whole.fills, "only the samples are thinned");
    assert_eq!(thinned.max_drawdown(usdt()), whole.max_drawdown(usdt()));

    let zero = RecordingOptions::default().with_interval(Duration::ZERO);
    assert_eq!(record(0, &bars, &orders, zero), whole);
}

#[test]
fn a_drawdown_is_a_fraction_of_the_capital_and_pnl_it_fell_from() {
    let (bars, orders) = one_round_trip();
    let recording = record(0, &bars, &orders, RecordingOptions::default());
    assert_eq!(recording.capital(usdt()), Some(dec!(100_000)));
    let worst = recording.max_drawdown(usdt()).unwrap();
    assert_eq!(worst.amount, dec!(40));
    assert_eq!(worst.fraction, Some(dec!(40) / dec!(100_019.8)));

    let btc = instruments().instruments()[BTC].value.underlying.base;
    assert_eq!(recording.capital(btc), None);
    assert_eq!(
        recording.max_drawdown(btc),
        None,
        "nothing quoted in btc was traded"
    );

    // Given, the capital stands in for the balance, and the last given for an asset stands.
    let options = RecordingOptions::default()
        .with_capital(usdt(), dec!(1))
        .with_capital(btc, dec!(3))
        .with_capital(usdt(), dec!(80.2));
    assert_eq!(options.capital, [(btc, dec!(3)), (usdt(), dec!(80.2))]);
    let given = record(0, &bars, &orders, options);
    assert_eq!(given.capital(usdt()), Some(dec!(80.2)));
    assert_eq!(given.capital(btc), Some(dec!(3)));
    assert_eq!(
        given.max_drawdown(usdt()).unwrap().fraction,
        Some(dec!(0.4))
    );

    let nothing = RecordingOptions::default().with_capital(usdt(), dec!(-30));
    let nothing = record(0, &bars, &orders, nothing);
    let worst = nothing.max_drawdown(usdt()).unwrap();
    assert_eq!((worst.amount, worst.fraction), (dec!(40), None));
}

/// Of two equal falls in one interval, the one from the lower peak is the larger fraction.
#[test]
fn an_interval_with_two_equal_falls_keeps_the_larger_fraction() {
    let interval = RecordingOptions::default().with_interval(Duration::from_secs(10));
    for options in [RecordingOptions::default(), interval] {
        let (engine, ..) = venue(0, 0, &vec![], vec![seed(BTC, dec!(1))]);
        let options = options.with_capital(usdt(), dec!(100));
        let mut engine = RecordingEngine::new(engine, options);
        let prices = [dec!(100), dec!(90), dec!(120), dec!(110)];
        for (secs, price) in (1..).zip(prices) {
            engine.process(EngineEvent::Market(market((secs, BTC, price))));
        }
        let (_, recording) = engine.finish();
        let worst = recording.max_drawdown(usdt()).unwrap();
        assert_eq!((worst.amount, worst.fraction), (dec!(10), Some(dec!(0.1))));
    }
}

/// The opening balance is the capital only when it is all the account had.
#[test]
fn the_opening_balance_is_no_capital_beside_other_holdings_or_debt() {
    let (bars, orders) = one_round_trip();
    let recording = record(0, &bars, &orders, RecordingOptions::default());
    let btc = instruments().instruments()[BTC].value.underlying.base;
    let of_btc = |balance| {
        let mut sample = recording.opening_balances[0];
        (sample.asset, sample.balance) = (btc, balance);
        sample
    };

    let mut beside_nothing = recording.clone();
    let empty = Balance::new(dec!(0), dec!(0));
    beside_nothing.opening_balances.push(of_btc(empty));
    assert_eq!(beside_nothing.capital(usdt()), Some(dec!(100_000)));

    let mut beside_btc = recording.clone();
    let held = Balance::new(dec!(1), dec!(1));
    beside_btc.opening_balances.push(of_btc(held));
    assert_eq!(beside_btc.capital(usdt()), None);

    let mut beside_a_loan = recording.clone();
    let borrowed = Balance::new_margin(dec!(0), dec!(0), dec!(1), dec!(0));
    beside_a_loan.opening_balances.push(of_btc(borrowed));
    assert_eq!(beside_a_loan.capital(usdt()), None);

    let mut owing = recording.clone();
    owing.opening_balances[0].balance = Balance::new_margin(dec!(100), dec!(100), dec!(0), dec!(1));
    assert_eq!(owing.capital(usdt()), None);

    let mut holding = recording;
    holding.opening_positions = opened_with(&[(BTC, dec!(1))]);
    assert_eq!(holding.capital(usdt()), None);
}

/// The engine's own tear sheets are the check on the PnL: once every position is closed, the two
/// are the same money.
#[test]
fn a_flat_runs_last_pnl_is_its_summarys() {
    let (bars, orders) = several_instruments();
    for latency_ms in [0, 400] {
        let result = run(
            latency_ms,
            &bars,
            &orders,
            Some(RecordingOptions::default()),
        );
        let recording = result.summary.recording.as_ref().unwrap();
        let sheets = result.summary.trading_summary.instruments.values();
        let mut total = Decimal::ZERO;
        for (index, sheet) in sheets.enumerate() {
            let last = of(recording, index).last().copied();
            assert_eq!(last.map_or(Decimal::ZERO, |s| s.net.close), sheet.pnl);
            assert_eq!(last.map_or(Decimal::ZERO, |s| s.quantity), Decimal::ZERO);
            total += sheet.pnl;
        }
        assert_ne!(total, Decimal::ZERO);
        assert_eq!(recording.pnl.last().unwrap().net.close, total);
        assert_eq!(recording.fills.len(), orders.len());
    }
}

/// A short of a contract worth 10 gains 10 for each unit the price falls.
#[test]
fn a_short_position_gains_as_the_price_falls() {
    let (bars, orders) = several_instruments();
    let recording = record(0, &bars, &orders, RecordingOptions::default());
    let samples = of(&recording, SPX);
    let held = samples
        .iter()
        .map(|s| (s.time, s.quantity, s.unrealised.unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(
        held,
        [
            (at(1), dec!(-2), dec!(0)),
            (at(2), dec!(-2), dec!(40)),
            (at(4), dec!(0), dec!(0)),
        ],
        "flat from the fourth second, so the sixth's bar adds nothing"
    );
}

#[test]
fn the_total_is_the_sum_of_the_instruments_at_every_instant() {
    let (bars, orders) = several_instruments();
    let recording = record(0, &bars, &orders, RecordingOptions::default());
    let mut peak = Decimal::ZERO;
    for total in &recording.pnl {
        let sum = [BTC, ETH, SPX].iter().filter_map(|instrument| {
            let samples = of(&recording, *instrument);
            let until = samples.iter().rfind(|s| s.time <= total.time);
            until.map(|sample| sample.net.close)
        });
        let sum = sum.sum::<Decimal>();
        peak = peak.max(sum);
        assert_eq!(figures(total.net), [sum, sum, sum, peak - sum, peak]);
    }
    let times = recording.pnl.iter().map(|s| s.time).collect::<Vec<_>>();
    assert_eq!(times, [at(1), at(2), at(3), at(4), at(6)], "one an instant");
}

#[test]
fn a_recorded_run_trades_as_an_unrecorded_one() {
    let (bars, orders) = several_instruments();
    for latency_ms in [0, 400] {
        let mut recorded = run(
            latency_ms,
            &bars,
            &orders,
            Some(RecordingOptions::default()),
        );
        let plain = run(latency_ms, &bars, &orders, None);
        assert!(recorded.summary.recording.take().is_some());
        assert_eq!(recorded, plain);
    }
}

/// Runs `bars` through a [`SimStepper`], recording what each call returns.
fn stepped(latency_ms: u64, bars: &Bars, orders: &Orders) -> Recording {
    let (mut engine, clock, venues) = venue(bars[0].0, latency_ms, orders, vec![]);
    let mut stepper = SimStepper::<DataKind>::new(venues, clock).unwrap();
    let mut recorder = Recorder::new(RecordingOptions::default(), &engine);
    for instant in bars.chunk_by(|a, b| a.0 == b.0) {
        let events = instant.iter().copied().map(market).map(EngineEvent::Market);
        let audits = stepper.step(&mut engine, at(instant[0].0), events).unwrap();
        recorder.record(&engine, &audits);
        let audits = stepper.settle(&mut engine).unwrap();
        recorder.record(&engine, &audits);
    }
    let audits = stepper.finish(&mut engine).unwrap();
    recorder.record(&engine, &audits);
    recorder.finish()
}

/// The documented limit: an order sent after a step and not settled is filled when it was sent, but
/// the engine is next read at the following step. Settled, both are at that instant.
#[test]
fn an_action_is_sampled_when_it_is_settled() {
    for settled in [true, false] {
        let (mut engine, clock, venues) = venue(1, 0, &vec![], vec![]);
        let mut stepper = SimStepper::<DataKind>::new(venues, clock).unwrap();
        let mut recorder = Recorder::new(RecordingOptions::default(), &engine);
        let bar = EngineEvent::Market(market((1, BTC, dec!(100))));
        let audits = stepper.step(&mut engine, at(1), [bar]).unwrap();
        recorder.record(&engine, &audits);

        engine.action(&Command::SendOpenRequests(OneOrMany::One(
            OrderRequestOpen {
                key: OrderKey {
                    exchange: ExchangeIndex::new(0),
                    instrument: InstrumentIndex::new(BTC),
                    strategy: StrategyId::new("plan"),
                    cid: ClientOrderId::new("by-hand"),
                },
                state: RequestOpen::new(
                    Side::Buy,
                    None,
                    dec!(2),
                    OrderKind::Market,
                    TimeInForce::ImmediateOrCancel,
                ),
            },
        )));
        if settled {
            let audits = stepper.settle(&mut engine).unwrap();
            recorder.record(&engine, &audits);
        }
        let bar = EngineEvent::Market(market((2, BTC, dec!(110))));
        let audits = stepper.step(&mut engine, at(2), [bar]).unwrap();
        recorder.record(&engine, &audits);

        let recording = recorder.finish();
        assert_eq!(recording.fills[0].trade.time_exchange, at(1));
        let sampled = of(&recording, BTC)[0].time;
        assert_eq!(sampled, if settled { at(1) } else { at(2) });
    }
}

/// The two hooks read the engine at different moments: one before each later event, the other after
/// each call. They must find the same instants.
#[test]
fn stepping_records_what_a_backtest_over_the_same_bars_records() {
    for (bars, orders) in [one_round_trip(), several_instruments()] {
        let streamed = record(0, &bars, &orders, RecordingOptions::default());
        assert_eq!(stepped(0, &bars, &orders), streamed);
    }
}

/// A fill that arrives between two bars is an instant of its own: the last bar's sample is not
/// moved to it, nor it to the next bar's.
#[test]
fn a_delayed_fill_is_sampled_when_it_arrives() {
    let (bars, orders) = one_round_trip();
    let recording = record(400, &bars, &orders, RecordingOptions::default());
    let bought = recording.fills[0].trade.time_exchange;
    assert!(at(1) < bought && bought < at(2), "{bought}");
    let samples = of(&recording, BTC);
    let sampled = samples.iter().map(|s| (s.time, s.quantity, s.net.close));
    assert_eq!(
        sampled.take(3).collect::<Vec<_>>(),
        [
            (bought, dec!(2), dec!(-0.2)),
            (at(2), dec!(2), dec!(19.8)),
            (at(3), dec!(2), dec!(-20.2)),
        ]
    );
    assert!(
        recording.time_end > at(4),
        "the last sale arrives after the last bar"
    );
}

#[test]
fn a_sweep_returns_a_recording_for_each_run() {
    let (bars, orders) = one_round_trip();
    let events = bars.iter().copied().map(market).collect::<Vec<_>>();
    let args = BacktestArgsConstant::new(
        instruments(),
        vec![ExecutionConfig::Mock(config(0))],
        MarketDataInMemory::new(Arc::new(events)),
        Daily,
        state(vec![]),
    )
    .with_recording(RecordingOptions::default());
    let runs = [dynamic(&orders), dynamic(&vec![])];
    let summary = run_backtests(Arc::new(args), runs)
        .now_or_never()
        .unwrap()
        .unwrap();
    let fills = summary.summaries.iter();
    let fills = fills.map(|run| run.recording.as_ref().unwrap().fills.len());
    assert_eq!(fills.collect::<Vec<_>>(), [2, 0]);
    let idle = summary.summaries[1].recording.as_ref().unwrap();
    assert_eq!((idle.positions.len(), idle.pnl.len()), (0, 0));
}

#[test]
fn a_recording_survives_json() {
    let (bars, orders) = several_instruments();
    let options = RecordingOptions::default()
        .with_interval(Duration::from_secs(2))
        .with_capital(usdt(), dec!(5));
    let recording = record(400, &bars, &orders, options);
    let json = serde_json::to_string(&recording).unwrap();
    assert_eq!(serde_json::from_str::<Recording>(&json).unwrap(), recording);
}

/// A stored recording outlives the version that wrote it. This one of format 1 has an entry of every
/// kind: it must go on loading, and a change to a field's name or form fails here.
#[test]
fn a_stored_recording_of_format_1_loads_and_a_newer_one_is_refused() {
    let stored = include_str!("data/recording_format_1.json");
    let mut stored = serde_json::from_str::<serde_json::Value>(stored).unwrap();
    let recording = serde_json::from_value::<Recording>(stored.clone()).unwrap();
    assert_eq!(serde_json::to_value(&recording).unwrap(), stored);
    // 3 of the 50 it opened with, by the last entry, and the 10 it had made since.
    let worst = recording.max_drawdown(usdt()).unwrap();
    assert_eq!((worst.amount, worst.fraction), (dec!(3), Some(dec!(0.05))));

    stored["format"] = (RECORDING_FORMAT + 1).into();
    let refused = serde_json::from_value::<Recording>(stored).unwrap_err();
    assert!(
        refused.to_string().contains("format 2 is newer"),
        "{refused}"
    );
}

/// `quantity` of `instrument`, long from 100.
fn seed(instrument: usize, quantity: Decimal) -> PositionSeed {
    let name = instruments().instruments()[instrument]
        .value
        .name_internal
        .clone();
    PositionSeed::new(name, Side::Buy, quantity, dec!(100), at(0))
}

/// An engine alone, holding `quantity` of `instrument` long from 100, for events given by hand.
fn seeded(
    instrument: usize,
    quantity: Decimal,
) -> RecordingEngine<HistoricalClock, State, MultiExchangeTxMap, Plan, DefaultRiskManager<State>> {
    let (engine, ..) = venue(0, 0, &vec![], vec![seed(instrument, quantity)]);
    RecordingEngine::new(engine, RecordingOptions::default())
}

/// What a recording begun with these held, each long from 100, says it opened with.
fn opened_with(held: &[(usize, Decimal)]) -> Vec<OpeningPosition> {
    let seeds = held.iter().map(|(index, quantity)| seed(*index, *quantity));
    let (engine, ..) = venue(0, 0, &vec![], seeds.collect());
    let recorder = Recorder::new(RecordingOptions::default(), &engine);
    recorder.finish().opening_positions
}

fn account(
    kind: AccountEventKind<ExchangeIndex, AssetIndex, InstrumentIndex>,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex::new(0),
        kind,
    }))
}

/// A btc trade free of fees.
fn fill(
    id: &str,
    secs: i64,
    side: Side,
    quantity: Decimal,
    price: Decimal,
) -> EngineEvent<DataKind> {
    let fees = AssetFees::new(usdt(), dec!(0), Some(dec!(0)));
    fill_with(id, secs, side, quantity, price, fees)
}

fn fill_with(
    id: &str,
    secs: i64,
    side: Side,
    quantity: Decimal,
    price: Decimal,
    fees: AssetFees<AssetIndex>,
) -> EngineEvent<DataKind> {
    account(AccountEventKind::Trade(Trade::new(
        TradeId::new(id),
        OrderId::new(id),
        InstrumentIndex::new(BTC),
        StrategyId::new("plan"),
        at(secs),
        side,
        price,
        quantity,
        None,
        fees,
    )))
}

fn cash_flow(secs: i64, instrument: Option<usize>, amount: Decimal) -> EngineEvent<DataKind> {
    cash_flow_in(usdt(), secs, instrument, amount)
}

fn cash_flow_in(
    asset: AssetIndex,
    secs: i64,
    instrument: Option<usize>,
    amount: Decimal,
) -> EngineEvent<DataKind> {
    account(AccountEventKind::CashFlow(CashFlow::new(
        CashFlowKind::Funding {
            rate: None,
            position_quantity: None,
        },
        asset,
        amount,
        instrument.map(InstrumentIndex::new),
        at(secs),
        None,
    )))
}

fn balance(secs: i64, asset: AssetIndex, total: Decimal) -> AssetBalance<AssetIndex> {
    AssetBalance {
        asset,
        balance: Balance::new(total, total),
        time_exchange: at(secs),
    }
}

fn account_snapshot(balances: Vec<AssetBalance<AssetIndex>>) -> EngineEvent<DataKind> {
    account(AccountEventKind::Snapshot(AccountSnapshot {
        exchange: ExchangeIndex::new(0),
        balances,
        instruments: vec![],
    }))
}

/// A loop that calls the engine's methods itself, as [`Recorder`]'s docs show, records what one
/// processing every event does: a cash flow the strategy gives a position is in its carry, and a
/// clock that follows events is moved.
#[test]
fn a_callers_own_loop_records_a_cash_flow_where_the_strategy_puts_it() {
    let events = [
        EngineEvent::Market(market((1, BTC, dec!(100)))),
        fill("more", 2, Side::Buy, dec!(1), dec!(100)),
        cash_flow(3, None, dec!(5)),
    ];
    let engine = || {
        let (mut engine, ..) = venue(0, 0, &vec![], vec![seed(BTC, dec!(1))]);
        engine.strategy.flows_to = Some(InstrumentIndex::new(BTC));
        engine
    };
    let mut processed = RecordingEngine::new(engine(), RecordingOptions::default());
    for event in events.clone() {
        processed.process(event);
    }

    let mut engine = engine();
    let mut recorder = Recorder::new(RecordingOptions::default(), &engine);
    for event in events {
        let audit = match event {
            EngineEvent::Account(mut event) => {
                engine
                    .clock
                    .process(&EngineEvent::<DataKind>::Account(event.clone()));
                if let AccountStreamEvent::Item(event) = &mut event {
                    engine.attribute_cash_flow(event);
                }
                let output = engine.update_from_account_stream(&event);
                let event = EngineEvent::Account(event);
                EngineAudit::Process(ProcessAudit::with_account_update(event, output))
            }
            event => engine.process(event),
        };
        recorder.record(&engine, &[audit]);
    }
    let recording = recorder.finish();
    let last = of(&recording, BTC).pop().unwrap();
    assert_eq!(
        (last.time, last.quantity, last.carry),
        (at(3), dec!(2), dec!(5))
    );
    assert_eq!(recording, processed.finish().1);
}

/// What the account opened with is the first statement of each asset's balance, if a snapshot or the
/// engine's state made it. A balance that came later, such as a purchase's, is not.
#[test]
fn only_the_first_balance_known_of_an_asset_is_its_opening_one() {
    let btc = instruments().instruments()[BTC].value.underlying.base;
    let eth = instruments().instruments()[ETH].value.underlying.base;
    let (mut engine, ..) = venue(0, 0, &vec![], vec![]);
    engine.process(account_snapshot(vec![balance(0, usdt(), dec!(500))]));

    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    // Another at the same instant, which adds an asset.
    engine.process(account_snapshot(vec![
        balance(0, usdt(), dec!(600)),
        balance(0, eth, dec!(7)),
    ]));
    let bought = balance(1, btc, dec!(3));
    engine.process(account(AccountEventKind::BalanceSnapshot(Snapshot(bought))));
    engine.process(account_snapshot(vec![
        balance(2, usdt(), dec!(600)),
        balance(2, btc, dec!(4)),
    ]));
    let (_, recording) = engine.finish();

    let figures = |samples: &[BalanceSample]| {
        let samples = samples.iter();
        samples
            .map(|s| (s.time, s.asset, s.balance.total))
            .collect::<HashSet<_>>()
    };
    assert_eq!(
        figures(&recording.opening_balances),
        HashSet::from([(at(0), usdt(), dec!(500)), (at(0), eth, dec!(7))])
    );
    assert_eq!(
        figures(&recording.balances),
        HashSet::from([
            (at(0), usdt(), dec!(600)),
            (at(0), eth, dec!(7)),
            (at(1), btc, dec!(3)),
            (at(2), btc, dec!(4)),
        ])
    );
}

/// A balance the engine held before the recording began is its first sample, though no event
/// restates it.
#[test]
fn a_balance_known_beforehand_is_recorded_from_the_start() {
    let (mut engine, ..) = venue(0, 0, &vec![], vec![]);
    engine.process(account_snapshot(vec![balance(0, usdt(), dec!(500))]));
    let engine = RecordingEngine::new(engine, RecordingOptions::default());
    let (_, recording) = engine.finish();
    let samples = recording.balances.iter();
    let samples = samples.map(|s| (s.time, s.asset, s.balance.total));
    assert_eq!(samples.collect::<Vec<_>>(), [(at(0), usdt(), dec!(500))]);
    assert_eq!(recording.capital(usdt()), Some(dec!(500)));
}

/// A venue can restate a balance in part, or only its debt, and each is a change to record.
#[test]
fn a_partial_balance_and_a_debt_are_recorded() {
    let (engine, ..) = venue(0, 0, &vec![], vec![]);
    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    engine.process(account_snapshot(vec![balance(0, usdt(), dec!(500))]));
    let (free, locked) = (dec!(300), dec!(100));
    let update = AssetBalanceUpdate::new(usdt(), BalanceUpdate { free, locked }, at(1));
    engine.process(account(AccountEventKind::BalanceStreamUpdate(Snapshot(
        update,
    ))));
    let debt = MarginDetails::new(dec!(50), dec!(2));
    engine.process(account(AccountEventKind::MarginDebt(
        MarginDebtUpdate::new(
            usdt(),
            None,
            debt,
            MarginDebtKind::Borrow,
            "BORROW".into(),
            at(2),
        ),
    )));
    let (_, recording) = engine.finish();
    let samples = recording.balances.iter();
    let samples = samples.map(|s| (s.time, s.balance.total, s.balance.free, s.balance.margin));
    assert_eq!(
        samples.collect::<Vec<_>>(),
        [
            (at(0), dec!(500), dec!(500), None),
            (at(1), dec!(400), free, None),
            (at(2), dec!(400), free, Some(debt)),
        ]
    );
}

/// A bar at the price of the last one changes nothing, so it adds no sample.
#[test]
fn a_repeated_price_adds_no_sample() {
    let mut engine = seeded(BTC, dec!(1));
    for (secs, price) in [(1, dec!(103)), (2, dec!(103)), (3, dec!(104))] {
        engine.process(EngineEvent::Market(market((secs, BTC, price))));
    }
    let (_, recording) = engine.finish();
    let samples = of(&recording, BTC);
    let samples = samples.iter().map(|s| (s.time, s.price));
    assert_eq!(
        samples.collect::<Vec<_>>(),
        [
            (at(0), None),
            (at(1), Some(dec!(103))),
            (at(3), Some(dec!(104)))
        ]
    );
    let totals = recording.pnl.iter().map(|s| s.time);
    assert_eq!(totals.collect::<Vec<_>>(), [at(0), at(1), at(3)]);
}

/// A figure too large for a `Decimal` keeps the last one, and is warned of once however long it lasts,
/// then again if it comes back.
#[test]
fn a_figure_that_does_not_fit_keeps_the_last_and_warns_once() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::clone(&log);
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || LogWriter(Arc::clone(&writer)))
        .finish();
    let recording = tracing::subscriber::with_default(subscriber, || {
        let seeds = vec![
            seed(BTC, dec!(10)),
            seed(ETH, dec!(1)),
            seed(SPX, dec!(0.1)),
        ];
        let (engine, ..) = venue(0, 0, &vec![], seeds);
        let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
        // Each of these fits, and ten btc at it do not.
        let huge = Decimal::MAX / dec!(2);
        for (secs, btc) in (1..).zip([dec!(100), huge, huge, dec!(101), huge]) {
            engine.process(EngineEvent::Market(market((secs, BTC, btc))));
        }
        // Two that fit, whose sum does not.
        for secs in 6..=7 {
            let price = Decimal::MAX - Decimal::from(secs * 100);
            engine.process(EngineEvent::Market(market((secs, ETH, price))));
            engine.process(EngineEvent::Market(market((secs, SPX, price))));
        }
        // It fits again, and then does not.
        engine.process(EngineEvent::Market(market((8, SPX, dec!(100)))));
        engine.process(EngineEvent::Market(market((9, SPX, Decimal::MAX))));
        engine.finish().1
    });

    let btc = of(&recording, BTC);
    let btc = btc.iter().map(|s| (s.time, s.net.close));
    assert_eq!(
        btc.collect::<Vec<_>>(),
        [(at(0), dec!(0)), (at(1), dec!(0)), (at(4), dec!(10))]
    );
    assert_eq!(of(&recording, ETH).last().unwrap().time, at(7));
    let totals = recording.pnl.iter().map(|s| s.time);
    assert_eq!(totals.collect::<Vec<_>>(), [at(0), at(1), at(4), at(8)]);

    let log = String::from_utf8(log.lock().unwrap().clone()).unwrap();
    let warned = |text| log.lines().filter(|line| line.contains(text)).count();
    assert_eq!(warned("Recorder cannot represent an instrument's PnL"), 2);
    assert_eq!(warned("Recorder cannot represent the total PnL"), 2);
}

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Daily data can reach back before the Unix epoch, where times are negative.
#[test]
fn a_run_before_1970_is_recorded() {
    let (engine, ..) = venue(-5, 0, &vec![], vec![seed(BTC, dec!(1))]);
    let options = RecordingOptions::default().with_interval(Duration::from_secs(2));
    let mut engine = RecordingEngine::new(engine, options);
    for (secs, price) in [(-4, dec!(101)), (-3, dec!(102)), (-2, dec!(103))] {
        engine.process(EngineEvent::Market(market((secs, BTC, price))));
    }
    let (_, recording) = engine.finish();
    assert_eq!((recording.time_start, recording.time_end), (at(-5), at(-2)));
    let samples = of(&recording, BTC);
    let samples = samples.iter().map(|s| (s.time, s.net.low, s.net.close));
    assert_eq!(
        samples.collect::<Vec<_>>(),
        [
            // Two instants each: after -6 up to -4, and after -4 up to -2.
            (at(-4), dec!(0), dec!(1)),
            (at(-2), dec!(2), dec!(3)),
        ]
    );
}

/// A buy whose fee, in the asset bought, takes all of it opens no position, and still costs the fee.
#[test]
fn a_fee_that_takes_the_whole_fill_is_a_loss() {
    let btc = instruments().instruments()[BTC].value.underlying.base;
    let (engine, ..) = venue(0, 0, &vec![], vec![]);
    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    engine.process(EngineEvent::Market(market((1, BTC, dec!(100)))));
    engine.process(account(AccountEventKind::Trade(Trade::new(
        TradeId::new("fill"),
        OrderId::new("order"),
        InstrumentIndex::new(BTC),
        StrategyId::new("plan"),
        at(2),
        Side::Buy,
        dec!(100),
        dec!(2),
        None,
        AssetFees::new(btc, dec!(2), Some(dec!(200))),
    ))));
    let (_, recording) = engine.finish();
    let samples = of(&recording, BTC);
    let samples = samples.iter().map(|s| (s.time, s.quantity, s.net.close));
    assert_eq!(samples.collect::<Vec<_>>(), [(at(2), dec!(0), dec!(-200))]);
    assert_eq!(recording.fills.len(), 1);
}

/// An expiry carries no time of its own. It closes the position at the instrument's expiry, so the
/// instants before it keep the position.
#[test]
fn an_expiry_is_recorded_at_the_instruments_expiry() {
    let mut engine = seeded(CALL, dec!(3));
    engine.process(EngineEvent::Market(market((1, CALL, dec!(104)))));
    engine.process(EngineEvent::Market(market((1, BTC, dec!(102)))));
    engine.process(EngineEvent::ContractExpiry(InstrumentIndex::new(CALL)));
    let (_, recording) = engine.finish();
    let samples = of(&recording, CALL);
    assert_eq!(
        samples
            .iter()
            .map(|s| (s.time, s.quantity, s.unrealised, s.net.close))
            .collect::<Vec<_>>(),
        [
            (at(0), dec!(3), None, dec!(0)),
            (at(1), dec!(3), Some(dec!(12)), dec!(12)),
            // Settled at 12, the price of btc less the strike, having cost 100.
            (at(EXPIRY), dec!(0), Some(dec!(0)), dec!(-264)),
        ]
    );
    assert_eq!(
        recording.pnl.iter().map(|s| s.unvalued).collect::<Vec<_>>(),
        [true, false, false],
        "held with no price until the first bar"
    );
    assert_eq!(recording.time_end, at(EXPIRY));
    assert_eq!(recording.opening_positions.len(), 1);
    assert_eq!(recording.capital(usdt()), None);
}

/// An expiry with nothing to settle leaves the engine's clock where it was, and so the recording.
#[test]
fn an_expiry_that_settles_nothing_moves_no_time() {
    let (engine, ..) = venue(0, 0, &vec![], vec![]);
    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    engine.process(EngineEvent::Market(market((1, BTC, dec!(100)))));
    engine.process(EngineEvent::ContractExpiry(InstrumentIndex::new(CALL)));
    let (engine, recording) = engine.finish();
    assert_eq!((engine.clock.time(), recording.time_end), (at(1), at(1)));
}

/// Nothing is converted, so each quote asset has its own total, and its own peak to fall from: what
/// its own positions were worth when the recording began, here one second into the run.
#[test]
fn each_quote_asset_is_totalled_apart() {
    let seeds = vec![seed(BTC, dec!(1)), seed(ETH_BTC, dec!(1))];
    let (mut engine, ..) = venue(0, 0, &vec![], seeds);
    engine.process(EngineEvent::Market(market((1, BTC, dec!(110)))));
    engine.process(EngineEvent::Market(market((1, ETH_BTC, dec!(97)))));

    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    engine.process(EngineEvent::Market(market((2, BTC, dec!(104)))));
    engine.process(EngineEvent::Market(market((2, ETH_BTC, dec!(99)))));
    engine.process(EngineEvent::Market(market((3, ETH_BTC, dec!(96)))));
    let (_, recording) = engine.finish();

    let btc = instruments().instruments()[ETH_BTC].value.underlying.quote;
    let totals = recording.pnl.iter();
    let totals = totals.map(|s| {
        (
            s.time,
            s.asset,
            s.net.close,
            s.net.drawdown,
            s.net.drawdown_from,
        )
    });
    assert_eq!(
        totals.collect::<Vec<_>>(),
        [
            (at(1), usdt(), dec!(10), dec!(0), dec!(0)),
            (at(1), btc, dec!(-3), dec!(0), dec!(0)),
            (at(2), usdt(), dec!(4), dec!(6), dec!(0)),
            // Up 2 from the -3 it began at, and then down 3.
            (at(2), btc, dec!(-1), dec!(0), dec!(2)),
            (at(3), btc, dec!(-4), dec!(3), dec!(2)),
        ]
    );
    let worst = |asset| recording.max_drawdown(asset).unwrap().amount;
    assert_eq!((worst(usdt()), worst(btc)), (dec!(6), dec!(3)));
    let opening = recording.opening_pnl.iter().map(|pnl| (pnl.asset, pnl.net));
    assert_eq!(
        opening.collect::<Vec<_>>(),
        [(usdt(), dec!(10)), (btc, dec!(-3))]
    );
}

/// What a position gained or lost before the recording is not known until its first price in it, and
/// is no part of the run: a fall is measured from there, at the first instant and at a later one,
/// for the instrument and for the total.
#[test]
fn a_held_positions_first_price_is_no_drawdown() {
    for first in [0, 1] {
        let seeds = vec![seed(BTC, dec!(1)).with_carry(dec!(-5)), seed(ETH, dec!(1))];
        let (engine, ..) = venue(0, 0, &vec![], seeds);
        let options = RecordingOptions::default().with_capital(usdt(), dec!(1000));
        let mut engine = RecordingEngine::new(engine, options);
        for bar in [
            (first, BTC, dec!(80)),
            // A fall of the total before the other position has a price.
            (2, BTC, dec!(75)),
            (3, ETH, dec!(70)),
            (4, ETH, dec!(60)),
        ] {
            engine.process(EngineEvent::Market(market(bar)));
        }
        let (_, recording) = engine.finish();
        let falls = |samples: &[PositionSample]| {
            let last = samples.last().unwrap();
            (last.net.drawdown, last.net.drawdown_from)
        };
        assert_eq!(falls(&of(&recording, BTC)), (dec!(5), dec!(0)));
        assert_eq!(falls(&of(&recording, ETH)), (dec!(10), dec!(0)));
        assert_eq!(recording.opening_pnl[0].net, dec!(-55));
        let worst = recording.max_drawdown(usdt()).unwrap();
        assert_eq!(
            (worst.amount, worst.fraction),
            (dec!(15), Some(dec!(0.015)))
        );
    }
}

/// A fall before another held position has its first price is still of what the account was worth
/// then, whatever that price turns out to be.
#[test]
fn a_first_price_leaves_an_earlier_fall_as_it_was() {
    let interval = RecordingOptions::default().with_interval(Duration::from_secs(10));
    for options in [RecordingOptions::default(), interval] {
        for first in [dec!(1200), dec!(130), dec!(5)] {
            let seeds = vec![seed(BTC, dec!(1)), seed(ETH, dec!(1))];
            let (engine, ..) = venue(0, 0, &vec![], seeds);
            let options = options.clone().with_capital(usdt(), dec!(1000));
            let mut engine = RecordingEngine::new(engine, options);
            for bar in [
                (1, BTC, dec!(200)),
                (2, BTC, dec!(150)),
                (3, BTC, dec!(200)),
                (4, ETH, first),
            ] {
                engine.process(EngineEvent::Market(market(bar)));
            }
            let (_, recording) = engine.finish();
            let worst = recording.max_drawdown(usdt()).unwrap();
            assert_eq!((worst.amount, worst.fraction), (dec!(50), Some(dec!(0.05))));
        }
    }
}

/// What a fill costs at the instant of a held position's first price is a loss of the run.
#[test]
fn a_fill_at_a_first_price_is_part_of_the_run() {
    let mut engine = seeded(BTC, dec!(1));
    engine.process(EngineEvent::Market(market((1, BTC, dec!(80)))));
    engine.process(fill("bought", 1, Side::Buy, dec!(1), dec!(90)));
    let (_, recording) = engine.finish();
    assert_eq!(recording.opening_pnl[0].net, dec!(-20));
    assert_eq!(recording.max_drawdown(usdt()).unwrap().amount, dec!(10));
}

/// The documented limit: a fee or cash flow read together with a held position's first price is not
/// told apart from what the position had gained, so counts as made before.
#[test]
fn a_cost_read_with_a_first_price_counts_as_made_before() {
    // The first price is that of the fill which closes it.
    let mut engine = seeded(BTC, dec!(1));
    let fees = AssetFees::new(usdt(), dec!(2), Some(dec!(2)));
    engine.process(fill_with("sold", 1, Side::Sell, dec!(1), dec!(100), fees));
    let (_, closed) = engine.finish();
    assert_eq!(closed.opening_pnl[0].net, dec!(-2));

    // One call has both the first price and a cash flow.
    let (mut engine, ..) = venue(0, 0, &vec![], vec![seed(BTC, dec!(1))]);
    let mut recorder = Recorder::new(RecordingOptions::default(), &engine);
    let audits = [
        engine.process(EngineEvent::Market(market((1, BTC, dec!(80))))),
        engine.process(cash_flow(1, Some(BTC), dec!(-7))),
    ];
    recorder.record(&engine, &audits);
    assert_eq!(recorder.finish().opening_pnl[0].net, dec!(-27));
}

/// A position marked at a gain when the recording began, and closed at its entry price at that same
/// instant, leaves nothing behind but the loss of that gain.
#[test]
fn a_gain_lost_at_the_first_instant_is_a_drawdown() {
    let (mut engine, ..) = venue(1, 0, &vec![], vec![seed(BTC, dec!(1))]);
    engine.process(EngineEvent::Market(market((1, BTC, dec!(130)))));
    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    engine.process(fill("sold", 1, Side::Sell, dec!(1), dec!(100)));
    let (_, recording) = engine.finish();
    assert_eq!(recording.opening_pnl[0].net, dec!(30));
    assert_eq!(of(&recording, BTC).len(), 1);
    assert_eq!(recording.max_drawdown(usdt()).unwrap().amount, dec!(30));
}

/// The balance an account opened with already holds what it had made by then.
#[test]
fn pnl_made_before_the_recording_is_not_counted_beside_the_capital() {
    let mut engine = seeded(BTC, dec!(1));
    engine.process(EngineEvent::Market(market((1, BTC, dec!(100)))));
    engine.process(fill("sold", 2, Side::Sell, dec!(1), dec!(200)));
    engine.process(account_snapshot(vec![balance(2, usdt(), dec!(1_100))]));
    let (engine, _) = engine.finish();

    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    engine.process(fill("bought", 3, Side::Buy, dec!(1), dec!(100)));
    engine.process(EngineEvent::Market(market((4, BTC, dec!(50)))));
    let (_, recording) = engine.finish();
    assert_eq!(recording.opening_pnl[0].net, dec!(100));
    let worst = recording.max_drawdown(usdt()).unwrap();
    assert_eq!(
        (worst.amount, worst.fraction),
        (dec!(50), Some(dec!(50) / dec!(1_100)))
    );
}

/// Nothing fell, so the range is measured from the last and highest value.
#[test]
fn an_interval_that_only_rose_has_its_high_as_the_peak() {
    let (mut engine, ..) = venue(0, 0, &vec![], vec![seed(BTC, dec!(1))]);
    engine.process(EngineEvent::Market(market((0, BTC, dec!(100)))));
    let options = RecordingOptions::default().with_interval(Duration::from_secs(10));
    let mut engine = RecordingEngine::new(engine, options);
    engine.process(EngineEvent::Market(market((1, BTC, dec!(110)))));
    engine.process(EngineEvent::Market(market((2, BTC, dec!(120)))));
    let (_, recording) = engine.finish();
    assert_eq!(
        figures(recording.pnl.last().unwrap().net),
        [dec!(20), dec!(20), dec!(10), dec!(0), dec!(20)]
    );
}

/// The total is marked when any instant of its interval left a position out, not only the last.
#[test]
fn an_interval_with_an_unvalued_instant_is_marked() {
    let seeds = vec![seed(BTC, dec!(1)), seed(ETH, dec!(1))];
    let (engine, ..) = venue(0, 0, &vec![], seeds);
    let options = RecordingOptions::default().with_interval(Duration::from_secs(10));
    let mut engine = RecordingEngine::new(engine, options);
    for bar in [
        (1, ETH, dec!(100)),
        (2, BTC, dec!(100)),
        (11, ETH, dec!(101)),
    ] {
        engine.process(EngineEvent::Market(market(bar)));
    }
    let (_, recording) = engine.finish();
    let changed = recording
        .positions
        .iter()
        .map(|s| (s.time, s.instrument.index()));
    assert_eq!(
        changed.collect::<Vec<_>>(),
        [
            (at(0), BTC),
            (at(0), ETH),
            // In time order, not the instruments'.
            (at(1), ETH),
            (at(2), BTC),
            (at(11), ETH),
        ]
    );
    let marked = recording.pnl.iter().map(|s| (s.time, s.unvalued));
    assert_eq!(
        marked.collect::<Vec<_>>(),
        [(at(0), true), (at(2), true), (at(11), false)]
    );
}

#[test]
fn a_cash_flow_is_recorded_and_an_instruments_is_carry() {
    let mut engine = seeded(BTC, dec!(1));
    engine.process(EngineEvent::Market(market((1, BTC, dec!(100)))));
    engine.process(cash_flow(2, Some(BTC), dec!(-7)));
    engine.process(cash_flow(3, None, dec!(-50)));
    let (_, recording) = engine.finish();

    let last = of(&recording, BTC).last().copied().unwrap();
    assert_eq!(
        (last.time, last.carry, last.net.close),
        (at(2), dec!(-7), dec!(-7))
    );
    let applied = recording.cash_flows.iter().map(|recorded| recorded.time);
    assert_eq!(applied.collect::<Vec<_>>(), [at(2), at(3)]);
    let flows = recording.cash_flows.iter();
    let flows = flows.map(|recorded| (recorded.flow.amount, recorded.routed));
    let flows = flows.collect::<Vec<_>>();
    assert_eq!(flows.len(), 2);
    assert!(matches!(
        flows[0],
        (amount, CashFlowRouted::Instrument { instrument, .. })
            if amount == dec!(-7) && instrument == InstrumentIndex::new(BTC)
    ));
    assert_eq!(flows[1], (dec!(-50), CashFlowRouted::Account));
}

/// What a position was paid in carry stays apart from what it realised after it closes.
#[test]
fn carry_is_kept_once_the_position_closes() {
    let mut engine = seeded(BTC, dec!(1));
    engine.process(EngineEvent::Market(market((1, BTC, dec!(100)))));
    engine.process(cash_flow(2, Some(BTC), dec!(-7)));
    engine.process(fill("sold", 3, Side::Sell, dec!(1), dec!(110)));
    let (_, recording) = engine.finish();
    let last = of(&recording, BTC).last().copied().unwrap();
    assert_eq!((last.time, last.quantity), (at(3), dec!(0)));
    assert_eq!(
        (last.realised, last.carry, last.net.close),
        (dec!(10), dec!(-7), dec!(3))
    );
}

/// Carry in the base asset is worth what the asset is, and stays at the price the position closed at.
#[test]
fn carry_in_the_base_asset_moves_with_the_price() {
    let btc = instruments().instruments()[BTC].value.underlying.base;
    let mut engine = seeded(BTC, dec!(1));
    engine.process(EngineEvent::Market(market((1, BTC, dec!(100)))));
    engine.process(cash_flow_in(btc, 2, Some(BTC), dec!(-0.01)));
    engine.process(EngineEvent::Market(market((3, BTC, dec!(200)))));
    engine.process(fill("sold", 4, Side::Sell, dec!(1), dec!(300)));
    engine.process(EngineEvent::Market(market((5, BTC, dec!(400)))));
    let (engine, recording) = engine.finish();
    let samples = of(&recording, BTC);
    let samples = samples.iter().skip(1);
    assert_eq!(
        samples
            .map(|s| (s.time, s.carry, s.net.close))
            .collect::<Vec<_>>(),
        [
            (at(1), dec!(0), dec!(0)),
            (at(2), dec!(-1), dec!(-1)),
            (at(3), dec!(-2), dec!(98)),
            (at(4), dec!(-3), dec!(197)),
        ]
    );
    let state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex::new(BTC));
    assert_eq!(state.tear_sheet.pnl_returns.pnl_raw, dec!(197));
}

/// One sale that closes a long and opens a short is one sample, of what both leave.
#[test]
fn a_flip_realises_the_old_position_and_values_the_new_one() {
    let mut engine = seeded(BTC, dec!(1));
    engine.process(EngineEvent::Market(market((1, BTC, dec!(100)))));
    engine.process(fill("flip", 2, Side::Sell, dec!(3), dec!(110)));
    engine.process(EngineEvent::Market(market((3, BTC, dec!(105)))));
    let (_, recording) = engine.finish();
    let samples = of(&recording, BTC);
    let samples = samples.iter().skip(2);
    assert_eq!(
        samples
            .map(|s| (s.time, s.quantity, s.realised, s.unrealised))
            .collect::<Vec<_>>(),
        [
            // Still marked at the last bar's 100 when the short opens at 110.
            (at(2), dec!(-2), dec!(10), Some(dec!(20))),
            (at(3), dec!(-2), dec!(10), Some(dec!(10))),
        ]
    );
}

/// Positions held at once are summed. A price that moves one as far up as the other down changes no
/// figure, so it adds no sample.
#[test]
fn a_hedge_is_the_sum_of_its_positions() {
    let long = seed(BTC, dec!(1)).with_position_id(PositionId::new("long"));
    let mut short = seed(BTC, dec!(1)).with_position_id(PositionId::new("short"));
    short.side = Side::Sell;
    let (mut engine, ..) = venue(0, 0, &vec![], vec![]);
    engine.state = EngineStateBuilder::new(&instruments(), DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(at(0))
    .oms_mode(OmsMode::Hedging)
    .positions(vec![long, short])
    .build();
    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    engine.process(EngineEvent::Market(market((1, BTC, dec!(103)))));
    engine.process(EngineEvent::Market(market((2, BTC, dec!(107)))));
    let (_, recording) = engine.finish();
    let samples = of(&recording, BTC);
    let samples = samples
        .iter()
        .map(|s| (s.time, s.quantity, s.price, s.unrealised));
    assert_eq!(
        samples.collect::<Vec<_>>(),
        [
            (at(0), dec!(0), None, None),
            (at(1), dec!(0), Some(dec!(103)), Some(dec!(0))),
        ]
    );
}

/// The split changes the quantity and leaves the PnL as it was, and the next bar is on the new
/// scale. The same for one the venue announces.
#[test]
fn a_split_changes_the_quantity_at_its_own_instant() {
    let kind = CorporateActionKind::StockSplit {
        ratio: SplitRatio::new(dec!(2)).unwrap(),
    };
    let (instrument, policy) = (InstrumentIndex::new(BTC), SplitRoundingPolicy::Fractional);
    let action = VenueCorporateAction::new("split".into(), instrument, kind.clone(), policy, at(2));
    let injected = EngineEvent::CorporateAction {
        id: "split".into(),
        instrument,
        kind,
        policy,
        effective_time: at(2),
    };
    let announced = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::CorporateAction(action),
    }));
    for split in [injected, announced] {
        let mut engine = seeded(BTC, dec!(10));
        engine.process(EngineEvent::Market(market((1, BTC, dec!(102)))));
        engine.process(split);
        engine.process(EngineEvent::Market(market((3, BTC, dec!(52)))));
        let (_, recording) = engine.finish();
        let samples = of(&recording, BTC);
        assert_eq!(
            samples
                .iter()
                .skip(1)
                .map(|s| (s.time, s.quantity, s.net.close))
                .collect::<Vec<_>>(),
            [
                (at(1), dec!(10), dec!(20)),
                (at(2), dec!(20), dec!(20)),
                (at(3), dec!(20), dec!(40)),
            ]
        );
    }
}

/// Driving the runner directly records what `backtest` does.
#[test]
fn a_runner_driven_directly_is_recorded_through_the_engine() {
    let (bars, orders) = several_instruments();
    let (engine, clock, venues) = venue(1, 0, &orders, vec![]);
    let source = bars.iter().copied().map(|bar| {
        let event = EngineEvent::Market(market(bar));
        Timed::new(event, at(bar.0))
    });
    let mut feed = SimRunner::new(venues, stream::iter(source.collect::<Vec<_>>()), clock);
    let mut engine = RecordingEngine::new(engine, RecordingOptions::default());
    async_run(&mut feed, &mut engine).now_or_never().unwrap();
    assert_eq!(engine.engine().state.trading, TradingState::Enabled);
    let (_, recording) = engine.finish();
    assert_eq!(
        recording,
        record(0, &bars, &orders, RecordingOptions::default())
    );
    let length = recording.time_end.duration_since(recording.time_start);
    assert_eq!(length, SignedDuration::from_secs(5));
}
