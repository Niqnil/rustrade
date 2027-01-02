//! What a stock split does to an instrument's price state: which instruments' states the engine and
//! its audit replica restate and with what, that a simulated venue then fills at the price the
//! engine holds, and that a daily-bar backtest stamping the split with `split_event_instant` trades
//! what it holds.
#![allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable

use jiff::{SignedDuration, Timestamp, civil::date};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent, Sequence, SplitRoundingPolicy,
    engine::{
        Engine, Processor,
        audit::{
            AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
        },
        clock::HistoricalClock,
        command::Command,
        execution_tx::MultiExchangeTxMap,
        in_flight::InFlightDeadlines,
        state::{
            EngineState,
            builder::EngineStateBuilder,
            global::DefaultGlobalData,
            instrument::{
                data::{DefaultInstrumentMarketData, InstrumentDataState},
                filter::InstrumentFilter,
            },
            order::in_flight_recorder::InFlightRequestRecorder,
            position::EngineCheckpoint,
            trading::TradingState,
        },
    },
    execution::{
        AccountStreamEvent,
        request::ExecutionRequest,
        sim::{
            SimEngine, SimExecutionBuild, SimExecutionBuilder, SimStart, SimStepper,
            SimVenueOptions, StartBalance,
        },
    },
    risk::DefaultRiskManager,
    split_event_instant,
    strategy::{
        DefaultStrategy,
        algo::AlgoStrategy,
        cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::ClosePositionsStrategy,
        on_disconnect::{Disconnect, OnDisconnectStrategy},
        on_trading_disabled::OnTradingDisabled,
    },
};
use rustrade_data::{
    books::Level,
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::{book::OrderBookL1, candle::Candle, trade::PublicTrade},
};
use rustrade_execution::{
    AccountEvent, AccountEventKind, AccountSnapshot, CashFlow,
    client::mock::{MockExecutionConfig, VenueLatency},
    exchange::mock::SimulatedVenue,
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestAmend, OrderRequestCancel, OrderRequestOpen, RequestOpen},
    },
};
use rustrade_instrument::{
    Side, Underlying,
    asset::{AssetIndex, name::AssetNameExchange},
    corporate_action::{CorporateActionKind, SplitRatio},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        kind::{
            InstrumentKind,
            option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
        },
        quote::InstrumentQuoteAsset,
    },
};
use rustrade_integration::{
    channel::mpsc_unbounded, collection::none_one_or_many::NoneOneOrMany,
    collection::one_or_many::OneOrMany,
};

const EXCHANGE: ExchangeId = ExchangeId::Simulated;
/// The indices the instruments get, in the order of their internal names.
const CALL: InstrumentIndex = InstrumentIndex(0);
const SPY: InstrumentIndex = InstrumentIndex(1);

fn time(value: &str) -> Timestamp {
    value.parse().unwrap()
}

fn instruments() -> IndexedInstruments {
    let call = InstrumentKind::Option(OptionContract {
        contract_size: dec!(100),
        settlement_asset: "usd".into(),
        kind: OptionKind::Call,
        exercise: OptionExercise::American,
        settlement: OptionSettlement::Physical,
        expiry: time("2030-01-01T00:00:00Z"),
        strike: dec!(100),
    });
    let underlying = Underlying::new("spy", "usd");
    let instruments = IndexedInstruments::new([
        Instrument::new(
            EXCHANGE,
            "a_spy_call",
            "SPY_C100",
            underlying.clone(),
            InstrumentQuoteAsset::UnderlyingQuote,
            call,
            None,
        ),
        Instrument::spot(EXCHANGE, "b_spy_usd", "SPY", underlying, None),
    ]);
    assert_eq!(
        instruments.instruments()[SPY.0]
            .value
            .name_exchange
            .as_ref(),
        "SPY"
    );
    instruments
}

fn split(ratio: Decimal, effective_time: Timestamp) -> EngineEvent<DataKind> {
    EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: SPY,
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(ratio).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    }
}

/// Keeps the arguments of each `apply_split` call, and of the last `undo_split` call.
#[derive(Debug, Clone, Default, PartialEq)]
struct SplitsSeen(
    Vec<(Decimal, SplitRoundingPolicy, Timestamp)>,
    Option<(Option<Box<SplitsSeen>>, Decimal, Timestamp)>,
);

impl InstrumentDataState for SplitsSeen {
    type MarketEventKind = DataKind;

    fn price(&self) -> Option<Decimal> {
        None
    }

    fn apply_split(
        &mut self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) {
        self.0.push((ratio.get(), policy, effective_time));
    }

    fn undo_split(&mut self, before: Option<Self>, ratio: SplitRatio, effective_time: Timestamp) {
        self.1 = Some((before.map(Box::new), ratio.get(), effective_time));
    }
}

impl Processor<&MarketEvent<InstrumentIndex, DataKind>> for SplitsSeen {
    type Audit = ();
    fn process(&mut self, _: &MarketEvent<InstrumentIndex, DataKind>) {}
}

impl Processor<&AccountEvent> for SplitsSeen {
    type Audit = ();
    fn process(&mut self, _: &AccountEvent) {}
}

impl InFlightRequestRecorder for SplitsSeen {
    fn record_in_flight_cancel(&mut self, _: &OrderRequestCancel, _: Timestamp) {}
    fn record_in_flight_open(&mut self, _: &OrderRequestOpen, _: Timestamp) {}
    fn record_in_flight_amend(&mut self, _: &OrderRequestAmend, _: Timestamp) {}
}

/// The state of the equity, then of the option, after `actions`, checked to be the same in the
/// engine and in a replica fed its audit.
fn splits_seen(actions: &[EngineEvent<DataKind>]) -> [SplitsSeen; 2] {
    splits_seen_by(None, actions).0
}

/// As [`splits_seen`], by an engine restored from `checkpoint` if there is one, with the
/// checkpoint the engine then gives.
fn splits_seen_by(
    checkpoint: Option<EngineCheckpoint>,
    actions: &[EngineEvent<DataKind>],
) -> ([SplitsSeen; 2], EngineCheckpoint) {
    type State = EngineState<DefaultGlobalData, SplitsSeen>;
    let start = time("2026-01-14T00:00:00Z");
    let instruments = instruments();
    let builder =
        EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| SplitsSeen::default())
            .time_engine_start(start)
            .trading_state(TradingState::Disabled);
    let state: State = checkpoint
        .iter()
        .fold(builder, EngineStateBuilder::restored_checkpoint)
        .build();
    let (tx, _rx) = mpsc_unbounded::<ExecutionRequest>();
    let mut engine = Engine::new(
        HistoricalClock::new(start),
        state.clone(),
        MultiExchangeTxMap::from_iter([(EXCHANGE, Some(tx))]),
        InFlightDeadlines::default(),
        DefaultStrategy::<State>::default(),
        DefaultRiskManager::<State>::default(),
    );
    let mut replica = StateReplicaManager::new(
        AuditTick {
            event: state,
            context: EngineContext {
                time: start,
                sequence: Sequence(0),
            },
        },
        std::iter::empty::<
            AuditTick<
                EngineAudit<EngineEvent<DataKind>, rustrade::engine::EngineOutput<(), ()>>,
                EngineContext,
            >,
        >(),
    );

    for action in actions {
        engine.process(action.clone());
        replica.update_from_event::<(), ()>(action.clone(), &NoneOneOrMany::None);
    }

    let config = MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![],
            instruments: vec![],
        },
        VenueLatency::ZERO,
    );
    let checkpoint = EngineCheckpoint::new(
        SimulatedVenue::new(&config, Default::default()).checkpoint(),
        engine.state.position_checkpoints(ExchangeIndex(0)),
        engine.state.corporate_action_checkpoints(ExchangeIndex(0)),
    );
    let seen = [SPY, CALL].map(|instrument| {
        let seen = &engine.state.instruments.instrument_index(&instrument).data;
        let replayed = &replica
            .replica_engine_state()
            .instruments
            .instrument_index(&instrument)
            .data;
        assert_eq!(seen, replayed);
        seen.clone()
    });
    (seen, checkpoint)
}

/// Each state is told how the engine rounds that instrument's positions, which for an option is
/// never by the action's policy.
#[test]
fn a_split_is_applied_to_each_state_the_engine_adjusts() {
    let at = time("2026-01-15T08:00:00Z");
    assert_eq!(
        splits_seen(&[split(dec!(10), at)]),
        [
            SplitsSeen(vec![(dec!(10), SplitRoundingPolicy::Floor, at)], None),
            SplitsSeen(vec![(dec!(10), SplitRoundingPolicy::Fractional, at)], None),
        ]
    );
    // Not a whole-number forward split: the engine leaves the option as it is.
    assert_eq!(
        splits_seen(&[split(dec!(0.1), at)]),
        [
            SplitsSeen(vec![(dec!(0.1), SplitRoundingPolicy::Floor, at)], None),
            SplitsSeen::default(),
        ]
    );
}

/// Each state is given itself as it was before the split, with the split's own ratio and time, and
/// a state the split did not adjust is not called.
#[test]
fn an_undone_split_gives_each_state_it_adjusted_its_own_copy_back() {
    let at = time("2026-01-15T08:00:00Z");
    let undo = EngineEvent::CorporateAction {
        id: "undo".into(),
        instrument: SPY,
        kind: CorporateActionKind::UndoStockSplit { id: "split".into() },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time("2026-01-16T08:00:00Z"),
    };
    for (ratio, option_adjusted) in [(dec!(10), true), (dec!(0.1), false)] {
        let [equity, option] = splits_seen(&[split(ratio, at), undo.clone()]);
        let undone = Some((Some(Box::default()), ratio, at));
        assert_eq!(equity.1, undone, "{ratio}");
        assert_eq!(option.1, undone.filter(|_| option_adjusted), "{ratio}");

        // Restored in between, the engine has no copy to give.
        let (_, checkpoint) = splits_seen_by(None, &[split(ratio, at)]);
        let ([equity, option], _) = splits_seen_by(Some(checkpoint), std::slice::from_ref(&undo));
        let undone = Some((None, ratio, at));
        assert_eq!(equity, SplitsSeen(vec![], undone.clone()), "{ratio}");
        let undone = undone.filter(|_| option_adjusted);
        assert_eq!(option, SplitsSeen(vec![], undone), "{ratio}");
    }
}

type DailyState = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

/// Sells the whole position on the bar closing at the instant it holds.
#[derive(Debug)]
struct SellOnBar(Timestamp);

impl AlgoStrategy for SellOnBar {
    type State = DailyState;

    fn generate_algo_orders(
        &self,
        state: &DailyState,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel>,
        impl IntoIterator<Item = OrderRequestOpen>,
    ) {
        let spy = state.instruments.instrument_index(&SPY);
        let on_bar = spy.data.candle.is_some_and(|bar| bar.close_time == self.0);
        let sell = spy
            .position
            .positions
            .values()
            .next()
            .filter(|_| on_bar && spy.orders.values().next().is_none())
            .map(|position| market_order(Side::Sell, position.quantity_abs, "sell"));
        (std::iter::empty(), sell)
    }
}

impl ClosePositionsStrategy for SellOnBar {
    type State = DailyState;

    fn close_positions_requests<'a>(
        &'a self,
        _: &'a DailyState,
        _: &'a InstrumentFilter,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel> + 'a,
        impl IntoIterator<Item = OrderRequestOpen> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        (std::iter::empty(), std::iter::empty())
    }
}

impl CashFlowAttributionStrategy for SellOnBar {
    type State = DailyState;

    fn attribute_cash_flow(
        &mut self,
        _: &DailyState,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        None
    }
}

impl<Clock, State, Txs, Risk> OnDisconnectStrategy<Clock, State, Txs, Risk> for SellOnBar {
    type OnDisconnect = ();
    fn on_disconnect(_: &mut Engine<Clock, State, Txs, Self, Risk>, _: ExchangeId, _: Disconnect) {}
}

impl<Clock, State, Txs, Risk> OnTradingDisabled<Clock, State, Txs, Risk> for SellOnBar {
    type OnTradingDisabled = ();
    fn on_trading_disabled(_: &mut Engine<Clock, State, Txs, Self, Risk>) {}
}

fn market_order(side: Side, quantity: Decimal, cid: &str) -> OrderRequestOpen {
    OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: SPY,
            strategy: StrategyId::new("daily"),
            cid: ClientOrderId::new(cid),
        },
        state: RequestOpen::new(
            side,
            None,
            quantity,
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        ),
    }
}

/// The day's bar for SPY, flat at `price`, closing at `close`.
fn bar(close: Timestamp, price: Decimal) -> EngineEvent<DataKind> {
    let candle = Candle::new(close, price, price, price, price);
    market(close, SPY, DataKind::Candle(candle))
}

fn market(at: Timestamp, instrument: InstrumentIndex, kind: DataKind) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: at,
        time_received: at,
        exchange: EXCHANGE,
        instrument,
        kind,
    }))
}

type DailyEngine = SimEngine<
    DefaultGlobalData,
    DefaultInstrumentMarketData,
    SellOnBar,
    DefaultRiskManager<DailyState>,
>;

/// An engine and the one simulated venue it trades on, holding 10,000 in cash at `start`.
fn session(
    instruments: &IndexedInstruments,
    strategy: SellOnBar,
    start: Timestamp,
) -> (DailyEngine, SimStepper<DataKind>) {
    let config = MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![],
            instruments: vec![],
        },
        VenueLatency::ZERO,
    );
    let cash = StartBalance::new(AssetNameExchange::new("usd"), dec!(10_000));
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = SimExecutionBuilder::new(instruments)
        .add_venue_with_start(
            config,
            SimVenueOptions::default(),
            SimStart::new(vec![cash], vec![]),
        )
        .unwrap()
        .build();
    let clock = HistoricalClock::new(start);
    let state: DailyState = EngineStateBuilder::new(instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(start)
    .trading_state(TradingState::Enabled)
    .build();
    let engine = Engine::new(
        clock.clone(),
        state,
        execution_tx_map,
        InFlightDeadlines::default(),
        strategy,
        DefaultRiskManager::<DailyState>::default(),
    );
    (engine, SimStepper::new(venues, clock).unwrap())
}

/// The side, quantity and price of each fill the engine was told of, in order.
fn fills<Output>(
    audits: &[EngineAudit<EngineEvent<DataKind>, Output>],
) -> Vec<(Side, Decimal, Decimal)> {
    audits
        .iter()
        .filter_map(|audit| match audit {
            EngineAudit::Process(process) => match &process.event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::Trade(trade),
                    ..
                })) => Some((trade.side, trade.quantity, trade.price)),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// A venue prices from the last book it was given, as the engine does. A trade after the split is
/// not what either prices from, so both must hold the book restated: the option's, and the
/// equity's.
#[test]
fn after_a_split_the_venue_fills_at_the_price_the_engine_holds() {
    let at = |second: i64| time("2026-01-15T07:59:00Z") + SignedDuration::from_secs(second);
    for (instrument, cid) in [(SPY, "equity"), (CALL, "option")] {
        let (mut engine, mut stepper) = session(&instruments(), SellOnBar(Timestamp::MAX), at(0));
        let book = DataKind::OrderBookL1(OrderBookL1 {
            last_update_time: at(1),
            best_bid: Some(Level::new(dec!(9), dec!(1))),
            best_ask: Some(Level::new(dec!(11), dec!(1))),
        });
        let trade = DataKind::Trade(PublicTrade {
            id: "after".into(),
            price: dec!(6),
            amount: dec!(1),
            side: None,
        });
        for (second, event) in [
            (1, market(at(1), instrument, book)),
            (2, split(dec!(2), at(2))),
            (3, market(at(3), instrument, trade)),
        ] {
            stepper.step(&mut engine, at(second), [event]).unwrap();
        }
        let held = engine
            .state
            .instruments
            .instrument_index(&instrument)
            .data
            .price();
        assert_eq!(held, Some(dec!(5)), "{cid}");

        let mut order = market_order(Side::Buy, dec!(1), cid);
        order.key.instrument = instrument;
        engine.action(&Command::SendOpenRequests(OneOrMany::One(order)));
        let audits = stepper.settle(&mut engine).unwrap();

        assert_eq!(fills(&audits), [(Side::Buy, dec!(1), dec!(5))], "{cid}");
    }
}

/// The bar of the day before the split closes at the split date's midnight UTC. Were the split
/// stamped then too, it would go ahead of the bar, as it does in a backtest, and the strategy would
/// sell the 100 shares it held after the split at the 100 each traded at before it.
#[test]
fn a_daily_bar_strategy_sells_what_it_holds_on_the_last_bar_before_a_split() {
    let [bought, last, after] = [14, 15, 16].map(|day| time(&format!("2026-01-{day}T00:00:00Z")));
    let split_time = split_event_instant(date(2026, 1, 15)).unwrap();

    let (mut engine, mut stepper) = session(&instruments(), SellOnBar(last), bought);
    let mut audits = stepper
        .step(&mut engine, bought, [bar(bought, dec!(100))])
        .unwrap();
    engine.action(&Command::SendOpenRequests(OneOrMany::One(market_order(
        Side::Buy,
        dec!(10),
        "buy",
    ))));
    // The split is first, so the stable sort puts it ahead of a bar at its own instant, as a
    // backtest's merge does.
    let mut events = [
        (split_time, split(dec!(10), split_time)),
        (last, bar(last, dec!(100))),
        (after, bar(after, dec!(10))),
    ];
    events.sort_by_key(|(at, _)| *at);
    for instant in events.chunk_by(|a, b| a.0 == b.0) {
        let shown = instant.iter().map(|(_, event)| event.clone());
        audits.extend(stepper.step(&mut engine, instant[0].0, shown).unwrap());
    }

    assert_eq!(
        fills(&audits),
        [
            (Side::Buy, dec!(10), dec!(100)),
            (Side::Sell, dec!(10), dec!(100)),
        ]
    );
}
