#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

//! What a live or paper run records beyond what a simulated one does: an engine on a wall clock,
//! driven by a `System` or by a loop of the caller's own, whose streams can go down.
//!
//! The figures themselves are `test_recording`'s concern.

use jiff::Timestamp;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent,
    engine::{
        Engine, Processor,
        audit::{EngineAudit, ProcessAudit},
        clock::{EngineClock, TokioClock},
        execution_tx::MultiExchangeTxMap,
        in_flight::InFlightDeadlines,
        state::{
            EngineState,
            builder::EngineStateBuilder,
            connectivity::ConnectivityDimension::{self, Account, MarketData},
            global::DefaultGlobalData,
            instrument::data::DefaultInstrumentMarketData,
            position::PositionSeed,
        },
    },
    execution::{
        AccountStreamEvent,
        paper::{PaperMarketFeed, PaperOptions},
        sim::SimExecutionBuilder,
    },
    recording::{
        PnlRange, RecordedMarkKind, Recorder, Recording, RecordingEngine, RecordingOptions,
    },
    risk::DefaultRiskManager,
    strategy::DefaultStrategy,
    system::builder::{EngineFeedMode, SystemArgs, SystemBuilder},
};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::trade::PublicTrade,
};
use rustrade_execution::{
    AccountEvent, AccountEventKind, AccountSnapshot, InstrumentAccountSnapshot,
    balance::{AssetBalance, Balance},
    client::mock::{MockExecutionConfig, VenueLatency},
    error::{
        AccountReinitFailure, AccountStreamInitError, ClientError, ConnectivityError, OrderError,
    },
    fee::{FeeModelConfig, PercentageFeeModel},
    fill_recovery::{FillRecoveryFailure, FillRecoveryGap, FillRecoveryScope},
    order::{
        OrderEvent, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId},
        request::{OrderRequestOpen, RequestOpen},
    },
    position::PositionReport,
    trade::{AssetFees, Trade, TradeId},
};
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::InstrumentIndex,
    test_utils::instrument,
};
use rustrade_integration::collection::{one_or_many::OneOrMany, snapshot::Snapshot};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;
/// Not one of the engine's.
const UNTRACKED: ExchangeId = ExchangeId::Kraken;
const BTC: InstrumentIndex = InstrumentIndex(0);

type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
type Strategy = DefaultStrategy<State>;
type Risk = DefaultRiskManager<State>;
type Event = EngineEvent<DataKind>;

/// A wall clock set by hand, back as well as forward, which events do not move.
#[derive(Debug, Clone)]
struct WallClock(Arc<Mutex<Timestamp>>);

impl WallClock {
    fn set(&self, secs: i64) {
        *self.0.lock().unwrap() = at(secs);
    }
}

impl EngineClock for WallClock {
    fn time(&self) -> Timestamp {
        *self.0.lock().unwrap()
    }
}

impl<Event> Processor<&Event> for WallClock {
    type Audit = ();

    fn process(&mut self, _: &Event) -> Self::Audit {}
}

fn at(secs: i64) -> Timestamp {
    Timestamp::from_second(1_700_000_000 + secs).unwrap()
}

fn instruments() -> IndexedInstruments {
    IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")])
}

fn usdt() -> AssetIndex {
    instruments().instruments()[BTC.0].value.underlying.quote
}

/// A paper venue's account of 1,000 usdt, 50 ms away each way, charging 0.1%.
fn config() -> MockExecutionConfig {
    let usdt = AssetBalance {
        asset: AssetNameExchange::new("usdt"),
        balance: Balance::new(dec!(1_000), dec!(1_000)),
        time_exchange: at(0),
    };
    let account = AccountSnapshot {
        exchange: EXCHANGE,
        balances: vec![usdt],
        instruments: vec![],
    };
    let latency = VenueLatency::round_trip(Duration::from_millis(100));
    MockExecutionConfig::new(EXCHANGE, account, latency).with_fee_model(FeeModelConfig::Percentage(
        PercentageFeeModel::new(dec!(0.001)),
    ))
}

/// An engine for events given by hand, holding `quantity` btc from 100, short when negative, and
/// its clock at 0.
fn engine(
    quantity: Decimal,
) -> (
    Engine<WallClock, State, MultiExchangeTxMap, Strategy, Risk>,
    WallClock,
) {
    let instruments = instruments();
    let name = instruments.instruments()[BTC.0].value.name_internal.clone();
    let side = if quantity.is_sign_negative() {
        Side::Sell
    } else {
        Side::Buy
    };
    let seeds = (!quantity.is_zero())
        .then(|| PositionSeed::new(name, side, quantity.abs(), dec!(100), at(-60)));
    let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(at(0))
    .positions(seeds)
    .try_build()
    .unwrap();
    let execution = SimExecutionBuilder::new(&instruments)
        .add_venue(config())
        .unwrap()
        .build();
    let clock = WallClock(Arc::new(Mutex::new(at(0))));
    let engine = Engine::new(
        clock.clone(),
        state,
        execution.execution_tx_map,
        InFlightDeadlines::default(),
        Strategy::default(),
        Risk::default(),
    );
    (engine, clock)
}

fn price_at(
    exchange: ExchangeId,
    time: Timestamp,
    price: Decimal,
) -> MarketStreamEvent<InstrumentIndex, DataKind> {
    MarketStreamEvent::Item(MarketEvent {
        time_exchange: time,
        time_received: time,
        exchange,
        instrument: BTC,
        kind: DataKind::Trade(PublicTrade {
            id: "print".into(),
            price,
            amount: dec!(1),
            side: None,
        }),
    })
}

/// Printed by the venue at `secs` on its own clock. The engine takes no price older than its last.
fn price(secs: i64, price: Decimal) -> Event {
    EngineEvent::Market(price_at(EXCHANGE, at(secs), price))
}

fn account(
    kind: AccountEventKind<ExchangeIndex, AssetIndex, InstrumentIndex>,
) -> AccountStreamEvent {
    AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind,
    })
}

fn fill(id: &str, side: Side, quantity: Decimal, price: Decimal) -> AccountStreamEvent {
    account(AccountEventKind::Trade(Trade::new(
        TradeId::new(id),
        OrderId::new(id),
        BTC,
        StrategyId::new("live"),
        at(0),
        side,
        price,
        quantity,
        None,
        AssetFees::new(usdt(), dec!(0), Some(dec!(0))),
    )))
}

fn usdt_balance(total: Decimal) -> AccountStreamEvent {
    account(AccountEventKind::BalanceSnapshot(Snapshot(AssetBalance {
        asset: usdt(),
        balance: Balance::new(total, total),
        time_exchange: at(0),
    })))
}

/// The venue says it holds no btc.
fn flat_at_venue() -> AccountStreamEvent {
    let mut btc = InstrumentAccountSnapshot::new(BTC, vec![], false, PositionReport::Flat, None);
    btc.position = PositionReport::Flat;
    account(AccountEventKind::Snapshot(AccountSnapshot {
        exchange: ExchangeIndex(0),
        balances: vec![],
        instruments: vec![btc],
    }))
}

fn reinit_failed() -> AccountStreamEvent {
    let error = ClientError::Connectivity(ConnectivityError::Timeout);
    let failure = AccountReinitFailure::new(1, AccountStreamInitError::Client(error));
    account(AccountEventKind::ReinitFailed(failure))
}

/// The answer to a cancel, which does not travel on the account stream.
fn cancel_refused() -> AccountStreamEvent {
    let key = OrderKey {
        exchange: ExchangeIndex(0),
        instrument: BTC,
        strategy: StrategyId::new("live"),
        cid: ClientOrderId::new("gone"),
    };
    let state = Err(OrderError::Connectivity(ConnectivityError::Timeout));
    account(AccountEventKind::OrderCancelled(OrderEvent { key, state }))
}

fn recovery_gap() -> FillRecoveryGap<InstrumentIndex> {
    FillRecoveryGap::new(
        FillRecoveryScope::AllInstruments,
        at(1),
        at(2),
        1,
        FillRecoveryFailure::TimedOut { timeout_secs: 30 },
    )
}

/// Process each event with the clock at its second, in a `RecordingEngine`.
fn recorded(
    quantity: Decimal,
    options: RecordingOptions,
    events: impl IntoIterator<Item = (i64, Event)>,
) -> Recording {
    let (engine, clock) = engine(quantity);
    let mut engine = RecordingEngine::new(engine, options);
    for (secs, event) in events {
        clock.set(secs);
        engine.process(event);
    }
    engine.finish().1
}

fn marks(recording: &Recording) -> Vec<(Timestamp, RecordedMarkKind)> {
    let marks = recording.marks.iter();
    marks.map(|mark| (mark.time, mark.kind.clone())).collect()
}

fn down(stream: ConnectivityDimension) -> RecordedMarkKind {
    let exchange = ExchangeIndex(0);
    RecordedMarkKind::StreamDown { exchange, stream }
}

fn up(stream: ConnectivityDimension) -> RecordedMarkKind {
    let exchange = ExchangeIndex(0);
    RecordedMarkKind::StreamUp { exchange, stream }
}

/// A paper `System` buys at 100 and sells at 90, its market stream down for a minute between.
#[tokio::test(start_paused = true)]
async fn a_paper_system_hands_back_what_it_recorded() {
    let instruments = instruments();
    let clock = TokioClock::starting_at(at(0));
    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let (tap, feed) = PaperMarketFeed::tap(market_rx);
    let system = SystemBuilder::new(SystemArgs::new(
        &instruments,
        vec![],
        clock,
        Strategy::default(),
        Risk::default(),
        tap,
        DefaultGlobalData,
        |_| DefaultInstrumentMarketData::default(),
    ))
    // The default runs the engine on a blocking thread, while which tokio's paused clock stands.
    .engine_feed_mode(EngineFeedMode::Stream)
    .paper_venue(config(), PaperOptions::default(), &feed)
    .build::<Event, _>()
    .unwrap()
    .with_recording(RecordingOptions::default())
    .init()
    .await
    .unwrap();

    let wait = |millis| tokio::time::sleep(Duration::from_millis(millis));
    let print = |price| {
        let event = price_at(EXCHANGE, clock.time(), price);
        market_tx.unbounded_send(event).unwrap();
    };
    let send = |side, cid| {
        let key = OrderKey {
            exchange: ExchangeIndex(0),
            instrument: BTC,
            strategy: StrategyId::new("paper"),
            cid: ClientOrderId::new(cid),
        };
        let state = RequestOpen::new(
            side,
            None,
            dec!(1),
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        );
        let request: OrderRequestOpen = OrderEvent { key, state };
        system.send_open_requests(OneOrMany::One(request));
    };
    wait(1_000).await;
    print(dec!(100));
    wait(100).await;
    send(Side::Buy, "buy");
    wait(900).await;
    print(dec!(110));
    wait(1_000).await;
    let reconnecting = MarketStreamEvent::Reconnecting(EXCHANGE);
    market_tx.unbounded_send(reconnecting).unwrap();
    wait(60_000).await;
    print(dec!(90));
    wait(1_000).await;
    send(Side::Sell, "sell");
    wait(1_000).await;
    let (engine, _) = system.shutdown().await.unwrap();
    let (engine, recording) = engine.finish();

    let fills = recording.fills.iter();
    assert_eq!(
        fills
            .map(|fill| (fill.trade.side, fill.trade.price, fill.quantity_after))
            .collect::<Vec<_>>(),
        [
            (Side::Buy, dec!(100), dec!(1)),
            (Side::Sell, dec!(90), dec!(0))
        ]
    );
    let pnl = recording.pnl.iter().map(|sample| sample.net.close);
    // Fees of 0.1 and 0.09. No sample is taken part way through a fill.
    assert_eq!(
        pnl.collect::<Vec<_>>(),
        [dec!(-0.1), dec!(9.9), dec!(-10.1), dec!(-10.19)]
    );
    let seconds = |time: Timestamp| time.duration_since(at(0)).as_secs();
    let marked = marks(&recording).into_iter();
    assert_eq!(
        marked
            .map(|(time, kind)| (seconds(time), kind))
            .collect::<Vec<_>>(),
        [(3, down(MarketData)), (63, up(MarketData))]
    );
    assert_eq!(recording.capital(usdt()), Some(dec!(1_000)));
    let held = &engine.state.instruments.instrument_index(&BTC).position;
    assert!(held.positions.is_empty());
}

/// Set back from 2 to -3, the clock reads times already recorded. The prices seen until it is past
/// 2 again are in the sample of 2: a fall to 50 is not lost, and no two samples share a time.
#[test]
fn a_clock_set_back_loses_no_drawdown() {
    let prices = [
        (1, dec!(100)),
        (2, dec!(110)),
        (-3, dec!(50)),
        (-2, dec!(120)),
        // Where it already was.
        (2, dec!(115)),
        (3, dec!(116)),
    ];
    let events = || {
        (1..)
            .zip(prices)
            .map(|(venue, (clock, at))| (clock, price(venue, at)))
    };
    let run = |options| recorded(dec!(1), options, events());
    let figures = |net: PnlRange| [net.close, net.high, net.low, net.drawdown];

    let recording = run(RecordingOptions::default());
    let samples = recording.pnl.iter();
    let expected = [
        (at(0), [dec!(0); 4]),
        (at(1), [dec!(0); 4]),
        (at(2), [dec!(15), dec!(20), dec!(-50), dec!(60)]),
        (at(3), [dec!(16), dec!(16), dec!(16), dec!(4)]),
    ];
    assert_eq!(
        samples
            .map(|sample| (sample.time, figures(sample.net)))
            .collect::<Vec<_>>(),
        expected
    );
    let positions = recording.positions.iter();
    assert_eq!(
        positions
            .map(|sample| (sample.time, figures(sample.net)))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(recording.time_end, at(3));

    let interval = RecordingOptions::default().with_interval(Duration::from_secs(60));
    let worst = run(interval).max_drawdown(usdt()).unwrap();
    assert_eq!(worst.amount, dec!(60));
}

/// A balance that changes while the clock is behind is written once, as it last was.
#[test]
fn a_balance_changed_while_the_clock_is_behind_is_written_once() {
    let totals = [(2, dec!(10)), (-3, dec!(20)), (-2, dec!(30)), (3, dec!(40))];
    let events = totals.map(|(secs, total)| (secs, EngineEvent::Account(usdt_balance(total))));
    let recording = recorded(dec!(0), RecordingOptions::default(), events);
    let balances = recording.balances.iter();
    assert_eq!(
        balances
            .map(|sample| (sample.time, sample.balance.total))
            .collect::<Vec<_>>(),
        [(at(2), dec!(30)), (at(3), dec!(40))]
    );
}

/// A loop that calls the engine's methods itself records what one processing every event does.
#[test]
fn a_callers_own_loop_records_what_a_recording_engine_does() {
    let events: [(i64, Event); 9] = [
        (1, price(1, dec!(100))),
        (
            2,
            EngineEvent::Account(fill("a", Side::Buy, dec!(2), dec!(100))),
        ),
        (2, EngineEvent::Account(usdt_balance(dec!(800)))),
        (
            3,
            EngineEvent::Account(AccountStreamEvent::Reconnecting(EXCHANGE)),
        ),
        (4, price(4, dec!(90))),
        (
            5,
            EngineEvent::Account(account(
                AccountEventKind::FillRecoveryGaveUp(recovery_gap()),
            )),
        ),
        (6, EngineEvent::Account(flat_at_venue())),
        (
            7,
            EngineEvent::Account(fill("b", Side::Sell, dec!(3), dec!(95))),
        ),
        (8, price(8, dec!(97))),
    ];
    let (mut engine, clock) = engine(dec!(1));
    let mut recorder = Recorder::new(RecordingOptions::default(), &engine);
    for (secs, event) in events.clone() {
        clock.set(secs);
        let audit = match event {
            EngineEvent::Account(event) => {
                let output = engine.update_from_account_stream(&event);
                let event = EngineEvent::Account(event);
                EngineAudit::Process(ProcessAudit::with_account_update(event, output))
            }
            event => engine.process(event),
        };
        recorder.record(&engine, &[audit]);
    }
    let recording = recorder.finish();

    assert_eq!(recording.fills.len(), 2);
    assert_eq!(recording.exits.len(), 1);
    assert_eq!(recording.marks.len(), 4);
    assert_eq!(
        recording,
        recorded(dec!(1), RecordingOptions::default(), events)
    );
}

#[test]
fn a_stream_is_marked_once_as_it_goes_down_and_once_as_it_is_back() {
    let market = |exchange| EngineEvent::Market(MarketStreamEvent::Reconnecting(exchange));
    let events: [(i64, Event); 13] = [
        // Up from the start, so neither is marked.
        (1, price(1, dec!(100))),
        (1, EngineEvent::Account(usdt_balance(dec!(10)))),
        (2, market(EXCHANGE)),
        (3, market(EXCHANGE)),
        (4, market(UNTRACKED)),
        // The account stream, which is up, says nothing of the market's.
        (4, EngineEvent::Account(usdt_balance(dec!(15)))),
        (
            5,
            EngineEvent::Account(AccountStreamEvent::Reconnecting(EXCHANGE)),
        ),
        // An attempt to open it again fails, and an order is answered: it is still down.
        (6, EngineEvent::Account(reinit_failed())),
        (6, EngineEvent::Account(cancel_refused())),
        (6, EngineEvent::Account(flat_at_venue())),
        (
            7,
            EngineEvent::Market(price_at(UNTRACKED, at(0), dec!(101))),
        ),
        (8, price(8, dec!(102))),
        (9, price(9, dec!(103))),
    ];
    let recording = recorded(dec!(0), RecordingOptions::default(), events);
    assert_eq!(
        marks(&recording),
        [
            (at(2), down(MarketData)),
            (at(5), down(Account)),
            (at(6), up(Account)),
            (at(8), up(MarketData)),
        ]
    );
}

#[test]
fn what_may_be_missing_or_wrong_is_marked() {
    let gave_up = account(AccountEventKind::FillRecoveryGaveUp(recovery_gap()));
    let events = [
        (1, EngineEvent::Account(gave_up)),
        (2, EngineEvent::Account(flat_at_venue())),
    ];
    let recording = recorded(dec!(3), RecordingOptions::default(), events);
    let [
        (gave_up_at, gave_up),
        (drift_at, RecordedMarkKind::PositionDrift(drift)),
    ] = &marks(&recording)[..]
    else {
        panic!("{:#?}", recording.marks);
    };
    assert_eq!((*gave_up_at, *drift_at), (at(1), at(2)));
    let exchange = ExchangeIndex(0);
    let gap = recovery_gap();
    assert_eq!(
        *gave_up,
        RecordedMarkKind::FillRecoveryGaveUp { exchange, gap }
    );
    assert_eq!(drift.instrument, BTC);
    assert_eq!(
        (drift.quantity_engine, drift.quantity_venue),
        (dec!(3), dec!(0))
    );
    let json = serde_json::to_string(&recording).unwrap();
    assert_eq!(serde_json::from_str::<Recording>(&json).unwrap(), recording);
}

/// A mark of a kind added later is kept as unknown, rather than the recording refused.
#[test]
fn a_mark_of_a_newer_kind_still_loads() {
    let events = [(
        1,
        EngineEvent::Account(AccountStreamEvent::Reconnecting(EXCHANGE)),
    )];
    let recording = recorded(dec!(0), RecordingOptions::default(), events);
    let mut stored = serde_json::to_value(&recording).unwrap();
    let marks_stored = stored["marks"].as_array_mut().unwrap();
    for kind in [
        serde_json::json!({"Later": {"why": [1, 2]}}),
        "Later".into(),
    ] {
        marks_stored.push(serde_json::json!({"time": at(2), "kind": kind}));
    }
    let loaded = serde_json::from_value::<Recording>(stored).unwrap();
    let unknown = (at(2), RecordedMarkKind::Unknown);
    assert_eq!(
        marks(&loaded),
        [(at(1), down(Account)), unknown.clone(), unknown]
    );
    let again = serde_json::to_string(&loaded).unwrap();
    assert_eq!(serde_json::from_str::<Recording>(&again).unwrap(), loaded);
}

#[test]
fn a_recording_starts_with_the_positions_the_engine_held() {
    let recording = recorded(dec!(3), RecordingOptions::default(), []);
    let [held] = &recording.opening_positions[..] else {
        panic!("{:#?}", recording.opening_positions);
    };
    assert_eq!((held.instrument, held.quantity), (BTC, dec!(3)));
    assert_eq!(
        (held.price_entry_average, held.time_enter),
        (dec!(100), at(-60))
    );
    assert_eq!((held.realised, held.carry), (dec!(0), dec!(0)));

    let short = recorded(dec!(-3), RecordingOptions::default(), []);
    assert_eq!(short.opening_positions[0].quantity, dec!(-3));

    let flat = recorded(dec!(0), RecordingOptions::default(), []);
    assert_eq!(flat.opening_positions, []);
}

/// Thinned to a minute, a run has a sample at each fill too when asked, and the same drawdown.
#[test]
fn fills_are_sampled_within_an_interval_when_asked() {
    let events: [(i64, Event); 5] = [
        (1, price(1, dec!(100))),
        (10, price(10, dec!(90))),
        (
            20,
            EngineEvent::Account(fill("a", Side::Sell, dec!(1), dec!(95))),
        ),
        (30, price(30, dec!(80))),
        (40, price(40, dec!(85))),
    ];
    let minute = RecordingOptions::default().with_interval(Duration::from_secs(60));
    let times = |recording: &Recording| {
        let samples = recording.positions.iter();
        samples
            .map(|sample| (sample.time.duration_since(at(0)).as_secs(), sample.quantity))
            .collect::<Vec<_>>()
    };
    let thinned = recorded(dec!(2), minute.clone(), events.clone());
    // 1,700,000,000 is 20 seconds into its minute, whose end is in it.
    assert_eq!(times(&thinned), [(40, dec!(1))]);
    let filled = recorded(dec!(2), minute.with_fill_samples(), events);
    assert_eq!(times(&filled), [(20, dec!(1)), (40, dec!(1))]);
    assert_eq!(filled.max_drawdown(usdt()), thinned.max_drawdown(usdt()));
    assert_eq!(filled.pnl.len(), 2);
}
