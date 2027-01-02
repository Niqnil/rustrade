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
        PnlRange, RebuildError, Record, RecordKind, RecordRefused, RecordSink, RecordedMarkKind,
        Recorder, Recording, RecordingEngine, RecordingOptions, RunId,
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
    AccountConnection, AccountEvent, AccountEventKind, AccountSnapshot, InstrumentAccountSnapshot,
    balance::{AssetBalance, Balance},
    cash_flow::{CashFlow, CashFlowKind},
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
    test_utils::{
        instrument,
        logs::{Logged, capture},
    },
};
use rustrade_integration::collection::{one_or_many::OneOrMany, snapshot::Snapshot};
use std::{
    collections::BTreeSet,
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

/// A connection the client restores itself is an outage in the recording too, marked once.
#[test]
fn a_connection_the_client_restores_is_marked_down_and_up() {
    // States no position, so that none differs from the engine's.
    let snapshot = || {
        EngineEvent::Account(account(AccountEventKind::Snapshot(AccountSnapshot {
            exchange: ExchangeIndex(0),
            balances: vec![],
            instruments: vec![],
        })))
    };
    let report =
        |connection| EngineEvent::Account(account(AccountEventKind::Connection(connection)));
    let recording = recorded(
        dec!(1),
        RecordingOptions::default(),
        [
            (1, snapshot()),
            (2, report(AccountConnection::Lost)),
            (3, EngineEvent::Account(usdt_balance(dec!(800)))),
            (4, report(AccountConnection::Restored)),
            (5, report(AccountConnection::Lost)),
            (
                6,
                EngineEvent::Account(AccountStreamEvent::Reconnecting(EXCHANGE)),
            ),
            (7, snapshot()),
        ],
    );
    assert_eq!(
        marks(&recording),
        [
            (at(2), down(Account)),
            (at(4), up(Account)),
            (at(5), down(Account)),
            (at(7), up(Account)),
        ]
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
        (5, EngineEvent::Account(reinit_failed())),
        (5, EngineEvent::Account(cancel_refused())),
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

/// Every kind of thing there is to record, from a position held with no price, with the clock at
/// each event's second.
fn eventful() -> Vec<(i64, Event)> {
    let flow = CashFlow::new(
        CashFlowKind::Funding {
            rate: None,
            position_quantity: None,
        },
        usdt(),
        dec!(-2),
        Some(BTC),
        at(4),
        None,
    );
    let opened_with = AccountSnapshot {
        exchange: ExchangeIndex(0),
        balances: vec![AssetBalance {
            asset: usdt(),
            balance: Balance::new(dec!(500), dec!(500)),
            time_exchange: at(0),
        }],
        instruments: vec![],
    };
    vec![
        (1, account(AccountEventKind::Snapshot(opened_with)).into()),
        (2, price(2, dec!(110))),
        (3, fill("more", Side::Buy, dec!(1), dec!(105)).into()),
        (4, account(AccountEventKind::CashFlow(flow)).into()),
        (5, usdt_balance(dec!(393)).into()),
        (6, AccountStreamEvent::Reconnecting(EXCHANGE).into()),
        (7, price(7, dec!(90))),
        (8, flat_at_venue().into()),
        (9, fill("out", Side::Sell, dec!(2), dec!(95)).into()),
        (30, price(30, dec!(96))),
    ]
}

/// Records `events` one way and the other: in memory, and as records.
fn both_ways(options: &RecordingOptions, events: &[(i64, Event)]) -> (Recording, Vec<Record>) {
    let whole = recorded(dec!(1), options.clone(), events.iter().cloned());

    let mut records = Vec::new();
    let sink = |record| {
        records.push(record);
        Ok(())
    };
    let (engine, clock) = engine(dec!(1));
    let mut engine = RecordingEngine::with_sink(engine, options.clone(), sink);
    for (secs, event) in events {
        clock.set(*secs);
        engine.process(event.clone());
    }
    assert_eq!(engine.recorder().refused(), 0);
    drop(engine.finish());
    (whole, records)
}

fn live() -> RecordingOptions {
    RecordingOptions::default().with_run_id(RunId::new("live-1"))
}

/// The names the kinds of record are stored under, `Unknown` aside.
const KINDS: [&str; 11] = [
    "Balance",
    "CashFlow",
    "Exit",
    "Fill",
    "Finished",
    "Mark",
    "OpeningBalance",
    "OpeningPnl",
    "Pnl",
    "Position",
    "Started",
];

/// The name a record's kind is stored under.
fn stored_kind(record: &Record) -> String {
    match &serde_json::to_value(record).unwrap()["kind"] {
        serde_json::Value::String(name) => name.clone(),
        kind => kind.as_object().unwrap().keys().next().unwrap().clone(),
    }
}

/// Stored as JSON, out of order and some of them twice, the records give the recording the run has
/// in memory.
#[test]
fn records_make_the_recording_the_run_has_in_memory() {
    let interval = live().with_interval(Duration::from_secs(4));
    for options in [live(), interval.clone(), interval.with_fill_samples()] {
        let (whole, records) = both_ways(&options, &eventful());

        let kinds = records.iter().map(stored_kind).collect::<Vec<_>>();
        assert_eq!(kinds.first().unwrap(), "Started");
        assert_eq!(kinds.last().unwrap(), "Finished");
        let kinds = kinds.into_iter().collect::<BTreeSet<_>>();
        assert_eq!(kinds, BTreeSet::from(KINDS.map(String::from)));
        assert!(
            records
                .iter()
                .map(|record| record.sequence)
                .eq(0..records.len() as u64)
        );
        assert!(records.is_sorted_by_key(|record| record.time));
        assert!(records.iter().all(|record| record.run_id == options.run_id));

        let stored = records.iter().rev().chain(&records[..5]);
        let stored = stored.map(|record| serde_json::to_string(record).unwrap());
        let read = stored.map(|json| serde_json::from_str::<Record>(&json).unwrap());
        let rebuilt = Recording::from_records(read).unwrap();
        assert_eq!(rebuilt.recording, whole);
        assert_eq!(
            (rebuilt.finished, rebuilt.missing, rebuilt.unknown),
            (true, 0, 0)
        );
    }
}

/// Stored records outlive the version that wrote them. These of format 1 have one of every kind:
/// they must go on loading, and a change to a field's name or form fails here. One that no longer
/// loads is no error but reads as unknown, and a run whose start does is lost.
#[test]
fn stored_records_of_format_1_load() {
    let stored = include_str!("data/records_format_1.jsonl");
    let mut records = Vec::new();
    for line in stored.lines() {
        let record = serde_json::from_str::<Record>(line).unwrap();
        assert!(!matches!(record.kind, RecordKind::Unknown), "{line}");
        let stored = serde_json::from_str::<serde_json::Value>(line).unwrap();
        assert_eq!(serde_json::to_value(&record).unwrap(), stored);
        records.push(record);
    }
    let kinds = records.iter().map(stored_kind);
    assert_eq!(
        kinds.collect::<BTreeSet<_>>(),
        BTreeSet::from(KINDS.map(String::from))
    );
    let rebuilt = Recording::from_records(records).unwrap();
    assert_eq!(
        (rebuilt.finished, rebuilt.missing, rebuilt.unknown),
        (true, 0, 0)
    );
}

/// Without its last records, as a crash leaves them, and two more.
#[test]
fn a_recording_made_from_some_of_the_records_says_what_is_missing() {
    let (whole, mut records) = both_ways(&live(), &eventful());
    assert!(matches!(records.pop().unwrap().kind, RecordKind::Finished));
    let fill = |record: &Record| matches!(record.kind, RecordKind::Fill(_));
    records.remove(records.iter().position(fill).unwrap());
    let mark = |record: &Record| matches!(record.kind, RecordKind::Mark(_));
    records.remove(records.iter().position(mark).unwrap());

    let rebuilt = Recording::from_records(records).unwrap();
    assert_eq!(
        (rebuilt.finished, rebuilt.missing, rebuilt.unknown),
        (false, 2, 0)
    );
    assert_eq!(rebuilt.recording.fills, whole.fills[1..]);
    assert_eq!(rebuilt.recording.marks, whole.marks[1..]);
    assert_eq!(rebuilt.recording.pnl, whole.pnl);
    // The price of 30 left nothing to record: only the lost record of the finish was of then.
    assert_eq!(
        (rebuilt.recording.time_end, whole.time_end),
        (at(9), at(30))
    );
}

/// A kind a later version adds, and a known one holding what this version cannot read.
#[test]
fn a_record_this_version_cannot_read_is_counted_and_left_out() {
    let (whole, records) = both_ways(&live(), &eventful());
    let is_fill = |record: &Record| matches!(record.kind, RecordKind::Fill(_));
    let damaged = records.iter().position(is_fill).unwrap();
    let last = records.len() - 1;
    let stored = records.iter().enumerate().map(|(index, record)| {
        let mut record = serde_json::to_value(record).unwrap();
        if index == damaged {
            record["kind"]["Fill"]["quantity_after"] = "many".into();
        } else if index == last {
            record["kind"] = serde_json::json!({ "Rebalanced": { "to": 3 } });
        }
        serde_json::from_value::<Record>(record).unwrap()
    });
    let rebuilt = Recording::from_records(stored).unwrap();
    assert_eq!(
        (rebuilt.finished, rebuilt.missing, rebuilt.unknown),
        (false, 0, 2)
    );
    assert_eq!(rebuilt.recording.fills, whole.fills[1..]);
    assert_eq!(rebuilt.recording.exits, whole.exits);
    assert_eq!(rebuilt.recording.time_end, whole.time_end);
}

#[test]
fn records_that_are_not_one_whole_run_are_refused() {
    let run = |id| both_ways(&live().with_run_id(RunId::new(id)), &eventful()).1;
    let records = run("a");
    let refused = |records: Vec<Record>| Recording::from_records(records).unwrap_err();

    assert_eq!(refused(vec![]), RebuildError::NoStart);
    assert_eq!(refused(records[1..].to_vec()), RebuildError::NoStart);
    let id = |id| Some(RunId::new(id));
    assert_eq!(
        refused([records.clone(), run("b")].concat()),
        RebuildError::SeveralRuns(id("a"), id("b"))
    );
    assert_eq!(
        RebuildError::SeveralRuns(id("a"), None).to_string(),
        "the records are of more than one run: a and one with no id"
    );

    // Another run given the same id, which did something else from its first event on.
    let options = live().with_run_id(RunId::new("a"));
    let (_, other) = both_ways(&options, &[(1, price(1, dec!(7)))]);
    let differ = records.iter().zip(&other).position(|(one, two)| one != two);
    assert_eq!(
        refused([records.clone(), other].concat()),
        RebuildError::Conflict(differ.unwrap() as u64)
    );

    // One that starts a run again.
    let mut again = records.clone();
    again.push(records[0].clone());
    let last = again.len() - 1;
    again[last].sequence = last as u64;
    assert_eq!(refused(again), RebuildError::Conflict(last as u64));

    let mut newer = records;
    let RecordKind::Started(start) = &mut newer[0].kind else {
        panic!("a run begins with its start")
    };
    start.format += 1;
    let refused = refused(newer);
    assert_eq!(refused, RebuildError::NewerFormat(2));
    assert!(refused.to_string().contains("format 2 is newer than 1"));
}

/// Takes what it is told to, and keeps it.
#[derive(Debug)]
struct Picky {
    taken: Vec<Record>,
    takes: fn(&Record) -> bool,
}

impl RecordSink for Picky {
    fn take_record(&mut self, record: Record) -> Result<(), RecordRefused> {
        if !(self.takes)(&record) {
            return Err(RecordRefused);
        }
        self.taken.push(record);
        Ok(())
    }
}

/// Record the eventful run with a sink that takes what it is told to: what it took, how many it had
/// refused before the finish, and the warnings of it.
fn recorded_by(takes: fn(&Record) -> bool) -> (Vec<Record>, u64, Vec<Logged>) {
    let ((taken, refused), mut logged) = capture(|| {
        let (engine, clock) = engine(dec!(1));
        let taken = vec![];
        let mut engine = RecordingEngine::with_sink(engine, live(), Picky { taken, takes });
        for (secs, event) in eventful() {
            clock.set(secs);
            engine.process(event);
        }
        let refused = engine.recorder().refused();
        (engine.finish().1.taken, refused)
    });
    logged.retain(|event| event.message().contains("the sink refused"));
    (taken, refused, logged)
}

/// Refusing neither stops the run nor changes what else is recorded, and it shows: in the count, in
/// the gap, and in a warning at the first and one at the end.
#[test]
fn a_record_the_sink_refuses_is_counted_and_leaves_a_gap() {
    let (whole, records) = both_ways(&live(), &eventful());
    assert_eq!(recorded_by(|_| true), (records.clone(), 0, vec![]));

    let takes =
        |record: &Record| !matches!(record.kind, RecordKind::Fill(_) | RecordKind::Finished);
    let (taken, refused, warnings) = recorded_by(takes);
    assert_eq!(refused, 2);
    let expected = records.iter().filter(|record| takes(record)).cloned();
    assert_eq!(taken, expected.collect::<Vec<_>>());
    let [first, total] = &warnings[..] else {
        panic!("one at the first, one at the end: {warnings:#?}")
    };
    let sequence = records.iter().position(|record| !takes(record)).unwrap();
    assert_eq!(first.level, tracing::Level::WARN);
    assert_eq!(first.fields[1..], [("sequence", sequence.to_string())]);
    // The finish was refused too.
    let of_all = [
        ("refused", "3".into()),
        ("records", records.len().to_string()),
    ];
    assert_eq!(total.level, tracing::Level::WARN);
    assert_eq!(total.fields[1..], of_all);

    let rebuilt = Recording::from_records(taken).unwrap();
    assert_eq!((rebuilt.finished, rebuilt.missing), (false, 2));
    assert!(rebuilt.recording.fills.is_empty());
    assert_eq!(rebuilt.recording.pnl, whole.pnl);
}

/// The sample of 0 to 10 is handed over at the first event after 10, though that changes nothing,
/// not at the next change.
#[test]
fn an_intervals_sample_is_handed_over_once_the_interval_is_past() {
    let (tx, rx) = std::sync::mpsc::channel::<Record>();
    let sink = move |record| tx.send(record).map_err(|_| RecordRefused);
    let (engine, clock) = engine(dec!(1));
    let interval = live().with_interval(Duration::from_secs(10));
    let mut engine = RecordingEngine::with_sink(engine, interval, sink);
    let mut samples_after = |secs, event| {
        clock.set(secs);
        engine.process(event);
        let samples = rx.try_iter().filter_map(|record| match record.kind {
            RecordKind::Pnl(sample) => Some((record.time, sample.time, sample.net.close)),
            _ => None,
        });
        samples.collect::<Vec<_>>()
    };
    // A bound belongs to the interval it ends, so what it opened with is of the one before.
    assert_eq!(
        samples_after(3, price(3, dec!(110))),
        [(at(3), at(0), dec!(0))]
    );
    assert_eq!(samples_after(5, price(5, dec!(120))), []);
    assert_eq!(samples_after(10, price(10, dec!(120))), []);
    assert_eq!(
        samples_after(11, price(11, dec!(120))),
        [(at(11), at(5), dec!(20))]
    );
    assert_eq!(samples_after(25, price(25, dec!(120))), []);
}

/// What a `System` records is out of it before it ends.
#[tokio::test(start_paused = true)]
async fn a_system_hands_its_records_over_as_it_runs() {
    let instruments = instruments();
    let clock = TokioClock::starting_at(at(0));
    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let (tap, feed) = PaperMarketFeed::tap(market_rx);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Record>(1_000);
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
    .engine_feed_mode(EngineFeedMode::Stream)
    .paper_venue(config(), PaperOptions::default(), &feed)
    .build::<Event, _>()
    .unwrap()
    .with_recording_sink(live(), move |record| {
        tx.try_send(record).map_err(|_| RecordRefused)
    })
    .init()
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_secs(1)).await;
    let reconnecting = MarketStreamEvent::Reconnecting(EXCHANGE);
    market_tx.unbounded_send(reconnecting).unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut records = Vec::new();
    while let Ok(record) = rx.try_recv() {
        records.push(record);
    }
    let running = Recording::from_records(records.clone()).unwrap();
    assert!(!running.finished);
    let marked = running.recording.marks.iter().map(|mark| &mark.kind);
    assert!(marked.eq([&down(MarketData)]));
    assert_eq!(running.recording.capital(usdt()), Some(dec!(1_000)));

    let (engine, _) = system.shutdown().await.unwrap();
    drop(engine.finish());
    while let Some(record) = rx.recv().await {
        records.push(record);
    }
    let whole = Recording::from_records(records).unwrap();
    assert_eq!((whole.finished, whole.missing), (true, 0));
}
