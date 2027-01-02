#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

//! `SimStepper` drives the simulated venues one instant at a time, from the caller's loop, and
//! settles everything due at an instant before it returns.
//!
//! Each test pins one guarantee a gym-style caller relies on: an order sent after observing a bar
//! fills at that bar, before the next exists; several settles at one instant each see the
//! previous fill; a refused order is answered in the same call; an account that opens holding
//! positions holds them on both sides; and stepping books exactly what a backtest over the same
//! data books.

use std::sync::{Arc, Mutex};

use fnv::FnvHashMap;
use futures::{StreamExt, stream};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent, SplitRoundingPolicy, Timed,
    engine::{
        Engine,
        audit::EngineAudit,
        clock::HistoricalClock,
        command::Command,
        execution_tx::MultiExchangeTxMap,
        in_flight::InFlightDeadlines,
        run::async_run,
        state::{
            EngineState,
            builder::EngineStateBuilder,
            global::DefaultGlobalData,
            instrument::{
                data::{DefaultInstrumentMarketData, InstrumentDataState},
                filter::InstrumentFilter,
            },
            position::PositionSeed,
            trading::TradingState,
        },
    },
    error::RustradeError,
    execution::{
        AccountStreamEvent,
        sim::{
            SimEngine, SimExecutionBuild, SimExecutionBuilder, SimRunner, SimStart, SimStartError,
            SimStepError, SimStepper, SimVenueOptions, StartBalance, VenueFeedError,
        },
    },
    risk::DefaultRiskManager,
    shutdown::{Shutdown, SyncShutdown},
    strategy::{
        DefaultStrategy,
        algo::AlgoStrategy,
        cash_flow_attribution::{CashFlowAttributionStrategy, route_to_base},
        close_positions::ClosePositionsStrategy,
        on_disconnect::{Disconnect, OnDisconnectStrategy},
        on_trading_disabled::OnTradingDisabled,
    },
};
use rustrade_data::{
    books::Level,
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::{
        book::OrderBookL1,
        candle::Candle,
        price_band::PriceBand,
        trade::PublicTrade,
        trading_status::{TradingState as InstrumentTradingState, TradingStatus},
    },
};
use rustrade_execution::{
    AccountEvent, AccountEventKind, AccountSnapshot, InstrumentAccountSnapshot, MarginEffect,
    PeriodicMarginInterest, SpotMarginConfig,
    balance::{AssetBalance, Balance, MarginDetails},
    cash_flow::{CashFlow, CashFlowKind},
    client::mock::{MockExecutionConfig, SplitConfig},
    exchange::mock::CorporateActionRefusal,
    fill::{MarketOrderTiming, NextBarPrice, StaleMarketPolicy},
    holding_cost::{DayCount, RateSeries},
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{
            CancelThenOpen, OrderRequestCancel, OrderRequestOpen, RequestCancel, RequestOpen,
        },
        state::{InactiveOrderState, OrderState},
    },
};
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, name::AssetNameExchange},
    corporate_action::{CorporateActionKind, SplitRatio},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        InstrumentIndex,
        kind::{InstrumentKind, cfd::CfdContract},
        name::InstrumentNameExchange,
    },
    test_utils::instrument,
    test_utils::logs::capture,
};
use rustrade_integration::collection::one_or_many::OneOrMany;

const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;
const BTC: usize = 0;
const ETH: usize = 1;
const SPX: usize = 2;

type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
type TestEngine<Strategy> =
    SimEngine<DefaultGlobalData, DefaultInstrumentMarketData, Strategy, DefaultRiskManager<State>>;

fn at(secs: i64) -> Timestamp {
    Timestamp::from_second(secs).unwrap()
}

fn instruments() -> IndexedInstruments {
    let mut spx = instrument(EXCHANGE, "spx500", "usdt");
    spx.kind = InstrumentKind::Cfd(CfdContract {
        contract_size: dec!(1),
        settlement_asset: spx.underlying.quote.clone(),
    });
    IndexedInstruments::new([
        instrument(EXCHANGE, "btc", "usdt"),
        instrument(EXCHANGE, "eth", "usdt"),
        spx,
    ])
}

fn config(latency_ms: u64) -> MockExecutionConfig {
    MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![],
            instruments: vec![],
        },
        rustrade_execution::client::mock::VenueLatency::round_trip(
            std::time::Duration::from_millis(latency_ms),
        ),
    )
}

fn usdt(total: Decimal) -> SimStart {
    SimStart::new(
        vec![StartBalance::new(AssetNameExchange::new("usdt"), total)],
        vec![],
    )
}

/// A one-second candle on `instrument` closing at `secs`, at `close`, stamped at its close.
fn bar(instrument: usize, secs: i64, close: Decimal) -> EngineEvent<DataKind> {
    bar_from(instrument, secs, close, close)
}

/// A one-second candle on `instrument` closing at `secs` that opened at `open`.
fn bar_from(instrument: usize, secs: i64, open: Decimal, close: Decimal) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: at(secs),
        time_received: at(secs),
        exchange: EXCHANGE,
        instrument: InstrumentIndex::new(instrument),
        kind: DataKind::Candle(
            Candle::new(at(secs), open, open.max(close), open.min(close), close)
                .with_volume(Some(dec!(10)))
                .with_trade_count(Some(5)),
        ),
    }))
}

fn order(instrument: usize, side: Side, quantity: Decimal, cid: &str) -> Command {
    order_working(
        instrument,
        side,
        quantity,
        cid,
        TimeInForce::ImmediateOrCancel,
    )
}

/// A market order working for `time_in_force`.
fn order_working(
    instrument: usize,
    side: Side,
    quantity: Decimal,
    cid: &str,
    time_in_force: TimeInForce,
) -> Command {
    Command::SendOpenRequests(OneOrMany::One(OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex::new(0),
            instrument: InstrumentIndex::new(instrument),
            strategy: StrategyId::new("agent"),
            cid: ClientOrderId::new(cid),
        },
        state: RequestOpen::new(side, None, quantity, OrderKind::Market, time_in_force),
    }))
}

fn limit_order(
    instrument: usize,
    side: Side,
    quantity: Decimal,
    limit: Decimal,
    cid: &str,
) -> Command {
    Command::SendOpenRequests(OneOrMany::One(OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex::new(0),
            instrument: InstrumentIndex::new(instrument),
            strategy: StrategyId::new("agent"),
            cid: ClientOrderId::new(cid),
        },
        state: RequestOpen::new(
            side,
            Some(limit),
            quantity,
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: false },
        ),
    }))
}

/// One simulated spot venue trading btc and eth against usdt, the `Engine` on it, and the stepper.
struct Session<Strategy> {
    engine: TestEngine<Strategy>,
    stepper: SimStepper<DataKind>,
}

/// Build a session whose venue starts from `start`, and whose `Engine` is seeded with
/// `engine_positions`, or with the venue's own seeds when `None`.
fn session_with<Strategy>(
    latency_ms: u64,
    start: SimStart,
    engine_positions: Option<Vec<PositionSeed>>,
    strategy: Strategy,
) -> Session<Strategy> {
    session_configured(config(latency_ms), start, engine_positions, strategy)
}

/// [`session_with`], for a venue configured by `config`.
fn session_configured<Strategy>(
    config: MockExecutionConfig,
    start: SimStart,
    engine_positions: Option<Vec<PositionSeed>>,
    strategy: Strategy,
) -> Session<Strategy> {
    session_modelling(
        config,
        SimVenueOptions::default(),
        start,
        engine_positions,
        strategy,
    )
}

/// [`session_configured`], for a venue also modelling what `options` add.
fn session_modelling<Strategy>(
    config: MockExecutionConfig,
    options: SimVenueOptions,
    start: SimStart,
    engine_positions: Option<Vec<PositionSeed>>,
    strategy: Strategy,
) -> Session<Strategy> {
    let instruments = instruments();
    let build = SimExecutionBuilder::new(&instruments)
        .add_venue_with_start(config, options, start)
        .unwrap()
        .build();
    let seeds = engine_positions.unwrap_or_else(|| build.position_seeds());
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = build;

    let clock = HistoricalClock::new(at(0));
    let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(at(0))
    .trading_state(TradingState::Enabled)
    .positions(seeds)
    .build();

    Session {
        engine: Engine::new(
            clock.clone(),
            state,
            execution_tx_map,
            InFlightDeadlines::default(),
            strategy,
            DefaultRiskManager::default(),
        ),
        stepper: SimStepper::new(venues, clock).unwrap(),
    }
}

fn session(latency_ms: u64, start: SimStart) -> Session<DefaultStrategy<State>> {
    session_with(latency_ms, start, None, DefaultStrategy::default())
}

/// The event behind each audit, in delivery order.
fn events<Output>(
    audits: &[EngineAudit<EngineEvent<DataKind>, Output>],
) -> Vec<&EngineEvent<DataKind>> {
    audits
        .iter()
        .filter_map(|audit| match audit {
            EngineAudit::Process(process) => Some(&process.event),
            EngineAudit::FeedEnded => None,
        })
        .collect()
}

/// `(instrument, side, price, quantity, time)` of each trade among `events`.
type Fill = (InstrumentIndex, Side, Decimal, Decimal, Timestamp);

fn fills<'a>(events: impl IntoIterator<Item = &'a EngineEvent<DataKind>>) -> Vec<Fill> {
    events
        .into_iter()
        .filter_map(|event| match event {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::Trade(trade),
                ..
            })) => Some((
                trade.instrument,
                trade.side,
                trade.price,
                trade.quantity,
                trade.time_exchange,
            )),
            _ => None,
        })
        .collect()
}

/// The `ClientOrderId` of each order the venue refused, among `events`.
fn refused<'a>(events: impl IntoIterator<Item = &'a EngineEvent<DataKind>>) -> Vec<ClientOrderId> {
    events
        .into_iter()
        .filter_map(|event| match event {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::OrderSnapshot(snapshot),
                ..
            })) if matches!(
                snapshot.0.order.state,
                OrderState::Inactive(InactiveOrderState::OpenFailed(_))
            ) =>
            {
                Some(snapshot.0.order.key.cid.clone())
            }
            _ => None,
        })
        .collect()
}

fn balance<Strategy>(engine: &TestEngine<Strategy>, asset: &str) -> Decimal {
    engine
        .state
        .assets
        .assets()
        .find(|state| state.asset.name_internal.as_ref() == asset)
        .and_then(|state| state.balance.as_ref())
        .map(|balance| balance.value.total)
        .unwrap_or_default()
}

/// What the `Engine` holds `asset`'s balance owing, if it reports a loan.
fn loan<Strategy>(engine: &TestEngine<Strategy>, asset: &str) -> Option<MarginDetails> {
    engine
        .state
        .assets
        .assets()
        .find(|state| state.asset.name_internal.as_ref() == asset)
        .and_then(|state| state.balance.as_ref())
        .and_then(|balance| balance.value.margin)
}

/// `(amount, time)` of each margin interest charge among `events`.
fn interest_charged<'a>(
    events: impl IntoIterator<Item = &'a EngineEvent<DataKind>>,
) -> Vec<(Decimal, Timestamp)> {
    events
        .into_iter()
        .filter_map(|event| match event {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::CashFlow(flow),
                ..
            })) if matches!(flow.kind, CashFlowKind::MarginInterest { .. }) => {
                Some((flow.amount, flow.time_exchange))
            }
            _ => None,
        })
        .collect()
}

/// `(side, quantity, entry price)` of the `Engine`'s position in `instrument`, if it holds one.
fn position<Strategy>(
    engine: &TestEngine<Strategy>,
    instrument: usize,
) -> Option<(Side, Decimal, Decimal)> {
    engine
        .state
        .instruments
        .instruments(&InstrumentFilter::None)
        .nth(instrument)
        .and_then(|state| state.position.positions.values().next())
        .map(|position| {
            (
                position.side,
                position.quantity_abs,
                position.price_entry_average,
            )
        })
}

/// The base asset carry of the `Engine`'s position in `instrument`, if it holds one.
fn carry_base<Strategy>(engine: &TestEngine<Strategy>, instrument: usize) -> Option<Decimal> {
    engine
        .state
        .instruments
        .instruments(&InstrumentFilter::None)
        .nth(instrument)
        .and_then(|state| state.position.positions.values().next())
        .map(|position| position.carry_assets.base)
}

fn price<Strategy>(engine: &TestEngine<Strategy>, instrument: usize) -> Option<Decimal> {
    engine
        .state
        .instruments
        .instruments(&InstrumentFilter::None)
        .nth(instrument)
        .and_then(|state| state.data.price())
}

#[test]
fn an_order_sent_after_a_step_fills_at_that_bars_close_before_the_next_bar_exists() {
    let mut s = session(0, usdt(dec!(10_000)));
    assert_eq!(s.stepper.instant(), None);
    assert_eq!(s.stepper.venues().len(), 1);

    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    assert_eq!(s.stepper.instant(), Some(at(3)));
    assert!(!s.stepper.has_ended());
    // A candle moves the Engine's mark, which a caller values its portfolio at.
    assert_eq!(price(&s.engine, BTC), Some(dec!(100)));

    s.engine.action(&order(BTC, Side::Buy, dec!(2), "buy"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(
        fills(events(&settled)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(100),
            dec!(2),
            at(3)
        )]
    );
    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(2), dec!(100)))
    );
    assert_eq!(balance(&s.engine, "usdt"), dec!(9800));
    assert_eq!(balance(&s.engine, "btc"), dec!(2));
}

#[test]
fn settles_at_one_instant_each_fill_at_its_close_and_see_the_fills_before_them() {
    let mut s = session(0, usdt(dec!(1000)));

    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [bar(BTC, 3, dec!(100)), bar(ETH, 3, dec!(50))],
        )
        .unwrap();

    s.engine.action(&order(BTC, Side::Buy, dec!(6), "a"));
    let first = s.stepper.settle(&mut s.engine).unwrap();
    let after_first = balance(&s.engine, "usdt");

    // Sized from what the first fill left: all of it.
    let quantity = after_first / dec!(50);
    s.engine.action(&order(ETH, Side::Buy, quantity, "b"));
    let second = s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(after_first, dec!(400));
    assert_eq!(
        fills(events(&first)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(100),
            dec!(6),
            at(3)
        )]
    );
    assert_eq!(
        fills(events(&second)),
        vec![(
            InstrumentIndex::new(ETH),
            Side::Buy,
            dec!(50),
            dec!(8),
            at(3)
        )]
    );
    assert_eq!(balance(&s.engine, "usdt"), Decimal::ZERO);
}

#[test]
fn an_order_left_for_the_next_step_fills_at_the_close_it_was_sent_after() {
    let mut s = session(0, usdt(dec!(10_000)));

    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "buy"));
    let next = s
        .stepper
        .step(&mut s.engine, at(6), [bar(BTC, 6, dec!(110))])
        .unwrap();

    let next = events(&next);
    assert_eq!(
        fills(next.iter().copied()),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(100),
            dec!(1),
            at(3)
        )]
    );
    // Booked before the bar that followed it, which then marks it.
    let trade_at = next
        .iter()
        .position(|event| !fills([*event]).is_empty())
        .unwrap();
    let bar_at = next
        .iter()
        .position(|event| matches!(event, EngineEvent::Market(_)))
        .unwrap();
    assert!(trade_at < bar_at);
    assert_eq!(price(&s.engine, BTC), Some(dec!(110)));
}

#[test]
fn a_step_matches_resting_orders_on_every_instrument_before_returning() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [bar(BTC, 3, dec!(100)), bar(ETH, 3, dec!(50))],
        )
        .unwrap();

    for (instrument, limit, cid) in [(BTC, dec!(95), "btc"), (ETH, dec!(45), "eth")] {
        let Command::SendOpenRequests(OneOrMany::One(mut request)) =
            order(instrument, Side::Buy, dec!(1), cid)
        else {
            unreachable!()
        };
        request.state.kind = OrderKind::Limit;
        request.state.price = Some(limit);
        request.state.time_in_force = TimeInForce::GoodUntilCancelled { post_only: false };
        s.engine
            .action(&Command::SendOpenRequests(OneOrMany::One(request)));
    }
    let resting = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&resting)).is_empty(),
        "neither limit is marketable yet"
    );

    let crossed = s
        .stepper
        .step(
            &mut s.engine,
            at(6),
            [bar(ETH, 6, dec!(44)), bar(BTC, 6, dec!(94))],
        )
        .unwrap();

    let mut crossed = fills(events(&crossed));
    crossed.sort();
    assert_eq!(
        crossed,
        vec![
            // A resting limit fills at its limit, not at the bar that crossed it.
            (
                InstrumentIndex::new(BTC),
                Side::Buy,
                dec!(95),
                dec!(1),
                at(6)
            ),
            (
                InstrumentIndex::new(ETH),
                Side::Buy,
                dec!(45),
                dec!(1),
                at(6)
            ),
        ]
    );
    assert!(position(&s.engine, BTC).is_some() && position(&s.engine, ETH).is_some());
}

#[test]
fn a_refused_order_is_answered_in_the_same_settle() {
    let mut s = session(0, usdt(dec!(100)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    s.engine.action(&order(BTC, Side::Buy, dec!(5), "too-big"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(
        refused(events(&settled)),
        vec![ClientOrderId::new("too-big")]
    );
    assert_eq!(position(&s.engine, BTC), None);
}

#[test]
fn an_instant_may_carry_bars_for_only_some_instruments() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [bar(BTC, 3, dec!(100)), bar(ETH, 3, dec!(50))],
        )
        .unwrap();
    s.stepper
        .step(&mut s.engine, at(6), [bar(BTC, 6, dec!(110))])
        .unwrap();

    assert_eq!(price(&s.engine, BTC), Some(dec!(110)));
    assert_eq!(price(&s.engine, ETH), Some(dec!(50)));

    // The documented gap: an instrument with no bar at this instant fills at its last price.
    s.engine.action(&order(ETH, Side::Buy, dec!(1), "stale"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(
        fills(events(&settled)),
        vec![(
            InstrumentIndex::new(ETH),
            Side::Buy,
            dec!(50),
            dec!(1),
            at(6)
        )]
    );
}

#[test]
fn a_market_order_on_an_instrument_never_priced_is_refused() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    s.engine.action(&order(ETH, Side::Buy, dec!(1), "unpriced"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(
        refused(events(&settled)),
        vec![ClientOrderId::new("unpriced")]
    );
}

#[test]
fn latency_delays_a_fill_to_the_first_step_that_reaches_it() {
    // One second each way.
    let mut s = session(2000, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    s.engine.action(&order(BTC, Side::Buy, dec!(1), "late"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&settled)).is_empty(),
        "it reaches the venue at 4s"
    );

    let next = s
        .stepper
        .step(&mut s.engine, at(6), [bar(BTC, 6, dec!(110))])
        .unwrap();

    // Booked at 4s against the market as of then, the 3s bar; seen at 5s, before the 6s bar.
    let next = events(&next);
    assert_eq!(
        fills(next.iter().copied()),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(100),
            dec!(1),
            at(4)
        )]
    );
    assert!(matches!(next.last(), Some(EngineEvent::Market(_))));
}

/// A session whose venue holds each market order for its instrument's next bar.
fn next_bar_session(start: SimStart) -> Session<DefaultStrategy<State>> {
    let config = config(0).with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    session_configured(config, start, None, DefaultStrategy::default())
}

#[test]
fn under_next_bar_an_order_fills_at_the_next_bars_open_before_that_bar_is_shown() {
    let mut s = next_bar_session(usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    s.engine.action(&order(BTC, Side::Buy, dec!(2), "next"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&settled)).is_empty(),
        "held for the next bar, so nothing fills at the close it was sent after"
    );
    assert!(refused(events(&settled)).is_empty());
    assert_eq!(position(&s.engine, BTC), None);

    let stepped = s
        .stepper
        .step(
            &mut s.engine,
            at(4),
            [bar_from(BTC, 4, dec!(102), dec!(105))],
        )
        .unwrap();
    let stepped = events(&stepped);

    assert_eq!(
        fills(stepped.iter().copied()),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(102),
            dec!(2),
            at(4)
        )],
        "filled at the next bar's open, stamped at that bar"
    );
    let trade_at = stepped
        .iter()
        .position(|event| {
            matches!(
                event,
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::Trade(_),
                    ..
                }))
            )
        })
        .unwrap();
    let bar_at = stepped
        .iter()
        .position(|event| matches!(event, EngineEvent::Market(_)))
        .unwrap();
    assert!(
        trade_at < bar_at,
        "the Engine sees the bar with the fill it released already booked"
    );
    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(2), dec!(102)))
    );
    assert_eq!(balance(&s.engine, "usdt"), dec!(9796));
}

/// A session whose venue holds a market order on a market not observed fresh within a second.
fn stale_wait_session(start: SimStart) -> Session<DefaultStrategy<State>> {
    let config = config(0).with_stale_market(StaleMarketPolicy::Wait {
        max_age: std::time::Duration::from_secs(1),
    });
    session_configured(config, start, None, DefaultStrategy::default())
}

/// A stale-wait session that saw a btc bar at 3s and an eth bar at 6s, so btc's market is stale.
fn stale_btc_session() -> Session<DefaultStrategy<State>> {
    let mut s = stale_wait_session(usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.stepper
        .step(&mut s.engine, at(6), [bar(ETH, 6, dec!(50))])
        .unwrap();
    s
}

/// A reconnection of the exchange a market comes from makes it stale however recently it was
/// observed fresh: an order waits for the next fresh bar instead of filling at the last one.
#[test]
fn under_stale_wait_a_reconnection_holds_an_order_until_the_next_fresh_bar() {
    let mut s = stale_wait_session(usdt(dec!(10_000)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [
                bar(BTC, 3, dec!(100)),
                EngineEvent::Market(MarketStreamEvent::Reconnecting(EXCHANGE)),
            ],
        )
        .unwrap();

    // At 3s, the bar is well within the one-second `max_age`.
    s.engine.action(&order_working(
        BTC,
        Side::Buy,
        dec!(2),
        "waiting",
        TimeInForce::GoodUntilCancelled { post_only: false },
    ));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&settled)).is_empty(),
        "the feed is down, so nothing fills at the 3s close"
    );
    assert!(refused(events(&settled)).is_empty());

    let stepped = s
        .stepper
        .step(&mut s.engine, at(4), [bar(BTC, 4, dec!(104))])
        .unwrap();
    assert_eq!(
        fills(events(&stepped)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(104),
            dec!(2),
            at(4)
        )],
        "the next fresh bar clears the mark and fills the order at its close"
    );
}

/// A reconnection of an exchange none of the venue's instruments is priced from marks nothing:
/// an order on a market observed fresh within `max_age` still fills on arrival.
#[test]
fn under_stale_wait_a_reconnection_of_another_exchange_holds_nothing() {
    let mut s = stale_wait_session(usdt(dec!(10_000)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [
                bar(BTC, 3, dec!(100)),
                EngineEvent::Market(MarketStreamEvent::Reconnecting(ExchangeId::Kraken)),
            ],
        )
        .unwrap();

    s.engine.action(&order_working(
        BTC,
        Side::Buy,
        dec!(2),
        "fresh",
        TimeInForce::GoodUntilCancelled { post_only: false },
    ));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(
        fills(events(&settled)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(100),
            dec!(2),
            at(3)
        )],
        "filled at the 3s close, the market still fresh"
    );
}

/// A trading status for `instrument` reporting `state`, stamped at `secs`.
fn status(instrument: usize, secs: i64, state: InstrumentTradingState) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: at(secs),
        time_received: at(secs),
        exchange: EXCHANGE,
        instrument: InstrumentIndex::new(instrument),
        kind: DataKind::TradingStatus(TradingStatus::new(state)),
    }))
}

/// The feed's trading statuses reach the venue: an order placed while btc is halted is held, the
/// resume alone fills nothing, and the first bar after it fills the order at its close.
#[test]
fn a_market_order_placed_during_a_halt_fills_at_the_first_bar_after_the_resume() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [
                bar(BTC, 3, dec!(100)),
                status(BTC, 3, InstrumentTradingState::Halted),
            ],
        )
        .unwrap();

    s.engine.action(&order_working(
        BTC,
        Side::Buy,
        dec!(2),
        "held",
        TimeInForce::GoodUntilCancelled { post_only: false },
    ));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&settled)).is_empty(),
        "halted, so nothing fills at the 3s close"
    );
    assert!(refused(events(&settled)).is_empty(), "held, not refused");

    // `Unknown` keeps the halt.
    let stepped = s
        .stepper
        .step(
            &mut s.engine,
            at(4),
            [
                status(BTC, 4, InstrumentTradingState::Unknown),
                bar(BTC, 4, dec!(101)),
                status(BTC, 4, InstrumentTradingState::Trading),
            ],
        )
        .unwrap();
    assert!(
        fills(events(&stepped)).is_empty(),
        "a bar during the halt, then the resume, fill nothing"
    );

    let stepped = s
        .stepper
        .step(&mut s.engine, at(5), [bar(BTC, 5, dec!(105))])
        .unwrap();
    assert_eq!(
        fills(events(&stepped)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(105),
            dec!(2),
            at(5)
        )],
        "filled at the first bar after the resume"
    );
}

/// A price band for `instrument` up to `upper`, with no lower limit, stamped at `secs`.
fn price_band(instrument: usize, secs: i64, upper: Decimal) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: at(secs),
        time_received: at(secs),
        exchange: EXCHANGE,
        instrument: InstrumentIndex::new(instrument),
        kind: DataKind::PriceBand(PriceBand::new(Some(upper), None)),
    }))
}

/// The feed's price bands reach the venue: a market buy is cancelled unfilled while the last
/// close is beyond the band, and fills at it once a new band reaches past it.
#[test]
fn a_market_order_fills_only_within_the_price_band_the_feed_reports() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [bar(BTC, 3, dec!(100)), price_band(BTC, 3, dec!(98))],
        )
        .unwrap();

    s.engine.action(&order_working(
        BTC,
        Side::Buy,
        dec!(2),
        "beyond",
        TimeInForce::ImmediateOrCancel,
    ));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&settled)).is_empty(),
        "the 100 close is beyond the band's 98"
    );
    assert_eq!(position(&s.engine, BTC), None);

    s.stepper
        .step(&mut s.engine, at(4), [price_band(BTC, 4, dec!(102))])
        .unwrap();
    s.engine.action(&order_working(
        BTC,
        Side::Buy,
        dec!(2),
        "within",
        TimeInForce::ImmediateOrCancel,
    ));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(
        fills(events(&settled)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(100),
            dec!(2),
            at(4)
        )],
        "filled at the 100 close, now within the band"
    );
}

#[test]
fn under_stale_wait_an_order_on_a_stale_market_fills_after_the_next_fresh_bar() {
    let mut s = stale_btc_session();

    s.engine.action(&order_working(
        BTC,
        Side::Buy,
        dec!(2),
        "waiting",
        TimeInForce::GoodUntilCancelled { post_only: false },
    ));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&settled)).is_empty(),
        "waiting, so nothing fills at the 3s close"
    );
    assert!(refused(events(&settled)).is_empty());
    assert_eq!(position(&s.engine, BTC), None);

    let stepped = s
        .stepper
        .step(&mut s.engine, at(7), [bar(BTC, 7, dec!(104))])
        .unwrap();
    let stepped = events(&stepped);

    assert_eq!(
        fills(stepped.iter().copied()),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(104),
            dec!(2),
            at(7)
        )],
        "filled at the fresh bar's close, stamped at it"
    );
    assert!(
        matches!(stepped.first(), Some(EngineEvent::Market(_))),
        "the Engine sees the bar before the fill it released: {stepped:?}"
    );
    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(2), dec!(104)))
    );
}

#[test]
fn under_stale_wait_a_limit_order_on_a_stale_market_is_decided_by_the_next_fresh_bar() {
    let mut s = stale_btc_session();

    // Both cross the stale 100 close; only the first crosses the fresh 102.
    s.engine
        .action(&limit_order(BTC, Side::Buy, dec!(1), dec!(103), "crossed"));
    s.engine
        .action(&limit_order(BTC, Side::Buy, dec!(1), dec!(101), "passive"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert!(
        fills(events(&settled)).is_empty(),
        "waiting, so nothing fills at the 3s close"
    );

    let stepped = s
        .stepper
        .step(&mut s.engine, at(7), [bar(BTC, 7, dec!(102))])
        .unwrap();
    assert_eq!(
        fills(events(&stepped)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(102),
            dec!(1),
            at(7)
        )],
        "the fresh close fills the limit it crosses, better than that limit"
    );

    let stepped = s
        .stepper
        .step(&mut s.engine, at(8), [bar(BTC, 8, dec!(100))])
        .unwrap();
    assert_eq!(
        fills(events(&stepped)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(101),
            dec!(1),
            at(8)
        )],
        "the other rested at its limit and fills there"
    );
    assert_eq!(balance(&s.engine, "usdt"), dec!(9797));
}

#[test]
fn under_stale_wait_an_immediate_order_on_a_stale_market_is_refused() {
    let mut s = stale_btc_session();

    s.engine.action(&order(BTC, Side::Buy, dec!(2), "now"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(refused(events(&settled)), vec![ClientOrderId::new("now")]);
    assert_eq!(balance(&s.engine, "usdt"), dec!(10_000));
}

#[test]
fn under_next_bar_finish_expires_an_order_still_held() {
    let mut s = next_bar_session(usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "held"));
    s.stepper.settle(&mut s.engine).unwrap();

    let finished = s.stepper.finish(&mut s.engine).unwrap();

    assert!(fills(events(&finished)).is_empty());
    assert!(
        events(&finished).iter().any(|event| matches!(
            event,
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::OrderSnapshot(snapshot),
                ..
            })) if snapshot.0.order.key.cid == ClientOrderId::new("held")
                && matches!(snapshot.0.order.state, OrderState::Inactive(InactiveOrderState::Expired(_)))
        )),
        "the order is answered as expired: {:?}",
        events(&finished)
    );
    assert_eq!(
        balance(&s.engine, "usdt"),
        dec!(10_000),
        "and its hold released"
    );
    assert!(s.stepper.has_ended());
}

#[test]
fn finish_delivers_what_is_still_owed_and_ends_the_session() {
    let mut s = session(2000, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "owed"));

    let finished = s.stepper.finish(&mut s.engine).unwrap();

    assert_eq!(
        fills(events(&finished)),
        vec![(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(100),
            dec!(1),
            at(4)
        )]
    );
    assert!(s.stepper.has_ended());
    assert!(matches!(
        s.stepper.step(&mut s.engine, at(6), []),
        Err(RustradeError::SimStep(SimStepError::Finished))
    ));
}

#[test]
fn an_error_ends_the_session_and_every_later_call_returns_it() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    let not_later = s
        .stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(101))])
        .unwrap_err();
    assert_eq!(
        not_later,
        RustradeError::SimStep(SimStepError::NotLater {
            time: at(3),
            previous: at(3),
        })
    );
    assert_eq!(s.stepper.settle(&mut s.engine).unwrap_err(), not_later);
    assert!(s.stepper.has_ended());
}

#[test]
fn the_first_step_may_open_the_session_but_no_step_may_go_back() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(0), [bar(BTC, 0, dec!(100))])
        .unwrap();

    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(6), [bar(BTC, 6, dec!(100))])
        .unwrap();
    assert_eq!(
        s.stepper
            .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
            .unwrap_err(),
        RustradeError::SimStep(SimStepError::NotLater {
            time: at(3),
            previous: at(6),
        })
    );
}

#[test]
fn a_corporate_action_effective_at_another_instant_is_refused() {
    let mut s = session(0, usdt(dec!(10_000)));
    let split = EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: InstrumentIndex::new(BTC),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Fractional,
        effective_time: at(4),
    };

    assert_eq!(
        s.stepper.step(&mut s.engine, at(3), [split]).unwrap_err(),
        RustradeError::SimStep(SimStepError::OffInstant {
            time: at(3),
            found: at(4),
        })
    );
}

/// A split of `instrument` by `ratio`, effective at `secs`, rounding down to whole shares.
fn floored_split(instrument: usize, secs: i64, ratio: Decimal) -> EngineEvent<DataKind> {
    EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: InstrumentIndex::new(instrument),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(ratio).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: at(secs),
    }
}

/// The venue has no price to pay the half share out at. Applied by the `Engine` alone, the split
/// would leave the two holding different share counts for the rest of the session.
#[test]
fn a_split_the_venue_refuses_ends_the_session_before_the_engine_applies_it() {
    let mut s = session(0, holding_btc());

    let refused = s
        .stepper
        .step(&mut s.engine, at(3), [floored_split(BTC, 3, dec!(0.25))])
        .unwrap_err();

    assert!(
        matches!(
            &refused,
            RustradeError::CorporateActionRefused {
                exchange: EXCHANGE,
                refusal: CorporateActionRefusal::NoPriceForCashInLieu,
                time,
                ..
            } if *time == at(3)
        ),
        "{refused}"
    );
    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(2), dec!(90))),
        "the engine was not shown the split"
    );
    assert_eq!(s.stepper.settle(&mut s.engine).unwrap_err(), refused);
}

/// Neither side splits a CFD, so both stay as they were and the session goes on.
#[test]
fn a_split_the_engine_refuses_too_does_not_end_the_session() {
    let mut s = session(0, usdt(dec!(10_000)));

    s.stepper
        .step(&mut s.engine, at(3), [floored_split(SPX, 3, dec!(2))])
        .unwrap();
    s.stepper
        .step(&mut s.engine, at(4), [bar(SPX, 4, dec!(100))])
        .unwrap();
}

fn action(
    instrument: usize,
    secs: i64,
    id: &str,
    action: CorporateActionKind,
) -> EngineEvent<DataKind> {
    EngineEvent::CorporateAction {
        id: id.into(),
        instrument: InstrumentIndex::new(instrument),
        kind: action,
        policy: SplitRoundingPolicy::Fractional,
        effective_time: at(secs),
    }
}

fn split_by(ratio: Decimal) -> CorporateActionKind {
    let ratio = SplitRatio::new(ratio).unwrap();
    CorporateActionKind::StockSplit { ratio }
}

fn undo_of(id: &str) -> CorporateActionKind {
    CorporateActionKind::UndoStockSplit { id: id.into() }
}

/// The venue and the engine agree after the undo: the whole position sells at the price it was
/// bought at, on the scale before the split.
#[test]
fn a_split_undone_leaves_the_venue_and_the_engine_as_they_were() {
    let mut s = session(0, holding_btc());
    s.stepper
        .step(&mut s.engine, at(1), [bar(BTC, 1, dec!(100))])
        .unwrap();
    s.stepper
        .step(
            &mut s.engine,
            at(2),
            [action(BTC, 2, "wrong", split_by(dec!(10)))],
        )
        .unwrap();
    assert_eq!(balance(&s.engine, "btc"), dec!(20));
    assert_eq!(price(&s.engine, BTC), Some(dec!(10)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [action(BTC, 3, "undo", undo_of("wrong"))],
        )
        .unwrap();

    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(2), dec!(90)))
    );
    assert_eq!(balance(&s.engine, "btc"), dec!(2));
    assert_eq!(price(&s.engine, BTC), Some(dec!(100)));
    s.stepper
        .step(&mut s.engine, at(4), [bar(BTC, 4, dec!(100))])
        .unwrap();
    s.engine.action(&order(BTC, Side::Sell, dec!(2), "close"));
    s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(position(&s.engine, BTC), None);
    assert_eq!(balance(&s.engine, "btc"), Decimal::ZERO);
}

/// A fill made before the split and still on its way at it reaches the engine before the split
/// does, as the venue sends both, so the engine rescales it with the rest. With or without one, the
/// engine learns of the split a leg after it.
#[test]
fn a_fill_on_its_way_at_a_split_is_rescaled_with_the_position() {
    // Sent at 1, the buy is at the venue at 3 and seen at 5.
    for split_at in [4, 8] {
        let mut s = session(4000, holding_btc());
        s.stepper
            .step(&mut s.engine, at(1), [bar(BTC, 1, dec!(100))])
            .unwrap();
        s.engine.action(&order(BTC, Side::Buy, dec!(2), "buy"));
        s.stepper.settle(&mut s.engine).unwrap();
        let split = action(BTC, split_at, "split", split_by(dec!(2)));
        s.stepper
            .step(&mut s.engine, at(split_at), [split])
            .unwrap();

        // The venue's event is due two seconds after the split.
        let next = split_at + 1;
        s.stepper
            .step(&mut s.engine, at(next), [bar(BTC, next, dec!(50))])
            .unwrap();
        let held = position(&s.engine, BTC).unwrap();
        assert_eq!(held.1, dec!(4), "split at {split_at}");

        let last = split_at + 10;
        s.stepper
            .step(&mut s.engine, at(last), [bar(BTC, last, dec!(50))])
            .unwrap();
        // 2 at 90 and 2 at 100, twice the shares at half the price.
        assert_eq!(
            position(&s.engine, BTC),
            Some((Side::Buy, dec!(8), dec!(47.5))),
            "split at {split_at}"
        );
        assert_eq!(balance(&s.engine, "btc"), dec!(8), "split at {split_at}");
    }
}

/// An order the venue takes after the split is on the terms it was sent with there, so the engine
/// does not rescale it: sent before the engine has the split, before the split and still on its way
/// at it, or, with no latency, by a command at the split's own instant.
#[test]
fn an_order_the_venue_takes_after_a_split_is_not_rescaled() {
    let buy = || limit_order(BTC, Side::Buy, dec!(1), dec!(40), "buy");
    for (sent, latency_ms) in [("after", 4000), ("before", 4000), ("with", 0)] {
        let mut s = session(latency_ms, holding_btc());
        s.stepper
            .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
            .unwrap();
        if sent == "before" {
            s.engine.action(&buy());
        }
        let mut at_split = vec![action(BTC, 4, "split", split_by(dec!(2)))];
        if sent == "with" {
            at_split.push(EngineEvent::Command(buy()));
        }
        s.stepper.step(&mut s.engine, at(4), at_split).unwrap();
        s.stepper
            .step(&mut s.engine, at(5), [bar(BTC, 5, dec!(50))])
            .unwrap();
        if sent == "after" {
            s.engine.action(&buy());
        }

        s.stepper
            .step(&mut s.engine, at(20), [bar(BTC, 20, dec!(50))])
            .unwrap();

        assert_eq!(position(&s.engine, BTC).unwrap().1, dec!(4), "{sent}");
        let state = s
            .engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(BTC));
        let tracked = &state.orders.0[&ClientOrderId::new("buy")];
        assert!(tracked.order.state.open_meta().is_some(), "{sent}");
        assert_eq!(
            (tracked.order.price, tracked.order.quantity),
            (Some(dec!(40)), dec!(1)),
            "{sent}"
        );
    }
}

/// The venue announces a split it is given again, and the engine, which has it from the first
/// announcement, skips the second, though both were still on their way.
#[test]
fn a_split_given_twice_within_a_leg_is_applied_once_by_both() {
    let mut s = session(4000, holding_btc());
    s.stepper
        .step(&mut s.engine, at(1), [bar(BTC, 1, dec!(100))])
        .unwrap();
    for secs in [4, 5] {
        let split = action(BTC, secs, "split", split_by(dec!(2)));
        let audits = s.stepper.step(&mut s.engine, at(secs), [split]).unwrap();
        assert!(
            events(&audits).is_empty(),
            "nothing is shown from the source"
        );
    }
    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(2), dec!(90)))
    );

    let audits = s
        .stepper
        .step(&mut s.engine, at(20), [bar(BTC, 20, dec!(50))])
        .unwrap();

    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(4), dec!(45)))
    );
    assert_eq!(balance(&s.engine, "btc"), dec!(4));
    let skipped = audits
        .iter()
        .filter_map(|audit| match audit {
            EngineAudit::Process(process) => Some(process.outputs.iter()),
            EngineAudit::FeedEnded => None,
        })
        .flatten()
        .filter(|output| {
            matches!(
                output,
                rustrade::engine::EngineOutput::CorporateActionAlreadyProcessed { .. }
            )
        })
        .count();
    assert_eq!(skipped, 1);
}

/// Bought and sold at the venue before the split, and still on their way to the engine at it. To
/// both, the trades came before the split, so both can undo it, whenever that is.
#[test]
fn a_split_with_fills_on_their_way_can_be_undone_by_both() {
    for undone_at in [5, 30] {
        let mut s = session(4000, holding_btc());
        s.stepper
            .step(&mut s.engine, at(1), [bar(BTC, 1, dec!(100))])
            .unwrap();
        s.engine.action(&order(BTC, Side::Buy, dec!(2), "buy"));
        s.engine.action(&order(BTC, Side::Sell, dec!(2), "sell"));
        s.stepper.settle(&mut s.engine).unwrap();
        let split = action(BTC, 4, "wrong", split_by(dec!(10)));
        s.stepper.step(&mut s.engine, at(4), [split]).unwrap();

        let undo = action(BTC, undone_at, "undo", undo_of("wrong"));
        s.stepper
            .step(&mut s.engine, at(undone_at), [undo])
            .unwrap();
        s.stepper
            .step(&mut s.engine, at(40), [bar(BTC, 40, dec!(100))])
            .unwrap();

        let held = position(&s.engine, BTC).unwrap();
        assert_eq!((held.0, held.1), (Side::Buy, dec!(2)), "{undone_at}");
        assert_eq!(balance(&s.engine, "btc"), dec!(2), "{undone_at}");
    }
}

/// A bar closing as the split takes effect reaches the engine after it, so the split did not
/// restate it, and the undo must not scale it.
#[test]
fn an_undo_keeps_a_bar_that_reached_the_engine_after_the_split() {
    let mut s = session(0, holding_btc());
    s.stepper
        .step(&mut s.engine, at(1), [bar(BTC, 1, dec!(100))])
        .unwrap();
    let wrong = action(BTC, 2, "wrong", split_by(dec!(10)));
    s.stepper
        .step(&mut s.engine, at(2), [wrong, bar(BTC, 2, dec!(100))])
        .unwrap();
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [action(BTC, 3, "undo", undo_of("wrong"))],
        )
        .unwrap();

    assert_eq!(price(&s.engine, BTC), Some(dec!(100)));
    s.engine.action(&order(BTC, Side::Sell, dec!(2), "close"));
    let audits = s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(sold_at(&audits), [dec!(100)]);
}

/// The price each fill in `audits` was made at.
fn sold_at<Output>(audits: &[EngineAudit<EngineEvent<DataKind>, Output>]) -> Vec<Decimal> {
    fills(events(audits)).iter().map(|fill| fill.2).collect()
}

/// The book is from before the split, and only a trade came since, so both sides price from the
/// book again once the split is undone.
#[test]
fn an_undo_takes_back_a_book_only_a_trade_followed_on_both_sides() {
    let item = |secs, kind| {
        EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
            time_exchange: at(secs),
            time_received: at(secs),
            exchange: EXCHANGE,
            instrument: InstrumentIndex::new(BTC),
            kind,
        }))
    };
    let book = OrderBookL1 {
        last_update_time: at(1),
        best_bid: Some(Level::new(dec!(99), dec!(50))),
        best_ask: Some(Level::new(dec!(101), dec!(50))),
    };
    let trade = PublicTrade {
        id: "since".into(),
        price: dec!(102),
        amount: dec!(5),
        side: Some(Side::Buy),
    };
    let mut s = session(0, holding_btc());
    for (secs, event) in [
        (1, item(1, DataKind::OrderBookL1(book))),
        (2, action(BTC, 2, "wrong", split_by(dec!(10)))),
        (3, item(3, DataKind::Trade(trade))),
        (4, action(BTC, 4, "undo", undo_of("wrong"))),
    ] {
        s.stepper.step(&mut s.engine, at(secs), [event]).unwrap();
    }

    assert_eq!(price(&s.engine, BTC), Some(dec!(100)));
    s.engine.action(&order(BTC, Side::Sell, dec!(2), "close"));
    let audits = s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(sold_at(&audits), [dec!(100)]);
}

/// Neither can put the split right once it has traded, and the run cannot go on as if it had.
#[test]
fn an_undo_after_a_trade_ends_the_session() {
    let mut s = session(0, holding_btc());
    s.stepper
        .step(
            &mut s.engine,
            at(2),
            [action(BTC, 2, "wrong", split_by(dec!(10)))],
        )
        .unwrap();
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(50))])
        .unwrap();
    s.engine.action(&order(BTC, Side::Sell, dec!(5), "sell"));
    s.stepper.settle(&mut s.engine).unwrap();

    let refused = s
        .stepper
        .step(
            &mut s.engine,
            at(4),
            [action(BTC, 4, "undo", undo_of("wrong"))],
        )
        .unwrap_err();

    assert!(
        matches!(
            &refused,
            RustradeError::CorporateActionRefused {
                refusal: CorporateActionRefusal::TradedSinceSplit,
                ..
            }
        ),
        "{refused}"
    );
}

/// The engine keeps applied ids by instrument, so the venue must too, or the second position could
/// not be sold.
#[test]
fn one_id_used_for_the_splits_of_two_instruments_is_applied_to_both_by_both() {
    let mut s = session(0, usdt(dec!(100_000)));
    let bars = |secs, close| [bar(BTC, secs, close), bar(ETH, secs, close)];
    s.stepper
        .step(&mut s.engine, at(1), bars(1, dec!(100)))
        .unwrap();
    for (instrument, cid) in [(BTC, "btc"), (ETH, "eth")] {
        s.engine
            .action(&order(instrument, Side::Buy, dec!(10), cid));
    }
    s.stepper.settle(&mut s.engine).unwrap();
    s.stepper
        .step(
            &mut s.engine,
            at(2),
            [BTC, ETH].map(|instrument| action(instrument, 2, "split", split_by(dec!(2)))),
        )
        .unwrap();
    s.stepper
        .step(&mut s.engine, at(3), bars(3, dec!(50)))
        .unwrap();

    for (instrument, cid) in [(BTC, "sell-btc"), (ETH, "sell-eth")] {
        s.engine
            .action(&order(instrument, Side::Sell, dec!(20), cid));
        s.stepper.settle(&mut s.engine).unwrap();
        assert_eq!(position(&s.engine, instrument), None, "{cid}");
    }
}

/// The client order ids of the orders the `Engine` tracks on `instrument`.
fn tracked<Strategy>(engine: &TestEngine<Strategy>, instrument: usize) -> Vec<ClientOrderId> {
    engine
        .state
        .instruments
        .instruments(&InstrumentFilter::None)
        .nth(instrument)
        .map(|state| state.orders.0.keys().cloned().collect())
        .unwrap_or_default()
}

/// A split reaches the venue as well as the `Engine`: the venue cancels the order resting on the
/// split instrument, and the `Engine`, having rescaled its view of the order, takes the cancel and
/// stops tracking it. The order on the other instrument is untouched on both sides.
#[test]
fn a_split_cancels_the_split_instrument_s_order_on_the_venue_and_in_the_engine() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(
            &mut s.engine,
            at(3),
            [bar(BTC, 3, dec!(100)), bar(ETH, 3, dec!(50))],
        )
        .unwrap();
    s.engine
        .action(&limit_order(BTC, Side::Buy, dec!(1), dec!(95), "btc"));
    s.engine
        .action(&limit_order(ETH, Side::Buy, dec!(1), dec!(45), "eth"));
    s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(tracked(&s.engine, BTC), [ClientOrderId::new("btc")]);

    let split = EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: InstrumentIndex::new(BTC),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Fractional,
        effective_time: at(4),
    };
    let audits = s.stepper.step(&mut s.engine, at(4), [split]).unwrap();

    let cancelled = events(&audits)
        .into_iter()
        .filter_map(|event| match event {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::OrderSnapshot(report),
                ..
            })) if matches!(
                report.value().order.state,
                OrderState::Inactive(InactiveOrderState::Cancelled(_))
            ) =>
            {
                Some(report.value().order.key.cid.clone())
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(cancelled, [ClientOrderId::new("btc")]);
    assert!(
        tracked(&s.engine, BTC).is_empty(),
        "the engine took the cancel"
    );
    assert_eq!(tracked(&s.engine, ETH), [ClientOrderId::new("eth")]);
}

/// With the venue adjusting buy limits on a forward split, and no tick, no quantity step and
/// fractional shares to round to, the venue's adjustment of a resting buy limit is exactly the
/// `Engine`'s own rescale of it: the `Engine` takes the venue's report with no term diverging.
#[test]
fn a_buy_limit_the_venue_adjusts_on_a_split_matches_the_engine_s_rescale_of_it() {
    let mut s = session_configured(
        config(0).with_split(SplitConfig::ADJUST_FORWARD),
        usdt(dec!(10_000)),
        None,
        DefaultStrategy::default(),
    );
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine
        .action(&limit_order(BTC, Side::Buy, dec!(1.5), dec!(95), "btc"));
    s.stepper.settle(&mut s.engine).unwrap();

    let split = EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: InstrumentIndex::new(BTC),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Fractional,
        effective_time: at(4),
    };
    let audits = s.stepper.step(&mut s.engine, at(4), [split]).unwrap();

    let outputs = audits
        .iter()
        .filter_map(|audit| match audit {
            EngineAudit::Process(process) => Some(process.outputs.iter()),
            EngineAudit::FeedEnded => None,
        })
        .flatten()
        .collect::<Vec<_>>();
    let rescaled = outputs
        .iter()
        .find_map(|output| match output {
            rustrade::engine::EngineOutput::OpenOrdersAtSplit { orders, .. } => Some(orders),
            _ => None,
        })
        .expect("the Engine rescales the order");
    assert_eq!(rescaled.len(), 1);
    let engine = &rescaled[0].post_split;
    let venue = events(&audits)
        .into_iter()
        .find_map(|event| match event {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::OrderSnapshot(report),
                ..
            })) if matches!(report.value().order.state, OrderState::Active(_)) => {
                Some(&report.value().order)
            }
            _ => None,
        })
        .expect("the venue reports the adjusted order");

    assert_eq!(
        (venue.price, venue.quantity, venue.kind, venue.time_in_force),
        (
            engine.price,
            engine.quantity,
            engine.kind,
            engine.time_in_force
        )
    );
    assert_eq!((engine.price, engine.quantity), (Some(dec!(47.5)), dec!(3)));
    assert!(
        !outputs.iter().any(|output| matches!(
            output,
            rustrade::engine::EngineOutput::OrderTermsDiverged(_)
        )),
        "{outputs:#?}"
    );
    let tracked = s
        .engine
        .state
        .instruments
        .instruments(&InstrumentFilter::None)
        .nth(BTC)
        .and_then(|state| state.orders.0.get(&ClientOrderId::new("btc")))
        .expect("still tracked")
        .clone();
    assert!(
        !tracked.split_unreported(),
        "the Engine took the venue's report"
    );
    assert_eq!(
        (tracked.order.price, tracked.order.quantity),
        (Some(dec!(47.5)), dec!(3))
    );
}

#[test]
fn a_start_is_refused_for_a_configuration_that_already_has_an_opening_account() {
    let instruments = instruments();
    let with_balance = MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![AssetBalance {
                asset: AssetNameExchange::new("usdt"),
                balance: Balance::new(dec!(1), dec!(1)),
                time_exchange: at(0),
            }],
            instruments: vec![],
        },
        rustrade_execution::client::mock::VenueLatency::ZERO,
    );
    let with_instrument = MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![],
            instruments: vec![InstrumentAccountSnapshot {
                instrument: InstrumentNameExchange::new("btc_usdt"),
                orders: vec![],
                orders_complete: false,
                position: Default::default(),
                isolated: None,
            }],
        },
        rustrade_execution::client::mock::VenueLatency::ZERO,
    );

    for config in [with_balance, with_instrument] {
        assert_eq!(
            SimExecutionBuilder::new(&instruments)
                .add_venue_with_start(config, SimVenueOptions::default(), usdt(dec!(1)))
                .unwrap_err(),
            RustradeError::SimStart(SimStartError::InitialStateNotEmpty { exchange: EXCHANGE })
        );
    }
}

#[test]
fn an_event_stamped_at_another_instant_is_refused() {
    let mut s = session(0, usdt(dec!(10_000)));

    assert_eq!(
        s.stepper
            .step(
                &mut s.engine,
                at(3),
                [bar(BTC, 3, dec!(100)), bar(ETH, 4, dec!(50))]
            )
            .unwrap_err(),
        RustradeError::SimStep(SimStepError::OffInstant {
            time: at(3),
            found: at(4),
        })
    );
}

#[test]
fn an_engine_built_with_another_clock_is_refused() {
    let mut s = session(0, usdt(dec!(10_000)));
    let mut other = session(0, usdt(dec!(10_000)));

    assert_eq!(
        s.stepper
            .step(&mut other.engine, at(3), [bar(BTC, 3, dec!(100))])
            .unwrap_err(),
        RustradeError::SimStep(SimStepError::WrongEngine)
    );
}

fn holding_btc() -> SimStart {
    SimStart::new(
        vec![StartBalance::new(
            AssetNameExchange::new("usdt"),
            dec!(1000),
        )],
        vec![PositionSeed::new(
            "binance_spot-btc_usdt",
            Side::Buy,
            dec!(2),
            dec!(90),
            at(0),
        )],
    )
}

#[test]
fn a_start_holding_a_spot_position_holds_it_on_both_sides_and_can_close_it() {
    let mut s = session(0, holding_btc());

    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Buy, dec!(2), dec!(90)))
    );
    assert_eq!(balance(&s.engine, "btc"), dec!(2));

    s.engine.action(&order(BTC, Side::Sell, dec!(2), "close"));
    s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(position(&s.engine, BTC), None);
    assert_eq!(balance(&s.engine, "btc"), Decimal::ZERO);
    assert_eq!(balance(&s.engine, "usdt"), dec!(1200));
}

#[test]
fn a_start_holding_a_cfd_closes_against_its_entry_and_pays_back_its_margin() {
    // The margin, the full notional at entry, is held by the position, not listed as a balance.
    let start = SimStart::new(
        vec![],
        vec![PositionSeed::new(
            "binance_spot-spx500_usdt",
            Side::Sell,
            dec!(1),
            dec!(5000),
            at(0),
        )],
    );
    let mut s = session(0, start);

    s.stepper
        .step(&mut s.engine, at(3), [bar(SPX, 3, dec!(4900))])
        .unwrap();
    assert_eq!(
        position(&s.engine, SPX),
        Some((Side::Sell, dec!(1), dec!(5000)))
    );

    s.engine.action(&order(SPX, Side::Buy, dec!(1), "close"));
    s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(position(&s.engine, SPX), None);
    assert_eq!(balance(&s.engine, "usdt"), dec!(5100));
}

/// A venue lending spot margin up to `max_leverage`, valued in USDT.
fn lending(max_leverage: Decimal) -> MockExecutionConfig {
    config(0).with_spot_margin(
        SpotMarginConfig::new(
            AssetNameExchange::new("usdt"),
            max_leverage,
            MarginEffect::Borrow,
        )
        .unwrap(),
    )
}

/// Short 1 BTC at 30000, with 40000 USDT: 10000 of equity owing 30000.
fn short_one_btc() -> SimStart {
    SimStart::new(
        vec![StartBalance::new(
            AssetNameExchange::new("usdt"),
            dec!(40000),
        )],
        vec![PositionSeed::new(
            "binance_spot-btc_usdt",
            Side::Sell,
            dec!(1),
            dec!(30000),
            at(0),
        )],
    )
}

#[test]
fn a_start_short_on_a_venue_that_lends_owes_its_base_and_pays_interest_from_the_next_boundary() {
    // 87.6% a year on BTC loans, exactly 0.01% an hour.
    let interest = PeriodicMarginInterest::new(SignedDuration::from_hours(1), DayCount::Act365)
        .with_rates(
            AssetNameExchange::new("btc"),
            RateSeries::constant(dec!(0.876)),
        );
    let mut s = session_modelling(
        lending(dec!(4)),
        SimVenueOptions::default().with_margin_interest(Arc::new(interest)),
        short_one_btc(),
        None,
        DefaultStrategy::default(),
    );

    let opening = s
        .stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(30000))])
        .unwrap();
    assert_eq!(
        position(&s.engine, BTC),
        Some((Side::Sell, dec!(1), dec!(30000)))
    );
    assert_eq!(balance(&s.engine, "btc"), Decimal::ZERO);
    assert_eq!(
        loan(&s.engine, "btc"),
        Some(MarginDetails::new(dec!(1), dec!(0)))
    );
    assert_eq!(
        interest_charged(events(&opening)),
        vec![],
        "the loan was taken before the start"
    );

    let boundary = s
        .stepper
        .step(&mut s.engine, at(3600), [bar(BTC, 3600, dec!(30000))])
        .unwrap();
    assert_eq!(
        interest_charged(events(&boundary)),
        vec![(dec!(-0.0001), at(3600))]
    );
    assert_eq!(
        loan(&s.engine, "btc"),
        Some(MarginDetails::new(dec!(1), dec!(0.0001)))
    );
    assert_eq!(
        carry_base(&s.engine, BTC),
        Some(Decimal::ZERO),
        "the default strategy leaves account-level interest on the account"
    );
}

#[test]
fn a_strategy_routing_interest_to_its_base_puts_the_venues_interest_on_the_shorts_carry() {
    let interest = PeriodicMarginInterest::new(SignedDuration::from_hours(1), DayCount::Act365)
        .with_rates(
            AssetNameExchange::new("btc"),
            RateSeries::constant(dec!(0.876)),
        );
    let mut s = session_modelling(
        lending(dec!(4)),
        SimVenueOptions::default().with_margin_interest(Arc::new(interest)),
        short_one_btc(),
        None,
        RoutesToBase,
    );
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(30000))])
        .unwrap();

    let boundary = s
        .stepper
        .step(&mut s.engine, at(3600), [bar(BTC, 3600, dec!(30000))])
        .unwrap();

    let attributed = events(&boundary)
        .into_iter()
        .filter_map(|event| match event {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::CashFlow(flow),
                ..
            })) => Some((flow.amount, flow.instrument)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        attributed,
        vec![(dec!(-0.0001), Some(InstrumentIndex(BTC)))],
        "the audit records the flow as attributed"
    );
    assert_eq!(carry_base(&s.engine, BTC), Some(dec!(-0.0001)));
}

/// 87.6% a year on BTC loans, exactly 0.01% an hour.
fn btc_loans_hourly() -> Arc<PeriodicMarginInterest> {
    Arc::new(
        PeriodicMarginInterest::new(SignedDuration::from_hours(1), DayCount::Act365).with_rates(
            AssetNameExchange::new("btc"),
            RateSeries::constant(dec!(0.876)),
        ),
    )
}

#[test]
fn a_strategy_routing_interest_to_its_base_puts_a_new_shorts_borrow_charge_on_its_carry() {
    let mut s = session_modelling(
        lending(dec!(4)),
        SimVenueOptions::default().with_margin_interest(btc_loans_hourly()),
        usdt(dec!(40000)),
        None,
        RoutesToBase,
    );
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(30000))])
        .unwrap();

    // Sells 1 BTC the account does not hold, so the venue lends it and charges an hour at once.
    s.engine.action(&order(BTC, Side::Sell, dec!(1), "short"));
    let settled = s.stepper.settle(&mut s.engine).unwrap();

    assert_eq!(
        position(&s.engine, BTC).map(|(side, quantity, _)| (side, quantity)),
        Some((Side::Sell, dec!(1)))
    );
    assert_eq!(
        interest_charged(events(&settled)),
        vec![(dec!(-0.0001), at(3))]
    );
    assert_eq!(
        carry_base(&s.engine, BTC),
        Some(dec!(-0.0001)),
        "the charge arrives after the fill that opened the short, so the strategy finds it"
    );
}

#[test]
fn under_next_bar_a_routed_borrow_charge_reaches_the_short_its_held_order_opens() {
    let config =
        lending(dec!(4)).with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut s = session_modelling(
        config,
        SimVenueOptions::default().with_margin_interest(btc_loans_hourly()),
        usdt(dec!(40000)),
        None,
        RoutesToBase,
    );
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(30000))])
        .unwrap();

    // Held for the next bar: lent and charged now, with no position for the charge yet.
    s.engine.action(&order_working(
        BTC,
        Side::Sell,
        dec!(1),
        "short",
        TimeInForce::GoodUntilCancelled { post_only: false },
    ));
    let held = s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(position(&s.engine, BTC), None);
    assert_eq!(
        interest_charged(events(&held)),
        vec![],
        "reported once a position exists for it"
    );

    let released = s
        .stepper
        .step(&mut s.engine, at(4), [bar(BTC, 4, dec!(30000))])
        .unwrap();
    assert_eq!(
        position(&s.engine, BTC).map(|(side, quantity, _)| (side, quantity)),
        Some((Side::Sell, dec!(1)))
    );
    assert_eq!(
        interest_charged(events(&released)),
        vec![(dec!(-0.0001), at(4))],
        "the hold's charge, after the fill and stamped at it"
    );
    assert_eq!(carry_base(&s.engine, BTC), Some(dec!(-0.0001)));
}

#[test]
fn a_start_at_the_venues_lending_limit_is_lent_nothing_more() {
    let loan_after_selling_more = |max_leverage| {
        let mut s = session_modelling(
            lending(max_leverage),
            SimVenueOptions::default(),
            short_one_btc(),
            None,
            DefaultStrategy::default(),
        );
        s.stepper
            .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(30000))])
            .unwrap();
        s.engine.action(&order(BTC, Side::Sell, dec!(0.1), "more"));
        s.stepper.settle(&mut s.engine).unwrap();
        loan(&s.engine, "btc")
    };

    // At leverage 4 the start's 30000 of debt is exactly 3 × its 10000 of equity, the most the
    // start accepts and the most the venue lends.
    assert_eq!(
        loan_after_selling_more(dec!(4)),
        Some(MarginDetails::new(dec!(1), dec!(0)))
    );
    assert_eq!(
        loan_after_selling_more(dec!(5)),
        Some(MarginDetails::new(dec!(1.1), dec!(0)))
    );
}

#[test]
fn an_engine_not_seeded_with_the_venues_start_is_refused() {
    let mut s = session_with(0, holding_btc(), Some(vec![]), DefaultStrategy::default());

    let error = s
        .stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap_err();

    assert!(
        matches!(
            error,
            RustradeError::SimStep(SimStepError::StartMismatch(_))
        ),
        "{error}"
    );
}

#[test]
fn an_engine_seeded_at_another_quantity_or_entry_is_refused() {
    let held = |quantity, entry| {
        vec![PositionSeed::new(
            "binance_spot-btc_usdt",
            Side::Buy,
            quantity,
            entry,
            at(0),
        )]
    };

    for engine_positions in [held(dec!(1), dec!(90)), held(dec!(2), dec!(95))] {
        let mut s = session_with(
            0,
            holding_btc(),
            Some(engine_positions),
            DefaultStrategy::default(),
        );

        let error = s.stepper.settle(&mut s.engine).unwrap_err();
        assert!(
            matches!(
                error,
                RustradeError::SimStep(SimStepError::StartMismatch(_))
            ),
            "{error}"
        );
    }
}

#[test]
fn a_venue_whose_opening_account_it_cannot_index_is_refused() {
    let instruments = instruments();
    let unknown_asset = MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![AssetBalance {
                asset: AssetNameExchange::new("doge"),
                balance: Balance::new(dec!(1), dec!(1)),
                time_exchange: at(0),
            }],
            instruments: vec![],
        },
        rustrade_execution::client::mock::VenueLatency::ZERO,
    );
    let build = SimExecutionBuilder::new(&instruments)
        .add_venue(unknown_asset)
        .unwrap()
        .build();

    let error = SimStepper::<DataKind>::new(build.venues, HistoricalClock::new(at(0))).unwrap_err();

    assert!(
        matches!(
            &error,
            RustradeError::SimStep(SimStepError::Misconfigured(reason))
                if reason.starts_with("SimStepper venue produced an unindexable AccountEvent")
        ),
        "{error}"
    );
}

#[test]
fn a_terminal_audit_ends_the_session() {
    let mut s = session(0, usdt(dec!(10_000)));

    let error = s
        .stepper
        .step(
            &mut s.engine,
            at(3),
            [EngineEvent::Shutdown(Shutdown::Immediate)],
        )
        .unwrap_err();

    assert!(
        matches!(
            error,
            RustradeError::SimStep(SimStepError::EngineStopped(_))
        ),
        "{error}"
    );
    assert!(s.stepper.has_ended());
}

#[test]
fn shutting_the_engine_down_fails_the_next_call_without_delivering_it() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    s.engine.shutdown();

    assert_eq!(
        s.stepper
            .step(&mut s.engine, at(6), [bar(BTC, 6, dec!(110))])
            .unwrap_err(),
        RustradeError::SimStep(SimStepError::Finished)
    );
    assert_eq!(
        price(&s.engine, BTC),
        Some(dec!(100)),
        "the 6s bar is never shown"
    );
    assert!(s.stepper.has_ended());
    assert_eq!(
        s.stepper.settle(&mut s.engine).unwrap_err(),
        RustradeError::SimStep(SimStepError::Finished)
    );

    // `settle` and `finish` observe it the same way.
    for finish in [false, true] {
        let mut s = session(0, usdt(dec!(10_000)));
        s.engine.shutdown();
        let result = match finish {
            false => s.stepper.settle(&mut s.engine),
            true => s.stepper.finish(&mut s.engine),
        };
        assert_eq!(
            result.unwrap_err(),
            RustradeError::SimStep(SimStepError::Finished)
        );
    }
}

#[test]
fn a_shutdown_from_a_strategy_hook_fails_the_call_it_happens_in() {
    let mut s = session_with(0, usdt(dec!(10_000)), None, ShutsDownWhenDisabled);

    let error = s
        .stepper
        .step(
            &mut s.engine,
            at(3),
            [
                bar(BTC, 3, dec!(100)),
                EngineEvent::TradingStateUpdate(TradingState::Disabled),
            ],
        )
        .unwrap_err();

    // The trading state update is auxiliary, so it goes first, and the bar after it is never shown.
    assert_eq!(error, RustradeError::SimStep(SimStepError::Finished));
    assert_eq!(price(&s.engine, BTC), None);
    assert!(s.stepper.has_ended());
}

/// Trades nothing, and shuts the `Engine` down when trading is disabled.
#[derive(Debug, Default)]
struct ShutsDownWhenDisabled;

impl AlgoStrategy for ShutsDownWhenDisabled {
    type State = State;

    fn generate_algo_orders(
        &self,
        _state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        (std::iter::empty(), std::iter::empty())
    }
}

impl ClosePositionsStrategy for ShutsDownWhenDisabled {
    type State = State;

    fn close_positions_requests<'a>(
        &'a self,
        _state: &'a Self::State,
        _filter: &'a InstrumentFilter,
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

impl CashFlowAttributionStrategy for ShutsDownWhenDisabled {
    type State = State;

    fn attribute_cash_flow(
        &mut self,
        _: &Self::State,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        None
    }
}

impl OnDisconnectStrategy<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for ShutsDownWhenDisabled
{
    type OnDisconnect = ();

    fn on_disconnect(_: &mut TestEngine<Self>, _: ExchangeId, _: Disconnect) -> Self::OnDisconnect {
    }
}

impl OnTradingDisabled<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for ShutsDownWhenDisabled
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(engine: &mut TestEngine<Self>) -> Self::OnTradingDisabled {
        engine.shutdown();
    }
}

/// Trades nothing, and gives each account-level cash flow to [`route_to_base`]'s answer.
#[derive(Debug, Default)]
struct RoutesToBase;

impl AlgoStrategy for RoutesToBase {
    type State = State;

    fn generate_algo_orders(
        &self,
        _state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        (std::iter::empty(), std::iter::empty())
    }
}

impl ClosePositionsStrategy for RoutesToBase {
    type State = State;

    fn close_positions_requests<'a>(
        &'a self,
        _state: &'a Self::State,
        _filter: &'a InstrumentFilter,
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

impl CashFlowAttributionStrategy for RoutesToBase {
    type State = State;

    fn attribute_cash_flow(
        &mut self,
        state: &Self::State,
        exchange: ExchangeIndex,
        flow: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        route_to_base(state, exchange, flow)
    }
}

impl OnDisconnectStrategy<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for RoutesToBase
{
    type OnDisconnect = ();

    fn on_disconnect(_: &mut TestEngine<Self>, _: ExchangeId, _: Disconnect) -> Self::OnDisconnect {
    }
}

impl OnTradingDisabled<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for RoutesToBase
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(_: &mut TestEngine<Self>) -> Self::OnTradingDisabled {}
}

#[test]
fn a_stepper_debug_prints_its_progress() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    let debug = format!("{:?}", s.stepper);

    assert!(debug.starts_with("SimStepper"), "{debug}");
    assert!(
        debug.contains("instant: Some(1970-01-01T00:00:03Z)"),
        "{debug}"
    );
}

#[test]
fn a_settle_before_any_step_books_at_the_session_start() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "early"));

    let settled = s.stepper.settle(&mut s.engine).unwrap();

    // The opening account is delivered first, and the order is refused: nothing is priced yet.
    assert_eq!(balance(&s.engine, "usdt"), dec!(10_000));
    assert_eq!(refused(events(&settled)), vec![ClientOrderId::new("early")]);
    assert_eq!(s.stepper.instant(), None);
}

#[test]
fn a_step_with_no_events_delivers_a_deadline_it_reaches() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine.action(&Command::SendOpenRequests(OneOrMany::One(
        OrderRequestOpen {
            key: OrderKey {
                exchange: ExchangeIndex::new(0),
                instrument: InstrumentIndex::new(BTC),
                strategy: StrategyId::new("agent"),
                cid: ClientOrderId::new("gtd"),
            },
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(90)),
                dec!(1),
                OrderKind::Limit,
                TimeInForce::GoodTillDate { expiry: at(5) },
            ),
        },
    )));
    s.stepper.settle(&mut s.engine).unwrap();

    let stepped = s.stepper.step(&mut s.engine, at(6), []).unwrap();

    let expired = events(&stepped)
        .into_iter()
        .filter_map(|event| match event {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::OrderSnapshot(snapshot),
                ..
            })) if matches!(
                snapshot.0.order.state,
                OrderState::Inactive(InactiveOrderState::Expired(_))
            ) =>
            {
                Some(snapshot.0.order.key.cid.clone())
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(expired, vec![ClientOrderId::new("gtd")]);
    assert_eq!(s.stepper.instant(), Some(at(6)));
}

#[test]
fn each_call_starts_a_fresh_feedback_budget() {
    // How many account events booking one market order delivers.
    let per_order = {
        let mut s = session(0, usdt(dec!(10_000)));
        s.stepper
            .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
            .unwrap();
        s.engine.action(&order(BTC, Side::Buy, dec!(1), "probe"));
        s.stepper.settle(&mut s.engine).unwrap().len()
    };

    // One order fits the budget, but two in one stretch would not, were it not reset per call.
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper = s.stepper.with_feedback_limit(per_order);
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "a"));
    s.stepper.settle(&mut s.engine).unwrap();
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "b"));
    s.stepper.settle(&mut s.engine).unwrap();
    // A step with no market data resets it too.
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "c"));
    let stepped = s.stepper.step(&mut s.engine, at(6), []).unwrap();
    assert_eq!(fills(events(&stepped)).len(), 1);

    // And the limit is the one set.
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper = s.stepper.with_feedback_limit(per_order - 1);
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine.action(&order(BTC, Side::Buy, dec!(1), "over"));
    let error = s.stepper.settle(&mut s.engine).unwrap_err();
    assert!(
        matches!(error, RustradeError::SimFeedbackLoop { limit, .. } if limit == per_order - 1),
        "{error}"
    );
}

/// A whole session of caller actions, as one string, for comparing two runs.
fn scripted_run() -> String {
    let mut s = session(0, usdt(dec!(10_000)));
    let mut log = Vec::new();

    for (n, (btc, eth)) in [
        (dec!(100), dec!(50)),
        (dec!(104), dec!(48)),
        (dec!(99), dec!(51)),
    ]
    .into_iter()
    .enumerate()
    {
        let secs = 3 * (n as i64 + 1);
        log.push(format!(
            "{:?}",
            s.stepper
                .step(
                    &mut s.engine,
                    at(secs),
                    [bar(BTC, secs, btc), bar(ETH, secs, eth)]
                )
                .unwrap()
        ));
        let side = if n % 2 == 0 { Side::Buy } else { Side::Sell };
        s.engine
            .action(&order(BTC, side, dec!(1), &format!("btc-{n}")));
        log.push(format!("{:?}", s.stepper.settle(&mut s.engine).unwrap()));
        s.engine
            .action(&order(ETH, side, dec!(2), &format!("eth-{n}")));
        log.push(format!("{:?}", s.stepper.settle(&mut s.engine).unwrap()));
    }
    log.push(format!("{:?}", s.stepper.finish(&mut s.engine).unwrap()));

    log.join("\n")
}

#[test]
fn the_same_inputs_give_the_same_events() {
    assert_eq!(scripted_run(), scripted_run());
}

/// Buys one unit of each instrument on every bar while flat, and sells it on the next bar.
///
/// It acts once per bar per instrument, so it is driven identically by a backtest, which shows it
/// every event, and by a stepper.
#[derive(Debug, Default)]
struct EveryBar {
    acted: Mutex<FnvHashMap<InstrumentIndex, (Timestamp, Side)>>,
    /// Sells as soon as the buy is filled, rather than on the next bar.
    sells_at_once: bool,
}

impl AlgoStrategy for EveryBar {
    type State = State;

    fn generate_algo_orders(
        &self,
        state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let mut acted = self.acted.lock().unwrap();
        let opens = state
            .instruments
            .instruments(&InstrumentFilter::None)
            .filter_map(|instrument| {
                let bar = instrument.data.candle?.close_time;
                let side = match instrument.position.positions.is_empty() {
                    true => Side::Buy,
                    false => Side::Sell,
                };
                let done = acted.get(&instrument.key).is_some_and(|(acted_on, acted)| {
                    let exits = self.sells_at_once && (*acted, side) == (Side::Buy, Side::Sell);
                    *acted_on == bar && !exits
                });
                if done || !instrument.orders.0.is_empty() {
                    return None;
                }
                acted.insert(instrument.key, (bar, side));

                Some(OrderRequestOpen {
                    key: OrderKey {
                        exchange: instrument.instrument.exchange,
                        instrument: instrument.key,
                        strategy: StrategyId::new("every-bar"),
                        cid: ClientOrderId::new(format!(
                            "{}-{}-{side}",
                            instrument.key,
                            bar.as_second()
                        )),
                    },
                    state: RequestOpen::new(
                        side,
                        None,
                        dec!(1),
                        OrderKind::Market,
                        TimeInForce::ImmediateOrCancel,
                    ),
                })
            })
            .collect::<Vec<_>>();

        (std::iter::empty(), opens)
    }
}

impl ClosePositionsStrategy for EveryBar {
    type State = State;

    fn close_positions_requests<'a>(
        &'a self,
        _state: &'a Self::State,
        _filter: &'a InstrumentFilter,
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

impl CashFlowAttributionStrategy for EveryBar {
    type State = State;

    fn attribute_cash_flow(
        &mut self,
        _: &Self::State,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        None
    }
}

impl OnDisconnectStrategy<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for EveryBar
{
    type OnDisconnect = ();

    fn on_disconnect(_: &mut TestEngine<Self>, _: ExchangeId, _: Disconnect) -> Self::OnDisconnect {
    }
}

impl OnTradingDisabled<HistoricalClock, State, MultiExchangeTxMap, DefaultRiskManager<State>>
    for EveryBar
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(_: &mut TestEngine<Self>) -> Self::OnTradingDisabled {}
}

/// Bars for both instruments at three instants, the second and third with prices moved.
fn bars() -> Vec<(Timestamp, Vec<EngineEvent<DataKind>>)> {
    [
        (dec!(100), dec!(50)),
        (dec!(104), dec!(48)),
        (dec!(99), dec!(51)),
    ]
    .into_iter()
    .enumerate()
    .map(|(n, (btc, eth))| {
        let secs = 3 * (n as i64 + 1);
        (at(secs), vec![bar(BTC, secs, btc), bar(ETH, secs, eth)])
    })
    .collect()
}

/// Runs `strategy` over `source` through the runner a backtest uses, over the same venues and
/// `Engine` as [`session`], with `venue_events` as its venue feed if there are any.
async fn streamed(
    latency_ms: u64,
    strategy: EveryBar,
    source: Vec<Timed<EngineEvent<DataKind>>>,
    venue_events: Vec<MarketEvent<InstrumentIndex, DataKind>>,
) -> (TestEngine<EveryBar>, Vec<Fill>) {
    let instruments = instruments();
    let build = SimExecutionBuilder::new(&instruments)
        .add_venue_with_start(
            config(latency_ms),
            SimVenueOptions::default(),
            usdt(dec!(10_000)),
        )
        .unwrap()
        .build();
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = build;
    let clock = HistoricalClock::new(at(0));
    let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(at(0))
    .trading_state(TradingState::Enabled)
    .build();
    let mut engine: TestEngine<EveryBar> = Engine::new(
        clock.clone(),
        state,
        execution_tx_map,
        InFlightDeadlines::default(),
        strategy,
        DefaultRiskManager::default(),
    );

    let mut booked = Vec::new();
    let mut runner = SimRunner::new(venues, stream::iter(source), clock);
    if !venue_events.is_empty() {
        runner = runner.with_venue_feed(stream::iter(
            venue_events
                .into_iter()
                .map(|event| Ok(MarketStreamEvent::Item(event))),
        ));
    }
    let mut feed = runner.inspect(|event| booked.extend(fills([event])));
    async_run(&mut feed, &mut engine).await;
    drop(feed);

    (engine, booked)
}

#[tokio::test]
async fn stepping_books_what_a_backtest_over_the_same_bars_books() {
    // Stepped.
    let mut stepped = session_with(0, usdt(dec!(10_000)), None, EveryBar::default());
    let mut stepped_fills = Vec::new();
    for (time, instant) in bars() {
        let audits = stepped
            .stepper
            .step(&mut stepped.engine, time, instant)
            .unwrap();
        stepped_fills.extend(fills(events(&audits)));
    }
    let audits = stepped.stepper.finish(&mut stepped.engine).unwrap();
    stepped_fills.extend(fills(events(&audits)));

    let source = bars()
        .into_iter()
        .flat_map(|(time, events)| events.into_iter().map(move |event| Timed::new(event, time)))
        .collect::<Vec<_>>();
    let (streamed, streamed_fills) = streamed(0, EveryBar::default(), source, vec![]).await;

    assert_eq!(stepped_fills.len(), 6, "a buy, a sell and a buy on each");
    assert_eq!(stepped_fills, streamed_fills);
    for asset in ["usdt", "btc", "eth"] {
        assert_eq!(
            balance(&stepped.engine, asset),
            balance(&streamed, asset),
            "{asset}"
        );
    }
}

/// A limit whose `cancel_after` runs out before a bar crosses it is cancelled by the engine at its
/// deadline, on simulated time, so the bar that would have filled it fills nothing.
#[test]
fn a_limit_whose_cancel_after_runs_out_is_cancelled_before_a_later_bar_can_fill_it() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();

    let Command::SendOpenRequests(OneOrMany::One(mut request)) =
        limit_order(BTC, Side::Buy, dec!(1), dec!(95), "timed")
    else {
        unreachable!()
    };
    request.state = request
        .state
        .with_cancel_after(std::time::Duration::from_secs(2));
    s.engine
        .action(&Command::SendOpenRequests(OneOrMany::One(request)));
    let resting = s.stepper.settle(&mut s.engine).unwrap();
    assert!(fills(events(&resting)).is_empty(), "the limit rests");

    let stepped = s
        .stepper
        .step(&mut s.engine, at(6), [bar(BTC, 6, dec!(94))])
        .unwrap();

    let cancels_sent = stepped
        .iter()
        .filter_map(|audit| match audit {
            EngineAudit::Process(process) => Some(process.outputs.iter()),
            EngineAudit::FeedEnded => None,
        })
        .flatten()
        .filter(|output| {
            matches!(
                output,
                rustrade::engine::EngineOutput::OrderDeadline(
                    rustrade::engine::order_deadline::OrderDeadlineOutput::Cancel(cancel)
                ) if !cancel.sent.is_none()
            )
        })
        .count();
    assert_eq!(cancels_sent, 1, "{stepped:?}");
    let cancelled_at = events(&stepped).into_iter().find_map(|event| match event {
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            kind: AccountEventKind::OrderCancelled(response),
            ..
        })) => response
            .state
            .as_ref()
            .ok()
            .map(|cancelled| cancelled.time_exchange),
        _ => None,
    });
    assert_eq!(cancelled_at, Some(at(5)), "{stepped:?}");
    assert!(
        fills(events(&stepped)).is_empty(),
        "the bar at 6 fills nothing"
    );
    assert_eq!(position(&s.engine, BTC), None);
}

/// A candle on `instrument` closing at `secs` and lasting `period` seconds, all at `close` but for
/// its `low`.
fn lasting(
    instrument: usize,
    secs: i64,
    low: Decimal,
    close: Decimal,
    period: u64,
) -> MarketEvent<InstrumentIndex, DataKind> {
    MarketEvent {
        time_exchange: at(secs),
        time_received: at(secs),
        exchange: EXCHANGE,
        instrument: InstrumentIndex::new(instrument),
        kind: DataKind::Candle(
            Candle::new(at(secs), close, close, low, close)
                .with_volume(Some(dec!(10)))
                .with_period(Some(std::time::Duration::from_secs(period))),
        ),
    }
}

fn shown(event: MarketEvent<InstrumentIndex, DataKind>) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(event))
}

/// An order is matched against the venue events between two steps, at their own instants, and the
/// `Engine` is shown the fill but not what filled it.
#[test]
fn a_step_matches_orders_against_the_venue_events_since_the_last() {
    let mut s = session(0, usdt(dec!(10_000)));
    let minute = |secs, low| shown(lasting(BTC, secs, low, dec!(100), 60));
    s.stepper
        .step(&mut s.engine, at(60), [minute(60, dec!(100))])
        .unwrap();
    s.engine
        .action(&limit_order(BTC, Side::Buy, dec!(1), dec!(97), "limit"));

    let stepped = s
        .stepper
        .step_with_venue_events(
            &mut s.engine,
            at(120),
            [minute(120, dec!(95))],
            [
                lasting(BTC, 61, dec!(100), dec!(100), 1),
                lasting(BTC, 80, dec!(95), dec!(99), 1),
                lasting(BTC, 120, dec!(100), dec!(100), 1),
            ],
        )
        .unwrap();
    let seen = events(&stepped);
    assert_eq!(
        fills(seen.iter().copied()),
        [(
            InstrumentIndex::new(BTC),
            Side::Buy,
            dec!(97),
            dec!(1),
            at(80)
        )]
    );
    let bars = seen
        .iter()
        .filter(|event| matches!(event, EngineEvent::Market(_)));
    assert_eq!(bars.count(), 1, "the strategy's bar, and no venue event");
    s.stepper.finish(&mut s.engine).unwrap();
}

/// A split acts on the venue before a venue event at its instant, so an order priced before the
/// split is cancelled by it, not filled by a price after it.
#[test]
fn a_split_reaches_the_venue_before_a_venue_event_at_its_instant() {
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step(&mut s.engine, at(3), [bar(BTC, 3, dec!(100))])
        .unwrap();
    s.engine
        .action(&limit_order(BTC, Side::Buy, dec!(1), dec!(95), "limit"));
    s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(tracked(&s.engine, BTC), [ClientOrderId::new("limit")]);

    let split = EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: InstrumentIndex::new(BTC),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Fractional,
        effective_time: at(4),
    };
    let audits = s
        .stepper
        .step_with_venue_events(
            &mut s.engine,
            at(4),
            [split],
            [lasting(BTC, 4, dec!(50), dec!(50), 1)],
        )
        .unwrap();

    assert_eq!(fills(events(&audits)), []);
    assert!(tracked(&s.engine, BTC).is_empty(), "the split cancelled it");
}

/// Stepped and streamed, a strategy that replies to its fills between two bars books the same
/// trades, against the venue feed rather than its own bars.
#[tokio::test]
async fn stepping_books_what_a_backtest_with_the_same_venue_feed_books() {
    let strategy = || EveryBar {
        sells_at_once: true,
        ..EveryBar::default()
    };
    let steps = [60, 120, 180].map(|secs| {
        let shown = [BTC, ETH].map(|key| shown(lasting(key, secs, dec!(50), dec!(100), 60)));
        // Prices the strategy's bars never close at, so a fill shows which feed it came from.
        let fed = (secs - 59..=secs)
            .step_by(5)
            .flat_map(|at| {
                [BTC, ETH].map(|key| {
                    let price = Decimal::from(70 + at % 7 + key as i64);
                    lasting(key, at, price, price, 1)
                })
            })
            .collect::<Vec<_>>();
        (at(secs), shown, fed)
    });

    // Three seconds each way, so orders arrive, and answers return, between the feed's bars.
    let mut stepped = session_with(6_000, usdt(dec!(10_000)), None, strategy());
    let mut stepped_fills = Vec::new();
    for (time, shown, fed) in steps.clone() {
        let audits = stepped
            .stepper
            .step_with_venue_events(&mut stepped.engine, time, shown, fed)
            .unwrap();
        stepped_fills.extend(fills(events(&audits)));
    }
    let audits = stepped.stepper.finish(&mut stepped.engine).unwrap();
    stepped_fills.extend(fills(events(&audits)));

    let source = steps
        .iter()
        .flat_map(|(time, shown, _)| shown.clone().map(|event| Timed::new(event, *time)))
        .collect();
    let feed = steps.iter().flat_map(|(_, _, fed)| fed.clone()).collect();
    let (engine, streamed_fills) = streamed(6_000, strategy(), source, feed).await;

    assert_eq!(stepped_fills, streamed_fills);
    let within = |from, to| {
        stepped_fills
            .iter()
            .filter(|fill| at(from) < fill.4 && fill.4 < at(to) && fill.2 < dec!(80))
            .map(|fill| fill.1)
            .collect::<Vec<_>>()
    };
    use Side::{Buy, Sell};
    assert_eq!(within(60, 120), [Buy, Buy, Sell, Sell]);
    assert_eq!(within(120, 180), [Buy, Buy, Sell, Sell]);
    for asset in ["usdt", "btc", "eth"] {
        assert_eq!(balance(&stepped.engine, asset), balance(&engine, asset));
    }
}

/// Trading stops ten minutes into the hour, and the venue feed's bars after that report no volume.
/// The strategy's bar for the hour holds the trading before the stop, so an order sent on its close
/// waits for the market to trade again, under `Wait`.
#[test]
fn the_strategys_bar_does_not_freshen_a_market_the_venue_feed_shows_idle() {
    let wait = StaleMarketPolicy::Wait {
        max_age: std::time::Duration::from_secs(30),
    };
    let mut s = session_configured(
        config(0).with_stale_market(wait),
        usdt(dec!(10_000)),
        None,
        DefaultStrategy::default(),
    );
    let fine = |secs: i64, volume| {
        let mut event = lasting(BTC, secs, dec!(100), dec!(100), 30);
        if let DataKind::Candle(candle) = &mut event.kind {
            *candle = candle.with_volume(Some(volume));
        }
        event
    };
    let hour = |secs| shown(lasting(BTC, secs, dec!(100), dec!(100), 3_600));
    let fed = (30..=3_600).step_by(30).map(|secs| match secs <= 600 {
        true => fine(secs, dec!(1)),
        false => fine(secs, dec!(0)),
    });
    s.stepper
        .step_with_venue_events(&mut s.engine, at(3_600), [hour(3_600)], fed)
        .unwrap();

    s.engine.action(&order_working(
        BTC,
        Side::Buy,
        dec!(1),
        "at-close",
        TimeInForce::GoodUntilCancelled { post_only: false },
    ));
    let settled = s.stepper.settle(&mut s.engine).unwrap();
    assert_eq!(fills(events(&settled)), []);

    // Trading resumes a minute into the next hour.
    let resumed = [fine(3_630, dec!(0)), fine(3_660, dec!(1))];
    let audits = s
        .stepper
        .step_with_venue_events(&mut s.engine, at(7_200), [hour(7_200)], resumed)
        .unwrap();
    let filled_at = fills(events(&audits))
        .iter()
        .map(|fill| fill.4)
        .collect::<Vec<_>>();
    assert_eq!(filled_at, [at(3_660)]);
}

/// A minute's candle on BTC closing at `secs`, that opened at `open` and closed at 110.
fn minute_opening_at(secs: i64, open: Decimal) -> EngineEvent<DataKind> {
    let mut event = lasting(BTC, secs, dec!(90), dec!(110), 60);
    if let DataKind::Candle(candle) = &mut event.kind {
        candle.open = open;
    }
    shown(event)
}

/// The open of a cancel-then-open group sent on a bar's close waits for the cancel's answer, so it
/// arrives three legs after the close. Sent once a fill at that close is reported, a leg after it,
/// it arrives two round trips after the close, which is what the venue allows by default: both
/// still fill at the open of the bar that began on that close.
#[test]
fn a_group_sent_on_a_close_fills_at_the_next_bars_open_despite_waiting_for_its_cancel() {
    // Three seconds each way.
    let next_bar =
        config(6_000).with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let within = |secs| {
        next_bar
            .clone()
            .with_next_bar_grace(std::time::Duration::from_secs(secs))
    };
    for (config, sent_at, price) in [
        (next_bar.clone(), 120, dec!(101)),
        (next_bar.clone(), 123, dec!(101)),
        (within(8), 120, dec!(110)),
        (within(11), 123, dec!(110)),
    ] {
        let start = usdt(dec!(10_000));
        let mut s = session_configured(config, start, None, DefaultStrategy::default());
        let first = minute_opening_at(60, dec!(100));
        s.stepper.step(&mut s.engine, at(60), [first]).unwrap();
        // Far enough below the market to rest until it is cancelled.
        s.engine
            .action(&limit_order(BTC, Side::Buy, dec!(1), dec!(50), "resting"));
        let second = minute_opening_at(120, dec!(110));
        s.stepper.step(&mut s.engine, at(120), [second]).unwrap();
        if sent_at > 120 {
            s.stepper.step(&mut s.engine, at(sent_at), []).unwrap();
        }

        let Command::SendOpenRequests(OneOrMany::One(open)) =
            order(BTC, Side::Buy, dec!(1), "swapped")
        else {
            unreachable!("`order` sends one open");
        };
        let cancel = OrderRequestCancel {
            key: OrderKey {
                cid: ClientOrderId::new("resting"),
                ..open.key.clone()
            },
            state: RequestCancel { id: None },
        };
        let group = CancelThenOpen::new(vec![cancel], vec![open]);
        s.engine
            .action(&Command::SendCancelThenOpenRequests(OneOrMany::One(group)));
        let third = minute_opening_at(180, dec!(101));
        let mut audits = s.stepper.step(&mut s.engine, at(180), [third]).unwrap();
        // The fill is reported three seconds after the bar that made it.
        let after = minute_opening_at(240, dec!(110));
        audits.extend(s.stepper.step(&mut s.engine, at(240), [after]).unwrap());

        let traded = fills(events(&audits));
        assert_eq!(
            traded
                .iter()
                .map(|fill| (fill.2, fill.4))
                .collect::<Vec<_>>(),
            [(price, at(180))],
            "sent at {sent_at}"
        );
    }
}

/// An order sent on a bar's close reaches the venue after the next bar began, late by its latency
/// alone, so it still fills at that bar's open, unless the venue is told to allow no such delay.
#[test]
fn an_order_sent_on_a_close_fills_at_the_next_bars_open_despite_its_latency() {
    let minute = minute_opening_at;
    // Three seconds each way.
    let next_bar =
        config(6_000).with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let strict = next_bar
        .clone()
        .with_next_bar_grace(std::time::Duration::ZERO);
    for (config, price) in [(next_bar, dec!(101)), (strict, dec!(110))] {
        let mut s =
            session_configured(config, usdt(dec!(10_000)), None, DefaultStrategy::default());
        let first = minute(60, dec!(100));
        s.stepper.step(&mut s.engine, at(60), [first]).unwrap();
        s.engine.action(&order(BTC, Side::Buy, dec!(1), "on-close"));
        let next = minute(120, dec!(101));
        let mut audits = s.stepper.step(&mut s.engine, at(120), [next]).unwrap();
        // The fill is reported three seconds after the bar that made it.
        let after = minute(180, dec!(110));
        audits.extend(s.stepper.step(&mut s.engine, at(180), [after]).unwrap());

        let traded = fills(events(&audits));
        assert_eq!(
            traded
                .iter()
                .map(|fill| (fill.2, fill.4))
                .collect::<Vec<_>>(),
            [(price, at(120))]
        );
    }
}

/// Steps that show the strategy bars before any venue events are reported once those begin, since
/// orders were matched against the bars. The first step is not counted.
#[test]
fn venue_events_that_begin_late_are_reported() {
    for (bars_before, reported) in [(1, 0), (3, 1)] {
        let mut s = session(0, usdt(dec!(10_000)));
        for step in 1..=bars_before {
            let minute = shown(lasting(BTC, step * 60, dec!(100), dec!(100), 60));
            s.stepper
                .step(&mut s.engine, at(step * 60), [minute])
                .unwrap();
        }
        let now = (bars_before + 1) * 60;
        let (stepped, logged) = capture(|| {
            s.stepper.step_with_venue_events(
                &mut s.engine,
                at(now),
                [shown(lasting(BTC, now, dec!(100), dec!(100), 60))],
                [lasting(BTC, now - 1, dec!(100), dec!(100), 1)],
            )
        });
        stepped.unwrap();
        // Once for the steps, and not again for each instrument.
        let late = logged
            .iter()
            .filter(|event| event.message().contains("until now"))
            .count();
        assert_eq!(late, reported, "{bars_before} steps before");
    }
}

#[test]
fn a_step_refuses_venue_events_it_cannot_place() {
    let venue = |secs| lasting(BTC, secs, dec!(100), dec!(100), 1);
    let off_step = |previous, found| {
        RustradeError::SimStep(SimStepError::VenueEventOffStep {
            time: at(120),
            previous: at(previous),
            found: at(found),
        })
    };

    // The first step reaches back to the session start, and no further.
    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step_with_venue_events(&mut s.engine, at(120), [], [venue(0), venue(120)])
        .unwrap();
    let mut s = session(0, usdt(dec!(10_000)));
    let refused = s
        .stepper
        .step_with_venue_events(&mut s.engine, at(120), [], [venue(-1)]);
    assert_eq!(refused.unwrap_err(), off_step(0, -1));

    let out_of_order = VenueFeedError::NotAscending {
        time: at(70),
        previous: at(80),
    };
    for (venue_events, expected) in [
        (vec![venue(60)], off_step(60, 60)),
        (vec![venue(90), venue(121)], off_step(60, 121)),
        (vec![venue(80), venue(70)], out_of_order.into()),
    ] {
        let mut s = session(0, usdt(dec!(10_000)));
        s.stepper.step(&mut s.engine, at(60), []).unwrap();
        let refused = s
            .stepper
            .step_with_venue_events(&mut s.engine, at(120), [], venue_events);
        assert_eq!(refused.unwrap_err(), expected);
        assert!(s.stepper.has_ended());
    }
}

#[test]
fn a_stepper_refuses_a_bar_with_no_period_and_venue_events_that_reach_no_venue() {
    let mut s = session(0, usdt(dec!(10_000)));
    let refused = s.stepper.step_with_venue_events(
        &mut s.engine,
        at(60),
        [bar(ETH, 60, dec!(50)), bar(BTC, 60, dec!(100))],
        [lasting(BTC, 60, dec!(100), dec!(100), 1)],
    );
    assert_eq!(
        refused.unwrap_err(),
        RustradeError::VenueFeed(VenueFeedError::BarWithoutPeriod {
            instrument: InstrumentIndex::new(BTC),
            time: at(60),
        }),
        "the venue events say nothing of the other instrument"
    );

    let mut s = session(0, usdt(dec!(10_000)));
    s.stepper
        .step_with_venue_events(
            &mut s.engine,
            at(60),
            [],
            [lasting(9, 60, dec!(100), dec!(100), 1)],
        )
        .unwrap();
    assert_eq!(
        s.stepper.finish(&mut s.engine).unwrap_err(),
        RustradeError::VenueFeed(VenueFeedError::ReachedNoVenue {
            early: 0,
            unlisted: 1
        })
    );
}
