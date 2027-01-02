#![allow(clippy::unwrap_used, clippy::expect_used)] // Benchmark code: panics acceptable

//! The per-step cost of driving one simulated venue bar by bar with a `SimStepper`, as a
//! backtest or RL loop does: one spot instrument on a cross margin account with hourly interest,
//! zero latency, fixed slippage.
//!
//! - `hold`: each step shows the engine a bar and nothing else.
//! - `round_trip`: each step shows a bar, then sends one market order (buying and selling in
//!   turn) and settles it, so every step fills.
//! - `bars`: as `hold`, with bars that give their period, a minute or a day, so the venue works out
//!   when each one began. `_calendar` adds a session calendar, and `_resting` a buy limit that
//!   rests far below the market throughout.
//! - `build`: a fresh session, which every episode needs.
//!
//! Each iteration but `build`'s runs `STEPS` bars on a fresh session, one second apart in `hold`
//! and `round_trip`; building the session is excluded. `build` times the construction alone.

use criterion::{BatchSize, Criterion, Throughput};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent,
    engine::{
        Engine,
        clock::HistoricalClock,
        command::Command,
        in_flight::InFlightDeadlines,
        state::{
            EngineState, builder::EngineStateBuilder, global::DefaultGlobalData,
            instrument::data::DefaultInstrumentMarketData, trading::TradingState,
        },
    },
    execution::sim::{
        SimEngine, SimExecutionBuild, SimExecutionBuilder, SimStart, SimStepper, SimVenueOptions,
        StartBalance,
    },
    risk::DefaultRiskManager,
    strategy::DefaultStrategy,
};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::candle::Candle,
};
use rustrade_execution::{
    AccountSnapshot,
    client::mock::{
        ClosedSessionPolicy, MockExecutionConfig, SessionCalendarConfig, SessionConfig,
        VenueLatency,
    },
    holding_cost::{DayCount, RateSeries},
    margin::{MarginEffect, PeriodicMarginInterest, SpotMarginConfig},
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestOpen, RequestOpen},
    },
    slippage::SlippageConfig,
};
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    calendar::DailySession,
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::InstrumentIndex,
    test_utils::instrument,
    zone,
};
use rustrade_integration::collection::one_or_many::OneOrMany;
use std::{hint::black_box, sync::Arc, time::Duration};

criterion::criterion_main!(benchmark_sim_stepper);

criterion::criterion_group!(
    name = benchmark_sim_stepper;
    config = Criterion::default();
    targets = bench_steps, bench_bars, bench_build
);

const EXCHANGE: ExchangeId = ExchangeId::Mock;
const STEPS: usize = 100;
const MINUTE: i64 = 60;
const DAY: i64 = 86_400;

/// The bars of a run, and the venue they are shown to.
#[derive(Clone, Copy)]
struct Bars {
    /// When the session starts, in seconds since the epoch.
    start: i64,
    /// Seconds from the start to the end of bar 0.
    first: i64,
    /// Seconds between bars. Daily bars leave out the weekends.
    every: i64,
    /// Whether a bar says how long it is.
    period: bool,
    /// Whether the venue trades only from 09:30 to 16:00 on weekdays in New York, and holds what
    /// it is sent outside them.
    calendar: bool,
}

/// One-second bars that give no period, from a UTC midnight, so a run crosses no interest boundary.
const SECONDS: Bars = Bars {
    start: DAY * 20_000,
    first: 0,
    every: 1,
    period: false,
    calendar: false,
};

/// 16:00 in New York on Monday 2024-04-01. New York's clocks do not change in the `STEPS` weekdays
/// after it, so every daily bar ends at a close.
const NEW_YORK_CLOSE: i64 = 1_712_001_600;

/// Daily bars, each ending at 16:00 on a weekday in New York.
const DAILY: Bars = Bars {
    start: NEW_YORK_CLOSE,
    first: 0,
    every: DAY,
    period: true,
    calendar: false,
};

/// Minute bars, the first ending at 09:31 the next day, so a run stays inside one session.
const MINUTES: Bars = Bars {
    first: 17 * 60 * MINUTE + 31 * MINUTE,
    every: MINUTE,
    ..DAILY
};

impl Bars {
    fn start(&self) -> Timestamp {
        Timestamp::from_second(self.start).unwrap()
    }

    fn end(&self, step: usize) -> Timestamp {
        let step = step as i64;
        let bars = if self.every == DAY {
            // From a Monday, five bars to a week.
            step / 5 * 7 + step % 5
        } else {
            step
        };
        Timestamp::from_second(self.start + self.first + bars * self.every).unwrap()
    }
}

type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
type BenchEngine = SimEngine<
    DefaultGlobalData,
    DefaultInstrumentMarketData,
    DefaultStrategy<State>,
    DefaultRiskManager<State>,
>;

struct Session {
    engine: BenchEngine,
    stepper: SimStepper<DataKind>,
}

fn session(bars: Bars) -> Session {
    let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usd")]);
    let mut config = MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![],
            instruments: vec![],
        },
        VenueLatency::ZERO,
    )
    .with_slippage(SlippageConfig::fixed(dec!(0.01)).unwrap())
    .with_spot_margin(
        SpotMarginConfig::new(
            AssetNameExchange::new("usd"),
            dec!(3),
            MarginEffect::NoSideEffect,
        )
        .unwrap(),
    );
    if bars.calendar {
        let sessions = DailySession::new(
            jiff::civil::time(9, 30, 0, 0),
            jiff::civil::time(16, 0, 0, 0),
            zone::new_york().clone(),
        )
        .unwrap();
        config = config.with_sessions(
            SessionConfig::new(SessionCalendarConfig::Daily(sessions))
                .with_when_closed(ClosedSessionPolicy::Hold),
        );
    }
    let interest = PeriodicMarginInterest::new(SignedDuration::from_hours(1), DayCount::Act365)
        .with_rates(
            AssetNameExchange::new("btc"),
            RateSeries::constant(dec!(0.08)),
        );
    let options = SimVenueOptions::default().with_margin_interest(Arc::new(interest));
    let start = SimStart::new(
        vec![StartBalance::new(
            AssetNameExchange::new("usd"),
            dec!(10000),
        )],
        vec![],
    );

    let build = SimExecutionBuilder::new(&instruments)
        .add_venue_with_start(config, options, start)
        .unwrap()
        .build();
    let seeds = build.position_seeds();
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = build;

    let clock = HistoricalClock::new(bars.start());
    let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(bars.start())
    .trading_state(TradingState::Enabled)
    .positions(seeds)
    .build();

    Session {
        engine: Engine::new(
            clock.clone(),
            state,
            execution_tx_map,
            InFlightDeadlines::default(),
            DefaultStrategy::default(),
            DefaultRiskManager::default(),
        ),
        stepper: SimStepper::new(venues, clock).unwrap(),
    }
}

fn bar(bars: Bars, step: usize) -> EngineEvent<DataKind> {
    let end = bars.end(step);
    let close = dec!(30000) + Decimal::from(step % 7) * dec!(10);
    let period = bars
        .period
        .then(|| Duration::from_secs(bars.every.unsigned_abs()));
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: end,
        time_received: end,
        exchange: EXCHANGE,
        instrument: InstrumentIndex::new(0),
        kind: DataKind::Candle(
            Candle::new(end, close, close, close, close)
                .with_volume(Some(dec!(100)))
                .with_trade_count(Some(0))
                .with_period(period),
        ),
    }))
}

fn market_order(side: Side, step: usize) -> Command {
    let state = RequestOpen::new(
        side,
        None,
        dec!(0.1),
        OrderKind::Market,
        TimeInForce::ImmediateOrCancel,
    );
    open(&step.to_string(), state)
}

/// A buy that never fills: the bars stay near 30000.
fn resting_order() -> Command {
    let state = RequestOpen::new(
        Side::Buy,
        Some(dec!(1000)),
        dec!(0.1),
        OrderKind::Limit,
        TimeInForce::GoodUntilCancelled { post_only: false },
    );
    open("resting", state)
}

fn open(cid: &str, state: RequestOpen) -> Command {
    Command::SendOpenRequests(OneOrMany::One(OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex::new(0),
            instrument: InstrumentIndex::new(0),
            strategy: StrategyId::new("bench"),
            cid: ClientOrderId::new(cid),
        },
        state,
    }))
}

/// Run bars 1 to `STEPS`, trading on each when `round_trip`, and return the audits delivered.
fn run(session: &mut Session, bars: Bars, round_trip: bool) -> usize {
    let mut audits = 0;
    for step in 1..=STEPS {
        audits += session
            .stepper
            .step(&mut session.engine, bars.end(step), [bar(bars, step)])
            .unwrap()
            .len();
        if round_trip {
            let side = if step % 2 == 1 { Side::Buy } else { Side::Sell };
            session.engine.action(&market_order(side, step));
            audits += session.stepper.settle(&mut session.engine).unwrap().len();
        }
    }
    audits
}

fn bench_steps(c: &mut Criterion) {
    // A round trip that never fills would time nothing but refusals.
    let mut probe = session(SECONDS);
    run(&mut probe, SECONDS, true);
    let flat = probe
        .engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex::new(0))
        .position
        .positions
        .is_empty();
    assert!(flat, "the round trips must close flat");
    let closed = probe
        .engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex::new(0))
        .tear_sheet
        .pnl_returns
        .total
        .count;
    assert_eq!(
        closed,
        Decimal::from(STEPS / 2),
        "every round trip must close a position into the tear sheet"
    );
    let usd = probe
        .engine
        .state
        .assets
        .0
        .values()
        .find(|asset| asset.asset.name_exchange.name() == "usd")
        .and_then(|asset| asset.balance.as_ref())
        .unwrap()
        .value
        .total;
    assert!(
        usd < dec!(10000),
        "the round trips must pay slippage: {usd}"
    );
    assert_eq!(
        probe.engine.state.trading,
        TradingState::Enabled,
        "the session must still be trading"
    );

    for (name, round_trip) in [("hold", false), ("round_trip", true)] {
        let mut group = c.benchmark_group(format!("sim_stepper/{name}"));
        group.throughput(Throughput::Elements(STEPS as u64));
        group.bench_function("steps", |b| {
            b.iter_batched_ref(
                || session(SECONDS),
                |session| black_box(run(session, SECONDS, round_trip)),
                BatchSize::SmallInput,
            )
        });
        group.finish();
    }
}

/// A session that has seen bar 0, so its market is priced, with an order resting if `resting`.
fn opened(bars: Bars, resting: bool) -> Session {
    let mut session = session(bars);
    session
        .stepper
        .step(&mut session.engine, bars.end(0), [bar(bars, 0)])
        .unwrap();
    if resting {
        session.engine.action(&resting_order());
        session.stepper.settle(&mut session.engine).unwrap();
    }
    session
}

fn bench_bars(c: &mut Criterion) {
    let mut group = c.benchmark_group("sim_stepper/bars");
    group.throughput(Throughput::Elements(STEPS as u64));
    for (length, bars) in [("minute", MINUTES), ("daily", DAILY)] {
        for (venue, calendar) in [("", false), ("_calendar", true)] {
            for (orders, resting) in [("", false), ("_resting", true)] {
                let name = format!("{length}{venue}{orders}");
                let bars = Bars { calendar, ..bars };

                // An order that was refused, or that filled, would leave nothing resting to time.
                let mut probe = opened(bars, resting);
                run(&mut probe, bars, false);
                let open = probe
                    .engine
                    .state
                    .instruments
                    .instrument_index(&InstrumentIndex::new(0))
                    .orders
                    .0
                    .len();
                assert_eq!(open, usize::from(resting), "{name}: orders still open");

                group.bench_function(name, |b| {
                    b.iter_batched_ref(
                        || opened(bars, resting),
                        |session| black_box(run(session, bars, false)),
                        BatchSize::SmallInput,
                    )
                });
            }
        }
    }
    group.finish();
}

fn bench_build(c: &mut Criterion) {
    c.bench_function("sim_stepper/build", |b| {
        b.iter(|| black_box(session(SECONDS)))
    });
}
