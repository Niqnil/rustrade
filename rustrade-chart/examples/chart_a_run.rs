#![allow(clippy::unwrap_used, clippy::expect_used)] // Example code: panics acceptable for demonstration

//! Runs a moving-average crossover over made-up prices of two instruments, records the run, and
//! writes its chart to an HTML file, or one image of the first instrument:
//!
//! ```text
//! cargo run -p rustrade-chart --example chart_a_run -- run.html [bars]
//! cargo run -p rustrade-chart --example chart_a_run -- run.svg [bars]
//! cargo run -p rustrade-chart --example chart_a_run --features png -- run.png [bars]
//! ```

use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rustrade::{
    EngineEvent,
    engine::{
        Engine,
        clock::HistoricalClock,
        command::Command,
        in_flight::InFlightDeadlines,
        state::{
            builder::EngineStateBuilder, global::DefaultGlobalData,
            instrument::data::DefaultInstrumentMarketData, trading::TradingState,
        },
    },
    execution::sim::{
        SimExecutionBuild, SimExecutionBuilder, SimStart, SimStepper, SimVenueOptions, StartBalance,
    },
    recording::{Recorder, RecordingOptions},
    risk::DefaultRiskManager,
    strategy::DefaultStrategy,
};
use rustrade_chart::{Chart, ImageOptions, Indicator, Panel, View};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::candle::Candle,
};
use rustrade_execution::{
    AccountSnapshot,
    client::mock::{MockExecutionConfig, VenueLatency},
    fee::{FeeModelConfig, PercentageFeeModel},
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestOpen, RequestOpen},
    },
};
use rustrade_instrument::{
    Side, Underlying,
    asset::name::AssetNameExchange,
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{Instrument, InstrumentIndex},
};
use rustrade_integration::collection::one_or_many::OneOrMany;

const EXCHANGE: ExchangeId = ExchangeId::Simulated;
const FAST: usize = 20;
const SLOW: usize = 80;

fn main() {
    let mut args = std::env::args().skip(1);
    let path = args.next().unwrap_or_else(|| "run.html".to_owned());
    let bars = args
        .next()
        .map_or(3_000, |bars| bars.parse().expect("a number of bars"));

    let instruments = IndexedInstruments::new(["aaa", "bbb"].map(|base| {
        let name = format!("{base}usd");
        Instrument::spot(
            EXCHANGE,
            name.clone(),
            name,
            Underlying::new(base, "usd"),
            None,
        )
    }));
    let candles = [made_up_candles(bars, 7, 100), made_up_candles(bars, 42, 40)];

    let start = SimStart::new(
        vec![StartBalance::new(
            AssetNameExchange::new("usd"),
            Decimal::from(100_000),
        )],
        vec![],
    );
    let nothing_held = AccountSnapshot {
        exchange: EXCHANGE,
        balances: vec![],
        instruments: vec![],
    };
    let config = MockExecutionConfig::new(EXCHANGE, nothing_held, VenueLatency::ZERO)
        .with_fee_model(FeeModelConfig::Percentage(PercentageFeeModel::new(
            Decimal::new(2, 4),
        )));
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = SimExecutionBuilder::new(&instruments)
        .add_venue_with_start(config, SimVenueOptions::default(), start)
        .unwrap()
        .build();
    let opening = candles[0][0].close_time - SignedDuration::from_mins(1);
    let clock = HistoricalClock::new(opening);
    let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(opening)
    .trading_state(TradingState::Enabled)
    .build();
    let mut engine = Engine::new(
        clock.clone(),
        state,
        execution_tx_map,
        InFlightDeadlines::default(),
        DefaultStrategy::default(),
        DefaultRiskManager::default(),
    );
    let mut stepper = SimStepper::new(venues, clock).unwrap();
    let mut recorder = Recorder::new(RecordingOptions::default(), &engine);

    let averages = [FAST, SLOW].map(|length| candles.each_ref().map(|c| moving_average(c, length)));
    let mut long = [false; 2];
    for bar in 0..candles[0].len() {
        let time = candles[0][bar].close_time;
        let events: Vec<_> = (0..2)
            .map(|index| event(index, candles[index][bar]))
            .collect();
        let audits = stepper.step(&mut engine, time, events).unwrap();
        recorder.record(&engine, &audits);

        for index in 0..2 {
            let [fast, slow] = averages.each_ref().map(|of| &of[index][bar]);
            let (Some(fast), Some(slow)) = (fast, slow) else {
                continue;
            };
            if (fast > slow) != long[index] {
                long[index] = !long[index];
                let side = if long[index] { Side::Buy } else { Side::Sell };
                engine.action(&market_order(index, side, bar));
            }
        }
        let audits = stepper.settle(&mut engine).unwrap();
        recorder.record(&engine, &audits);
    }
    let recording = recorder.finish();

    let mut chart = Chart::new(&recording).with_title("Moving-average crossover, made-up prices");
    for (index, candles) in candles.into_iter().enumerate() {
        let instrument = InstrumentIndex::new(index);
        let at_closes = |values: &[Option<f64>]| -> Vec<_> {
            let points = candles.iter().zip(values);
            points
                .filter_map(|(bar, value)| Some((bar.close_time, (*value)?)))
                .collect()
        };
        let [fast, slow] = averages.each_ref().map(|of| of[index].as_slice());
        let gap: Vec<_> = fast
            .iter()
            .zip(slow)
            .map(|(f, s)| Some((*f)? - (*s)?))
            .collect();
        let average = |length| format!("SMA {length}");
        chart = chart
            .with_indicator(
                instrument,
                Indicator::new(average(FAST), Panel::Price, at_closes(fast)),
            )
            .with_indicator(
                instrument,
                Indicator::new(average(SLOW), Panel::Price, at_closes(slow)),
            )
            .with_indicator(
                instrument,
                Indicator::new(
                    "Fast less slow",
                    Panel::Named("Signal".into()),
                    at_closes(&gap),
                ),
            )
            .with_candles(instrument, candles);
    }
    let view = View::Instrument(InstrumentIndex::new(0));
    let options = ImageOptions::default();
    let kind = std::path::Path::new(&path).extension();
    let content = match kind.and_then(|kind| kind.to_str()) {
        Some("svg") => chart.to_svg(view, &options).unwrap().into_bytes(),
        #[cfg(feature = "png")]
        Some("png") => chart.to_png(view, &options).unwrap(),
        #[cfg(not(feature = "png"))]
        Some("png") => panic!("a PNG needs `--features png`"),
        _ => chart.to_html().unwrap().into_bytes(),
    };
    std::fs::write(&path, content).unwrap();
    println!("Wrote {path}: {} fills", recording.fills.len());
}

fn event(index: usize, candle: Candle) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: candle.close_time,
        time_received: candle.close_time,
        exchange: EXCHANGE,
        instrument: InstrumentIndex::new(index),
        kind: DataKind::Candle(candle),
    }))
}

fn market_order(index: usize, side: Side, bar: usize) -> Command {
    let quantity = Decimal::from(100);
    Command::SendOpenRequests(OneOrMany::One(OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex::new(0),
            instrument: InstrumentIndex::new(index),
            strategy: StrategyId::new("crossover"),
            cid: ClientOrderId::new(format!("{index}-{bar}")),
        },
        state: RequestOpen::new(
            side,
            None,
            quantity,
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        ),
    }))
}

/// One-minute candles of a price that wanders in cents from `price`, the same for each `seed`.
fn made_up_candles(count: usize, mut seed: u64, price: i64) -> Vec<Candle> {
    let mut random = |below: i64| {
        // SplitMix64: small, and good enough to look like a price.
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = seed;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        i64::try_from((mixed ^ (mixed >> 31)) >> 1).unwrap() % below
    };
    let first: Timestamp = "2026-01-05T14:31:00Z".parse().unwrap();
    let mut close = price * 100;
    (0..count)
        .map(|bar| {
            let open = close;
            close = (open + random(41) - 20).max(100);
            let high = open.max(close) + random(8);
            let low = open.min(close) - random(8);
            let time = first + SignedDuration::from_mins(i64::try_from(bar).unwrap());
            let [open, high, low, close] =
                [open, high, low, close].map(|cents| Decimal::new(cents, 2));
            Candle::new(time, open, high, low, close)
                .with_volume(Some(Decimal::from(500 + random(2_000))))
        })
        .collect()
}

/// The mean of the last `length` closes at each candle, once there are that many.
fn moving_average(candles: &[Candle], length: usize) -> Vec<Option<f64>> {
    let mean = |end: usize| {
        let window = candles.get((end + 1).checked_sub(length)?..=end)?;
        let sum: Decimal = window.iter().map(|bar| bar.close).sum();
        f64::try_from(sum / Decimal::from(length)).ok()
    };
    (0..candles.len()).map(mean).collect()
}
