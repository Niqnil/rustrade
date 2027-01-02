//! What the examples share: one venue, made-up prices, the engine that trades them, and the file
//! the chart is written to.

// Each example uses part of this, and is compiled with all of it.
#![allow(dead_code)]

use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rustrade::{
    EngineEvent,
    engine::{
        Engine,
        clock::HistoricalClock,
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
use rustrade_chart::{Chart, ImageOptions, View};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::candle::Candle,
};
use rustrade_execution::{
    AccountSnapshot,
    balance::AssetBalance,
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

pub const EXCHANGE: ExchangeId = ExchangeId::Simulated;
pub const STRATEGY: &str = "made-up";

pub type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
pub type MadeUpEngine = SimEngine<
    DefaultGlobalData,
    DefaultInstrumentMarketData,
    DefaultStrategy<State>,
    DefaultRiskManager<State>,
>;

/// A spot instrument for each of `bases`, quoted in dollars.
pub fn instruments(bases: &[&str]) -> IndexedInstruments {
    IndexedInstruments::new(bases.iter().map(|base| {
        let name = format!("{base}usd");
        let pair = Underlying::new(*base, "usd");
        Instrument::spot(EXCHANGE, name.clone(), name, pair, None)
    }))
}

/// A venue that fills at once and charges 0.02%, whose account opens with `balances`.
pub fn venue(balances: Vec<AssetBalance<AssetNameExchange>>) -> MockExecutionConfig {
    let account = AccountSnapshot {
        exchange: EXCHANGE,
        balances,
        instruments: vec![],
    };
    let fee = PercentageFeeModel::new(Decimal::new(2, 4));
    MockExecutionConfig::new(EXCHANGE, account, VenueLatency::ZERO)
        .with_fee_model(FeeModelConfig::Percentage(fee))
}

/// An engine that trades only as it is told, and the stepper that runs it on [`venue`] from
/// `opening`, with 100,000 dollars.
pub fn engine(
    instruments: &IndexedInstruments,
    opening: Timestamp,
) -> (MadeUpEngine, SimStepper<DataKind>) {
    let dollars = StartBalance::new(AssetNameExchange::new("usd"), Decimal::from(100_000));
    let start = SimStart::new(vec![dollars], vec![]);
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = SimExecutionBuilder::new(instruments)
        .add_venue_with_start(venue(vec![]), SimVenueOptions::default(), start)
        .unwrap()
        .build();
    let clock = HistoricalClock::new(opening);
    let state = EngineStateBuilder::new(instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(opening)
    .trading_state(TradingState::Enabled)
    .build();
    let engine = Engine::new(
        clock.clone(),
        state,
        execution_tx_map,
        InFlightDeadlines::default(),
        DefaultStrategy::default(),
        DefaultRiskManager::default(),
    );
    (engine, SimStepper::new(venues, clock).unwrap())
}

/// The close of `candle`, as the market's own event.
pub fn closed(
    instrument: InstrumentIndex,
    candle: Candle,
) -> MarketStreamEvent<InstrumentIndex, DataKind> {
    MarketStreamEvent::Item(MarketEvent {
        time_exchange: candle.close_time,
        time_received: candle.close_time,
        exchange: EXCHANGE,
        instrument,
        kind: DataKind::Candle(candle),
    })
}

/// [`closed`], as the engine is given it.
pub fn event(instrument: InstrumentIndex, candle: Candle) -> EngineEvent<DataKind> {
    EngineEvent::Market(closed(instrument, candle))
}

/// 100 of `instrument`, bought or sold at the market. No two orders may share an `id`.
pub fn market_order(instrument: InstrumentIndex, side: Side, id: String) -> OrderRequestOpen {
    OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex::new(0),
            instrument,
            strategy: StrategyId::new(STRATEGY),
            cid: ClientOrderId::new(id),
        },
        state: RequestOpen::new(
            side,
            None,
            Decimal::from(100),
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        ),
    }
}

/// Writes `chart` to `path`: an image of its first instrument if that ends in `.svg` or `.png`, and
/// HTML otherwise.
pub fn write(chart: &Chart<'_>, path: &str) {
    let view = View::Instrument(InstrumentIndex::new(0));
    let options = ImageOptions::default();
    let kind = std::path::Path::new(path).extension();
    let content = match kind.and_then(|kind| kind.to_str()) {
        Some("svg") => chart.to_svg(view, &options).unwrap().into_bytes(),
        #[cfg(feature = "png")]
        Some("png") => chart.to_png(view, &options).unwrap(),
        #[cfg(not(feature = "png"))]
        Some("png") => panic!("a PNG needs `--features png`"),
        _ => chart.to_html().unwrap().into_bytes(),
    };
    std::fs::write(path, content).unwrap();
    println!("Wrote {path}");
}

/// One-minute candles of a price that wanders in cents from `price`, the same for each `seed`.
pub fn candles(count: usize, mut seed: u64, price: i64) -> Vec<Candle> {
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
