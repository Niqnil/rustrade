#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

//! The file a recorded run is written to, read back as the browser reads it.
//!
//! The run is a small one worked out by hand: bars of `aaa` close each minute at 100, 110, 90 and
//! 120, 10 are bought on the first and sold on the last, with no fees. `bbb` is never traded.

use base64::{Engine as _, engine::general_purpose::STANDARD};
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
            builder::EngineStateBuilder, global::DefaultGlobalData,
            instrument::data::DefaultInstrumentMarketData, trading::TradingState,
        },
    },
    execution::sim::{
        SimExecutionBuild, SimExecutionBuilder, SimStart, SimStepper, SimVenueOptions, StartBalance,
    },
    recording::{Recorder, Recording, RecordingOptions},
    risk::DefaultRiskManager,
    strategy::DefaultStrategy,
};
use rustrade_chart::{Chart, ChartError, DEFAULT_MAX_BARS, Indicator, Panel};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::candle::Candle,
};
use rustrade_execution::{
    AccountSnapshot,
    client::mock::{MockExecutionConfig, VenueLatency},
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestOpen, RequestOpen},
    },
    trade::TradeOrigin,
};
use rustrade_instrument::{
    Side, Underlying,
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{Instrument, InstrumentIndex},
};
use rustrade_integration::collection::one_or_many::OneOrMany;
use serde_json::{Value, json};
use std::time::Duration;

mod doubt;
mod image;

const EXCHANGE: ExchangeId = ExchangeId::Simulated;
const AAA: InstrumentIndex = InstrumentIndex(0);
const BBB: InstrumentIndex = InstrumentIndex(1);
const MINUTE: i64 = 60_000;

fn at(minute: i64) -> Timestamp {
    Timestamp::from_second(1_700_000_040 + minute * 60).unwrap()
}

/// `at` in milliseconds, as the page has it.
fn ms(minute: i64) -> i64 {
    at(minute).as_millisecond()
}

fn bar(minute: i64, close: Decimal) -> Candle {
    Candle::new(
        at(minute),
        close - dec!(1),
        close + dec!(2),
        close - dec!(3),
        close,
    )
}

/// The bars of the run, closing at minutes 1 to 4.
fn bars() -> Vec<Candle> {
    let closes = [dec!(100), dec!(110), dec!(90), dec!(120)];
    (1..)
        .zip(closes)
        .map(|(minute, close)| bar(minute, close))
        .collect()
}

/// Orders of `aaa`: the minute after whose bar each is sent, its side and its quantity.
type Orders<'a> = &'a [(i64, Side, Decimal)];

const ROUND_TRIP: Orders<'static> = &[(1, Side::Buy, dec!(10)), (4, Side::Sell, dec!(10))];

fn run(orders: Orders<'_>) -> Recording {
    run_recorded(orders, RecordingOptions::default())
}

fn run_recorded(orders: Orders<'_>, options: RecordingOptions) -> Recording {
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
    let usd = StartBalance::new(AssetNameExchange::new("usd"), dec!(10_000));
    let nothing_held = AccountSnapshot {
        exchange: EXCHANGE,
        balances: vec![],
        instruments: vec![],
    };
    let config = MockExecutionConfig::new(EXCHANGE, nothing_held, VenueLatency::ZERO);
    let SimExecutionBuild {
        execution_tx_map,
        venues,
    } = SimExecutionBuilder::new(&instruments)
        .add_venue_with_start(
            config,
            SimVenueOptions::default(),
            SimStart::new(vec![usd], vec![]),
        )
        .unwrap()
        .build();
    let clock = HistoricalClock::new(at(0));
    let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(at(0))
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
    let mut recorder = Recorder::new(options, &engine);
    for (minute, bar) in (1..).zip(bars()) {
        let event = EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
            time_exchange: bar.close_time,
            time_received: bar.close_time,
            exchange: EXCHANGE,
            instrument: AAA,
            kind: DataKind::Candle(bar),
        }));
        let audits = stepper.step(&mut engine, bar.close_time, [event]).unwrap();
        recorder.record(&engine, &audits);
        for (number, (_, side, quantity)) in orders
            .iter()
            .enumerate()
            .filter(|(_, order)| order.0 == minute)
        {
            engine.action(&Command::SendOpenRequests(OneOrMany::One(
                OrderRequestOpen {
                    key: OrderKey {
                        exchange: ExchangeIndex::new(0),
                        instrument: AAA,
                        strategy: StrategyId::new("test"),
                        cid: ClientOrderId::new(format!("order-{number}")),
                    },
                    state: RequestOpen::new(
                        *side,
                        None,
                        *quantity,
                        OrderKind::Market,
                        TimeInForce::ImmediateOrCancel,
                    ),
                },
            )));
        }
        let audits = stepper.settle(&mut engine).unwrap();
        recorder.record(&engine, &audits);
    }
    recorder.finish()
}

/// The text of the element of `html` with this `id`.
fn element<'a>(html: &'a str, id: &str) -> &'a str {
    let (_, rest) = html.split_once(&format!("id=\"{id}\"")).unwrap();
    let (_, rest) = rest.split_once('>').unwrap();
    rest.split_once("</").unwrap().0
}

/// What the selector lists.
fn index(html: &str) -> Vec<Value> {
    serde_json::from_str(element(html, "index")).unwrap()
}

fn names(html: &str) -> Vec<String> {
    let views = index(html);
    views
        .iter()
        .map(|view| view["name"].as_str().unwrap().to_owned())
        .collect()
}

/// The data of the view called `name`.
fn data(html: &str, name: &str) -> Value {
    let number = names(html).iter().position(|view| view == name).unwrap();
    let packed = STANDARD
        .decode(element(html, &format!("data-{number}")))
        .unwrap();
    let json = miniz_oxide::inflate::decompress_to_vec_zlib(&packed).unwrap();
    serde_json::from_slice(&json).unwrap()
}

/// A column's values, as the page works them out.
fn column(column: &Value) -> Vec<Option<Decimal>> {
    let scale = u32::try_from(column["s"].as_u64().unwrap()).unwrap();
    let mut units = 0;
    let read = |delta: &Value| {
        units += delta.as_i64()?;
        Some(Decimal::new(units, scale))
    };
    column["v"].as_array().unwrap().iter().map(read).collect()
}

fn times(data: &Value) -> Vec<i64> {
    let deltas = data["t"].as_array().unwrap().iter();
    deltas
        .scan(0, |time, delta| {
            *time += delta.as_i64().unwrap();
            Some(*time)
        })
        .collect()
}

fn some<const N: usize>(values: [Decimal; N]) -> Vec<Option<Decimal>> {
    values.map(Some).to_vec()
}

#[test]
fn a_round_trip_is_drawn_on_its_candles() {
    let recording = run(ROUND_TRIP);
    let html = Chart::new(&recording)
        .with_candles(AAA, bars())
        .to_html()
        .unwrap();
    assert_eq!(names(&html), ["Total PnL in usd", "aaausd"]);

    let data = data(&html, "aaausd");
    assert_eq!(times(&data), [1, 2, 3, 4].map(ms));
    assert_eq!(
        column(&data["c"]["c"]),
        some([dec!(100), dec!(110), dec!(90), dec!(120)])
    );
    assert_eq!(column(&data["c"]["o"]), some([dec!(-1); 4]));
    assert_eq!(column(&data["c"]["h"]), some([dec!(2); 4]));
    assert_eq!(column(&data["c"]["l"]), some([dec!(-3); 4]));
    // The bars state no volume, and one with candles needs no other price.
    assert_eq!(data["c"].get("v"), None);
    assert_eq!(data.get("x"), None);

    assert_eq!(
        column(&data["q"]),
        some([dec!(10), dec!(10), dec!(10), dec!(0)])
    );
    let made = some([dec!(0), dec!(100), dec!(-100), dec!(200)]);
    assert_eq!(column(&data["p"]), made);
    assert_eq!(column(&data["a"]), made);
    let fallen = some([dec!(0), dec!(0), dec!(-200), dec!(0)]);
    assert_eq!(column(&data["d"]["e"]), fallen);
    assert_eq!(column(&data["d"]["w"]), fallen);

    assert_eq!(
        data["f"],
        json!([
            { "s": 0, "t": at(1).to_string(), "b": true, "k": "enter", "q": "10", "p": "100",
              "f": "0 usd", "a": "10" },
            { "s": 3, "t": at(4).to_string(), "b": false, "k": "exit", "q": "10", "p": "120",
              "f": "0 usd", "a": "0" },
        ])
    );
}

#[test]
fn the_figures_are_the_recordings() {
    let recording = run(ROUND_TRIP);
    let html = Chart::new(&recording)
        .with_candles(AAA, bars())
        .to_html()
        .unwrap();
    let views = index(&html);
    // Down 200 from a peak worth 10,100.
    let total = json!([
        ["Total PnL", "200"],
        ["Worst total drawdown", "200"],
        ["Worst as a share of peak worth", "1.98%"],
    ]);
    assert_eq!(views[0]["figures"], total);
    assert_eq!(views[1]["asset"], "usd");
    assert_eq!(
        views[1]["figures"],
        json!([
            ["PnL", "200"],
            ["Fills", "2"],
            ["Closed positions", "1"],
            ["Total PnL", "200"],
            ["Worst total drawdown", "200"],
            ["Worst as a share of peak worth", "1.98%"],
        ])
    );
}

#[test]
fn what_a_fill_did_to_the_position_is_told() {
    let orders: Orders<'_> = &[
        (1, Side::Buy, dec!(10)),
        (2, Side::Buy, dec!(5)),
        (3, Side::Sell, dec!(5)),
        (4, Side::Sell, dec!(10)),
    ];
    let html = Chart::new(&run(orders))
        .with_candles(AAA, bars())
        .to_html()
        .unwrap();
    let data = data(&html, "aaausd");
    let fills = data["f"].as_array().unwrap().iter();
    let told: Vec<_> = fills.map(|fill| (&fill["k"], &fill["a"])).collect();
    assert_eq!(
        told,
        [
            (&json!("enter"), &json!("10")),
            (&json!("enter"), &json!("15")),
            (&json!("exit"), &json!("10")),
            (&json!("exit"), &json!("0")),
        ]
    );
}

#[test]
fn an_instrument_without_candles_is_drawn_from_its_fills_and_samples() {
    let html = Chart::new(&run(ROUND_TRIP)).to_html().unwrap();
    let data = data(&html, "aaausd");
    assert_eq!(times(&data), [1, 2, 3, 4].map(ms));
    assert_eq!(data.get("c"), None);
    assert_eq!(
        column(&data["x"]),
        some([dec!(100), dec!(110), dec!(90), dec!(120)])
    );
    let fills = data["f"].as_array().unwrap().iter();
    assert_eq!(
        fills.map(|fill| &fill["s"]).collect::<Vec<_>>(),
        [&json!(0), &json!(3)]
    );
}

/// What the account's total did before an instrument's first candle is not drawn on that candle.
#[test]
fn a_drawdown_before_the_first_candle_is_not_in_it() {
    let recording = run(ROUND_TRIP);
    // The first covers minute 3, exclusive, to 4. The total was down 200 at minute 3, and not at 4.
    let late = [bar(4, dec!(5)), bar(5, dec!(5))];
    let html = Chart::new(&recording)
        .with_candles(BBB, late)
        .to_html()
        .unwrap();
    let data = data(&html, "bbbusd");
    assert_eq!(times(&data), [4, 5].map(ms));
    assert_eq!(column(&data["d"]["w"]), some([dec!(0), dec!(0)]));
    assert_eq!(column(&data["a"]), some([dec!(200), dec!(200)]));
}

#[test]
fn names_say_their_exchange_when_there_are_several() {
    let mut recording = run(ROUND_TRIP);
    recording.exchanges.push(ExchangeId::BinanceSpot);
    let html = Chart::new(&recording).to_html().unwrap();
    assert_eq!(
        names(&html),
        ["Total PnL in usd (simulated)", "aaausd (simulated)"]
    );
}

/// Candles that cover part of the run leave the rest of it a place on the axis.
#[test]
fn activity_outside_the_candles_keeps_its_own_place() {
    let recording = run(ROUND_TRIP);
    let middle = bars()[1..3].to_vec();
    let html = Chart::new(&recording)
        .with_candles(AAA, middle)
        .to_html()
        .unwrap();
    let data = data(&html, "aaausd");
    assert_eq!(times(&data), [1, 2, 3, 4].map(ms));
    assert_eq!(
        column(&data["c"]["c"]),
        [None, Some(dec!(110)), Some(dec!(90)), None]
    );
    let fills = data["f"].as_array().unwrap().iter();
    assert_eq!(
        fills.map(|fill| &fill["s"]).collect::<Vec<_>>(),
        [&json!(0), &json!(3)]
    );
}

/// Candles longer than the run's own: each shows the state at its close, and its worst drawdown.
#[test]
fn a_longer_candle_keeps_its_worst_drawdown_and_all_its_fills() {
    let recording = run(ROUND_TRIP);
    let long = Candle::new(at(4), dec!(99), dec!(122), dec!(87), dec!(120))
        .with_volume(Some(dec!(7)))
        .with_period(Some(Duration::from_secs(4 * 60)));
    let html = Chart::new(&recording)
        .with_candles(AAA, [long])
        .to_html()
        .unwrap();
    let data = data(&html, "aaausd");
    assert_eq!(times(&data), [ms(4)]);
    assert_eq!(column(&data["c"]["v"]), some([dec!(7)]));
    assert_eq!(column(&data["q"]), some([dec!(0)]));
    assert_eq!(column(&data["p"]), some([dec!(200)]));
    assert_eq!(column(&data["d"]["e"]), some([dec!(0)]));
    assert_eq!(column(&data["d"]["w"]), some([dec!(-200)]));
    assert_eq!(data["f"].as_array().unwrap().len(), 2);
}

#[test]
fn an_indicator_is_placed_on_the_candle_it_falls_in() {
    let recording = run(ROUND_TRIP);
    let half = SignedDuration::from_secs(30);
    // The last two are both in the fourth candle, given out of order.
    let points = [(at(2), 1.5), (at(4), 4.0), (at(3) + half, 3.5)];
    let html = Chart::new(&recording)
        .with_candles(AAA, bars())
        .with_indicator(AAA, Indicator::new("Over", Panel::Price, points))
        .with_indicator(
            AAA,
            Indicator::new("Own", Panel::Named("Signal".into()), [(at(1), 0.0)]).with_colour("red"),
        )
        .to_html()
        .unwrap();
    assert_eq!(
        data(&html, "aaausd")["i"],
        json!([
            { "name": "Over", "panel": null, "colour": null, "s": [1, 2], "v": [1.5, 4.0] },
            { "name": "Own", "panel": "Signal", "colour": "red", "s": [0], "v": [0.0] },
        ])
    );
}

#[test]
fn an_indicator_that_cannot_be_drawn_whole_is_refused() {
    let recording = run(ROUND_TRIP);
    let refused = |point| {
        let indicator = Indicator::new("Late", Panel::Price, [point]);
        let chart = Chart::new(&recording).with_candles(AAA, bars());
        chart.with_indicator(AAA, indicator).to_html().unwrap_err()
    };
    let error = refused((at(5), 1.0));
    assert!(
        matches!(
            &error,
            ChartError::IndicatorOutsideChart { instrument: AAA, name, time, .. }
                if name == "aaausd" && *time == at(5)
        ),
        "{error}"
    );
    // The first candle covers a minute, as the second does, and not what was before it.
    assert!(matches!(
        refused((at(0), 1.0)),
        ChartError::IndicatorOutsideChart { .. }
    ));
    let error = refused((at(2), f64::NAN));
    assert!(
        matches!(
            &error,
            ChartError::IndicatorNotFinite { instrument: AAA, name, time, .. }
                if name == "aaausd" && *time == at(2)
        ),
        "{error}"
    );
}

/// Without candles there is no bar for a point to fall in, so none is lost or refused.
#[test]
fn an_indicators_points_have_places_of_their_own_without_candles() {
    let half = SignedDuration::from_secs(30);
    let points = [
        (at(0), 1.0),
        (at(2) + half, 2.0),
        (at(3), 3.0),
        (at(9), 4.0),
    ];
    let html = Chart::new(&run(ROUND_TRIP))
        .with_indicator(AAA, Indicator::new("Signal", Panel::Price, points))
        .to_html()
        .unwrap();
    let data = data(&html, "aaausd");
    let half_past = ms(2) + MINUTE / 2;
    assert_eq!(
        times(&data),
        [ms(0), ms(1), ms(2), half_past, ms(3), ms(4), ms(9)]
    );
    // Slots 0, 3, 4 and 6.
    assert_eq!(data["i"][0]["s"], json!([0, 3, 1, 2]));
    assert_eq!(data["i"][0]["v"], json!([1.0, 2.0, 3.0, 4.0]));
}

#[test]
fn an_empty_set_of_candles_is_refused() {
    let recording = run(ROUND_TRIP);
    let error = Chart::new(&recording).with_candles(BBB, []).to_html();
    assert!(matches!(
        error,
        Err(ChartError::NoCandles { instrument: BBB, name }) if name == "bbbusd"
    ));
}

#[test]
fn an_instrument_never_traded_is_drawn_when_given_candles() {
    let html = Chart::new(&run(ROUND_TRIP))
        .with_candles(BBB, bars())
        .to_html()
        .unwrap();
    assert_eq!(names(&html), ["Total PnL in usd", "aaausd", "bbbusd"]);
    let data = data(&html, "bbbusd");
    assert_eq!(data["f"], json!([]));
    assert_eq!((data.get("q"), data.get("p")), (None, None));
    // The account's total is there all the same.
    assert_eq!(column(&data["a"])[3], Some(dec!(200)));
}

#[test]
fn a_run_that_did_nothing_has_no_chart_without_candles() {
    let idle = run(&[]);
    assert!(matches!(
        Chart::new(&idle).to_html(),
        Err(ChartError::Empty)
    ));
    let html = Chart::new(&idle)
        .with_candles(AAA, bars())
        .to_html()
        .unwrap();
    assert_eq!(names(&html), ["aaausd"]);
    assert_eq!(data(&html, "aaausd").get("d"), None);
}

#[test]
fn an_instrument_the_recording_does_not_have_is_refused() {
    let recording = run(ROUND_TRIP);
    let error = Chart::new(&recording)
        .with_candles(InstrumentIndex(2), bars())
        .to_html();
    assert!(matches!(
        error,
        Err(ChartError::NotRecorded {
            what: "instrument",
            index: 2
        })
    ));
}

/// A recording read from a file can have been altered.
#[test]
fn a_fee_in_an_asset_the_recording_does_not_have_is_refused() {
    let mut recording = run(ROUND_TRIP);
    recording.fills[1].trade.fees.asset = AssetIndex(9);
    let error = Chart::new(&recording).to_html();
    assert!(matches!(
        error,
        Err(ChartError::NotRecorded {
            what: "asset",
            index: 9
        })
    ));
}

/// Each instrument is beside the total of its own quote asset, and each total counts only its own.
#[test]
fn each_quote_asset_has_its_own_total() {
    let mut recording = run(ROUND_TRIP);
    // `bbb` is quoted in itself from here, and its account made 7 once.
    let own = recording.instruments[BBB.index()].underlying.base;
    recording.instruments[BBB.index()].underlying.quote = own;
    let mut sample = *recording.pnl.last().unwrap();
    sample.asset = own;
    sample.net.close = dec!(7);
    recording.pnl.push(sample);

    let html = Chart::new(&recording)
        .with_candles(AAA, bars())
        .with_candles(BBB, bars())
        .to_html()
        .unwrap();
    let mut listed = names(&html);
    listed.sort();
    assert_eq!(
        listed,
        ["Total PnL in bbb", "Total PnL in usd", "aaausd", "bbbusd"]
    );
    let total = |view: &str| column(&data(&html, view)["a"]);
    let usd = some([dec!(0), dec!(100), dec!(-100), dec!(200)]);
    assert_eq!(total("aaausd"), usd);
    assert_eq!(total("Total PnL in usd"), usd);
    assert_eq!(total("bbbusd"), [None, None, None, Some(dec!(7))]);
    assert_eq!(total("Total PnL in bbb"), some([dec!(7)]));

    let views = index(&html);
    let view = |name: &str| views.iter().find(|view| view["name"] == name).unwrap();
    assert_eq!(view("bbbusd")["asset"], "bbb");
    let figures = view("bbbusd")["figures"].as_array().unwrap();
    assert!(figures.contains(&json!(["Total PnL", "7"])), "{figures:?}");
}

#[test]
fn a_position_with_no_price_is_noted_beside_the_figures() {
    let mut recording = run(ROUND_TRIP);
    let noted = |recording: &Recording| {
        let html = Chart::new(recording).to_html().unwrap();
        let figures = index(&html)[0]["figures"].clone();
        let figures = figures.as_array().unwrap().iter();
        figures.filter(|figure| figure[0] == "Note").count()
    };
    assert_eq!(noted(&recording), 0);
    recording.pnl[0].unvalued = true;
    assert_eq!(noted(&recording), 1);
}

#[test]
fn a_fill_that_was_no_order_says_what_it_was() {
    let mut recording = run(ROUND_TRIP);
    recording.fills[1].trade.origin = TradeOrigin::Liquidation;
    let html = Chart::new(&recording).to_html().unwrap();
    let data = data(&html, "aaausd");
    assert_eq!(data["f"][0].get("o"), None);
    assert_eq!(data["f"][1]["o"], TradeOrigin::Liquidation.to_string());
}

#[test]
fn a_value_too_large_says_where_it_is() {
    let recording = run(ROUND_TRIP);
    let huge = dec!(1_000_000_000_000_000);
    let refused = |bar: Candle| {
        let chart = Chart::new(&recording).with_candles(BBB, [bar]);
        chart.to_html().unwrap_err()
    };
    let error = refused(bar(1, dec!(5)).with_volume(Some(huge)));
    assert!(
        matches!(
            &error,
            ChartError::ValueTooLarge { view, series: "candles", value }
                if view == "bbbusd" && *value == huge
        ),
        "{error}"
    );
    // A distance from the close is drawn, but the price the caller gave is the one named, whether
    // the distance is only too long to draw or too long for a `Decimal`.
    for low in [-huge, Decimal::MIN] {
        let mut far = bar(1, dec!(5));
        far.low = low;
        let error = refused(far);
        assert!(
            matches!(&error, ChartError::ValueTooLarge { value, .. } if *value == low),
            "{error}"
        );
    }
}

#[test]
fn candles_out_of_order_are_refused() {
    let recording = run(ROUND_TRIP);
    for wrong in [
        [bar(2, dec!(1)), bar(1, dec!(1))],
        [bar(1, dec!(1)), bar(1, dec!(1))],
    ] {
        let error = Chart::new(&recording)
            .with_candles(AAA, wrong)
            .to_html()
            .unwrap_err();
        assert!(
            matches!(
                &error,
                ChartError::CandlesOutOfOrder { instrument: AAA, name, time }
                    if name == "aaausd" && *time == at(1)
            ),
            "{error}"
        );
    }
}

#[test]
fn the_limit_is_on_each_view_and_is_never_met_by_thinning() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording)
        .with_candles(AAA, bars())
        .with_candles(BBB, bars());
    // Four bars in each of three views.
    assert!(chart.clone().with_max_bars(4).to_html().is_ok());
    let error = chart.with_max_bars(3).to_html().unwrap_err();
    assert!(
        matches!(
            &error,
            ChartError::TooManyBars {
                bars: 4,
                limit: 3,
                ..
            }
        ),
        "{error}"
    );

    let many = |count: usize| (0..count).map(|n| bar(i64::try_from(n).unwrap(), dec!(5)));
    let chart = |count| {
        Chart::new(&recording)
            .with_candles(BBB, many(count))
            .to_html()
    };
    assert!(chart(DEFAULT_MAX_BARS).is_ok());
    assert!(matches!(
        chart(DEFAULT_MAX_BARS + 1),
        Err(ChartError::TooManyBars { .. })
    ));
}

/// The limit is met before what is within it is looked at, so a run far over it costs little.
#[test]
fn a_view_over_the_limit_is_refused_before_its_series_are_read() {
    let recording = run(ROUND_TRIP);
    let late = Indicator::new("Late", Panel::Price, [(at(9), 1.0)]);
    let chart = Chart::new(&recording)
        .with_candles(BBB, (1..=9).map(|minute| bar(minute, dec!(5))))
        .with_indicator(
            BBB,
            Indicator::new("Bad", Panel::Price, [(at(1), f64::NAN)]),
        )
        .with_indicator(BBB, late);
    assert!(matches!(
        chart.clone().with_max_bars(8).to_html(),
        Err(ChartError::TooManyBars {
            bars: 9,
            limit: 8,
            ..
        })
    ));
    assert!(matches!(
        chart.to_html(),
        Err(ChartError::IndicatorNotFinite { .. })
    ));
}

/// The total has a bar for each instant sampled, so only sampling less often makes it shorter.
#[test]
fn longer_candles_do_not_shorten_the_total() {
    let long = || [bar(4, dec!(120)).with_period(Some(Duration::from_secs(4 * 60)))];
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording).with_candles(AAA, long());
    let error = chart.with_max_bars(3).to_html().unwrap_err();
    assert!(
        matches!(&error, ChartError::TooManyBars { view, bars: 4, .. } if view == "Total PnL in usd"),
        "{error}"
    );

    let every = RecordingOptions::default().with_interval(Duration::from_secs(2 * 60));
    let recording = run_recorded(ROUND_TRIP, every);
    let chart = Chart::new(&recording).with_candles(AAA, long());
    assert!(chart.with_max_bars(3).to_html().is_ok());
}

/// Sampled every two minutes, the position and PnL change at the candles that end an interval, and
/// the fills stay where they happened.
#[test]
fn a_thinned_recording_changes_once_an_interval() {
    let every = RecordingOptions::default().with_interval(Duration::from_secs(2 * 60));
    let recording = run_recorded(ROUND_TRIP, every);
    let html = Chart::new(&recording)
        .with_candles(AAA, bars())
        .to_html()
        .unwrap();
    let data = data(&html, "aaausd");
    let sampled: Vec<_> = recording.positions.iter().map(|s| s.time).collect();
    assert_eq!(sampled, [2, 4].map(at));
    let held = [None, Some(dec!(10)), Some(dec!(10)), Some(dec!(0))];
    assert_eq!(column(&data["q"]), held);
    assert_eq!(data["f"][0]["s"], 0);
    assert_eq!(data["f"][1]["s"], 3);
}

/// The file must work offline and say nothing to anyone.
#[test]
fn the_file_loads_nothing_and_credits_its_library() {
    let html = Chart::new(&run(ROUND_TRIP)).to_html().unwrap();
    assert!(html.contains("content=\"default-src 'none'; script-src 'unsafe-inline';"));
    for loads in [
        "<script src",
        "<link",
        "<img",
        "<iframe",
        "@import",
        "fetch(",
        "XMLHttpRequest",
    ] {
        assert!(!html.contains(loads), "{loads}");
    }
    assert!(html.contains("TradingView Lightweight Charts™"));
    assert!(html.contains("https://www.tradingview.com/"));
    assert!(html.contains("attributionLogo: true"));
    let licence = element(&html, "lightweight-charts-licence");
    assert!(licence.contains("TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION"));
}

#[test]
fn a_callers_text_cannot_become_markup() {
    let hostile = "</script><script>alert(1)</script>";
    let mut recording = run(ROUND_TRIP);
    recording.instruments[0].name_exchange = hostile.into();
    let html = Chart::new(&recording)
        .with_title(hostile)
        .with_candles(AAA, bars())
        .with_indicator(AAA, Indicator::new(hostile, Panel::Price, [(at(1), 1.0)]))
        .to_html()
        .unwrap();
    assert!(!html.contains("alert(1)</script>"));
    assert!(html.contains("<title>&lt;/script&gt;&lt;script&gt;alert(1)&lt;/script&gt;</title>"));
    assert_eq!(names(&html)[1], hostile);
}

/// A fill or sample between two milliseconds belongs to what comes after it.
#[test]
fn times_are_rounded_up_to_the_millisecond() {
    let mut recording = run(ROUND_TRIP);
    recording.fills[0].trade.time_exchange = at(1) + SignedDuration::from_nanos(1);
    let html = Chart::new(&recording)
        .with_candles(AAA, bars())
        .to_html()
        .unwrap();
    let data = data(&html, "aaausd");
    assert_eq!(data["f"][0]["s"], 1);
    assert_eq!(times(&data)[1] - times(&data)[0], MINUTE);
}
