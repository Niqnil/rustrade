//! What a recording's marks say may be wrong, as the page is given it and as an image draws it.

use super::*;
use rustrade_chart::{ImageOptions, View};
use rustrade_instrument::instrument::data_venue::DataVenue;

const OTHER: usize = 1;

/// `recording` with `marks`, each the minute it was made at and what it says, as it is stored.
fn marked(mut recording: Recording, marks: &[(i64, Value)]) -> Recording {
    let marks = marks.iter().map(|(minute, kind)| {
        let mark = json!({ "time": at(*minute), "kind": kind });
        serde_json::from_value(mark).unwrap()
    });
    recording.marks = marks.collect();
    recording
}

fn down(exchange: usize, stream: &str) -> Value {
    json!({ "StreamDown": { "exchange": exchange, "stream": stream } })
}

fn up(exchange: usize, stream: &str) -> Value {
    json!({ "StreamUp": { "exchange": exchange, "stream": stream } })
}

fn gave_up(scope: Value, start: i64, end: i64) -> Value {
    json!({ "FillRecoveryGaveUp": { "exchange": 0, "gap": {
        "scope": scope, "start": at(start), "end": at(end), "attempts": 3,
        "reason": { "TimedOut": { "timeout_secs": 30 } },
    } } })
}

fn drift(instrument: InstrumentIndex) -> Value {
    json!({ "PositionDrift": {
        "instrument": instrument, "quantity_engine": "10.0", "quantity_venue": "-2",
        "price_entry_engine": null, "price_entry_venue": null,
    } })
}

fn page(recording: &Recording) -> String {
    let chart = Chart::new(recording).with_candles(AAA, bars());
    chart.to_html().unwrap()
}

/// What the view called `name` says may be wrong: each cause with its stretches of slots, and each
/// note with its own.
fn doubts(html: &str, name: &str) -> (Value, Vec<(Value, String)>) {
    let doubts = &data(html, name)["w"];
    let causes = doubts["k"].as_array().unwrap().iter();
    let causes = causes.map(|doubt| json!([doubt["cause"], doubt["s"]]));
    let notes = doubts["n"].as_array().unwrap().iter();
    let notes = notes.map(|note| {
        let text = note["t"].as_str().unwrap().to_owned();
        (json!([note["s"], note["e"]]), text)
    });
    (causes.collect(), notes.collect())
}

/// The bars close at minutes 1 to 4, in slots 0 to 3.
#[test]
fn an_outage_is_over_the_bars_it_lasted_through() {
    let recording = marked(
        run(ROUND_TRIP),
        &[
            (1, down(0, "Account")),
            (2, down(0, "MarketData")),
            // Told again while it is down, it is one outage.
            (3, down(0, "MarketData")),
            (3, up(0, "MarketData")),
            (4, drift(AAA)),
        ],
    );
    let (causes, notes) = doubts(&page(&recording), "aaausd");
    assert_eq!(
        causes,
        json!([
            ["prices", [[1, 2]]],
            ["fills", [[0, 3]]],
            ["position", [[3, 3]]]
        ])
    );
    let [one, two, three, four] = [1, 2, 3, 4].map(at);
    let expected = [
        (
            json!([0, 3]),
            format!(
                "{one}  account stream of simulated down, and not up again when the recording ended"
            ),
        ),
        (
            json!([1, 2]),
            format!("{two} to {three}  market data of simulated down"),
        ),
        (
            json!([3, 3]),
            format!("{four}  position in aaausd was 10 here and -2 at the venue"),
        ),
    ];
    assert_eq!(notes, expected);
}

#[test]
fn a_run_with_no_marks_has_nothing_in_doubt() {
    let html = page(&run(ROUND_TRIP));
    assert_eq!(data(&html, "aaausd")["w"], Value::Null);
}

/// Outages that touch or overlap are one band, and each still has its own text.
#[test]
fn outages_side_by_side_are_one_band() {
    let account = |minute, kind: fn(usize, &str) -> Value| (minute, kind(0, "Account"));
    let mut marks = vec![
        account(1, down),
        account(2, up),
        account(3, down),
        account(4, up),
    ];
    marks.push((4, gave_up(json!("AllInstruments"), 1, 2)));
    let (causes, notes) = doubts(&page(&marked(run(ROUND_TRIP), &marks)), "aaausd");
    assert_eq!(causes, json!([["fills", [[0, 3]]]]));
    assert_eq!(notes.len(), 3);

    // With a bar between them they are two.
    let marks = [(1, drift(AAA)), (1, drift(AAA)), (2, drift(AAA))];
    let (causes, notes) = doubts(&page(&marked(run(ROUND_TRIP), &marks)), "aaausd");
    assert_eq!(causes, json!([["position", [[0, 0], [1, 1]]]]));
    assert_eq!(notes.len(), 3);
    let marks = [
        account(1, down),
        account(1, up),
        account(3, down),
        account(3, up),
    ];
    let (causes, _) = doubts(&page(&marked(run(ROUND_TRIP), &marks)), "aaausd");
    assert_eq!(causes, json!([["fills", [[0, 0], [2, 2]]]]));
}

/// A span of fills given up can begin before the recording did, and is drawn from its start.
#[test]
fn fills_given_up_are_over_the_time_they_are_of() {
    let recording = marked(
        run(ROUND_TRIP),
        &[(4, gave_up(json!({ "Instruments": [0] }), -60, 2))],
    );
    let (causes, notes) = doubts(&page(&recording), "aaausd");
    // The bar at minute 1 has no place for minute 0, where the recording began, before it.
    assert_eq!(causes, json!([["fills", [[0, 2]]]]));
    let (start, end) = (at(-60), at(2));
    let said = format!("{start} to {end}  fills of simulated may be missing: timed out after 30s");
    assert_eq!(notes, [(json!([0, 2]), said)]);
}

/// An outage whose start is not in the recording, as when that record was lost, is told of where it
/// ended.
#[test]
fn an_outage_with_no_start_is_told_of_at_its_end() {
    let recording = marked(run(ROUND_TRIP), &[(3, up(0, "MarketData"))]);
    let (causes, notes) = doubts(&page(&recording), "aaausd");
    assert_eq!(causes, json!([["prices", [[2, 2]]]]));
    assert!(notes[0].1.contains("market data of simulated up again"));
}

#[test]
fn a_mark_from_a_later_version_is_not_passed_over() {
    let recording = marked(run(ROUND_TRIP), &[(2, json!({ "Eclipse": { "of": 1 } }))]);
    let html = page(&recording);
    for (view, slot) in [("aaausd", 1), ("Total PnL in usd", 1)] {
        let (causes, notes) = doubts(&html, view);
        assert_eq!(causes, json!([["unread", [[slot, slot]]]]), "{view}");
        assert!(notes[0].1.contains("cannot read"));
    }
}

/// A view has the marks of what its figures come from, and no others: its instruments' own, the
/// account they are traded on, and the exchange that prices them.
#[test]
fn a_view_has_only_the_marks_that_concern_it() {
    let mut recording = marked(
        run(ROUND_TRIP),
        &[
            (1, down(OTHER, "MarketData")),
            (2, up(OTHER, "MarketData")),
            (1, down(OTHER, "Account")),
            (2, up(OTHER, "Account")),
            (3, drift(BBB)),
            (3, gave_up(json!({ "Instruments": [1] }), 2, 3)),
        ],
    );
    recording.exchanges.push(ExchangeId::BinanceSpot);
    let chart = |recording: &Recording| {
        let chart = Chart::new(recording).with_candles(AAA, bars());
        chart.with_candles(BBB, bars()).to_html().unwrap()
    };
    let html = chart(&recording);
    assert_eq!(data(&html, "aaausd (simulated)")["w"], Value::Null);
    for view in ["bbbusd (simulated)", "Total PnL in usd (simulated)"] {
        let (causes, _) = doubts(&html, view);
        let causes: Vec<_> = causes.as_array().unwrap().iter().map(|c| &c[0]).collect();
        assert_eq!(causes, ["fills", "position"], "{view}");
    }

    // Priced from the other exchange, and still traded on its own.
    let priced = DataVenue::new_same_name(ExchangeIndex::new(OTHER));
    recording.instruments[0] = recording.instruments[0].clone().with_data_venue(priced);
    let (causes, notes) = doubts(&chart(&recording), "aaausd (simulated)");
    assert_eq!(causes, json!([["prices", [[0, 1]]]]));
    assert!(notes[0].1.contains("market data of binance_spot down"));
    // So the prices of the exchange it is traded on are not its own.
    let traded = marked(
        recording,
        &[(1, down(0, "MarketData")), (2, up(0, "MarketData"))],
    );
    assert_eq!(
        data(&chart(&traded), "aaausd (simulated)")["w"],
        Value::Null
    );
}

/// Two exchanges down at once are two outages, each from when its own stream went down.
#[test]
fn an_outage_is_of_one_exchange() {
    let mut recording = marked(
        run(ROUND_TRIP),
        &[
            (1, down(0, "MarketData")),
            (2, down(OTHER, "MarketData")),
            (3, up(OTHER, "MarketData")),
            (4, up(0, "MarketData")),
        ],
    );
    recording.exchanges.push(ExchangeId::BinanceSpot);
    let priced = DataVenue::new_same_name(ExchangeIndex::new(OTHER));
    recording.instruments[1] = recording.instruments[1].clone().with_data_venue(priced);
    let html = Chart::new(&recording).to_html().unwrap();
    let (_, notes) = doubts(&html, "Total PnL in usd (simulated)");
    let notes: Vec<_> = notes.into_iter().map(|(_, text)| text).collect();
    let [one, two, three, four] = [1, 2, 3, 4].map(at);
    let expected = [
        format!("{one} to {four}  market data of simulated down"),
        format!("{two} to {three}  market data of binance_spot down"),
    ];
    assert_eq!(notes, expected);
}

/// Each cause can be told from the others without its colour, or is of one instant.
#[test]
fn a_page_is_told_how_to_draw_each_cause() {
    let html = page(&doubtful(run(ROUND_TRIP)));
    let causes = data(&html, "aaausd")["w"]["k"].as_array().unwrap().clone();
    let drawn: Vec<_> = causes
        .iter()
        .map(|cause| [&cause["cause"], &cause["form"]])
        .collect();
    let expected = [
        ["prices", "top"],
        ["fills", "bottom"],
        ["position", "diamond"],
        ["unread", "diamond"],
    ];
    assert_eq!(drawn, expected);
}

/// Outside the candles an outage has places of its own, as a fill does. The total, which has no
/// candles, has one where each outage begins and ends.
#[test]
fn an_outage_outside_the_candles_has_places_of_its_own() {
    let mut recording = marked(
        run(ROUND_TRIP),
        &[(5, down(0, "MarketData")), (6, up(0, "MarketData"))],
    );
    recording.time_end = at(6);
    let html = page(&recording);
    for view in ["aaausd", "Total PnL in usd"] {
        assert_eq!(times(&data(&html, view)), [1, 2, 3, 4, 5, 6].map(ms));
        assert_eq!(doubts(&html, view).0, json!([["prices", [[4, 5]]]]));
    }
}

/// An outage alone is nothing to draw: there is nothing for it to have left wrong.
#[test]
fn a_view_of_marks_alone_is_still_empty() {
    let recording = marked(run(&[]), &[(2, down(0, "MarketData"))]);
    assert!(matches!(
        Chart::new(&recording).to_html(),
        Err(ChartError::Empty)
    ));
    let image = Chart::new(&recording).to_svg(View::Instrument(AAA), &ImageOptions::default());
    assert!(matches!(image, Err(ChartError::NothingToDraw { .. })));
}

/// `recording` with one of each thing a chart can say may be wrong, over twelve bars.
pub(crate) fn doubtful(recording: Recording) -> Recording {
    let mut recording = marked(
        recording,
        &[
            (3, down(0, "MarketData")),
            (5, up(0, "MarketData")),
            (7, drift(AAA)),
            (8, gave_up(json!("AllInstruments"), 7, 7)),
            (9, json!("Later")),
            (10, down(0, "MarketData")),
            (11, down(0, "Account")),
        ],
    );
    recording.time_end = at(12);
    recording
}

/// The solid edges of the bands of `colour`: left and right, one for each panel and band. A
/// legend's sign is drawn smooth, and is none of them.
fn edges(svg: &str, colour: &str) -> Vec<(f64, f64)> {
    let paths = image::paths(svg, "fill", colour).into_iter();
    let boxes = paths
        .filter(|path| path.contains("crispEdges"))
        .flat_map(image::boxes_of);
    let edges = boxes.filter(|[_, _, _, tall]| *tall == 3.0);
    edges
        .map(|[left, _, wide, _]| (left, left + wide))
        .collect()
}

/// Where the top of a diamond is, if `path` is one.
fn diamond(path: &str) -> Option<(f64, f64)> {
    let (_, start) = path.split_once("d=\"M")?;
    let (at, _) = start.split_once("l4 4l-4 4l-4 -4z")?;
    let (x, y) = at.split_once(' ')?;
    Some((x.parse().unwrap(), y.parse().unwrap()))
}

/// The left and right of each band of `colour`.
fn bands(svg: &str, colour: &str) -> Vec<(f64, f64)> {
    let mut bands = edges(svg, colour);
    bands.dedup();
    bands
}

const PRICES: &str = "#eda100";
/// As an image writes it.
const DIFFERED: &str = "Position differed from the venue&#39;s";
const FILLS: &str = "#4a3aa7";

fn image_of(recording: &Recording, options: &ImageOptions) -> String {
    let chart = Chart::new(recording).with_candles(AAA, bars());
    chart.to_svg(View::Instrument(AAA), options).unwrap()
}

/// Each bar is a quarter of the width, and a band is as wide as the bars it is over.
#[test]
fn an_image_has_a_band_over_each_outage_in_every_panel() {
    let recording = marked(
        run(ROUND_TRIP),
        &[
            (2, down(0, "MarketData")),
            (3, up(0, "MarketData")),
            (4, gave_up(json!("AllInstruments"), 4, 4)),
        ],
    );
    let svg = image_of(&recording, &ImageOptions::default());
    let panels = image::panels(&svg).len();
    let edges = [PRICES, FILLS].map(|colour| edges(&svg, colour).len());
    assert_eq!(edges, [panels; 2]);

    let (prices, fills) = (bands(&svg, PRICES), bands(&svg, FILLS));
    let (left, right) = prices[0];
    let (next, end) = fills[0];
    let bar = end - next;
    assert!(image::near(left, 12.0 + bar), "{left} {bar}");
    assert!(image::near(right - left, 2.0 * bar), "{left} to {right}");
    assert!(image::near(next, right), "{next} {right}");
    for said in [
        "Market data down",
        "Account stream down, or fills may be missing",
    ] {
        assert!(image::says(&svg, said), "{said}");
    }
    assert!(!image::says(&svg, DIFFERED));
}

/// An image of part of the run has what touches that part, cut to it.
#[test]
fn an_image_of_a_range_has_the_outages_in_it() {
    let recording = marked(
        run(ROUND_TRIP),
        &[
            (1, down(0, "MarketData")),
            (2, up(0, "MarketData")),
            (1, down(0, "Account")),
            (3, up(0, "Account")),
            (4, drift(AAA)),
        ],
    );
    let range = |from, to| ImageOptions::default().with_range(at(from), at(to));
    let svg = image_of(&recording, &range(3, 4));
    assert_eq!(bands(&svg, PRICES), []);
    assert!(!image::says(&svg, "Market data down"));
    let (left, right) = bands(&svg, FILLS)[0];
    assert!(image::near(left, 12.0), "{left}");
    assert!(image::says(&svg, DIFFERED));

    let svg = image_of(&recording, &range(2, 3));
    let (_, whole) = bands(&svg, FILLS)[0];
    let (_, half) = bands(&svg, PRICES)[0];
    assert!(
        image::near(half - 12.0, (whole - 12.0) / 2.0),
        "{half} {whole}"
    );
    assert!(image::near(right - left, (whole - 12.0) / 2.0));
    assert!(!image::says(&svg, DIFFERED));

    // One that goes on past the range ends where the panels do.
    let svg = image_of(&recording, &range(1, 2));
    let (_, end) = image::panels(&svg)[0];
    let (left, right) = bands(&svg, FILLS)[0];
    assert!(image::near(left, 12.0), "{left}");
    assert!(image::near(right, end), "{right} {end}");
}

/// An outage of one bar among thousands is as wide as the bars merged with it, and so can be seen.
#[test]
fn a_short_outage_shows_however_many_bars_are_merged() {
    let marks = [(700, down(0, "MarketData")), (700, up(0, "MarketData"))];
    let recording = marked(run(ROUND_TRIP), &marks);
    let candles = (1..=5_000).map(|minute| bar(minute, dec!(100)));
    let svg = Chart::new(&recording)
        .with_candles(AAA, candles)
        .to_svg(View::Instrument(AAA), &ImageOptions::default())
        .unwrap();
    let (left, right) = bands(&svg, PRICES)[0];
    assert!((3.0..6.0).contains(&(right - left)), "{left} to {right}");
    // Bar 700 of 5,000, over the width of a panel.
    let (_, end) = image::panels(&svg)[0];
    let middle = 12.0 + (end - 12.0) * 700.0 / 5_000.0;
    assert!(
        (left.midpoint(right) - middle).abs() < 4.0,
        "{left} to {right}"
    );
}

/// Outages between which an image has no place are one band, so an image of thousands stays small.
#[test]
fn outages_merged_into_one_place_share_a_band() {
    let marks = (100..1_100).step_by(4).flat_map(|minute| {
        [
            (minute, down(0, "MarketData")),
            (minute + 1, up(0, "MarketData")),
        ]
    });
    let mut recording = marked(run(ROUND_TRIP), &marks.collect::<Vec<_>>());
    recording.time_end = at(5_000);
    let candles = (1..=5_000).map(|minute| bar(minute, dec!(100)));
    let svg = Chart::new(&recording)
        .with_candles(AAA, candles)
        .to_svg(View::Instrument(AAA), &ImageOptions::default())
        .unwrap();
    assert_eq!(edges(&svg, PRICES).len(), image::panels(&svg).len());
    let (_, end) = image::panels(&svg)[0];
    let (left, right) = bands(&svg, PRICES)[0];
    let share = (right - left) / (end - 12.0);
    assert!((share - 0.2).abs() < 0.01, "{share}");
}

/// A difference and a mark that cannot be read are both seen where they are at one place.
#[test]
fn a_difference_and_an_unread_mark_do_not_hide_each_other() {
    let marks = [(2, drift(AAA)), (2, json!("Later"))];
    let svg = image_of(&marked(run(ROUND_TRIP), &marks), &ImageOptions::default());
    let [differed, unread] = ["#1c2026", "#69707d"].map(|colour| {
        let signs = image::paths(&svg, "fill", colour);
        let diamonds: Vec<_> = signs.iter().filter_map(|sign| diamond(sign)).collect();
        assert_eq!(diamonds.len(), 2, "{colour}");
        // After the legend's.
        diamonds[1]
    });
    assert_eq!(differed.0, unread.0);
    // A diamond is 8 high.
    assert!(unread.1 >= differed.1 + 8.0, "{differed:?} {unread:?}");
}

/// Many differences found at one place of an image have one marker.
#[test]
fn differences_merged_into_one_place_share_a_marker() {
    let marks: Vec<_> = (100..200).map(|minute| (minute, drift(AAA))).collect();
    let recording = marked(run(ROUND_TRIP), &marks);
    let candles = (1..=5_000).map(|minute| bar(minute, dec!(100)));
    let svg = Chart::new(&recording)
        .with_candles(AAA, candles)
        .to_svg(View::Instrument(AAA), &ImageOptions::default())
        .unwrap();
    let diamonds = svg.matches("l4 4l-4 4l-4 -4z").count();
    // One of them is in the legend. 5,000 bars are merged into places of 14.
    assert!((8..=10).contains(&diamonds), "{diamonds}");
}
