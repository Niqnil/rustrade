//! The images of a recorded run, read back from the SVG.

use super::{AAA, BBB, ROUND_TRIP, at, bar, bars, run};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::recording::Recording;
use rustrade_chart::{Chart, ChartError, ImageOptions, Indicator, Panel, Theme, View};
use rustrade_data::subscription::candle::Candle;
use rustrade_instrument::{Side, asset::AssetIndex};

const UP: &str = "#26a69a";
const HELD: &str = "#5c85d6";
const FALL: &str = "#e57373";
const FIRST_LINE: &str = "#ff9800";

fn svg(chart: &Chart<'_>, view: View) -> String {
    chart.to_svg(view, &ImageOptions::default()).unwrap()
}

/// Every text in `svg`, in order.
fn texts(svg: &str) -> Vec<&str> {
    let after = svg.split("<text ").skip(1);
    after
        .map(|text| {
            let (_, text) = text.split_once('>').unwrap();
            text.split_once("</text>").unwrap().0
        })
        .collect()
}

pub(crate) fn says(svg: &str, text: &str) -> bool {
    texts(svg).contains(&text)
}

/// The value of an attribute of `element`.
fn attribute<'a>(element: &'a str, name: &str) -> Option<&'a str> {
    let (_, value) = element.split_once(&format!(" {name}=\""))?;
    Some(value.split_once('"').unwrap().0)
}

/// The paths whose `attribute` is `colour`, each as its element.
pub(crate) fn paths<'a>(svg: &'a str, of: &str, colour: &str) -> Vec<&'a str> {
    let elements = svg.split("<path").skip(1);
    elements
        .map(|element| element.split_once("/>").unwrap().0)
        .filter(|element| attribute(element, of) == Some(colour))
        .collect()
}

/// The boxes filled with `colour`: left, top, width and height. Signs in it are left out, since
/// none of those used here has an upright side.
fn boxes(svg: &str, colour: &str) -> Vec<[f64; 4]> {
    let paths = paths(svg, "fill", colour);
    let path = paths.iter().find(|path| path.contains('v')).unwrap();
    boxes_of(path)
}

pub(crate) fn boxes_of(path: &str) -> Vec<[f64; 4]> {
    let boxes = attribute(path, "d").unwrap().split('M').skip(1);
    boxes
        .map(|each| {
            let numbers: Vec<f64> = each
                .split([' ', 'h', 'v', 'z'])
                .filter(|number| !number.is_empty())
                .map(|number| number.parse().unwrap())
                .collect();
            numbers[..4].try_into().unwrap()
        })
        .collect()
}

/// The lines across the panels, a path for each panel: its bottom, and how far right it goes.
pub(crate) fn panels(svg: &str) -> Vec<(f64, f64)> {
    let across = |path: &&str| attribute(path, "d").unwrap().starts_with("M12 ");
    paths(svg, "stroke", "#e3e6ea")
        .into_iter()
        .filter(across)
        .map(|path| {
            let first = attribute(path, "d").unwrap().split('M').nth(1).unwrap();
            let (bottom, right) = first[3..].split_once('H').unwrap();
            (bottom.parse().unwrap(), right.parse().unwrap())
        })
        .collect()
}

/// Where across the image the text that starts with `start` is.
fn text_at(svg: &str, start: &str) -> f64 {
    let of = |text: &&str| text.split_once('>').unwrap().1.starts_with(start);
    let text = svg
        .split("<text")
        .find(|text| text.contains('>') && of(text));
    attribute(text.unwrap(), "x").unwrap().parse().unwrap()
}

/// The points of the line drawn in `colour`, which is not the short one of its legend.
fn line(svg: &str, colour: &str) -> Vec<(f64, f64)> {
    let lines = paths(svg, "stroke", colour);
    let lines = lines.iter().map(|path| attribute(path, "d").unwrap());
    let path = lines.into_iter().find(|path| !path.contains('h')).unwrap();
    let points = path.split(['M', 'L']).skip(1);
    points
        .map(|point| {
            let (x, y) = point.split_once(' ').unwrap();
            (x.parse().unwrap(), y.parse().unwrap())
        })
        .collect()
}

pub(crate) fn near(one: f64, other: f64) -> bool {
    // Places are written to a tenth, and heights are the difference of two.
    (one - other).abs() < 0.25
}

#[test]
fn a_round_trip_is_drawn_to_scale() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording)
        .with_title("Four bars")
        .with_candles(AAA, bars());
    let svg = svg(&chart, View::Instrument(AAA));
    for text in [
        "Four bars",
        "aaausd · 2023-11-14 22:15:00 to 2023-11-14 22:18:00",
        "Buy to enter",
        "Sell to exit",
        "Position",
        "PnL, usd",
        "Total PnL, usd",
        "Drawdown of the total, usd",
        "worst -200",
        "Times are UTC.",
    ] {
        assert!(says(&svg, text), "{text}: {:?}", texts(&svg));
    }
    let figures = texts(&svg)[2].replace('\u{a0}', " ");
    assert!(figures.starts_with("PnL: 200 · Fills: 2 · Closed positions: 1 · Total PnL: 200"));

    // Each closes 1 above its open: a wick and a body, all rising. They close at 100, 110, 90 and
    // 120, with highs 2 above and lows 3 below.
    let candles = boxes(&svg, UP);
    assert_eq!(candles.len(), 8);
    let wicks: Vec<_> = candles.iter().step_by(2).collect();
    let bodies: Vec<_> = candles.iter().skip(1).step_by(2).collect();
    let unit = wicks[0][3] / 5.0;
    for (wick, body) in wicks.iter().zip(&bodies) {
        assert!(
            near(wick[3], 5.0 * unit) && near(body[3], unit),
            "{candles:?}"
        );
        assert!(near(body[1], wick[1] + 2.0 * unit), "{candles:?}");
        assert!(near(body[0] + body[2] / 2.0, wick[0] + 0.5));
    }
    for (wick, close) in wicks.iter().zip([100.0, 110.0, 90.0, 120.0]) {
        assert!(near(wick[1] - wicks[0][1], (100.0 - close) * unit));
    }
    let apart = wicks[1][0] - wicks[0][0];
    assert!(near(wicks[3][0] - wicks[0][0], 3.0 * apart));

    // Held over three bars of the four, side by side.
    let held = paths(&svg, "fill", HELD);
    let held = boxes_of(
        held.iter()
            .find(|path| path.contains("crispEdges"))
            .unwrap(),
    );
    assert_eq!(held.len(), 3);
    assert!(near(held[0][0] + held[0][2], held[1][0]));
    assert!(near(held[0][2], apart));
    // Down only in the third, where it ended at its worst.
    let falls = paths(&svg, "fill", FALL);
    let falls = boxes_of(
        falls
            .iter()
            .find(|path| path.contains("crispEdges"))
            .unwrap(),
    );
    assert_eq!(falls.len(), 1);
    assert!(near(falls[0][0], held[2][0]));

    // Its PnL was 0, 100, -100 and 200, as the total's, which is drawn first and in its own colour.
    let made = line(&svg, FIRST_LINE);
    assert_eq!(made.len(), 4);
    let hundred = made[0].1 - made[1].1;
    assert!(hundred > 0.0);
    assert!(near(made[2].1 - made[0].1, hundred));
    assert!(near(made[0].1 - made[3].1, 2.0 * hundred));
}

/// Five thousand flat bars at 100, but for one that rose to 200 and one that fell to 10.
fn long() -> Vec<Candle> {
    let mut bars: Vec<_> = (1..=5_000)
        .map(|minute| bar(minute, dec!(100)).with_volume(Some(Decimal::ONE)))
        .collect();
    bars[1_234].high = dec!(200);
    bars[4_321].low = dec!(10);
    bars
}

#[test]
fn more_bars_than_fit_are_merged_keeping_their_extremes_and_the_image_says_so() {
    let recording = run(ROUND_TRIP);
    let spikes = [
        (at(700), 1.0),
        (at(701), 9.0),
        (at(702), -5.0),
        (at(4_900), 1.0),
    ];
    let chart = Chart::new(&recording)
        .with_candles(BBB, long())
        .with_indicator(
            BBB,
            Indicator::new("Spikes", Panel::Named("Own".into()), spikes),
        );
    let svg = svg(&chart, View::Instrument(BBB));
    let note = texts(&svg)
        .into_iter()
        .find(|text| text.starts_with("Each candle is"))
        .unwrap();
    let merged: usize = note.split(' ').nth(3).unwrap().parse().unwrap();
    assert_eq!(
        note,
        format!(
            "Each candle is {merged} of the 5000 bars merged, with their highest and lowest values."
        )
    );

    let candles = boxes(&svg, UP);
    let wicks: Vec<_> = candles.iter().step_by(2).collect();
    assert_eq!(wicks.len(), 5_000_usize.div_ceil(merged));
    assert!(merged > 1 && wicks.len() > 300, "{merged}");
    // The candle each spike is in reaches to it, and no other does.
    let usual = wicks[0];
    for (at, wick) in wicks.iter().enumerate() {
        let (rose, fell) = (at == 1_234 / merged, at == 4_321 / merged);
        assert_eq!(rose, wick[1] < usual[1] - 1.0, "{at}");
        assert_eq!(fell, wick[1] + wick[3] > usual[1] + usual[3] + 1.0, "{at}");
    }
    // 100 over the usual high of 102 is 98 up, and 10 is 87 under the usual low of 97.
    let up = usual[1] - wicks[1_234 / merged][1];
    let fallen = wicks[4_321 / merged];
    let down = fallen[1] + fallen[3] - usual[1] - usual[3];
    assert!((up / down - 98.0 / 87.0).abs() < 0.02, "{up} {down}");

    // A merged candle traded what its bars did together. The last may be of fewer.
    let volumes = boxes(&svg, "#8a93a0");
    assert_eq!(volumes.len(), wicks.len());
    let rest = 5_000 - (wicks.len() - 1) * merged;
    #[allow(clippy::cast_precision_loss)] // A few bars
    let share = rest as f64 / merged as f64;
    assert!(near(volumes.last().unwrap()[3], volumes[0][3] * share));

    // The three points of one place are all on the line, in their order.
    let drawn = line(&svg, FIRST_LINE);
    let [one, nine, five, last] = drawn.try_into().unwrap();
    assert!(nine.1 < one.1 && one.1 < five.1);
    assert!(near(one.1, last.1));
    assert!(five.0 < last.0);
}

/// Merging must not show a position that closed in between as held all along.
#[test]
fn a_position_held_for_part_of_a_merged_place_is_faint() {
    // The paths of the position, without the legend's sign.
    let held = |svg: &str| -> Vec<(Option<String>, Vec<[f64; 4]>)> {
        let paths = paths(svg, "fill", HELD).into_iter();
        let paths = paths.filter(|path| path.contains("crispEdges"));
        paths
            .map(|path| {
                let opacity = attribute(path, "fill-opacity").map(str::to_owned);
                (opacity, boxes_of(path))
            })
            .collect()
    };
    // Held over the first bar alone, of 5,000: long, then the same made short.
    let long_run = run(&[(1, Side::Buy, dec!(10)), (2, Side::Sell, dec!(10))]);
    let mut short_run = long_run.clone();
    for sample in &mut short_run.positions {
        sample.quantity = -sample.quantity;
    }
    for recording in [long_run, short_run] {
        let chart = Chart::new(&recording).with_candles(AAA, long());
        let merged = held(&svg(&chart, View::Instrument(AAA)));
        assert_eq!(merged.len(), 1, "{merged:?}");
        assert_eq!(merged[0].0.as_deref(), Some("0.4"));
        assert_eq!(merged[0].1.len(), 1);

        let few = ImageOptions::default().with_range(at(1), at(4));
        let single = held(&chart.to_svg(View::Instrument(AAA), &few).unwrap());
        assert_eq!(single.len(), 1, "{single:?}");
        assert_eq!(single[0].0, None);
        // As tall as when merged.
        assert!(near(single[0].1[0][3], merged[0].1[0][3]));
    }
}

/// Nor one that had not opened yet.
#[test]
fn a_position_opened_within_a_merged_place_is_faint_there() {
    let recording = run(&[(3, Side::Buy, dec!(10))]);
    let chart = Chart::new(&recording).with_candles(AAA, long());
    let svg = svg(&chart, View::Instrument(AAA));
    let paths = paths(&svg, "fill", HELD);
    let paths: Vec<_> = paths.iter().filter(|p| p.contains("crispEdges")).collect();
    let [solid, faint] = paths[..] else {
        panic!("{paths:?}");
    };
    let (solid, faint) = (boxes_of(solid), boxes_of(faint));
    assert_eq!(faint.len(), 1);
    assert!(near(faint[0][0], 12.0));
    // Solid from the next place on, and as tall.
    assert!(near(solid[0][0], faint[0][0] + faint[0][2]));
    assert!(near(solid[0][3], faint[0][3]));
}

/// A position that only grew is solid as far as it was held throughout.
#[test]
fn a_position_added_to_in_a_merged_place_is_solid_up_to_what_it_was() {
    let recording = run(&[(1, Side::Buy, dec!(10)), (2, Side::Buy, dec!(5))]);
    let chart = Chart::new(&recording).with_candles(AAA, long());
    let svg = svg(&chart, View::Instrument(AAA));
    let paths = paths(&svg, "fill", HELD);
    let paths: Vec<_> = paths.iter().filter(|p| p.contains("crispEdges")).collect();
    let [solid, faint] = paths[..] else {
        panic!("{paths:?}");
    };
    let (solid, faint) = (boxes_of(solid), boxes_of(faint));
    assert_eq!(faint.len(), 1);
    // 10 throughout and 5 more for a part, then 15.
    assert!(near(solid[0][3], 2.0 * faint[0][3]));
    assert!(near(faint[0][1] + faint[0][3], solid[0][1]));
    assert!(near(solid[1][3], 3.0 * faint[0][3]));
}

#[test]
fn a_range_shows_the_bars_that_close_in_it() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    let ranged = |from: Timestamp, to| {
        let options = ImageOptions::default().with_range(from, to);
        chart.to_svg(View::Instrument(AAA), &options)
    };
    let svg = ranged(at(2), at(3)).unwrap();
    let shown = "aaausd · 2023-11-14 22:16:00 to 2023-11-14 22:17:00";
    assert!(says(&svg, shown), "{:?}", texts(&svg));
    assert_eq!(boxes(&svg, UP).len(), 4);
    // Neither fill is in it, and the PnL goes on from what it was.
    assert!(!says(&svg, "Buy to enter") && !says(&svg, "Sell to exit"));
    assert!(says(&svg, "100") && says(&svg, "-100"), "{:?}", texts(&svg));
    let figures = texts(&svg)[2];
    assert!(
        figures.starts_with("Of the whole run: PnL: 200"),
        "{figures}"
    );

    for (from, to) in [(at(5), at(9)), (at(3), at(2))] {
        let error = ranged(from, to).unwrap_err();
        assert!(
            matches!(&error, ChartError::EmptyRange { view, .. } if view == "aaausd"),
            "{error}"
        );
    }
}

/// Of a range that has bars, but nothing for some of the panels.
#[test]
fn a_panel_with_nothing_in_the_range_names_no_values() {
    let recording = run(ROUND_TRIP);
    let early = Indicator::new("Early", Panel::Named("Own".into()), [(at(1), 7.0)]);
    let chart = Chart::new(&recording)
        .with_candles(AAA, [bar(1, dec!(100))])
        .with_indicator(AAA, early);
    // The candle, the fill on it and the indicator are before it, and the last fill is after it.
    let options = ImageOptions::default().with_range(at(2), at(3));
    let svg = chart.to_svg(View::Instrument(AAA), &options).unwrap();
    let all = texts(&svg);
    // Each panel's values come before its legend, and the times before both. The price has neither.
    let own = all.iter().position(|text| *text == "Own").unwrap();
    assert_eq!(all[own - 1], "11-14 22:17", "{all:?}");
    let scale = ["0.0", "0.2", "0.5", "1.0"];
    assert!(!all.iter().any(|text| scale.contains(text)), "{all:?}");

    // Before the run began, there was nothing held, which is a value, and no PnL to be down from.
    let chart = Chart::new(&recording).with_candles(AAA, [-3, -2, 1].map(|m| bar(m, dec!(100))));
    let options = ImageOptions::default().with_range(at(-3), at(-2));
    let svg = chart.to_svg(View::Instrument(AAA), &options).unwrap();
    let all = texts(&svg);
    let panels = ["Position", "Total PnL, usd", "PnL, usd"];
    let drawdown = "Drawdown of the total, usd";
    let held = all.iter().position(|text| *text == panels[0]).unwrap();
    assert_eq!(all[held..held + 4], [&panels[..], &[drawdown]].concat());
}

/// Without a candle drawn, there is none to say that bars were merged into.
#[test]
fn merged_bars_without_a_candle_are_not_called_one() {
    let mut recording = run(ROUND_TRIP);
    let sample = *recording.positions.last().unwrap();
    recording.positions.extend((10..2_010).map(|minute| {
        let mut later = sample;
        later.time = at(minute);
        later
    }));
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    let options = ImageOptions::default().with_range(at(5), at(3_000));
    let svg = chart.to_svg(View::Instrument(AAA), &options).unwrap();
    let notes = texts(&svg);
    assert!(
        notes
            .iter()
            .any(|note| note.contains("of the 2000 instants")),
        "{notes:?}"
    );
    assert!(
        !notes.iter().any(|note| note.contains("candle")),
        "{notes:?}"
    );
    // One candle in it is enough.
    let options = ImageOptions::default().with_range(at(4), at(3_000));
    let svg = chart.to_svg(View::Instrument(AAA), &options).unwrap();
    assert!(
        texts(&svg)
            .iter()
            .any(|note| note.starts_with("Each candle is"))
    );
}

#[test]
fn a_tall_image_names_values_up_to_its_highest() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    let options = ImageOptions::default().with_size(400, 16_384);
    let svg = chart.to_svg(View::Instrument(AAA), &options).unwrap();
    // The highest high is 122 and the lowest low 87.
    let named: Vec<f64> = texts(&svg)
        .iter()
        .filter_map(|text| text.parse().ok())
        .filter(|value| (86.0..=123.0).contains(value))
        .collect();
    let near = |to: f64| named.iter().any(|value| (value - to).abs() <= 1.0);
    assert!(near(87.0) && near(122.0), "{named:?}");
}

#[test]
fn a_long_name_goes_on_in_another_line() {
    let recording = run(ROUND_TRIP);
    let name =
        "One of a great many words that go on and on past the end of a narrow image, ".repeat(3);
    let chart = Chart::new(&recording)
        .with_title(name.as_str())
        .with_candles(AAA, bars())
        .with_indicator(AAA, Indicator::new(&*name, Panel::Price, [(at(1), 100.0)]));
    let options = ImageOptions::default().with_size(300, 1_200);
    let svg = chart.to_svg(View::Instrument(AAA), &options).unwrap();
    let texts = texts(&svg);
    assert!(
        texts.iter().all(|text| text.chars().count() < 60),
        "{texts:?}"
    );
    // All of it is there, for the title and the indicator.
    assert_eq!(
        texts.concat().matches(name.as_str()).count(),
        2,
        "{texts:?}"
    );
}

#[test]
fn a_huge_value_is_drawn() {
    let recording = run(ROUND_TRIP);
    for values in [[1e308, -1e308], [f64::MAX, f64::MAX], [f64::MIN, 0.0]] {
        let points = [(at(1), values[0]), (at(2), values[1])];
        let chart = Chart::new(&recording)
            .with_candles(AAA, bars())
            .with_indicator(
                AAA,
                Indicator::new("Huge", Panel::Named("Own".into()), points),
            );
        let svg = svg(&chart, View::Instrument(AAA));
        assert!(!svg.contains("NaN") && !svg.contains("inf"), "{values:?}");
        assert_eq!(line(&svg, FIRST_LINE).len(), 2);
    }
}

#[test]
fn a_view_with_nothing_in_it_is_refused() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording);
    let refused = |view| chart.to_svg(view, &ImageOptions::default()).unwrap_err();
    let unpaid = recording.instruments[0].underlying.base;
    for (view, name) in [
        (View::Instrument(BBB), "bbbusd"),
        (View::Total(unpaid), "Total PnL in aaa"),
    ] {
        let error = refused(view);
        assert!(
            matches!(&error, ChartError::NothingToDraw { view } if view == name),
            "{error}"
        );
    }
    assert!(matches!(
        refused(View::Total(AssetIndex(9))),
        ChartError::NotRecorded {
            what: "asset",
            index: 9
        }
    ));
}

#[test]
fn the_total_has_a_view_of_its_own() {
    let recording = run(ROUND_TRIP);
    let usd = recording.pnl[0].asset;
    let svg = svg(&Chart::new(&recording), View::Total(usd));
    assert!(says(&svg, "Total PnL, usd") && says(&svg, "worst -200"));
    assert!(!says(&svg, "Position") && !says(&svg, "PnL, usd"));
    assert_eq!(line(&svg, FIRST_LINE).len(), 4);
}

#[test]
fn an_image_too_small_for_its_panels_says_how_high_it_must_be() {
    let recording = run(ROUND_TRIP);
    let mut chart = Chart::new(&recording).with_candles(AAA, bars());
    for number in 0..8 {
        let panel = Panel::Named(format!("Panel {number}"));
        chart = chart.with_indicator(AAA, Indicator::new("One", panel, [(at(1), 1.0)]));
    }
    let drawn = |height| {
        let options = ImageOptions::default().with_size(800, height);
        chart.to_svg(View::Instrument(AAA), &options)
    };
    let error = drawn(500).unwrap_err();
    let ChartError::ImageTooShort {
        view,
        height: 500,
        least,
    } = &error
    else {
        panic!("{error}");
    };
    assert_eq!(view, "aaausd");
    assert!(drawn(least - 1).is_err());
    let svg = drawn(*least).unwrap();
    assert!(svg.contains(&format!("width=\"800\" height=\"{least}\"")));
    // Nothing is below the image, whose last line is this one.
    let last = svg.rsplit("<text ").next().unwrap();
    assert!(last.contains("Times are UTC."));
    assert_eq!(
        attribute(&format!(" {last}"), "y"),
        Some(&*(least - 12).to_string())
    );
}

#[test]
fn a_side_out_of_bounds_is_refused() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording);
    let drawn = |width, height| {
        let options = ImageOptions::default().with_size(width, height);
        chart.to_svg(View::Instrument(AAA), &options)
    };
    for (width, height) in [(299, 700), (700, 299), (16_385, 700), (700, 16_385)] {
        assert!(matches!(
            drawn(width, height),
            Err(ChartError::ImageSize { width: w, height: h }) if (w, h) == (width, height)
        ));
    }
    assert!(drawn(300, 700).is_ok());
    assert!(drawn(16_384, 16_384).is_ok());
}

#[test]
fn the_page_limit_is_not_on_images() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording)
        .with_candles(AAA, bars())
        .with_max_bars(1);
    assert!(chart.to_html().is_err());
    assert_eq!(boxes(&svg(&chart, View::Instrument(AAA)), UP).len(), 8);
}

/// Fills before the first candle and after the last are marked at their own price.
#[test]
fn a_fill_outside_the_candles_is_drawn_at_its_price() {
    let recording = run(ROUND_TRIP);
    let middle = bars()[1..3].to_vec();
    let svg = svg(
        &Chart::new(&recording).with_candles(AAA, middle),
        View::Instrument(AAA),
    );
    // Bought at 100 and sold at 120, with candles from 87 to 112 between them.
    let dots: Vec<_> = paths(&svg, "fill", "#69707d")
        .into_iter()
        .map(|path| boxes_of(path)[0])
        .collect();
    let candles = boxes(&svg, UP);
    let (first, last) = (dots[0], *dots.last().unwrap());
    assert!(first[0] < candles[0][0] && last[0] > candles[2][0]);
    // From 112, the first candle's high, to 107, its low.
    let unit = candles[0][3] / 5.0;
    let at = |price: f64| candles[0][1] + (112.0 - price) * unit;
    assert!(
        (first[1] + 1.0 - at(100.0)).abs() < 0.5,
        "{dots:?} {candles:?}"
    );
    assert!(
        (last[1] + 1.0 - at(120.0)).abs() < 0.5,
        "{dots:?} {candles:?}"
    );
}

/// Even when its place is merged with that of a candle.
#[test]
fn a_fill_outside_the_candles_is_drawn_at_its_price_beside_merged_ones() {
    let recording = run(ROUND_TRIP);
    // Bought at 100 at the first minute, before candles at about 500.
    let candles = (3..3_000).map(|minute| bar(minute, dec!(500)));
    let svg = svg(
        &Chart::new(&recording).with_candles(AAA, candles),
        View::Instrument(AAA),
    );
    let first = boxes(&svg, UP)[0];
    let dots: Vec<_> = paths(&svg, "fill", "#69707d")
        .into_iter()
        .map(|path| boxes_of(path)[0])
        .collect();
    // One price, marked by two dots in one place. The sale was on a candle.
    assert_eq!(dots.len(), 2, "{dots:?}");
    assert_eq!(dots[0], dots[1]);
    // From 502, the high of the first candle, to 497, its low.
    let unit = first[3] / 5.0;
    let price = 502.0 - (dots[0][1] + 1.0 - first[1]) / unit;
    // A pixel is most of a unit here.
    assert!((price - 100.0).abs() < 25.0, "{price}");
}

/// Repeats the first fill of `recording`, a buy that enters, `times` over.
fn repeat(recording: &mut Recording, times: usize) {
    let fill = recording.fills[0].clone();
    recording.fills.splice(0..1, vec![fill; times]);
}

#[test]
fn fills_that_share_a_marker_are_counted_where_there_is_room() {
    let mut recording = run(ROUND_TRIP);
    repeat(&mut recording, 3);
    let several = "A marker can stand for several fills. Times are UTC.";
    let roomy = svg(
        &Chart::new(&recording).with_candles(AAA, bars()),
        View::Instrument(AAA),
    );
    assert!(says(&roomy, "×3") && !says(&roomy, several));
    let crowded = svg(
        &Chart::new(&recording).with_candles(AAA, long()),
        View::Instrument(AAA),
    );
    assert!(!says(&crowded, "×3") && says(&crowded, several));
}

/// There is room for a count when it and the marker fit in the place of a bar.
#[test]
fn a_count_is_beside_its_marker_when_a_bar_is_wide_enough() {
    let mut recording = run(ROUND_TRIP);
    repeat(&mut recording, 3);
    let mut counted = [0, 0];
    for count in 10..60 {
        let candles = (1..=count).map(|minute| bar(minute, dec!(100)));
        let chart = Chart::new(&recording).with_candles(AAA, candles);
        let svg = svg(&chart, View::Instrument(AAA));
        let step = (panels(&svg)[0].1 - 12.0) / f64::from(i32::try_from(count).unwrap());
        // About 20 for the count, and 9 on either side of the marker's middle.
        let room = step >= 38.0;
        assert_eq!(says(&svg, "×3"), room, "{count} bars of {step}");
        counted[usize::from(room)] += 1;
    }
    assert!(counted.iter().all(|count| *count > 5), "{counted:?}");
}

#[test]
fn markers_stay_in_their_panel_however_many_there_are() {
    let mut recording = run(ROUND_TRIP);
    // A buy of every kind on one bar, the lowest there is.
    for (before, after) in [(-4, -1), (-4, 3), (0, 0)] {
        let mut fill = recording.fills[0].clone();
        (fill.quantity_before, fill.quantity_after) = (before.into(), after.into());
        recording.fills.push(fill);
    }
    let chart = Chart::new(&recording).with_candles(AAA, bars()[..2].to_vec());
    let svg = svg(&chart, View::Instrument(AAA));
    // The square is the last of them, below the others.
    assert!(says(&svg, "Buy with no change"));
    let squares = paths(&svg, "fill", UP).into_iter();
    let mut squares = squares.filter(|path| path.contains("h7v7h-7z"));
    let square = boxes_of(squares.next_back().unwrap())[0];
    let bottom = panels(&svg)[0].0;
    assert!(near(square[1] + 3.5, bottom - 4.0), "{square:?} {bottom}");
}

#[test]
fn a_run_of_which_nothing_was_sampled_is_its_candles() {
    let mut recording = run(ROUND_TRIP);
    recording.positions.clear();
    recording.pnl.clear();
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    let svg = svg(&chart, View::Instrument(AAA));
    assert_eq!(boxes(&svg, UP).len(), 8);
    assert_eq!(panels(&svg).len(), 1);
}

#[test]
fn bars_that_traded_nothing_have_no_volume() {
    let recording = run(ROUND_TRIP);
    let still = bars().into_iter();
    let still = still.map(|bar| bar.with_volume(Some(Decimal::ZERO)));
    let svg = svg(
        &Chart::new(&recording).with_candles(AAA, still),
        View::Instrument(AAA),
    );
    assert!(paths(&svg, "fill", "#8a93a0").is_empty());
    assert!(!svg.contains("NaN"));
}

#[test]
fn the_worst_drawdown_is_named_within_the_image_if_there_was_one() {
    // It is at the third minute.
    let recording = run(ROUND_TRIP);
    let label = "worst -200";
    // About half as wide as the label is.
    let half = 39.5;
    for (minutes, first) in [(1..=5_000, true), (-4_995..=4, false)] {
        let candles = minutes.map(|minute| bar(minute, dec!(100)));
        let chart = Chart::new(&recording).with_candles(AAA, candles);
        let svg = svg(&chart, View::Instrument(AAA));
        let right = panels(&svg)[0].1;
        let at = if first { 12.0 + half } else { right - half };
        let named = text_at(&svg, label);
        assert!(near(named, at), "{named} {at}");
    }
    // From 100 to 110 there was none.
    let recording = run(&[(1, Side::Buy, dec!(10)), (2, Side::Sell, dec!(10))]);
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    let svg = svg(&chart, View::Instrument(AAA));
    assert!(says(&svg, "Drawdown of the total, usd"));
    assert!(!texts(&svg).iter().any(|text| text.starts_with("worst")));
}

#[test]
fn every_bar_has_its_time_where_there_is_room() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    // About as wide as a date and time to the millisecond, with a gap.
    let wide = 184.0;
    let mut just_enough = false;
    for width in 760..=860 {
        let options = ImageOptions::default().with_size(width, 700);
        let svg = chart.to_svg(View::Instrument(AAA), &options).unwrap();
        let step = (panels(&svg)[0].1 - 12.0) / 4.0;
        let times = texts(&svg).into_iter();
        let times = times.filter(|text| text.starts_with("11-14 22:")).count();
        assert_eq!(times == 4, step >= wide, "{times} times {step} apart");
        just_enough |= (step - wide).abs() < 1e-9;
    }
    assert!(just_enough);
}

#[test]
fn times_a_day_or_more_apart_are_dates() {
    let recording = run(ROUND_TRIP);
    let days = (0..4).map(|day| bar(day * 24 * 60, dec!(100)));
    let chart = Chart::new(&recording).with_candles(AAA, days);
    let svg = svg(&chart, View::Instrument(AAA));
    assert!(says(&svg, "2023-11-15"), "{:?}", texts(&svg));
}

#[test]
fn a_flip_has_a_marker_of_its_own() {
    let mut recording = run(ROUND_TRIP);
    recording.fills[1].quantity_after = dec!(-10);
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    let svg = svg(&chart, View::Instrument(AAA));
    assert!(says(&svg, "Sell to flip") && !says(&svg, "Sell to exit"));
    // Its sign in the legend, and the fill.
    assert_eq!(paths(&svg, "fill", "#ab47bc").len(), 2);
}

#[test]
fn a_colour_that_is_no_colour_is_replaced() {
    let recording = run(ROUND_TRIP);
    let colour = |given: &str| {
        let points = [(at(1), 1.0), (at(2), 2.0)];
        let line = Indicator::new("Mine", Panel::Price, points).with_colour(given);
        let chart = Chart::new(&recording)
            .with_candles(AAA, bars())
            .with_indicator(AAA, line);
        svg(&chart, View::Instrument(AAA))
    };
    for good in ["#123456", "rebeccapurple", "rgb(10%, 20%, 30%)"] {
        // In the legend and in the panel.
        assert_eq!(paths(&colour(good), "stroke", good).len(), 2, "{good}");
    }
    let chosen = paths(&colour("none"), "stroke", FIRST_LINE).len();
    for bad in [
        "url(https://example.com/#a)",
        "URL(#a)",
        "var(--a)",
        "currentColor",
        "\"/><script>",
        "",
    ] {
        let svg = colour(bad);
        assert_eq!(paths(&svg, "stroke", FIRST_LINE).len(), chosen, "{bad}");
        assert!(
            !svg.contains("example.com") && !svg.contains("<script"),
            "{bad}"
        );
    }
}

#[test]
fn a_callers_text_cannot_become_markup() {
    let hostile = "</text><script>\"'&\u{0}\u{1b}";
    let safe = "&lt;/text&gt;&lt;script&gt;&quot;&#39;&amp;\u{fffd}\u{fffd}";
    let mut recording = run(ROUND_TRIP);
    recording.instruments[0].name_exchange = hostile.into();
    let indicator = Indicator::new(hostile, Panel::Named(hostile.into()), [(at(1), 1.0)]);
    let chart = Chart::new(&recording)
        .with_title(hostile)
        .with_indicator(AAA, indicator);
    let svg = svg(&chart, View::Instrument(AAA));
    assert!(!svg.contains("<script"));
    assert!(!svg.contains(['\u{0}', '\u{1b}']));
    // The title twice, the instrument, the panel and the line.
    assert_eq!(svg.matches(safe).count(), 5);
}

#[test]
fn a_dark_image_differs_only_in_its_colours() {
    let recording = run(ROUND_TRIP);
    let chart = Chart::new(&recording).with_candles(AAA, bars());
    let light = svg(&chart, View::Instrument(AAA));
    let options = ImageOptions::default().with_theme(Theme::Dark);
    let dark = chart.to_svg(View::Instrument(AAA), &options).unwrap();
    let recoloured = [
        ("#ffffff", "#14171c"),
        ("#1c2026", "#dfe3e8"),
        ("#69707d", "#949ba7"),
        ("#e3e6ea", "#2a2f37"),
    ]
    .iter()
    .fold(light.clone(), |svg, (from, to)| {
        assert!(svg.contains(from), "{from}");
        svg.replace(from, to)
    });
    assert_eq!(dark, recoloured);
    assert_ne!(dark, light);
}

/// Candles whose price goes up and down in waves, one a minute.
fn waves(count: i64) -> Vec<Candle> {
    // A wave of 14 bars on one of 200, in whole tenths, so that no platform rounds it otherwise.
    let height = |minute: i64, length: i64| {
        let at = minute.rem_euclid(length);
        at.min(length - at)
    };
    let price = |minute| Decimal::new(900 + 3 * height(minute, 14) + 2 * height(minute, 200), 1);
    (1..=count)
        .map(|minute| {
            let (open, close) = (price(minute - 1), price(minute));
            let wick = Decimal::new(minute % 5, 1);
            let (high, low) = (open.max(close) + wick, open.min(close) - wick);
            Candle::new(at(minute), open, high, low, close)
                .with_volume(Some(Decimal::from(10 + minute % 7)))
        })
        .collect()
}

/// Each image is byte for byte the one last looked at, in `images/`. After a change that is meant
/// to alter them, run this with `UPDATE_IMAGES=1` and look at the new ones before committing them.
#[test]
fn the_images_are_the_ones_last_looked_at() {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/test_chart/images");
    let mut recording = run(&[
        (1, Side::Buy, dec!(10)),
        (2, Side::Buy, dec!(5)),
        (3, Side::Sell, dec!(5)),
        (4, Side::Sell, dec!(10)),
    ]);
    let usd = recording.pnl[0].asset;
    let every = |step: i64, count: i64| (1..=count).step_by(usize::try_from(step).unwrap());
    let signal = |step, count| {
        every(step, count).map(|minute| {
            let height = i32::try_from(minute % 9).unwrap() - 4;
            (at(minute), f64::from(height) / 4.0)
        })
    };
    let own = |name: &str| Panel::Named(name.to_owned());
    let few = Chart::new(&recording)
        .with_title("A few bars & their fills")
        .with_candles(AAA, waves(12))
        .with_indicator(
            AAA,
            Indicator::new("Level", Panel::Price, [(at(2), 91.0), (at(11), 93.5)]),
        )
        .with_indicator(AAA, Indicator::new("Signal", own("Own"), signal(1, 12)))
        .with_indicator(
            AAA,
            Indicator::new("Once", own("Own"), [(at(6), 0.5)]).with_colour("teal"),
        );
    let whole = few
        .to_svg(View::Instrument(AAA), &ImageOptions::default())
        .unwrap();
    let total = few
        .to_svg(
            View::Total(usd),
            &ImageOptions::default()
                .with_size(500, 400)
                .with_theme(Theme::Dark),
        )
        .unwrap();
    let priced = Chart::new(&recording)
        .to_svg(
            View::Instrument(AAA),
            &ImageOptions::default().with_size(700, 600),
        )
        .unwrap();

    // The same fills a few hundred bars in, some of them on one merged bar, and one a flip.
    let later = |minute: i64| jiff::SignedDuration::from_mins(minute);
    for (fill, minutes) in recording.fills.iter_mut().zip([300, 300, 700, 701]) {
        fill.trade.time_exchange += later(minutes);
    }
    recording.fills[3].quantity_after = dec!(-3);
    for (sample, minutes) in recording.positions.iter_mut().zip([300, 302, 700, 703]) {
        sample.time += later(minutes);
    }
    for (sample, minutes) in recording.pnl.iter_mut().zip([300, 302, 700, 703]) {
        sample.time += later(minutes);
    }
    let merged = Chart::new(&recording)
        .with_title("More bars than fit")
        .with_candles(AAA, waves(1_000))
        .with_indicator(AAA, Indicator::new("Signal", own("Own"), signal(3, 1_000)))
        .to_svg(
            View::Instrument(AAA),
            &ImageOptions::default().with_size(300, 700),
        )
        .unwrap();

    // What the others do not have: a range, a candle that closes where it opened, several markers
    // on one side of a bar, a count beside one, and the worst drawdown at the very edge.
    let mut recording = run(&[(1, Side::Buy, dec!(10)), (3, Side::Sell, dec!(10))]);
    let mut again = recording.fills[0].clone();
    again.trade.time_exchange = at(4);
    again.quantity_before = dec!(-4);
    let mut covered = again.clone();
    covered.quantity_after = dec!(-1);
    recording
        .fills
        .extend([again.clone(), again.clone(), again, covered]);
    let mut even = waves(9);
    even[3].close = even[3].open;
    let ranged = Chart::new(&recording)
        .with_candles(AAA, even)
        .with_indicator(AAA, Indicator::new("Signal", own("Own"), signal(2, 9)))
        .to_svg(
            View::Instrument(AAA),
            &ImageOptions::default()
                .with_size(640, 560)
                .with_range(at(3), at(8)),
        )
        .unwrap();

    // One of each thing that may be wrong, one of them within a single bar, in dark colours.
    let doubtful = super::doubt::doubtful(run(ROUND_TRIP));
    let doubtful = Chart::new(&doubtful)
        .with_title("What may be wrong")
        .with_candles(AAA, waves(12))
        .to_svg(
            View::Instrument(AAA),
            &ImageOptions::default()
                .with_size(900, 600)
                .with_theme(Theme::Dark),
        )
        .unwrap();

    for (name, svg) in [
        ("doubtful", doubtful),
        ("ranged", ranged),
        ("few", whole),
        ("total", total),
        ("priced", priced),
        ("merged", merged),
    ] {
        let path = format!("{folder}/{name}.svg");
        if std::env::var_os("UPDATE_IMAGES").is_some() {
            std::fs::create_dir_all(folder).unwrap();
            std::fs::write(&path, &svg).unwrap();
        }
        let looked_at = std::fs::read_to_string(&path).unwrap();
        // Not `assert_eq`, which would print both whole.
        let differs = svg.lines().zip(looked_at.lines()).find(|(a, b)| a != b);
        assert!(svg == looked_at, "{name}.svg differs, first at {differs:?}");
    }
}

#[cfg(feature = "png")]
mod png {
    use super::*;

    /// The width and height a PNG states.
    fn size(png: &[u8]) -> [u32; 2] {
        assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n");
        [16, 20].map(|at| u32::from_be_bytes(png[at..at + 4].try_into().unwrap()))
    }

    /// Needs a font on the machine, as a caller does.
    #[test]
    fn a_png_is_the_image_at_its_scale() {
        let recording = run(ROUND_TRIP);
        let chart = Chart::new(&recording).with_candles(AAA, bars());
        let drawn = |options: ImageOptions| {
            let png = chart.to_png(View::Instrument(AAA), &options).unwrap();
            size(&png)
        };
        let options = ImageOptions::default().with_size(600, 500);
        assert_eq!(drawn(options.clone()), [1200, 1000]);
        assert_eq!(drawn(options.with_scale(1)), [600, 500]);
    }

    #[test]
    fn a_png_too_large_is_refused_at_its_scale() {
        let recording = run(ROUND_TRIP);
        let chart = Chart::new(&recording);
        for (size, scale) in [
            ((1_200, 700), 0),
            ((1_200, 700), 14),
            ((1_200, 700), u32::MAX),
        ] {
            let options = ImageOptions::default()
                .with_size(size.0, size.1)
                .with_scale(scale);
            let error = chart.to_png(View::Instrument(AAA), &options).unwrap_err();
            assert!(
                matches!(
                    error,
                    ChartError::PngScale { width, height, scale: s }
                        if (width, height) == size && s == scale
                ),
                "{error}"
            );
        }
        // Too small before it is scaled, though not after.
        let options = ImageOptions::default().with_size(100, 100).with_scale(4);
        assert!(matches!(
            chart.to_png(View::Instrument(AAA), &options),
            Err(ChartError::ImageSize {
                width: 100,
                height: 100
            })
        ));
    }

    /// The renderer leaves out blank text, as it does text it has no font for.
    #[test]
    fn a_blank_name_is_no_missing_font() {
        let recording = run(ROUND_TRIP);
        for blank in ["", "  ", "\u{a0}", "\u{200b}"] {
            let points = [(at(1), 1.0), (at(2), 2.0)];
            let chart = Chart::new(&recording)
                .with_title(blank)
                .with_candles(AAA, bars())
                .with_indicator(
                    AAA,
                    Indicator::new(blank, Panel::Named(blank.into()), points),
                );
            let options = ImageOptions::default().with_scale(1);
            let png = chart.to_png(View::Instrument(AAA), &options);
            assert!(png.is_ok(), "{blank:?}: {png:?}");
        }
    }
}
