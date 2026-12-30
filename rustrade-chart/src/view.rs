//! What each entry of the selector shows, ready for the page.

use crate::{
    Chart, ChartError, Indicator, Panel,
    encode::{Column, deltas},
    slots::{Slots, millis},
};
use rust_decimal::Decimal;
use rustrade::{
    engine::state::instrument::FillBooked,
    recording::{PnlSample, Recording},
};
use rustrade_data::subscription::candle::Candle;
use rustrade_execution::trade::TradeOrigin;
use rustrade_instrument::{Side, asset::AssetIndex, instrument::InstrumentIndex};
use serde::Serialize;
use std::collections::BTreeSet;

/// One entry of the selector.
#[derive(Debug, Serialize)]
pub(crate) struct View {
    pub(crate) name: String,
    /// The quote asset its amounts are in.
    pub(crate) asset: String,
    /// Named figures of the whole recording, shown above the chart.
    pub(crate) figures: Vec<(&'static str, String)>,
    /// Packed on its own, so that the page unpacks only the one on screen.
    #[serde(skip)]
    pub(crate) data: Data,
}

/// The series of a view, a value for each of `times` unless it says otherwise. The page reads the
/// short names.
#[derive(Debug, Serialize)]
pub(crate) struct Data {
    /// Milliseconds since the epoch, each as its difference from the one before.
    #[serde(rename = "t")]
    times: Vec<i64>,
    #[serde(rename = "c", skip_serializing_if = "Option::is_none")]
    candles: Option<Candles>,
    /// The price, of an instrument without candles.
    #[serde(rename = "x", skip_serializing_if = "Option::is_none")]
    price: Option<Column>,
    #[serde(rename = "q", skip_serializing_if = "Option::is_none")]
    quantity: Option<Column>,
    /// The instrument's PnL.
    #[serde(rename = "p", skip_serializing_if = "Option::is_none")]
    pnl: Option<Column>,
    /// The PnL of every instrument quoted in the asset.
    #[serde(rename = "a", skip_serializing_if = "Option::is_none")]
    total: Option<Column>,
    #[serde(rename = "d", skip_serializing_if = "Option::is_none")]
    drawdown: Option<Drawdowns>,
    #[serde(rename = "f")]
    fills: Vec<Fill>,
    #[serde(rename = "i")]
    indicators: Vec<Line>,
}

/// Open, high and low as their distance from the close, which is small.
#[derive(Debug, Serialize)]
struct Candles {
    #[serde(rename = "o")]
    open: Column,
    #[serde(rename = "h")]
    high: Column,
    #[serde(rename = "l")]
    low: Column,
    #[serde(rename = "c")]
    close: Column,
    #[serde(rename = "v", skip_serializing_if = "Option::is_none")]
    volume: Option<Column>,
}

/// Of the total PnL, as amounts below zero.
#[derive(Debug, Serialize)]
struct Drawdowns {
    #[serde(rename = "e")]
    end: Column,
    #[serde(rename = "w")]
    worst: Column,
}

/// An indicator, with a value for each of `slots`.
#[derive(Debug, PartialEq, Serialize)]
struct Line {
    name: String,
    panel: Option<String>,
    colour: Option<String>,
    /// Each as its difference from the one before.
    #[serde(rename = "s")]
    slots: Vec<usize>,
    #[serde(rename = "v")]
    values: Vec<f64>,
}

/// A fill, with its amounts as they were recorded.
#[derive(Debug, PartialEq, Eq, Serialize)]
struct Fill {
    #[serde(rename = "s")]
    slot: usize,
    #[serde(rename = "t")]
    time: String,
    #[serde(rename = "b")]
    buy: bool,
    #[serde(rename = "k")]
    action: Action,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "f")]
    fee: String,
    /// The position after it.
    #[serde(rename = "a")]
    after: String,
    /// Why it happened, unless an order of the run's own was filled.
    #[serde(rename = "o", skip_serializing_if = "Option::is_none")]
    origin: Option<String>,
}

/// What a fill did to its position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Action {
    /// Opened it or added to it.
    Enter,
    /// Reduced it or closed it.
    Exit,
    /// Closed it and opened one on the other side.
    Flip,
    /// Left it as it was.
    None,
}

impl Action {
    fn of(before: Decimal, after: Decimal) -> Self {
        if before.is_sign_negative() != after.is_sign_negative()
            && !before.is_zero()
            && !after.is_zero()
        {
            return Self::Flip;
        }
        match after.abs().cmp(&before.abs()) {
            std::cmp::Ordering::Greater => Self::Enter,
            std::cmp::Ordering::Less => Self::Exit,
            std::cmp::Ordering::Equal => Self::None,
        }
    }
}

/// The views of `chart`: its quote assets, then its instruments, each in the recording's order.
pub(crate) fn views(chart: &Chart<'_>) -> Result<Vec<View>, ChartError> {
    let recording = chart.recording;
    let assets: BTreeSet<_> = recording.pnl.iter().map(|sample| sample.asset).collect();
    let traded = recording.fills.iter().map(|fill| fill.trade.instrument);
    let held = recording.positions.iter().map(|sample| sample.instrument);
    let given = chart.candles.keys().chain(chart.indicators.keys()).copied();
    let instruments: BTreeSet<_> = traded.chain(held).chain(given).collect();

    let totals = assets.into_iter().map(|asset| total(chart, asset));
    let each = instruments
        .into_iter()
        .map(|instrument| self::instrument(chart, instrument));
    let views = totals.chain(each).collect::<Result<Vec<_>, _>>()?;
    if views.is_empty() {
        return Err(ChartError::Empty);
    }
    Ok(views)
}

/// The view of the PnL in `asset`.
fn total(chart: &Chart<'_>, asset: AssetIndex) -> Result<View, ChartError> {
    let name = asset_name(chart.recording, asset)?;
    let slots = Slots::of(totals(chart.recording, asset).map(|sample| millis(sample.time)));
    let view = format!("Total PnL in {name}");
    check_length(chart, &view, &slots)?;

    Ok(View {
        name: view,
        figures: asset_figures(chart.recording, asset),
        asset: name,
        data: Data {
            times: deltas(&slots.times),
            candles: None,
            price: None,
            quantity: None,
            pnl: None,
            total: total_column(chart.recording, asset, &slots)?,
            drawdown: drawdowns(chart.recording, asset, &slots)?,
            fills: vec![],
            indicators: vec![],
        },
    })
}

/// The view of `instrument`.
fn instrument(chart: &Chart<'_>, instrument: InstrumentIndex) -> Result<View, ChartError> {
    let recording = chart.recording;
    let recorded =
        recording
            .instruments
            .get(instrument.index())
            .ok_or(ChartError::NotRecorded {
                what: "instrument",
                index: instrument.index(),
            })?;
    let asset = recorded.underlying.quote;
    let exchange = recording.exchanges.get(recorded.exchange.index());
    let name = match exchange {
        Some(exchange) if recording.exchanges.len() > 1 => {
            format!("{} ({exchange})", recorded.name_exchange)
        }
        _ => recorded.name_exchange.to_string(),
    };

    let candles = chart
        .candles
        .get(&instrument)
        .map_or(&[][..], Vec::as_slice);
    let fills = || {
        let fills = recording.fills.iter();
        fills.filter(move |fill| fill.trade.instrument == instrument)
    };
    let samples = || {
        let samples = recording.positions.iter();
        samples.filter(move |sample| sample.instrument == instrument)
    };
    let events = fills()
        .map(|fill| fill.trade.time_exchange)
        .chain(samples().map(|sample| sample.time))
        .map(millis);
    let slots = Slots::new(candles, events).ok_or_else(|| ChartError::CandlesOutOfOrder {
        instrument: name.clone(),
    })?;
    check_length(chart, &name, &slots)?;

    let indicators = chart.indicators.get(&instrument).into_iter().flatten();
    let last = samples().max_by_key(|sample| sample.time);
    let mut figures = vec![
        (
            "PnL",
            amount(last.map_or(Decimal::ZERO, |last| last.net.close)),
        ),
        ("Fills", fills().count().to_string()),
        ("Closed positions", {
            let exits = recording.exits.iter();
            exits
                .filter(|exit| exit.instrument == instrument)
                .count()
                .to_string()
        }),
    ];
    figures.extend(asset_figures(recording, asset));

    let price = candles.is_empty().then(|| {
        let filled = fills().map(|fill| (millis(fill.trade.time_exchange), fill.trade.price));
        let marked = samples().filter_map(|sample| Some((millis(sample.time), sample.price?)));
        Column::new(&slots.held(filled.chain(marked)))
    });
    Ok(View {
        figures,
        asset: asset_name(recording, asset)?,
        data: Data {
            times: deltas(&slots.times),
            candles: candle_columns(candles, &slots)?,
            price: price.transpose()?,
            quantity: column_if_any(
                &slots.held(samples().map(|sample| (millis(sample.time), sample.quantity))),
            )?,
            pnl: column_if_any(
                &slots.held(samples().map(|sample| (millis(sample.time), sample.net.close))),
            )?,
            total: total_column(recording, asset, &slots)?,
            drawdown: drawdowns(recording, asset, &slots)?,
            fills: fills()
                .filter_map(|fill| self::fill(recording, fill, &slots))
                .collect(),
            indicators: indicators
                .map(|indicator| line(indicator, &name, &slots))
                .collect::<Result<_, _>>()?,
        },
        name,
    })
}

fn check_length(chart: &Chart<'_>, view: &str, slots: &Slots) -> Result<(), ChartError> {
    let (bars, limit) = (slots.times.len(), chart.max_bars);
    if bars > limit {
        return Err(ChartError::TooManyBars {
            view: view.to_owned(),
            bars,
            limit,
        });
    }
    Ok(())
}

/// The name of `asset`, with its exchange when there are several.
fn asset_name(recording: &Recording, asset: AssetIndex) -> Result<String, ChartError> {
    let recorded = recording
        .assets
        .get(asset.index())
        .ok_or(ChartError::NotRecorded {
            what: "asset",
            index: asset.index(),
        })?;
    Ok(if recording.exchanges.len() > 1 {
        format!("{} ({})", recorded.asset, recorded.exchange)
    } else {
        recorded.asset.to_string()
    })
}

fn totals(recording: &Recording, asset: AssetIndex) -> impl Iterator<Item = &PnlSample> {
    recording
        .pnl
        .iter()
        .filter(move |sample| sample.asset == asset)
}

/// What the whole recording made in `asset`.
fn asset_figures(recording: &Recording, asset: AssetIndex) -> Vec<(&'static str, String)> {
    let mut figures = Vec::new();
    let Some(last) = totals(recording, asset).max_by_key(|sample| sample.time) else {
        return figures;
    };
    figures.push(("Total PnL", amount(last.net.close)));
    if let Some(worst) = recording.max_drawdown(asset) {
        let share = worst
            .fraction
            .and_then(|fraction| fraction.checked_mul(Decimal::ONE_HUNDRED))
            .map(|percent| format!(" ({}%)", percent.round_dp(2).normalize()))
            .unwrap_or_default();
        figures.push(("Worst total drawdown", amount(worst.amount) + &share));
    }
    if totals(recording, asset).any(|sample| sample.unvalued) {
        figures.push((
            "Note",
            "a position was held with no price, and left out of the PnL".to_owned(),
        ));
    }
    figures
}

/// Eight significant digits, for reading.
fn amount(value: Decimal) -> String {
    let short = value.round_sf(8).unwrap_or(value);
    short.normalize().to_string()
}

fn column_if_any(values: &[Option<Decimal>]) -> Result<Option<Column>, ChartError> {
    let any = values.iter().any(Option::is_some);
    any.then(|| Column::new(values)).transpose()
}

fn total_column(
    recording: &Recording,
    asset: AssetIndex,
    slots: &Slots,
) -> Result<Option<Column>, ChartError> {
    let samples = totals(recording, asset).map(|sample| (millis(sample.time), sample.net.close));
    column_if_any(&slots.held(samples))
}

fn drawdowns(
    recording: &Recording,
    asset: AssetIndex,
    slots: &Slots,
) -> Result<Option<Drawdowns>, ChartError> {
    let falls = slots.drawdowns(totals(recording, asset))?;
    if falls.iter().all(Option::is_none) {
        return Ok(None);
    }
    let ends: Vec<_> = falls.iter().map(|fall| Some(-(*fall)?.end)).collect();
    let worst: Vec<_> = falls.iter().map(|fall| Some(-(*fall)?.worst)).collect();
    Ok(Some(Drawdowns {
        end: Column::new(&ends)?,
        worst: Column::new(&worst)?,
    }))
}

/// `candles` at their slots, with none at the slots before and after them.
fn candle_columns(candles: &[Candle], slots: &Slots) -> Result<Option<Candles>, ChartError> {
    if candles.is_empty() {
        return Ok(None);
    }
    let place = |value: &dyn Fn(&Candle) -> Option<Decimal>| {
        let mut values = vec![None; slots.first_candle];
        values.extend(candles.iter().map(value));
        values.resize(slots.times.len(), None);
        values
    };
    let from_close = |price: fn(&Candle) -> Decimal| {
        let distances = candles.iter().map(|bar| price(bar).checked_sub(bar.close));
        if distances.clone().any(|distance| distance.is_none()) {
            return Err(ChartError::ValueTooLarge {
                value: Decimal::MAX,
            });
        }
        Column::new(&place(&|bar| price(bar).checked_sub(bar.close)))
    };
    let volumes = place(&|bar| bar.volume);
    Ok(Some(Candles {
        open: from_close(|bar| bar.open)?,
        high: from_close(|bar| bar.high)?,
        low: from_close(|bar| bar.low)?,
        close: Column::new(&place(&|bar| Some(bar.close)))?,
        volume: column_if_any(&volumes)?,
    }))
}

/// `None` only for a fill in no slot, and every fill of the view's instrument was given one.
fn fill(recording: &Recording, fill: &FillBooked, slots: &Slots) -> Option<Fill> {
    let trade = &fill.trade;
    let fee_asset = recording.assets.get(trade.fees.asset.index());
    let fee_asset = fee_asset.map_or("", |asset| asset.asset.as_ref());
    let origin = (trade.origin != TradeOrigin::Order).then(|| trade.origin.to_string());
    Some(Fill {
        slot: slots.find(millis(trade.time_exchange))?,
        time: trade.time_exchange.to_string(),
        buy: trade.side == Side::Buy,
        action: Action::of(fill.quantity_before, fill.quantity_after),
        quantity: trade.quantity.normalize().to_string(),
        price: trade.price.normalize().to_string(),
        fee: format!("{} {fee_asset}", trade.fees.fees.normalize()),
        after: fill.quantity_after.normalize().to_string(),
        origin,
    })
}

fn line(indicator: &Indicator, instrument: &str, slots: &Slots) -> Result<Line, ChartError> {
    let mut points = indicator.points.clone();
    points.sort_by_key(|(time, _)| *time);
    let mut placed: Vec<(usize, f64)> = Vec::with_capacity(points.len());
    for (time, value) in points {
        if !value.is_finite() {
            return Err(ChartError::IndicatorNotFinite {
                indicator: indicator.name.clone(),
                time,
            });
        }
        let slot = slots
            .find(millis(time))
            .ok_or_else(|| ChartError::IndicatorOutsideChart {
                indicator: indicator.name.clone(),
                instrument: instrument.to_owned(),
                time,
            })?;
        match placed.last_mut() {
            Some(last) if last.0 == slot => last.1 = value,
            _ => placed.push((slot, value)),
        }
    }
    let mut last = 0;
    let (slots, values) = placed
        .into_iter()
        .map(|(slot, value)| {
            let step = slot - last;
            last = slot;
            (step, short(value))
        })
        .unzip();
    Ok(Line {
        name: indicator.name.clone(),
        panel: match &indicator.panel {
            Panel::Price => None,
            Panel::Named(name) => Some(name.clone()),
        },
        colour: indicator.colour.clone(),
        slots,
        values,
    })
}

/// `value` to nine significant digits. The rest are far below a pixel and barely compress, so they
/// would be most of the file.
fn short(value: f64) -> f64 {
    format!("{value:.8e}").parse().unwrap_or(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn a_fill_enters_exits_or_flips() {
        for (before, after, action) in [
            (dec!(0), dec!(5), Action::Enter),
            (dec!(0), dec!(-5), Action::Enter),
            (dec!(-5), dec!(-7), Action::Enter),
            (dec!(5), dec!(2), Action::Exit),
            (dec!(-5), dec!(0), Action::Exit),
            (dec!(-5), dec!(-2), Action::Exit),
            (dec!(5), dec!(-5), Action::Flip),
            (dec!(-1), dec!(5), Action::Flip),
            (dec!(5), dec!(5), Action::None),
            (dec!(0), dec!(0), Action::None),
            // A zero can carry a sign.
            (-dec!(0), dec!(5), Action::Enter),
        ] {
            assert_eq!(Action::of(before, after), action, "{before} to {after}");
        }
    }

    #[test]
    fn an_indicators_values_keep_nine_digits() {
        assert_eq!(short(1.0 / 3.0), 0.333_333_333);
        assert_eq!(short(-123_456.789_012_3), -123_456.789);
        assert_eq!(short(0.0), 0.0);
        assert_eq!(short(1.5e300), 1.5e300);
    }

    #[test]
    fn a_figure_is_shown_with_eight_digits() {
        assert_eq!(amount(dec!(1234.567891234)), "1234.5679");
        assert_eq!(amount(dec!(200.00)), "200");
    }
}
