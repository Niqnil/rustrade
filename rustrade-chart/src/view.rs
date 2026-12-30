//! What each entry of the selector shows, ready for the page.

use crate::{
    Chart, ChartError, Indicator, Panel,
    encode::{Column, TooLarge, deltas, pack},
    slots::{Slots, millis},
};
use rust_decimal::Decimal;
use rustrade::{
    engine::state::instrument::FillBooked,
    recording::{PnlSample, PositionSample, Recording},
};
use rustrade_data::subscription::candle::Candle;
use rustrade_execution::trade::TradeOrigin;
use rustrade_instrument::{Side, asset::AssetIndex, instrument::InstrumentIndex};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
};

/// One entry of the selector.
#[derive(Debug, Serialize)]
pub(crate) struct View {
    pub(crate) name: String,
    /// The quote asset its amounts are in.
    pub(crate) asset: String,
    /// Named figures of the whole recording, shown above the chart.
    pub(crate) figures: Vec<(&'static str, String)>,
    /// Its [`Data`]. Packed on its own, so that the page unpacks only the one on screen, and at
    /// once, so that the unpacked data of one view at a time is in memory.
    #[serde(skip)]
    pub(crate) packed: String,
}

/// The series of a view, a value for each of `times` unless it says otherwise. The page reads the
/// short names.
#[derive(Debug, Serialize)]
struct Data {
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

/// What a recording holds, by the instrument or quote asset it is of. Gathered once, since every
/// view needs a part of it.
struct Activity<'a> {
    fills: BTreeMap<InstrumentIndex, Vec<&'a FillBooked>>,
    positions: BTreeMap<InstrumentIndex, Vec<&'a PositionSample>>,
    exits: BTreeMap<InstrumentIndex, usize>,
    totals: BTreeMap<AssetIndex, Total<'a>>,
}

/// The PnL in one quote asset.
struct Total<'a> {
    samples: Vec<&'a PnlSample>,
    figures: Vec<(&'static str, String)>,
}

impl<'a> Activity<'a> {
    fn of(recording: &'a Recording) -> Self {
        let mut exits = BTreeMap::new();
        for exit in &recording.exits {
            *exits.entry(exit.instrument).or_default() += 1;
        }
        let samples = grouped(&recording.pnl, |sample| sample.asset);
        let totals = samples.into_iter().map(|(asset, samples)| {
            let figures = asset_figures(recording, asset, &samples);
            (asset, Total { samples, figures })
        });
        Self {
            fills: grouped(&recording.fills, |fill| fill.trade.instrument),
            positions: grouped(&recording.positions, |sample| sample.instrument),
            exits,
            totals: totals.collect(),
        }
    }
}

fn grouped<K: Ord, T>(items: &[T], key: impl Fn(&T) -> K) -> BTreeMap<K, Vec<&T>> {
    let mut groups: BTreeMap<K, Vec<&T>> = BTreeMap::new();
    for item in items {
        groups.entry(key(item)).or_default().push(item);
    }
    groups
}

/// The views of `chart`: its quote assets, then its instruments, each in the recording's order.
pub(crate) fn views(chart: &Chart<'_>) -> Result<Vec<View>, ChartError> {
    let activity = Activity::of(chart.recording);
    let recorded = activity.fills.keys().chain(activity.positions.keys());
    let given = chart.candles.keys().chain(chart.indicators.keys());
    let instruments: BTreeSet<_> = recorded.chain(given).copied().collect();

    let totals = activity.totals.iter();
    let totals = totals.map(|(asset, total)| self::total(chart, *asset, total));
    let each = instruments
        .into_iter()
        .map(|instrument| self::instrument(chart, &activity, instrument));
    let views = totals.chain(each).collect::<Result<Vec<_>, _>>()?;
    if views.is_empty() {
        return Err(ChartError::Empty);
    }
    Ok(views)
}

/// The view of the PnL in `asset`.
fn total(chart: &Chart<'_>, asset: AssetIndex, total: &Total<'_>) -> Result<View, ChartError> {
    let asset = asset_name(chart.recording, asset)?;
    let name = format!("Total PnL in {asset}");
    let slots = Slots::of(total.samples.iter().map(|sample| millis(sample.time)));
    check_length(chart, &name, &slots)?;

    Ok(View {
        figures: total.figures.clone(),
        asset,
        packed: pack(&Data {
            times: deltas(&slots.times),
            candles: None,
            price: None,
            quantity: None,
            pnl: None,
            total: total_column(&name, &total.samples, &slots)?,
            drawdown: drawdowns(&name, &total.samples, &slots)?,
            fills: vec![],
            indicators: vec![],
        })?,
        name,
    })
}

/// The view of `instrument`.
fn instrument(
    chart: &Chart<'_>,
    activity: &Activity<'_>,
    instrument: InstrumentIndex,
) -> Result<View, ChartError> {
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

    let given = chart.candles.get(&instrument);
    if given.is_some_and(Vec::is_empty) {
        return Err(ChartError::NoCandles { instrument, name });
    }
    let candles = given.map_or(&[][..], Vec::as_slice);
    let indicators = chart.indicators.get(&instrument);
    let indicators = indicators.map_or(&[][..], Vec::as_slice);
    let fills = activity.fills.get(&instrument);
    let fills = fills.map_or(&[][..], Vec::as_slice);
    let samples = activity.positions.get(&instrument);
    let samples = samples.map_or(&[][..], Vec::as_slice);
    let total = activity.totals.get(&asset);
    let totals = total.map_or(&[][..], |total| &total.samples);

    // Without candles to fall in, an indicator's points have places of their own.
    let points = indicators.iter().filter(|_| candles.is_empty());
    let events = fills
        .iter()
        .map(|fill| fill.trade.time_exchange)
        .chain(samples.iter().map(|sample| sample.time))
        .chain(points.flat_map(|indicator| indicator.points.iter().map(|(time, _)| *time)))
        .map(millis);
    let slots = Slots::new(candles, events).map_err(|time| ChartError::CandlesOutOfOrder {
        instrument,
        name: name.clone(),
        time,
    })?;
    check_length(chart, &name, &slots)?;

    let last = samples.iter().max_by_key(|sample| sample.time);
    let closed = activity.exits.get(&instrument).copied().unwrap_or(0);
    let mut figures = vec![
        (
            "PnL",
            amount(last.map_or(Decimal::ZERO, |last| last.net.close)),
        ),
        ("Fills", fills.len().to_string()),
        ("Closed positions", closed.to_string()),
    ];
    figures.extend(total.iter().flat_map(|total| total.figures.iter().cloned()));

    let price = candles.is_empty().then(|| {
        let filled = fills
            .iter()
            .map(|fill| (millis(fill.trade.time_exchange), fill.trade.price));
        let marked = samples
            .iter()
            .filter_map(|sample| Some((millis(sample.time), sample.price?)));
        slots.held(filled.chain(marked))
    });
    let of_samples = |value: fn(&PositionSample) -> Decimal| {
        slots.held(
            samples
                .iter()
                .map(|sample| (millis(sample.time), value(sample))),
        )
    };
    let view = name.as_str();
    let too_large = |series| move |large: TooLarge| large.within(view, series);
    let data = Data {
        times: deltas(&slots.times),
        candles: candle_columns(candles, &slots).map_err(too_large("candles"))?,
        price: price
            .map_or(Ok(None), |price| column_if_any(&price))
            .map_err(too_large("price"))?,
        quantity: column_if_any(&of_samples(|sample| sample.quantity))
            .map_err(too_large("position"))?,
        pnl: column_if_any(&of_samples(|sample| sample.net.close)).map_err(too_large("PnL"))?,
        total: total_column(&name, totals, &slots)?,
        drawdown: drawdowns(&name, totals, &slots)?,
        fills: fills
            .iter()
            .filter_map(|fill| self::fill(recording, fill, &slots).transpose())
            .collect::<Result<_, _>>()?,
        indicators: indicators
            .iter()
            .map(|indicator| line(indicator, instrument, &name, &slots))
            .collect::<Result<_, _>>()?,
    };
    Ok(View {
        figures,
        asset: asset_name(recording, asset)?,
        packed: pack(&data)?,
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

/// What the whole recording made in `asset`, sampled in `samples`.
fn asset_figures(
    recording: &Recording,
    asset: AssetIndex,
    samples: &[&PnlSample],
) -> Vec<(&'static str, String)> {
    let mut figures = Vec::new();
    if let Some(last) = samples.iter().max_by_key(|sample| sample.time) {
        figures.push(("Total PnL", amount(last.net.close)));
    }
    if let Some(worst) = recording.max_drawdown(asset) {
        figures.push(("Worst total drawdown", amount(worst.amount)));
        // Not beside the amount: the fall that was the largest share may be another one.
        let share = worst.fraction;
        if let Some(percent) = share.and_then(|share| share.checked_mul(Decimal::ONE_HUNDRED)) {
            let percent = percent.round_dp(2).normalize();
            figures.push(("Worst as a share of peak worth", format!("{percent}%")));
        }
    }
    if samples.iter().any(|sample| sample.unvalued) {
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

fn column_if_any(values: &[Option<Decimal>]) -> Result<Option<Column>, TooLarge> {
    let any = values.iter().any(Option::is_some);
    any.then(|| Column::new(values)).transpose()
}

fn total_column(
    view: &str,
    samples: &[&PnlSample],
    slots: &Slots,
) -> Result<Option<Column>, ChartError> {
    let samples = samples.iter();
    let closes = samples.map(|sample| (millis(sample.time), sample.net.close));
    column_if_any(&slots.held(closes)).map_err(|large| large.within(view, "total PnL"))
}

fn drawdowns(
    view: &str,
    samples: &[&PnlSample],
    slots: &Slots,
) -> Result<Option<Drawdowns>, ChartError> {
    let too_large = |large: TooLarge| large.within(view, "drawdown");
    let falls = slots
        .drawdowns(samples.iter().copied())
        .map_err(too_large)?;
    if falls.iter().all(Option::is_none) {
        return Ok(None);
    }
    let ends: Vec<_> = falls.iter().map(|fall| Some(-(*fall)?.end)).collect();
    let worst: Vec<_> = falls.iter().map(|fall| Some(-(*fall)?.worst)).collect();
    Ok(Some(Drawdowns {
        end: Column::new(&ends).map_err(too_large)?,
        worst: Column::new(&worst).map_err(too_large)?,
    }))
}

/// `candles` at their slots, with none at the slots before and after them.
fn candle_columns(candles: &[Candle], slots: &Slots) -> Result<Option<Candles>, TooLarge> {
    if candles.is_empty() {
        return Ok(None);
    }
    let place = |of_candles: Vec<Option<Decimal>>| {
        let mut values = vec![None; slots.first_candle];
        values.extend(of_candles);
        values.resize(slots.times.len(), None);
        values
    };
    let from_close = |price: fn(&Candle) -> Decimal| {
        let distances = candles.iter().map(|bar| price(bar).checked_sub(bar.close));
        // A distance too large is named by the price that makes it so, since the caller gave that.
        let largest = || {
            let given = candles.iter().flat_map(|bar| [price(bar), bar.close]);
            TooLarge(given.max_by_key(Decimal::abs).unwrap_or_default())
        };
        let distances: Option<Vec<_>> = distances.map(|distance| distance.map(Some)).collect();
        let distances = distances.ok_or_else(largest)?;
        Column::new(&place(distances)).map_err(|_| largest())
    };
    let closes = candles.iter().map(|bar| Some(bar.close)).collect();
    let volumes = candles.iter().map(|bar| bar.volume).collect();
    Ok(Some(Candles {
        open: from_close(|bar| bar.open)?,
        high: from_close(|bar| bar.high)?,
        low: from_close(|bar| bar.low)?,
        close: Column::new(&place(closes))?,
        volume: column_if_any(&place(volumes))?,
    }))
}

/// `None` only for a fill in no slot, and every fill of the view's instrument was given one.
fn fill(
    recording: &Recording,
    fill: &FillBooked,
    slots: &Slots,
) -> Result<Option<Fill>, ChartError> {
    let trade = &fill.trade;
    let Some(slot) = slots.find(millis(trade.time_exchange)) else {
        return Ok(None);
    };
    let index = trade.fees.asset.index();
    let fee_asset = recording.assets.get(index);
    let fee_asset = fee_asset.ok_or(ChartError::NotRecorded {
        what: "asset",
        index,
    })?;
    let origin = (trade.origin != TradeOrigin::Order).then(|| trade.origin.to_string());
    Ok(Some(Fill {
        slot,
        time: trade.time_exchange.to_string(),
        buy: trade.side == Side::Buy,
        action: Action::of(fill.quantity_before, fill.quantity_after),
        quantity: trade.quantity.normalize().to_string(),
        price: trade.price.normalize().to_string(),
        fee: format!("{} {}", trade.fees.fees.normalize(), fee_asset.asset),
        after: fill.quantity_after.normalize().to_string(),
        origin,
    }))
}

fn line(
    indicator: &Indicator,
    instrument: InstrumentIndex,
    name: &str,
    slots: &Slots,
) -> Result<Line, ChartError> {
    let mut points = indicator.points.clone();
    points.sort_by_key(|(time, _)| *time);
    let mut placed: Vec<(usize, f64)> = Vec::with_capacity(points.len());
    for (time, value) in points {
        if !value.is_finite() {
            return Err(ChartError::IndicatorNotFinite {
                indicator: indicator.name.clone(),
                instrument,
                name: name.to_owned(),
                time,
            });
        }
        let slot = slots
            .find(millis(time))
            .ok_or_else(|| ChartError::IndicatorOutsideChart {
                indicator: indicator.name.clone(),
                instrument,
                name: name.to_owned(),
                time,
            })?;
        match placed.last_mut() {
            Some(last) if last.0 == slot => last.1 = value,
            _ => placed.push((slot, value)),
        }
    }
    let mut last = 0;
    let mut digits = String::new();
    let (slots, values) = placed
        .into_iter()
        .map(|(slot, value)| {
            let step = slot - last;
            last = slot;
            (step, short(value, &mut digits))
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
/// would be most of the file. `digits` is room to write in, whose content does not matter.
fn short(value: f64, digits: &mut String) -> f64 {
    digits.clear();
    match write!(digits, "{value:.8e}") {
        Ok(()) => digits.parse().unwrap_or(value),
        Err(_) => value,
    }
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
        // One buffer for all, as a line does.
        let mut digits = String::new();
        for (value, kept) in [
            (1.0 / 3.0, 0.333_333_333),
            (-123_456.789_012_3, -123_456.789),
            (0.0, 0.0),
            (1.5e300, 1.5e300),
        ] {
            assert_eq!(short(value, &mut digits), kept);
        }
    }

    #[test]
    fn a_figure_is_shown_with_eight_digits() {
        assert_eq!(amount(dec!(1234.567891234)), "1234.5679");
        assert_eq!(amount(dec!(200.00)), "200");
    }
}
