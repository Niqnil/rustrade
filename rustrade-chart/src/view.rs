//! What each entry of the page's selector shows, packed for the page to read.

use crate::{
    Chart, ChartError, Panel,
    doubt::{self, Cause},
    encode::{Column, TooLarge, deltas, pack},
    series::{self, Action, Activity, Series},
    slots::{Drawdown, Slots},
};
use rust_decimal::Decimal;
use rustrade_data::subscription::candle::Candle;
use rustrade_execution::trade::TradeOrigin;
use rustrade_instrument::Side;
use serde::Serialize;
use std::fmt::Write as _;

/// One entry of the selector.
#[derive(Debug, Serialize)]
pub(crate) struct Entry {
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
    /// What may be wrong or missing, if anything.
    #[serde(rename = "w", skip_serializing_if = "Option::is_none")]
    doubts: Option<Doubts>,
}

/// What may be wrong or missing in a view.
#[derive(Debug, Serialize)]
struct Doubts {
    /// What is drawn for each cause there is, in the order of a legend.
    #[serde(rename = "k")]
    causes: Vec<Doubted>,
    /// Each on its own, for the pointer.
    #[serde(rename = "n")]
    notes: Vec<Note>,
}

/// Where the view is in doubt for one cause.
#[derive(Debug, Serialize)]
struct Doubted {
    name: &'static str,
    cause: &'static str,
    /// The first and the last slot of each stretch.
    #[serde(rename = "s")]
    slots: Vec<(usize, usize)>,
}

#[derive(Debug, Serialize)]
struct Note {
    #[serde(rename = "s")]
    first: usize,
    #[serde(rename = "e")]
    last: usize,
    #[serde(rename = "t")]
    text: String,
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

/// An entry for each view of `chart`.
pub(crate) fn entries(chart: &Chart<'_>) -> Result<Vec<Entry>, ChartError> {
    let activity = Activity::of(chart.recording);
    let views = series::views(chart, &activity);
    if views.is_empty() {
        return Err(ChartError::Empty);
    }
    // One at a time, so that the unpacked series of one view at a time are in memory.
    let limit = Some(chart.max_bars);
    let entry = |view| entry(Series::of(chart, &activity, view, limit)?);
    views.into_iter().map(entry).collect()
}

fn entry(series: Series<'_>) -> Result<Entry, ChartError> {
    let view = series.name.as_str();
    let column = |values: &[Option<Decimal>], name| {
        column_if_any(values).map_err(|large| large.within(view, name))
    };
    let candles = candle_columns(series.candles, &series.slots);
    let data = Data {
        times: deltas(&series.slots.times),
        candles: candles.map_err(|large| large.within(view, "candles"))?,
        price: column(&series.price, "price")?,
        quantity: column(&series.quantity, "position")?,
        pnl: column(&series.pnl, "PnL")?,
        total: column(&series.total, "total PnL")?,
        drawdown: drawdown_columns(&series.drawdown)
            .map_err(|large| large.within(view, "drawdown"))?,
        fills: series.fills.iter().map(fill).collect(),
        indicators: series.indicators.iter().map(line).collect(),
        doubts: doubts(series.doubts),
    };
    Ok(Entry {
        packed: pack(&data)?,
        name: series.name,
        asset: series.asset,
        figures: series.figures,
    })
}

fn doubts(placed: Vec<doubt::Placed>) -> Option<Doubts> {
    let causes = Cause::ALL.into_iter().filter_map(|cause| {
        let slots = doubt::bands(&placed, cause);
        let doubted = Doubted {
            name: cause.name(),
            // The page draws by these.
            cause: match cause {
                Cause::Prices => "prices",
                Cause::Fills => "fills",
                Cause::Position => "position",
                Cause::Unread => "unread",
            },
            slots,
        };
        (!doubted.slots.is_empty()).then_some(doubted)
    });
    let causes: Vec<_> = causes.collect();
    let notes = placed.into_iter().map(|placed| Note {
        first: placed.first,
        last: placed.last,
        text: placed.doubt.text,
    });
    (!causes.is_empty()).then(|| Doubts {
        causes,
        notes: notes.collect(),
    })
}

fn column_if_any(values: &[Option<Decimal>]) -> Result<Option<Column>, TooLarge> {
    let any = values.iter().any(Option::is_some);
    any.then(|| Column::new(values)).transpose()
}

fn drawdown_columns(falls: &[Option<Drawdown>]) -> Result<Option<Drawdowns>, TooLarge> {
    if falls.is_empty() {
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

fn fill(fill: &series::Fill<'_>) -> Fill {
    let trade = &fill.booked.trade;
    let origin = (trade.origin != TradeOrigin::Order).then(|| trade.origin.to_string());
    Fill {
        slot: fill.slot,
        time: trade.time_exchange.to_string(),
        buy: trade.side == Side::Buy,
        action: fill.action,
        quantity: trade.quantity.normalize().to_string(),
        price: trade.price.normalize().to_string(),
        fee: format!("{} {}", trade.fees.fees.normalize(), fill.fee_asset),
        after: fill.booked.quantity_after.normalize().to_string(),
        origin,
    }
}

fn line(line: &series::Line<'_>) -> Line {
    let mut last = 0;
    let mut digits = String::new();
    let (slots, values) = line
        .points
        .iter()
        .map(|(slot, value)| {
            let step = slot - last;
            last = *slot;
            (step, short(*value, &mut digits))
        })
        .unzip();
    let indicator = line.indicator;
    Line {
        name: indicator.name.clone(),
        panel: match &indicator.panel {
            Panel::Price => None,
            Panel::Named(name) => Some(name.clone()),
        },
        colour: indicator.colour.clone(),
        slots,
        values,
    }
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
}
