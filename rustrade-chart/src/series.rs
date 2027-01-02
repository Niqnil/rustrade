//! What each view of a run holds: its series, all on one time axis.

use crate::{
    Chart, ChartError, Indicator, View, doubt,
    encode::TooLarge,
    slots::{Drawdown, Slots, millis},
};
use rust_decimal::Decimal;
use rustrade::{
    engine::state::instrument::FillBooked,
    recording::{PnlSample, PositionSample, Recording},
};
use rustrade_data::subscription::candle::Candle;
use rustrade_instrument::{
    asset::{AssetIndex, name::AssetNameInternal},
    instrument::InstrumentIndex,
};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// The series of one view. Each of `price`, `quantity`, `pnl`, `total` and `drawdown` has a value
/// for every slot, or is empty when the view has none of it.
#[derive(Debug)]
pub(crate) struct Series<'a> {
    pub(crate) name: String,
    /// The quote asset its amounts are in.
    pub(crate) asset: String,
    /// Named figures of the whole recording.
    pub(crate) figures: Vec<(&'static str, String)>,
    pub(crate) slots: Slots,
    /// The first is at [`Slots::first_candle`], and the others follow it.
    pub(crate) candles: &'a [Candle],
    /// The price, of an instrument without candles.
    pub(crate) price: Vec<Option<Decimal>>,
    pub(crate) quantity: Vec<Option<Decimal>>,
    /// The instrument's PnL.
    pub(crate) pnl: Vec<Option<Decimal>>,
    /// The PnL of every instrument quoted in the asset.
    pub(crate) total: Vec<Option<Decimal>>,
    /// Of the total PnL.
    pub(crate) drawdown: Vec<Option<Drawdown>>,
    pub(crate) fills: Vec<Fill<'a>>,
    pub(crate) indicators: Vec<Line<'a>>,
    /// What may be wrong or missing in all of these.
    pub(crate) doubts: Vec<doubt::Placed>,
}

/// A fill and the slot it is in.
#[derive(Debug)]
pub(crate) struct Fill<'a> {
    pub(crate) slot: usize,
    pub(crate) action: Action,
    pub(crate) booked: &'a FillBooked,
    /// The name of the asset its fee was in.
    pub(crate) fee_asset: &'a AssetNameInternal,
}

/// An indicator, with at most one value for each slot, in their order.
#[derive(Debug)]
pub(crate) struct Line<'a> {
    pub(crate) indicator: &'a Indicator,
    pub(crate) points: Vec<(usize, f64)>,
}

/// What a fill did to its position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Action {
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
pub(crate) struct Activity<'a> {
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
    pub(crate) fn of(recording: &'a Recording) -> Self {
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

/// The views `chart` has: its quote assets, then its instruments, each in the recording's order.
pub(crate) fn views(chart: &Chart<'_>, activity: &Activity<'_>) -> Vec<View> {
    let recorded = activity.fills.keys().chain(activity.positions.keys());
    let given = chart.candles.keys().chain(chart.indicators.keys());
    let instruments: BTreeSet<_> = recorded.chain(given).copied().collect();
    let totals = activity.totals.keys().copied().map(View::Total);
    let instruments = instruments.into_iter().map(View::Instrument);
    totals.chain(instruments).collect()
}

impl<'a> Series<'a> {
    /// The series of `view`, which need not be one of [`views`]: they are then all empty.
    ///
    /// More slots than `limit` is an error, found before any series is worked out.
    pub(crate) fn of(
        chart: &'a Chart<'_>,
        activity: &Activity<'a>,
        view: View,
        limit: Option<usize>,
    ) -> Result<Self, ChartError> {
        match view {
            View::Total(asset) => Self::total(chart, activity, view, asset, limit),
            View::Instrument(instrument) => {
                Self::instrument(chart, activity, view, instrument, limit)
            }
        }
    }

    /// The PnL in `asset`.
    fn total(
        chart: &'a Chart<'_>,
        activity: &Activity<'a>,
        view: View,
        asset: AssetIndex,
        limit: Option<usize>,
    ) -> Result<Self, ChartError> {
        let total = activity.totals.get(&asset);
        let samples = total.map_or(&[][..], |total| &total.samples);
        let asset = asset_name(chart.recording, asset)?;
        let name = format!("Total PnL in {asset}");
        let doubts = doubts(chart.recording, view, !samples.is_empty());
        let sampled = samples.iter().map(|sample| millis(sample.time));
        let slots = Slots::of(sampled.chain(doubt::instants(&doubts)));
        check_length(&name, &slots, limit)?;
        Ok(Self {
            asset,
            figures: total.map_or_else(Vec::new, |total| total.figures.clone()),
            candles: &[],
            price: vec![],
            quantity: vec![],
            pnl: vec![],
            total: totals(samples, &slots),
            drawdown: drawdowns(&name, samples, &slots)?,
            fills: vec![],
            indicators: vec![],
            doubts: doubt::place(doubts, &slots),
            name,
            slots,
        })
    }

    fn instrument(
        chart: &'a Chart<'_>,
        activity: &Activity<'a>,
        view: View,
        instrument: InstrumentIndex,
        limit: Option<usize>,
    ) -> Result<Self, ChartError> {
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
        let sampled = total.map_or(&[][..], |total| &total.samples);

        // Without candles to fall in, an indicator's points have places of their own.
        let points = indicators.iter().filter(|_| candles.is_empty());
        let events = fills
            .iter()
            .map(|fill| fill.trade.time_exchange)
            .chain(samples.iter().map(|sample| sample.time))
            .chain(points.flat_map(|indicator| indicator.points.iter().map(|(time, _)| *time)))
            .map(millis);
        let mut events = events.peekable();
        let doubts = doubts(
            recording,
            view,
            !candles.is_empty() || events.peek().is_some(),
        );
        let slots =
            Slots::new(candles, events.chain(doubt::instants(&doubts))).map_err(|time| {
                ChartError::CandlesOutOfOrder {
                    instrument,
                    name: name.clone(),
                    time,
                }
            })?;
        check_length(&name, &slots, limit)?;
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

        // An instrument with candles needs no other price.
        let price = if candles.is_empty() {
            let filled = fills
                .iter()
                .map(|fill| (millis(fill.trade.time_exchange), fill.trade.price));
            let marked = samples
                .iter()
                .filter_map(|sample| Some((millis(sample.time), sample.price?)));
            some_or_empty(slots.held(filled.chain(marked)))
        } else {
            vec![]
        };
        let of_samples = |value: fn(&PositionSample) -> Decimal| {
            let values = samples
                .iter()
                .map(|sample| (millis(sample.time), value(sample)));
            some_or_empty(slots.held(values))
        };
        Ok(Self {
            asset: asset_name(recording, asset)?,
            figures,
            candles,
            price,
            quantity: of_samples(|sample| sample.quantity),
            pnl: of_samples(|sample| sample.net.close),
            total: totals(sampled, &slots),
            drawdown: drawdowns(&name, sampled, &slots)?,
            fills: fills
                .iter()
                .filter_map(|fill| self::fill(recording, fill, &slots).transpose())
                .collect::<Result<_, _>>()?,
            indicators: indicators
                .iter()
                .map(|indicator| line(indicator, instrument, &name, &slots))
                .collect::<Result<_, _>>()?,
            doubts: doubt::place(doubts, &slots),
            name,
            slots,
        })
    }
}

/// What may be wrong in `view`, or nothing if nothing else is in it, since there is then nothing to
/// doubt.
fn doubts(recording: &Recording, view: View, any: bool) -> Vec<doubt::Doubt> {
    if any {
        doubt::of(recording, view)
    } else {
        vec![]
    }
}

fn check_length(view: &str, slots: &Slots, limit: Option<usize>) -> Result<(), ChartError> {
    let bars = slots.times.len();
    match limit {
        Some(limit) if bars > limit => Err(ChartError::TooManyBars {
            view: view.to_owned(),
            bars,
            limit,
        }),
        _ => Ok(()),
    }
}

/// `values`, or none at all if each is a gap.
fn some_or_empty<T>(values: Vec<Option<T>>) -> Vec<Option<T>> {
    if values.iter().any(Option::is_some) {
        values
    } else {
        vec![]
    }
}

fn totals(samples: &[&PnlSample], slots: &Slots) -> Vec<Option<Decimal>> {
    let samples = samples.iter();
    some_or_empty(slots.held(samples.map(|sample| (millis(sample.time), sample.net.close))))
}

fn drawdowns(
    view: &str,
    samples: &[&PnlSample],
    slots: &Slots,
) -> Result<Vec<Option<Drawdown>>, ChartError> {
    let falls = slots.drawdowns(samples.iter().copied());
    let too_large = |large: TooLarge| large.within(view, "drawdown");
    falls.map(some_or_empty).map_err(too_large)
}

/// `None` only for a fill in no slot, and every fill of the view's instrument was given one.
fn fill<'a>(
    recording: &'a Recording,
    booked: &'a FillBooked,
    slots: &Slots,
) -> Result<Option<Fill<'a>>, ChartError> {
    let Some(slot) = slots.find(millis(booked.trade.time_exchange)) else {
        return Ok(None);
    };
    let index = booked.trade.fees.asset.index();
    let fee_asset = recording.assets.get(index);
    let fee_asset = fee_asset.ok_or(ChartError::NotRecorded {
        what: "asset",
        index,
    })?;
    Ok(Some(Fill {
        slot,
        action: Action::of(booked.quantity_before, booked.quantity_after),
        booked,
        fee_asset: &fee_asset.asset,
    }))
}

fn line<'a>(
    indicator: &'a Indicator,
    instrument: InstrumentIndex,
    name: &str,
    slots: &Slots,
) -> Result<Line<'a>, ChartError> {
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
    Ok(Line {
        indicator,
        points: placed,
    })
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
    fn a_figure_is_shown_with_eight_digits() {
        assert_eq!(amount(dec!(1234.567891234)), "1234.5679");
        assert_eq!(amount(dec!(200.00)), "200");
    }
}
