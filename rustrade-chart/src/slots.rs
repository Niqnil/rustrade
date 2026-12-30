//! The time axis of one view: the instants its series share, and which of them an event belongs to.

use crate::ChartError;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade::recording::PnlSample;
use rustrade_data::subscription::candle::Candle;

/// `time` in milliseconds, rounded up, so that an event just after a bar's close stays after it.
pub(crate) fn millis(time: Timestamp) -> i64 {
    const NANOS: i128 = 1_000_000;
    let nanos = time.as_nanosecond();
    let up = i128::from(nanos.rem_euclid(NANOS) != 0);
    // A `Timestamp` spans years -9999 to 9999, far inside an `i64` of milliseconds.
    i64::try_from(nanos.div_euclid(NANOS) + up).unwrap_or(i64::MAX)
}

/// The instants of one view, strictly ascending. Each stands for the time since the one before.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Slots {
    pub(crate) times: Vec<i64>,
    /// What the first slot starts after. An event at or before it is in no slot.
    start: i64,
    /// The slot of the first candle. The others follow it without a gap.
    pub(crate) first_candle: usize,
}

impl Slots {
    /// A slot for each candle, and one for each of `events` that none of them covers.
    ///
    /// A candle covers the time since the one before it closed. The first covers its period, or if
    /// it states none, as long as the second does.
    ///
    /// `None` when the candles are not in the order of their close, a millisecond or more apart.
    pub(crate) fn new(candles: &[Candle], events: impl Iterator<Item = i64>) -> Option<Self> {
        let closes: Vec<_> = candles.iter().map(|bar| millis(bar.close_time)).collect();
        if !closes.is_sorted_by(|earlier, later| earlier < later) {
            return None;
        }
        let (Some(first), Some(last)) = (candles.first(), closes.last().copied()) else {
            return Some(Self::of(events));
        };
        let period = first
            .period
            .and_then(|period| i64::try_from(period.as_millis()).ok())
            .or_else(|| Some(closes.get(1)? - closes[0]));
        let start = closes[0].saturating_sub(period.unwrap_or(0).max(1));

        let mut outside: Vec<_> = events
            .filter(|time| *time <= start || *time > last)
            .collect();
        outside.sort_unstable();
        outside.dedup();
        let after = outside.split_off(outside.partition_point(|time| *time <= start));
        let first_candle = outside.len();
        Some(Self {
            start: outside.first().map_or(start, |first| first - 1),
            times: [outside, closes, after].concat(),
            first_candle,
        })
    }

    /// A slot for each distinct instant of `events`.
    pub(crate) fn of(events: impl Iterator<Item = i64>) -> Self {
        let mut times: Vec<_> = events.collect();
        times.sort_unstable();
        times.dedup();
        Self {
            start: times.first().map_or(0, |first| first - 1),
            times,
            first_candle: 0,
        }
    }

    /// The slot that covers `time`.
    pub(crate) fn find(&self, time: i64) -> Option<usize> {
        let slot = self.times.partition_point(|end| *end < time);
        (time > self.start && slot < self.times.len()).then_some(slot)
    }

    /// What `values` were at the end of each slot. A value holds until the next.
    pub(crate) fn held<T: Copy>(&self, values: impl Iterator<Item = (i64, T)>) -> Vec<Option<T>> {
        let mut values: Vec<_> = values.collect();
        values.sort_by_key(|(time, _)| *time);
        let mut values = values.into_iter().peekable();
        let mut held = None;
        let at_end = |end: &i64| {
            while let Some((_, value)) = values.next_if(|(time, _)| time <= end) {
                held = Some(value);
            }
            held
        };
        self.times.iter().map(at_end).collect()
    }

    /// The drawdown of a PnL in each slot.
    pub(crate) fn drawdowns<'a>(
        &self,
        samples: impl Iterator<Item = &'a PnlSample>,
    ) -> Result<Vec<Option<Drawdown>>, ChartError> {
        let mut samples: Vec<_> = samples.collect();
        samples.sort_by_key(|sample| sample.time);
        let mut samples = samples.into_iter().peekable();
        let mut peak = None;
        let mut held = None;
        let mut slots = Vec::with_capacity(self.times.len());
        for end in &self.times {
            let mut worst: Option<Decimal> = None;
            while let Some(sample) = samples.next_if(|sample| millis(sample.time) <= *end) {
                let net = sample.net;
                let high = peak.map_or(net.high, |peak: Decimal| peak.max(net.high));
                peak = Some(high);
                let below = high
                    .checked_sub(net.close)
                    .ok_or(ChartError::ValueTooLarge { value: high })?;
                // The sample's own figure leaves out what was made before the recording began,
                // which the values do not, so the end can be no further down than it.
                held = Some(below.min(net.drawdown));
                if millis(sample.time) > self.start {
                    worst = Some(worst.map_or(net.drawdown, |worst| worst.max(net.drawdown)));
                }
            }
            slots.push(held.map(|end| Drawdown {
                end,
                // With nothing sampled in the slot, it stayed where it was.
                worst: worst.unwrap_or(end),
            }));
        }
        Ok(slots)
    }
}

/// How far a PnL was below its highest value so far. Never negative.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Drawdown {
    /// At the end of the slot.
    pub(crate) end: Decimal,
    /// The furthest at any instant recorded in the slot.
    pub(crate) worst: Decimal,
}
