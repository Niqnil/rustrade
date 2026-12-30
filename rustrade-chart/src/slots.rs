//! The time axis of one view: the instants its series share, and which of them an event belongs to.

use crate::encode::TooLarge;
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
    /// The candles must be in the order of their close, a millisecond or more apart. The error is
    /// the close of the first that is not after the one before it.
    pub(crate) fn new(
        candles: &[Candle],
        events: impl Iterator<Item = i64>,
    ) -> Result<Self, Timestamp> {
        let closes: Vec<_> = candles.iter().map(|bar| millis(bar.close_time)).collect();
        for (pair, later) in closes.windows(2).zip(candles.iter().skip(1)) {
            if pair[0] >= pair[1] {
                return Err(later.close_time);
            }
        }
        let (Some(first), Some(last)) = (candles.first(), closes.last().copied()) else {
            return Ok(Self::of(events));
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
        Ok(Self {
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
    ) -> Result<Vec<Option<Drawdown>>, TooLarge> {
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
                let below = high.checked_sub(net.close).ok_or(TooLarge(high))?;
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

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use std::time::Duration;

    fn bar(close: i64) -> Candle {
        let price = Decimal::ONE;
        Candle::new(
            Timestamp::from_millisecond(close).unwrap(),
            price,
            price,
            price,
            price,
        )
    }

    fn slots(candles: &[Candle], events: &[i64]) -> (Vec<i64>, i64, usize) {
        let slots = Slots::new(candles, events.iter().copied()).unwrap();
        (slots.times, slots.start, slots.first_candle)
    }

    #[test]
    fn a_time_between_two_milliseconds_is_the_later() {
        let at = |nanos| millis(Timestamp::from_nanosecond(nanos).unwrap());
        assert_eq!([at(1_000_000), at(1_000_001), at(1_999_999)], [1, 2, 2]);
        assert_eq!(
            [at(0), at(-1), at(-1_000_000), at(-1_000_001)],
            [0, 0, -1, -1]
        );
    }

    #[test]
    fn events_the_candles_cover_add_no_slot() {
        // The first covers as long as the second does: (90, 100].
        assert_eq!(
            slots(&[bar(100), bar(110)], &[91, 100, 105, 110]),
            (vec![100, 110], 90, 0)
        );
    }

    #[test]
    fn events_outside_the_candles_have_slots_of_their_own() {
        let events = [111, 90, 50, 120, 50, 111];
        let expected = (vec![50, 90, 100, 110, 111, 120], 49, 2);
        assert_eq!(slots(&[bar(100), bar(110)], &events), expected);
    }

    #[test]
    fn the_first_candle_covers_its_period_when_it_states_one() {
        let lasting = bar(100).with_period(Some(Duration::from_millis(30)));
        assert_eq!(
            slots(&[lasting, bar(110)], &[70, 71]),
            (vec![70, 100, 110], 69, 1)
        );
        // Alone and stating none, it covers only its close.
        assert_eq!(slots(&[bar(100)], &[99, 100]), (vec![99, 100], 98, 1));
        assert_eq!(slots(&[bar(100)], &[]), (vec![100], 99, 0));
    }

    #[test]
    fn without_candles_each_instant_is_a_slot() {
        assert_eq!(slots(&[], &[5, 3, 5]), (vec![3, 5], 2, 0));
        assert_eq!(slots(&[], &[]), (vec![], 0, 0));
    }

    #[test]
    fn candles_must_close_in_order() {
        for (closes, wrong) in [([100, 100, 110], 100), ([100, 110, 90], 90)] {
            let found = Slots::new(&closes.map(bar), std::iter::empty());
            assert_eq!(found, Err(Timestamp::from_millisecond(wrong).unwrap()));
        }
    }

    #[test]
    fn a_slot_covers_the_time_since_the_one_before() {
        let slots = Slots::new(&[bar(100), bar(110)], std::iter::empty()).unwrap();
        let found = [90, 91, 100, 101, 110, 111].map(|time| slots.find(time));
        assert_eq!(found, [None, Some(0), Some(0), Some(1), Some(1), None]);
    }

    #[test]
    fn a_value_holds_until_the_next() {
        let slots = Slots::of([10, 20, 30, 40].into_iter());
        let values = [(21, 'c'), (15, 'a'), (20, 'b'), (99, 'd')];
        let held = slots.held(values.into_iter());
        assert_eq!(held, [None, Some('b'), Some('c'), Some('c')]);
    }
}
