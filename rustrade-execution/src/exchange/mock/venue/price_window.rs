//! The lowest and highest price of one instrument over a trailing window of the venue's clock:
//! what [`SpotMarginConfig::with_borrow_price_window`] values an asset at when the venue lends.
//!
//! [`SpotMarginConfig::with_borrow_price_window`]: crate::margin::SpotMarginConfig::with_borrow_price_window

use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// One instrument's prices over a trailing window, kept so that its lowest and highest from any
/// instant on are each read off the front of a queue.
///
/// Each queue holds only the prices that could still be an extreme of some window: `lows` drops a
/// price once a lower or equal one is recorded after it, since every window that holds the first
/// also holds the later one, and `highs` likewise for higher. So `lows` rises from front to back
/// and `highs` falls, both in the order recorded, and the first entry of either at or after an
/// instant is that queue's extreme from the instant on. Recording is amortised constant time: each
/// price enters and leaves each queue once.
///
/// Instants must be recorded in non-decreasing order, as the venue's clock, which never moves
/// back, records them.
///
/// Memory is the number of prices still a candidate extreme: at most every observation inside
/// the window, in a market that only rises or only falls, and far fewer in one that turns.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub(super) struct PriceWindow {
    /// Strictly rising prices, each with the instant it was recorded.
    lows: VecDeque<(Timestamp, Decimal)>,
    /// Strictly falling prices, each with the instant it was recorded.
    highs: VecDeque<(Timestamp, Decimal)>,
}

impl PriceWindow {
    /// Records that the instrument traded between `low` and `high` at `time`, and forgets what was
    /// recorded before `since`, which no later window reaches back to.
    ///
    /// `time` must be no earlier than any instant recorded before, and `low` no higher than
    /// `high`.
    pub(super) fn record(
        &mut self,
        time: Timestamp,
        low: Decimal,
        high: Decimal,
        since: Timestamp,
    ) {
        debug_assert!(low <= high, "a low of {low} above the high of {high}");
        debug_assert!(
            self.lows.back().is_none_or(|(last, _)| *last <= time),
            "a price recorded at {time}, before one already recorded"
        );

        while self.lows.back().is_some_and(|(_, price)| *price >= low) {
            self.lows.pop_back();
        }
        self.lows.push_back((time, low));
        while self.highs.back().is_some_and(|(_, price)| *price <= high) {
            self.highs.pop_back();
        }
        self.highs.push_back((time, high));

        for queue in [&mut self.lows, &mut self.highs] {
            while queue.front().is_some_and(|(recorded, _)| *recorded < since) {
                queue.pop_front();
            }
        }
    }

    /// This window with every price divided by `ratio`, as a split of `ratio` restates it, or
    /// `None` if a price does not fit a [`Decimal`]. `ratio` is positive, so each queue keeps its
    /// order.
    pub(super) fn rescaled(&self, ratio: Decimal) -> Option<Self> {
        let rescale = |queue: &VecDeque<(Timestamp, Decimal)>| {
            queue
                .iter()
                .map(|(time, price)| price.checked_div(ratio).map(|price| (*time, price)))
                .collect::<Option<VecDeque<_>>>()
        };
        Some(Self {
            lows: rescale(&self.lows)?,
            highs: rescale(&self.highs)?,
        })
    }

    /// Takes back a split of `ratio` that [`rescaled`](Self::rescaled) `before` to what this
    /// window started from, keeping what was recorded since, which no split restated.
    ///
    /// `before` can hold instants the window has forgotten since: the next
    /// [`record`](Self::record) forgets them again, and no reading reaches back to them.
    pub(super) fn undo_split(&mut self, before: Self, ratio: Decimal) {
        let Some(split) = before.rescaled(ratio) else {
            unreachable!("the plan of the split found that every price fits");
        };
        // A price ends both queues when it is recorded, so this is the last instant of either.
        let Some(last) = before.lows.back().map(|(at, _)| *at) else {
            return;
        };
        // Only at that instant can a price be from either side of the split.
        let since = |entry: &(Timestamp, Decimal), split: &VecDeque<(Timestamp, Decimal)>| {
            entry.0 > last || entry.0 == last && !split.contains(entry)
        };
        let mut undone = before;
        for entry in self.lows.iter().filter(|entry| since(entry, &split.lows)) {
            while undone.lows.back().is_some_and(|(_, low)| *low >= entry.1) {
                undone.lows.pop_back();
            }
            undone.lows.push_back(*entry);
        }
        for entry in self.highs.iter().filter(|entry| since(entry, &split.highs)) {
            let highs = &mut undone.highs;
            while highs.back().is_some_and(|(_, high)| *high <= entry.1) {
                highs.pop_back();
            }
            highs.push_back(*entry);
        }
        *self = undone;
    }

    /// The lowest price recorded at or after `since`, or `None` if none was.
    pub(super) fn low(&self, since: Timestamp) -> Option<Decimal> {
        first_since(&self.lows, since)
    }

    /// The highest price recorded at or after `since`, or `None` if none was.
    pub(super) fn high(&self, since: Timestamp) -> Option<Decimal> {
        first_since(&self.highs, since)
    }
}

/// The price of the first entry of `queue` recorded at or after `since`.
///
/// A binary search rather than a pop, since a valuation reads the venue without changing it. The
/// entries it passes over have fallen out of the window since the instrument's last
/// [`record`](PriceWindow::record), which may be long ago for an instrument no longer observed.
fn first_since(queue: &VecDeque<(Timestamp, Decimal)>, since: Timestamp) -> Option<Decimal> {
    // Recorded in time order, so the entries before `since` are a prefix.
    let first = queue.partition_point(|(recorded, _)| *recorded < since);
    queue.get(first).map(|(_, price)| *price)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::SignedDuration;
    use std::str::FromStr;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::UNIX_EPOCH + SignedDuration::from_secs(seconds)
    }

    fn d(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    /// On the split's scale, 9 is below the 50 recorded since and hides nothing, but the high of 11
    /// is dropped for 50. Undone, 110 is the high again.
    #[test]
    fn an_undone_split_gives_back_a_price_a_later_one_replaced() {
        let mut before = PriceWindow::default();
        before.record(at(10), d("90"), d("110"), at(0));
        let mut window = before.rescaled(d("10")).unwrap();
        window.record(at(20), d("50"), d("50"), at(0));
        assert_eq!(window.high(at(0)), Some(d("50")));

        window.undo_split(before.clone(), d("10"));

        assert_eq!(window.high(at(0)), Some(d("110")));
        assert_eq!(window.high(at(11)), Some(d("50")));
        assert_eq!(window.low(at(0)), Some(d("50")));
        assert_eq!(window.lows.len(), 1, "90 is no low once 50 follows it");

        let mut nothing_since = before.rescaled(d("10")).unwrap();
        nothing_since.undo_split(before.clone(), d("10"));
        assert_eq!(nothing_since, before);

        // At the split's own instant, what was recorded after it is told from what it restated.
        let mut same_instant = before.rescaled(d("10")).unwrap();
        same_instant.record(at(10), d("95"), d("105"), at(0));
        same_instant.undo_split(before.clone(), d("10"));
        assert_eq!(same_instant.low(at(0)), Some(d("90")));
        assert_eq!(same_instant.high(at(0)), Some(d("110")));
        assert_eq!(same_instant.lows, [(at(10), d("90")), (at(10), d("95"))]);
        assert_eq!(same_instant.highs, [(at(10), d("110")), (at(10), d("105"))]);

        let mut from_nothing = PriceWindow::default();
        from_nothing.record(at(20), d("95"), d("105"), at(0));
        let recorded = from_nothing.clone();
        from_nothing.undo_split(PriceWindow::default(), d("10"));
        assert_eq!(from_nothing, recorded);

        // The other way about: a higher price since ends the old high.
        let mut higher = before.rescaled(d("10")).unwrap();
        higher.record(at(20), d("120"), d("120"), at(0));
        higher.undo_split(before, d("10"));
        assert_eq!(higher.low(at(0)), Some(d("90")));
        assert_eq!(higher.low(at(11)), Some(d("120")));
        assert_eq!(higher.high(at(0)), Some(d("120")));
        assert_eq!(higher.highs.len(), 1);
    }

    #[test]
    fn a_rescaled_window_divides_every_price_and_keeps_its_instants() {
        let mut window = PriceWindow::default();
        window.record(at(10), d("90"), d("110"), at(0));
        window.record(at(20), d("95"), d("105"), at(0));

        let rescaled = window.rescaled(d("2")).unwrap();

        assert_eq!(rescaled.low(at(0)), Some(d("45")));
        assert_eq!(rescaled.high(at(0)), Some(d("55")));
        assert_eq!(rescaled.low(at(11)), Some(d("47.5")));
        assert_eq!(rescaled.high(at(11)), Some(d("52.5")));
        assert_eq!(rescaled.low(at(21)), None);
        // 110 divided by 1e-28 does not fit a `Decimal`.
        assert_eq!(window.rescaled(d("0.0000000000000000000000000001")), None);
    }

    #[test]
    fn an_empty_window_has_no_extremes() {
        let window = PriceWindow::default();
        assert_eq!(window.low(at(0)), None);
        assert_eq!(window.high(at(0)), None);
    }

    #[test]
    fn a_price_counts_from_the_instant_it_was_recorded_inclusive() {
        let mut window = PriceWindow::default();
        window.record(at(10), d("99"), d("101"), at(0));

        assert_eq!(window.low(at(10)), Some(d("99")));
        assert_eq!(window.high(at(10)), Some(d("101")));
        assert_eq!(window.low(at(11)), None);
        assert_eq!(window.high(at(11)), None);
    }

    #[test]
    fn matches_a_brute_force_minimum_and_maximum_over_every_window() {
        // A sequence with rises, falls, repeats and several prices at one instant.
        let prices = [
            (0, "5"),
            (1, "3"),
            (1, "7"),
            (2, "7"),
            (3, "2"),
            (5, "9"),
            (5, "9"),
            (6, "4"),
            (8, "4"),
            (9, "1"),
            (9, "8"),
            (12, "6"),
            (13, "10"),
            (13, "0.5"),
            (20, "3"),
        ];
        for span in [0, 1, 2, 3, 5, 8, 100] {
            let mut window = PriceWindow::default();
            for (index, (time, price)) in prices.iter().enumerate() {
                let now = at(*time);
                let since = now - SignedDuration::from_secs(span);
                window.record(now, d(price), d(price), since);

                let inside = prices[..=index]
                    .iter()
                    .filter(|(recorded, _)| at(*recorded) >= since)
                    .map(|(_, price)| d(price));
                assert_eq!(
                    window.low(since),
                    inside.clone().min(),
                    "span {span}, at {time}"
                );
                assert_eq!(window.high(since), inside.max(), "span {span}, at {time}");
            }
        }
    }

    #[test]
    fn a_reading_after_the_last_record_skips_what_has_since_fallen_out() {
        let mut window = PriceWindow::default();
        window.record(at(0), d("1"), d("9"), at(0));
        window.record(at(5), d("4"), d("6"), at(0));

        assert_eq!(window.low(at(3)), Some(d("4")));
        assert_eq!(window.high(at(3)), Some(d("6")));
    }

    #[test]
    fn recording_forgets_what_fell_out_of_the_window() {
        let mut window = PriceWindow::default();
        window.record(at(0), d("1"), d("9"), at(0));
        window.record(at(1), d("2"), d("8"), at(0));
        window.record(at(10), d("5"), d("5"), at(5));

        assert_eq!(window.lows.len(), 1);
        assert_eq!(window.highs.len(), 1);
        assert_eq!(window.low(at(0)), Some(d("5")));
    }

    #[test]
    fn a_low_and_high_recorded_together_are_kept_apart() {
        // A bar's range: the low and the high of one instant.
        let mut window = PriceWindow::default();
        window.record(at(0), d("90"), d("110"), at(0));
        window.record(at(1), d("100"), d("100"), at(0));

        assert_eq!(window.low(at(0)), Some(d("90")));
        assert_eq!(window.high(at(0)), Some(d("110")));
        assert_eq!(window.low(at(1)), Some(d("100")));
        assert_eq!(window.high(at(1)), Some(d("100")));
    }
}
