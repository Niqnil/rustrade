//! One instrument's reference price, as a venue with a
//! [`ReferenceBand`](crate::rules::ReferenceBand) works it out: from the trades it has seen, or
//! from the reference the feed reports.

use crate::{market::VenueReferencePrice, rules::ReferenceSource};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use std::collections::VecDeque;

/// What one instrument's reference price is worked out from: its recent trade prices and the
/// reference the feed last reported.
///
/// Trades are recorded in non-decreasing time order, as the venue's clock, which never moves
/// back, records them. Memory is the trades inside the window, and none once the feed has
/// reported a reference, which wins from then on.
///
/// The prices' running sum is kept as they are recorded and forgotten, so the mean at a time no
/// earlier than the last trade costs only the trades the window has passed since that trade.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ReferenceInputs {
    /// Each trade's time and price, oldest first, none older than the window when last recorded.
    trades: VecDeque<(Timestamp, Decimal)>,
    /// The sum of the prices in `trades`, or `None` while it holds none, and once it went beyond
    /// a [`Decimal`]'s range until `trades` empties: [`reference`](Self::reference) then adds
    /// them up itself.
    sum: Option<Decimal>,
    /// The reference the feed last reported, or `None` if it never has.
    reported: Option<VenueReferencePrice>,
}

impl ReferenceInputs {
    /// Records a trade at `price` at `time`, and forgets the trades no window of `window` up to
    /// `time` or later reaches back to. Records nothing once the feed has reported a reference.
    pub(super) fn record_trade(&mut self, time: Timestamp, price: Decimal, window: SignedDuration) {
        if self.reported.is_some() {
            return;
        }
        debug_assert!(
            self.trades.back().is_none_or(|(last, _)| *last <= time),
            "a trade recorded at {time}, before one already recorded"
        );
        let since = time.checked_sub(window).unwrap_or(Timestamp::MIN);
        while let Some((_, price)) = self.trades.front().copied().filter(|(at, _)| *at <= since) {
            self.trades.pop_front();
            self.sum = self.sum.and_then(|sum| sum.checked_sub(price));
        }
        if self.trades.is_empty() {
            self.sum = Some(Decimal::ZERO);
        }
        self.trades.push_back((time, price));
        self.sum = self.sum.and_then(|sum| sum.checked_add(price));
    }

    /// Records the feed's report of the reference, and forgets the trades, which it replaces for
    /// good. A price that is not positive bounds nothing, so it is taken as no reference.
    pub(super) fn report(&mut self, reference: VenueReferencePrice) {
        self.reported = Some(match reference {
            VenueReferencePrice::Price(price) if price <= Decimal::ZERO => {
                VenueReferencePrice::Unavailable
            }
            reference => reference,
        });
        self.trades = VecDeque::new();
        self.sum = None;
    }

    /// The reference at `now` from `source`, or `None` when there is none: the feed's last report
    /// if it has made one, else the plain mean of the trade prices in `(now - window, now]` for
    /// a [`ReferenceSource::TradeMean`].
    pub(super) fn reference(&self, source: ReferenceSource, now: Timestamp) -> Option<Decimal> {
        if let Some(reported) = self.reported {
            return reported.price();
        }
        let ReferenceSource::TradeMean { window } = source else {
            return None;
        };
        let since = SignedDuration::try_from(window)
            .ok()
            .and_then(|window| now.checked_sub(window).ok())
            .unwrap_or(Timestamp::MIN);
        let (sum, count) = match self.sum {
            // Every trade is at or before `now`, so the window drops only the oldest ones.
            Some(sum) if self.trades.back().is_none_or(|(last, _)| *last <= now) => self
                .trades
                .iter()
                .take_while(|(at, _)| *at <= since)
                .try_fold((sum, self.trades.len()), |(sum, count), (_, price)| {
                    Some((sum.checked_sub(*price)?, count - 1))
                })?,
            _ => self
                .trades
                .iter()
                .filter(|(at, _)| *at > since && *at <= now)
                .try_fold((Decimal::ZERO, 0_usize), |(sum, count), (_, price)| {
                    Some((sum.checked_add(*price)?, count + 1))
                })?,
        };
        (count > 0)
            .then(|| sum.checked_div(Decimal::from(count)))
            .flatten()
    }

    /// These inputs with every price divided by `ratio`, as a split of `ratio` restates them, or
    /// `None` if a price does not fit a [`Decimal`].
    pub(super) fn rescaled(&self, ratio: Decimal) -> Option<Self> {
        let trades: VecDeque<_> = self
            .trades
            .iter()
            .map(|(at, price)| price.checked_div(ratio).map(|price| (*at, price)))
            .collect::<Option<_>>()?;
        let sum = trades
            .iter()
            .try_fold(Decimal::ZERO, |sum, (_, price)| sum.checked_add(*price));
        let reported = match self.reported {
            Some(VenueReferencePrice::Price(price)) => {
                Some(VenueReferencePrice::Price(price.checked_div(ratio)?))
            }
            other => other,
        };
        Some(Self {
            trades,
            sum,
            reported,
        })
    }

    /// The reference the feed last reported.
    pub(super) fn reported(&self) -> Option<VenueReferencePrice> {
        self.reported
    }

    /// Takes back a split that [`rescaled`](Self::rescaled) `before`, leaving `reported` as the
    /// feed's reference, and keeps what was recorded since, which no split restated.
    pub(super) fn undo_split(&mut self, before: Self, reported: Option<VenueReferencePrice>) {
        if self.reported == reported {
            self.reported = before.reported;
        }
        // A feed that reports a reference keeps no trades.
        let Some((oldest, _)) = self.trades.front().copied() else {
            return;
        };
        // The window forgets every trade of an instant together, so it still holds the trades from
        // before the split of the oldest instant it holds and later, ahead of those since.
        let forgotten = before.trades.partition_point(|(at, _)| *at < oldest);
        let kept = before.trades.range(forgotten..);
        let since = self.trades.range(kept.len()..);
        self.trades = kept.chain(since).copied().collect();
        self.sum = self
            .trades
            .iter()
            .try_fold(Decimal::ZERO, |sum, (_, price)| sum.checked_add(*price));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use std::time::Duration;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::from_second(1_700_000_000 + seconds).unwrap()
    }

    const WINDOW: Duration = Duration::from_secs(300);

    fn mean() -> ReferenceSource {
        ReferenceSource::TradeMean { window: WINDOW }
    }

    fn recorded(trades: &[(i64, Decimal)]) -> ReferenceInputs {
        let mut inputs = ReferenceInputs::default();
        for (seconds, price) in trades {
            inputs.record_trade(at(*seconds), *price, SignedDuration::from_secs(300));
        }
        inputs
    }

    #[test]
    fn the_mean_counts_each_trade_once_whatever_its_size() {
        let inputs = recorded(&[(0, dec!(100)), (10, dec!(101)), (20, dec!(105))]);
        assert_eq!(inputs.reference(mean(), at(20)), Some(dec!(102)));
    }

    #[test]
    fn a_trade_leaves_the_mean_once_the_window_has_passed_it() {
        let inputs = recorded(&[(0, dec!(100)), (100, dec!(110))]);
        // The window `(now - 300 s, now]` still holds the trade at 0 at 299 s, not at 300 s.
        assert_eq!(inputs.reference(mean(), at(299)), Some(dec!(105)));
        assert_eq!(inputs.reference(mean(), at(300)), Some(dec!(110)));
        assert_eq!(inputs.reference(mean(), at(400)), None);
    }

    #[test]
    fn a_trade_after_now_is_not_counted() {
        let inputs = recorded(&[(0, dec!(100)), (10, dec!(200))]);
        assert_eq!(inputs.reference(mean(), at(5)), Some(dec!(100)));
    }

    #[test]
    fn no_trade_in_the_window_is_no_reference() {
        assert_eq!(ReferenceInputs::default().reference(mean(), at(0)), None);
    }

    #[test]
    fn recording_forgets_trades_older_than_the_window() {
        let inputs = recorded(&[(0, dec!(100)), (300, dec!(110))]);
        assert_eq!(inputs.trades.len(), 1);
    }

    #[test]
    fn a_reported_reference_wins_over_the_mean_until_the_next_report() {
        let mut inputs = recorded(&[(0, dec!(100))]);
        inputs.report(VenueReferencePrice::Price(dec!(90)));
        assert_eq!(inputs.reference(mean(), at(1)), Some(dec!(90)));
        inputs.report(VenueReferencePrice::Unavailable);
        assert_eq!(inputs.reference(mean(), at(1)), None);
    }

    #[test]
    fn a_reported_only_source_ignores_the_trades() {
        let inputs = recorded(&[(0, dec!(100))]);
        assert_eq!(inputs.reference(ReferenceSource::Reported, at(1)), None);
    }

    #[test]
    fn a_split_divides_every_price() {
        let inputs = recorded(&[(0, dec!(100)), (1, dec!(102))]);
        let rescaled = inputs.rescaled(dec!(2)).unwrap();
        assert_eq!(rescaled.reference(mean(), at(1)), Some(dec!(50.5)));
        assert_eq!(
            rescaled
                .trades
                .iter()
                .map(|(_, price)| *price)
                .collect::<Vec<_>>(),
            [dec!(50), dec!(51)]
        );

        let mut reported = ReferenceInputs::default();
        reported.report(VenueReferencePrice::Price(dec!(98)));
        assert_eq!(
            reported.rescaled(dec!(2)).unwrap().reference(mean(), at(1)),
            Some(dec!(49))
        );
    }

    /// A rescaled window keeps its running sum, so later trades and the window's passing still
    /// move the mean as they would have.
    #[test]
    fn a_rescaled_window_keeps_counting() {
        let mut inputs = recorded(&[(0, dec!(100)), (10, dec!(102))])
            .rescaled(dec!(2))
            .unwrap();
        inputs.record_trade(at(20), dec!(54), SignedDuration::from_secs(300));
        assert_eq!(
            inputs.reference(mean(), at(20)),
            Some(dec!(51.666666666666666666666666667))
        );
        assert_eq!(inputs.reference(mean(), at(305)), Some(dec!(52.5)));
    }

    /// The trades from before the split count at their own prices again, but for one the window has
    /// forgotten since, and so does the one since.
    #[test]
    fn an_undone_split_gives_back_the_prices_before_it_and_keeps_those_since() {
        let window = SignedDuration::from_secs(300);
        let before = recorded(&[(0, dec!(100)), (10, dec!(110))]);
        let after = before.rescaled(dec!(10)).unwrap();
        let mut inputs = after.clone();
        inputs.record_trade(at(305), dec!(120), window);

        inputs.undo_split(before.clone(), after.reported);

        assert_eq!(inputs.trades, [(at(10), dec!(110)), (at(305), dec!(120))]);
        assert_eq!(inputs.sum, Some(dec!(230)));

        let mut nothing_since = after.clone();
        nothing_since.undo_split(before.clone(), after.reported);
        assert_eq!(nothing_since, before);

        // Told from the split's own trades by when it was recorded, not by its time and price.
        let mut alike = after.clone();
        alike.record_trade(at(10), dec!(11), window);
        alike.undo_split(before.clone(), after.reported);
        assert_eq!(
            alike.trades,
            [(at(0), dec!(100)), (at(10), dec!(110)), (at(10), dec!(11))]
        );

        let mut all_forgotten = after.clone();
        all_forgotten.record_trade(at(400), dec!(120), window);
        all_forgotten.undo_split(before, after.reported);
        assert_eq!(all_forgotten.trades, [(at(400), dec!(120))]);
    }

    #[test]
    fn an_undone_split_gives_back_a_reported_reference_unless_reported_since() {
        let price = |price| Some(VenueReferencePrice::Price(price));
        let mut before = ReferenceInputs::default();
        before.report(VenueReferencePrice::Price(dec!(100)));
        let after = before.rescaled(dec!(10)).unwrap();
        assert_eq!(after.reported, price(dec!(10)));

        let mut unreported = after.clone();
        unreported.undo_split(before.clone(), after.reported);
        assert_eq!(unreported.reported, before.reported);

        let mut reported = after.clone();
        reported.report(VenueReferencePrice::Price(dec!(101)));
        reported.undo_split(before, after.reported);
        assert_eq!(reported.reported, price(dec!(101)));
    }

    /// Once the feed reports a reference, the trades are forgotten and later ones not kept.
    #[test]
    fn a_report_replaces_the_trades_for_good() {
        let mut inputs = recorded(&[(0, dec!(100))]);
        inputs.report(VenueReferencePrice::Unavailable);
        inputs.record_trade(at(1), dec!(101), SignedDuration::from_secs(300));

        assert!(inputs.trades.is_empty());
        assert_eq!(inputs.reference(mean(), at(1)), None);
    }

    #[test]
    fn a_reported_price_that_is_not_positive_is_no_reference() {
        for price in [dec!(0), dec!(-1)] {
            let mut inputs = ReferenceInputs::default();
            inputs.report(VenueReferencePrice::Price(price));
            assert_eq!(inputs.reported, Some(VenueReferencePrice::Unavailable));
            assert_eq!(inputs.reference(mean(), at(0)), None);
        }
    }

    /// A sum beyond a `Decimal`'s range leaves the mean to be added up afresh, which then fails
    /// too: no reference rather than a wrong one.
    #[test]
    fn a_sum_beyond_range_gives_no_reference_until_the_window_empties() {
        let mut inputs = recorded(&[(0, Decimal::MAX), (1, Decimal::MAX)]);
        assert_eq!(inputs.sum, None);
        assert_eq!(inputs.reference(mean(), at(1)), None);
        // Added up afresh over `(0, 300]`, the window's open end leaves the first trade out.
        assert_eq!(inputs.reference(mean(), at(300)), Some(Decimal::MAX));

        inputs.record_trade(at(400), dec!(100), SignedDuration::from_secs(300));
        assert_eq!(inputs.sum, Some(dec!(100)));
        assert_eq!(inputs.reference(mean(), at(400)), Some(dec!(100)));
    }
}
