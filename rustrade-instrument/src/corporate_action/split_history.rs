use super::{CorporateAction, CorporateActionKind, SplitRatio, split_effective_instant};
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use thiserror::Error;

/// One instrument's stock splits, in time order, to convert prices and volumes between the basis
/// they traded on and a split-adjusted basis.
///
/// Price history is often served split-adjusted: every bar is restated on the share basis in force
/// when the history was adjusted, so that a split does not show up as a price jump. Pairing such a
/// history with as-traded data (old option strikes, fills, limit prices) needs the as-traded value
/// back. A bar at `at`, adjusted as of `as_of`, was restated by every split whose effective instant
/// lies after the bar and on or before `as_of`:
///
/// ```text
/// factor   = product of the ratios of the splits with  at < effective <= as_of
/// as-traded price  = adjusted price  × factor        adjusted price  = as-traded price  / factor
/// as-traded volume = adjusted volume / factor        adjusted volume = as-traded volume × factor
/// ```
///
/// A ratio is shares after over shares before ([`CorporateActionKind::StockSplit`]): a 2-for-1
/// split is `2` and halves the price, a 1-for-10 reverse split is `0.1`.
///
/// # The bar's instant
///
/// Pass an instant inside the bar, such as its open, as `at`. A bar on a split's effective date is
/// already on the new basis, because `at < effective` is false for it. A bar stamped with its end
/// instant, where that end is the next date's midnight, would be counted on the wrong side of a
/// split that takes effect at that midnight.
///
/// # Exactness
///
/// The factor is the product of the exact ratios, computed when asked and never stored rounded.
/// A ratio that [`Decimal`] cannot hold exactly, such as 1-for-3, is rounded at 28 significant
/// digits, so un-adjusting `31.50` across a 1-for-3 reverse split gives `10.4999…9`, not `10.5`. A
/// provider may also have rounded the adjusted values it served. The results are therefore not
/// rounded here and need not sit on the instrument's tick grid: round prices to the tick, and
/// volumes as the provider counts them, yourself.
///
/// ```
/// use jiff::civil::date;
/// use rust_decimal::Decimal;
/// use rustrade_instrument::corporate_action::{
///     CorporateAction, CorporateActionKind, SplitHistory,
/// };
///
/// // A 4-for-1 split effective 2020-08-31.
/// let split = CorporateActionKind::stock_split(Decimal::from(4), Decimal::ONE).unwrap();
/// let actions = [CorporateAction::new("AAPL", split, Some(date(2020, 8, 31)))];
/// let history = SplitHistory::from_actions(&actions)?;
///
/// // A bar from 2020-08-28, in a history adjusted in 2026, traded four times higher.
/// let bar = "2020-08-28T13:30:00Z".parse()?;
/// let adjusted_as_of = "2026-01-02T00:00:00Z".parse()?;
/// let adjusted = Decimal::new(12_475, 2); // 124.75
/// assert_eq!(
///     history.unadjust_price(adjusted, bar, adjusted_as_of),
///     Some(Decimal::new(49_900, 2)), // 499.00
/// );
/// // A bar on the effective date is already on the new basis.
/// let bar = "2020-08-31T13:30:00Z".parse()?;
/// assert_eq!(history.factor(bar, adjusted_as_of), Some(Decimal::ONE));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SplitHistory {
    /// Sorted by effective instant, strictly increasing.
    splits: Vec<(Timestamp, SplitRatio)>,
}

impl SplitHistory {
    /// The schedule of splits taking effect at the given instants, in any order.
    ///
    /// Use this where a split's effective date does not resolve to midnight UTC, as
    /// [`from_actions`](Self::from_actions) assumes: give the instant between the last session
    /// on the old basis and the first on the new one.
    ///
    /// # Errors
    /// [`SplitHistoryError::Duplicate`] if two splits take effect at the same instant: more
    /// likely one split listed twice than two splits at once, and applying both would restate
    /// prices twice over.
    pub fn new(
        splits: impl IntoIterator<Item = (Timestamp, SplitRatio)>,
    ) -> Result<Self, SplitHistoryError> {
        let mut splits: Vec<_> = splits.into_iter().collect();
        splits.sort_unstable_by_key(|&(effective, _)| effective);
        if let Some(pair) = splits.windows(2).find(|pair| pair[0].0 == pair[1].0) {
            return Err(SplitHistoryError::Duplicate {
                effective: pair[0].0,
            });
        }
        Ok(Self { splits })
    }

    /// The schedule of the stock splits in `actions`, all for one instrument, each taking effect
    /// at midnight UTC on its effective date ([`split_effective_instant`], right for US
    /// sessions). A kind added later that does not move the share basis is to be skipped, and the
    /// match on the kind has no catch-all arm, so adding one forces that choice here. Every action,
    /// skipped or not, must be for the same instrument.
    ///
    /// # Errors
    /// - [`SplitHistoryError::MixedInstruments`] if an action is for another instrument than
    ///   the first.
    /// - [`SplitHistoryError::UndoneSplit`] if an action undoes a split.
    /// - [`SplitHistoryError::MissingEffectiveDate`] if a split has no effective date.
    /// - [`SplitHistoryError::EffectiveDateOutOfRange`] if a split's effective date has no
    ///   midnight in [`Timestamp`]'s range.
    /// - [`SplitHistoryError::Duplicate`] if two splits share an effective date.
    pub fn from_actions<K: PartialEq>(
        actions: &[CorporateAction<K>],
    ) -> Result<Self, SplitHistoryError> {
        let mut splits = Vec::with_capacity(actions.len());
        for (index, action) in actions.iter().enumerate() {
            if action.instrument != actions[0].instrument {
                return Err(SplitHistoryError::MixedInstruments { index });
            }
            // No `_` arm: a new kind must decide here whether it moves the share basis.
            let ratio = match action.kind {
                CorporateActionKind::StockSplit { ratio } => ratio,
                CorporateActionKind::UndoStockSplit { .. } => {
                    return Err(SplitHistoryError::UndoneSplit { index });
                }
            };
            let date = action
                .effective_date
                .ok_or(SplitHistoryError::MissingEffectiveDate { index })?;
            let effective = split_effective_instant(date)
                .ok_or(SplitHistoryError::EffectiveDateOutOfRange { date })?;
            splits.push((effective, ratio));
        }
        Self::new(splits)
    }

    /// The splits, by effective instant, earliest first.
    #[must_use]
    pub fn splits(&self) -> &[(Timestamp, SplitRatio)] {
        &self.splits
    }

    /// The product of the ratios of the splits with `at < effective <= as_of`: what an
    /// as-traded price at `at` was divided by to restate it as of `as_of`.
    ///
    /// `1` when no split falls in between, including whenever `as_of <= at`. `None` if the
    /// running product, taken in time order, overflows [`Decimal`], or if it shrinks to zero,
    /// which only an implausible run of reverse splits can do.
    #[must_use]
    pub fn factor(&self, at: Timestamp, as_of: Timestamp) -> Option<Decimal> {
        // Splits are sorted, so those after `at` and up to `as_of` form one run.
        let start = self
            .splits
            .partition_point(|&(effective, _)| effective <= at);
        let end = self
            .splits
            .partition_point(|&(effective, _)| effective <= as_of);
        let factor = self
            .splits
            .get(start..end)
            .unwrap_or_default()
            .iter()
            .try_fold(Decimal::ONE, |factor, (_, ratio)| {
                factor.checked_mul(ratio.get())
            })?;
        (!factor.is_zero()).then_some(factor)
    }

    /// The as-traded price of a bar at `at`, from its price adjusted as of `adjusted_as_of`:
    /// `adjusted × factor`. Unrounded; see [Exactness](Self#exactness). `None` as for
    /// [`factor`](Self::factor), or if the product overflows.
    #[must_use]
    pub fn unadjust_price(
        &self,
        adjusted: Decimal,
        at: Timestamp,
        adjusted_as_of: Timestamp,
    ) -> Option<Decimal> {
        adjusted.checked_mul(self.factor(at, adjusted_as_of)?)
    }

    /// The price of a bar at `at` restated as of `as_of`, from its as-traded price:
    /// `as_traded / factor`. Unrounded; see [Exactness](Self#exactness). `None` as for
    /// [`factor`](Self::factor), or if the quotient overflows.
    #[must_use]
    pub fn adjust_price(
        &self,
        as_traded: Decimal,
        at: Timestamp,
        as_of: Timestamp,
    ) -> Option<Decimal> {
        as_traded.checked_div(self.factor(at, as_of)?)
    }

    /// The as-traded volume of a bar at `at`, from its volume adjusted as of `adjusted_as_of`:
    /// `adjusted / factor`. Unrounded; see [Exactness](Self#exactness). `None` as for
    /// [`factor`](Self::factor), or if the quotient overflows.
    #[must_use]
    pub fn unadjust_volume(
        &self,
        adjusted: Decimal,
        at: Timestamp,
        adjusted_as_of: Timestamp,
    ) -> Option<Decimal> {
        adjusted.checked_div(self.factor(at, adjusted_as_of)?)
    }

    /// The volume of a bar at `at` restated as of `as_of`, from its as-traded volume:
    /// `as_traded × factor`. Unrounded; see [Exactness](Self#exactness). `None` as for
    /// [`factor`](Self::factor), or if the product overflows.
    #[must_use]
    pub fn adjust_volume(
        &self,
        as_traded: Decimal,
        at: Timestamp,
        as_of: Timestamp,
    ) -> Option<Decimal> {
        as_traded.checked_mul(self.factor(at, as_of)?)
    }
}

/// Why a [`SplitHistory`] could not be built.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum SplitHistoryError {
    /// Two splits take effect at the same instant.
    #[error("two splits take effect at {effective}")]
    #[non_exhaustive]
    Duplicate {
        /// The instant both take effect.
        effective: Timestamp,
    },
    /// The action at `index` is for another instrument than the first action.
    #[error("the action at index {index} is for another instrument than the first")]
    #[non_exhaustive]
    MixedInstruments {
        /// Its index in the actions given.
        index: usize,
    },
    /// The action at `index` undoes a split. It names the split by an id, which a
    /// [`CorporateAction`] does not carry, so which of the others to leave out is unknown: leave
    /// out both.
    #[error("the action at index {index} undoes a split, so leave out both")]
    #[non_exhaustive]
    UndoneSplit {
        /// Its index in the actions given.
        index: usize,
    },
    /// The split at `index` has no effective date.
    #[error("the split at index {index} has no effective date")]
    #[non_exhaustive]
    MissingEffectiveDate {
        /// Its index in the actions given.
        index: usize,
    },
    /// A split's effective date has no midnight within [`Timestamp`]'s range.
    #[error("the effective date {date} is outside the range of instants")]
    #[non_exhaustive]
    EffectiveDateOutOfRange {
        /// The effective date.
        date: Date,
    },
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::date;
    use std::str::FromStr;

    fn d(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn ts(value: &str) -> Timestamp {
        value.parse().unwrap()
    }

    fn split(to: i64, from: i64) -> CorporateActionKind {
        CorporateActionKind::stock_split(Decimal::from(to), Decimal::from(from)).unwrap()
    }

    fn ratio(value: &str) -> SplitRatio {
        SplitRatio::new(d(value)).unwrap()
    }

    /// A 2-for-1 on 2020-01-10 and a 1-for-10 reverse split on 2022-06-01.
    fn history() -> SplitHistory {
        SplitHistory::from_actions(&[
            CorporateAction::new("XYZ", split(1, 10), Some(date(2022, 6, 1))),
            CorporateAction::new("XYZ", split(2, 1), Some(date(2020, 1, 10))),
        ])
        .unwrap()
    }

    #[test]
    fn actions_are_sorted_and_resolved_to_midnight_utc() {
        assert_eq!(
            history().splits(),
            [
                (ts("2020-01-10T00:00:00Z"), ratio("2")),
                (ts("2022-06-01T00:00:00Z"), ratio("0.1")),
            ]
        );
    }

    #[test]
    fn factor_counts_splits_after_the_bar_and_up_to_the_as_of_instant() {
        let history = history();
        let as_of = ts("2026-01-02T00:00:00Z");
        // Before both splits: 2 × 0.1.
        assert_eq!(
            history.factor(ts("2020-01-09T15:00:00Z"), as_of),
            Some(d("0.2"))
        );
        // Between them: the reverse split only.
        assert_eq!(
            history.factor(ts("2021-03-01T15:00:00Z"), as_of),
            Some(d("0.1"))
        );
        // After both, and with nothing in between.
        assert_eq!(
            history.factor(ts("2023-01-03T15:00:00Z"), as_of),
            Some(Decimal::ONE)
        );
        // An as-of instant between the splits leaves the later one out.
        let as_of = ts("2021-12-31T00:00:00Z");
        assert_eq!(
            history.factor(ts("2020-01-09T15:00:00Z"), as_of),
            Some(d("2"))
        );
        // An as-of instant at or before the bar has nothing in between.
        let bar = ts("2020-01-09T15:00:00Z");
        assert_eq!(history.factor(bar, bar), Some(Decimal::ONE));
        assert_eq!(
            history.factor(bar, ts("2019-01-01T00:00:00Z")),
            Some(Decimal::ONE)
        );
    }

    #[test]
    fn the_boundaries_are_after_the_bar_and_up_to_and_including_the_as_of_instant() {
        let history = history();
        let effective = ts("2020-01-10T00:00:00Z");
        let late = ts("2021-12-31T00:00:00Z");
        // A bar at the effective instant is on the new basis already.
        assert_eq!(history.factor(effective, late), Some(Decimal::ONE));
        // A bar just before it is not.
        let just_before = effective
            .checked_sub(jiff::SignedDuration::from_nanos(1))
            .unwrap();
        assert_eq!(history.factor(just_before, late), Some(d("2")));
        // A history adjusted at the effective instant includes the split.
        assert_eq!(history.factor(just_before, effective), Some(d("2")));
        // One adjusted just before it does not.
        assert_eq!(history.factor(just_before, just_before), Some(Decimal::ONE));
    }

    #[test]
    fn prices_and_volumes_convert_both_ways() {
        let history = history();
        let bar = ts("2020-01-09T15:00:00Z");
        let as_of = ts("2026-01-02T00:00:00Z");
        // Traded at 10.00 for 1000 shares; restated after a 2-for-1 and a 1-for-10:
        // price 10 / 0.2 = 50, volume 1000 × 0.2 = 200.
        assert_eq!(history.adjust_price(d("10.00"), bar, as_of), Some(d("50")));
        assert_eq!(history.adjust_volume(d("1000"), bar, as_of), Some(d("200")));
        assert_eq!(history.unadjust_price(d("50"), bar, as_of), Some(d("10")));
        assert_eq!(
            history.unadjust_volume(d("200"), bar, as_of),
            Some(d("1000"))
        );
    }

    #[test]
    fn an_inexact_ratio_leaves_the_result_unrounded() {
        let history = SplitHistory::from_actions(&[CorporateAction::new(
            "XYZ",
            split(1, 3),
            Some(date(2024, 5, 1)),
        )])
        .unwrap();
        let bar = ts("2024-04-30T15:00:00Z");
        let as_of = ts("2026-01-02T00:00:00Z");
        let as_traded = history.unadjust_price(d("31.50"), bar, as_of).unwrap();
        assert_ne!(as_traded, d("10.5"));
        assert_eq!(as_traded.round_dp(2), d("10.50"));
    }

    #[test]
    fn new_takes_explicit_instants_in_any_order() {
        let history = SplitHistory::new([
            (ts("2024-03-04T23:00:00Z"), ratio("2")),
            (ts("2023-01-02T23:00:00Z"), ratio("3")),
        ])
        .unwrap();
        assert_eq!(history.splits()[0].0, ts("2023-01-02T23:00:00Z"));
        // A Sydney bar opening 10:00 AEDT on the first effective date is on the new basis.
        let bar = ts("2023-01-02T23:00:00Z");
        assert_eq!(
            history.factor(bar, ts("2026-01-01T00:00:00Z")),
            Some(d("2"))
        );
        assert_eq!(SplitHistory::new([]).unwrap(), SplitHistory::default());
    }

    #[test]
    fn a_split_listed_twice_is_refused() {
        let on = Some(date(2020, 1, 10));
        let result = SplitHistory::from_actions(&[
            CorporateAction::new("XYZ", split(2, 1), on),
            CorporateAction::new("XYZ", split(1, 10), Some(date(2022, 6, 1))),
            CorporateAction::new("XYZ", split(2, 1), on),
        ]);
        assert_eq!(
            result,
            Err(SplitHistoryError::Duplicate {
                effective: ts("2020-01-10T00:00:00Z")
            })
        );
    }

    #[test]
    fn an_undone_split_is_refused() {
        let undo = CorporateActionKind::UndoStockSplit { id: "xyz".into() };
        let result = SplitHistory::from_actions(&[
            CorporateAction::new("XYZ", split(2, 1), Some(date(2020, 1, 10))),
            CorporateAction::new("XYZ", undo, Some(date(2020, 1, 10))),
        ]);
        assert_eq!(result, Err(SplitHistoryError::UndoneSplit { index: 1 }));
    }

    #[test]
    fn actions_for_another_instrument_are_refused() {
        let result = SplitHistory::from_actions(&[
            CorporateAction::new("XYZ", split(2, 1), Some(date(2020, 1, 10))),
            CorporateAction::new("ABC", split(2, 1), Some(date(2021, 1, 11))),
        ]);
        assert_eq!(
            result,
            Err(SplitHistoryError::MixedInstruments { index: 1 })
        );
    }

    #[test]
    fn a_split_without_an_effective_date_is_refused() {
        let result = SplitHistory::from_actions(&[
            CorporateAction::new("XYZ", split(2, 1), Some(date(2020, 1, 10))),
            CorporateAction::new("XYZ", split(2, 1), None),
        ]);
        assert_eq!(
            result,
            Err(SplitHistoryError::MissingEffectiveDate { index: 1 })
        );
    }

    #[test]
    fn an_effective_date_without_an_instant_is_refused() {
        let result = SplitHistory::from_actions(&[CorporateAction::new(
            "XYZ",
            split(2, 1),
            Some(Date::MAX),
        )]);
        assert_eq!(
            result,
            Err(SplitHistoryError::EffectiveDateOutOfRange { date: Date::MAX })
        );
    }

    #[test]
    fn a_factor_that_overflows_or_vanishes_is_none() {
        let huge = ratio("100000000000000000000");
        let at = ts("2020-01-01T00:00:00Z");
        let as_of = ts("2026-01-01T00:00:00Z");
        let history = SplitHistory::new([
            (ts("2021-01-01T00:00:00Z"), huge),
            (ts("2022-01-01T00:00:00Z"), huge),
        ])
        .unwrap();
        assert_eq!(history.factor(at, as_of), None);
        assert_eq!(history.unadjust_price(Decimal::ONE, at, as_of), None);

        let tiny = ratio("0.00000000000001");
        let history = SplitHistory::new([
            (ts("2021-01-01T00:00:00Z"), tiny),
            (ts("2022-01-01T00:00:00Z"), tiny),
            (ts("2023-01-01T00:00:00Z"), tiny),
        ])
        .unwrap();
        assert_eq!(history.factor(at, as_of), None);
        assert_eq!(history.adjust_price(Decimal::ONE, at, as_of), None);

        // A product that fits but a conversion that overflows.
        let history = SplitHistory::new([(ts("2021-01-01T00:00:00Z"), huge)]).unwrap();
        assert_eq!(history.unadjust_price(Decimal::MAX, at, as_of), None);
        assert_eq!(history.adjust_volume(Decimal::MAX, at, as_of), None);

        // A factor that fits but a quotient that overflows.
        let history = SplitHistory::new([(ts("2021-01-01T00:00:00Z"), tiny)]).unwrap();
        assert_eq!(history.adjust_price(Decimal::MAX, at, as_of), None);
        assert_eq!(history.unadjust_volume(Decimal::MAX, at, as_of), None);
    }
}
