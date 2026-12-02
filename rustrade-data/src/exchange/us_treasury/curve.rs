//! [`ParYieldCurve`]: one business day's par yields.

use super::Tenor;
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// One business day's par yield curve: the yield at each tenor Treasury gave that day.
///
/// Yields are **percent** as Treasury publishes them (`4.25` is 4.25%), on a **bond-equivalent**
/// basis, to two decimals. Turning them into the rate a pricing model takes (another compounding
/// basis, or a tenor between two of these) is the caller's.
///
/// A tenor is absent when Treasury gave no yield for it that day, because it did not publish that
/// tenor yet (see the [module documentation](super#tenors-over-time)) or left the day's cell
/// empty. An absent tenor is never zero.
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`ParYieldCurve::new`]. The yields are private, kept sorted by tenor with no tenor twice; read
/// them with [`get`](Self::get) and [`iter`](Self::iter).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "CurveFields")]
#[non_exhaustive]
pub struct ParYieldCurve {
    /// The business day the yields are for.
    pub date: Date,
    yields: Vec<(Tenor, Decimal)>,
    /// The earliest instant this curve is known to have been public: the end of its date in New
    /// York (00:00 New York the next day), or [`observed_at`](Self::observed_at) if earlier. See
    /// ["Point in time"](super#point-in-time).
    pub known_at: Timestamp,
    /// When the client read the file this curve came from. Curves from different files of one
    /// call differ by the time between those reads.
    pub observed_at: Timestamp,
}

/// A tenor given twice to [`ParYieldCurve::new`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the yield at {tenor} is given twice")]
#[non_exhaustive]
pub struct DuplicateTenor {
    /// The tenor given twice.
    pub tenor: Tenor,
}

impl ParYieldCurve {
    /// The curve for `date` with `yields` (tenor, percent), in any order, known at `known_at` and
    /// read at `observed_at`.
    ///
    /// The times are not checked against each other: a curve built here should have `known_at`
    /// no later than `observed_at`, as the client's curves do, and that is the caller's to keep.
    ///
    /// # Errors
    /// [`DuplicateTenor`] if a tenor is given twice.
    ///
    /// ```
    /// use rust_decimal_macros::dec;
    /// use rustrade_data::exchange::us_treasury::{ParYieldCurve, Tenor};
    ///
    /// let read = "2026-12-01T21:00:00Z".parse::<jiff::Timestamp>().unwrap();
    /// let curve = ParYieldCurve::new(
    ///     jiff::civil::date(2026, 12, 1),
    ///     [(Tenor::YEAR_10, dec!(5.06)), (Tenor::MONTH_1, dec!(4.30))],
    ///     read,
    ///     read,
    /// )
    /// .unwrap();
    /// assert_eq!(curve.get(Tenor::MONTH_1), Some(dec!(4.30)));
    /// assert_eq!(curve.get(Tenor::MONTH_2), None);
    /// assert_eq!(curve.iter().next(), Some((Tenor::MONTH_1, dec!(4.30))));
    /// ```
    pub fn new(
        date: Date,
        yields: impl IntoIterator<Item = (Tenor, Decimal)>,
        known_at: Timestamp,
        observed_at: Timestamp,
    ) -> Result<Self, DuplicateTenor> {
        let mut yields: Vec<_> = yields.into_iter().collect();
        yields.sort_unstable_by_key(|(tenor, _)| *tenor);
        if let Some(pair) = yields.windows(2).find(|pair| pair[0].0 == pair[1].0) {
            return Err(DuplicateTenor { tenor: pair[0].0 });
        }
        Ok(Self {
            date,
            yields,
            known_at,
            observed_at,
        })
    }

    /// The yield at `tenor`, in percent, or `None` if Treasury gave none that day.
    pub fn get(&self, tenor: Tenor) -> Option<Decimal> {
        self.yields
            .binary_search_by_key(&tenor, |(tenor, _)| *tenor)
            .ok()
            .map(|index| self.yields[index].1)
    }

    /// Each tenor Treasury gave that day with its yield in percent, shortest tenor first.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (Tenor, Decimal)> + '_ {
        self.yields.iter().copied()
    }

    /// How many tenors have a yield.
    pub fn len(&self) -> usize {
        self.yields.len()
    }

    /// Whether no tenor has a yield.
    pub fn is_empty(&self) -> bool {
        self.yields.is_empty()
    }
}

/// [`ParYieldCurve`]'s fields as deserialised, before [`ParYieldCurve::new`] checks them.
#[derive(Deserialize)]
struct CurveFields {
    date: Date,
    yields: Vec<(Tenor, Decimal)>,
    known_at: Timestamp,
    observed_at: Timestamp,
}

impl TryFrom<CurveFields> for ParYieldCurve {
    type Error = DuplicateTenor;

    fn try_from(fields: CurveFields) -> Result<Self, Self::Error> {
        Self::new(
            fields.date,
            fields.yields,
            fields.known_at,
            fields.observed_at,
        )
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn at() -> Timestamp {
        "2026-12-01T21:00:00Z".parse().unwrap()
    }

    fn curve(yields: &[(Tenor, Decimal)]) -> Result<ParYieldCurve, DuplicateTenor> {
        ParYieldCurve::new(
            jiff::civil::date(2026, 12, 1),
            yields.iter().copied(),
            at(),
            at(),
        )
    }

    #[test]
    fn yields_are_kept_sorted_by_tenor_and_read_by_tenor() {
        let curve = curve(&[
            (Tenor::YEAR_30, dec!(5.41)),
            (Tenor::MONTH_1, dec!(4.30)),
            (Tenor::MONTH_1_5, dec!(4.32)),
        ])
        .unwrap();
        assert_eq!(
            curve.iter().map(|(tenor, _)| tenor).collect::<Vec<_>>(),
            [Tenor::MONTH_1, Tenor::MONTH_1_5, Tenor::YEAR_30]
        );
        assert_eq!(curve.get(Tenor::MONTH_1_5), Some(dec!(4.32)));
        assert_eq!(curve.get(Tenor::YEAR_30), Some(dec!(5.41)));
        assert_eq!(curve.get(Tenor::YEAR_10), None);
        assert_eq!((curve.len(), curve.is_empty()), (3, false));
        assert_eq!(curve.iter().len(), 3);
    }

    #[test]
    fn a_tenor_given_twice_is_refused() {
        let error = curve(&[
            (Tenor::YEAR_1, dec!(4.69)),
            (Tenor::MONTH_1, dec!(4.30)),
            (Tenor::YEAR_1, dec!(4.70)),
        ])
        .unwrap_err();
        assert_eq!(error.tenor, Tenor::YEAR_1);
    }

    #[test]
    fn an_empty_curve_is_a_curve_with_no_yields() {
        let curve = curve(&[]).unwrap();
        assert!(curve.is_empty());
        assert_eq!(curve.get(Tenor::MONTH_1), None);
    }

    #[test]
    fn serde_round_trips_and_refuses_a_tenor_twice() {
        let curve = curve(&[(Tenor::MONTH_1, dec!(4.30)), (Tenor::YEAR_1, dec!(4.69))]).unwrap();
        let json = serde_json::to_string(&curve).unwrap();
        assert!(json.contains("\"1 Mo\""), "{json}");
        assert_eq!(serde_json::from_str::<ParYieldCurve>(&json).unwrap(), curve);
        let twice = json.replace("\"1 Yr\"", "\"1 Mo\"");
        assert!(serde_json::from_str::<ParYieldCurve>(&twice).is_err());
    }
}
