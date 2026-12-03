//! [`Tenor`]: the maturity a par yield is read at.

use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::{fmt, num::NonZeroU32, str::FromStr};

/// The maturity a par yield is read at, as Treasury labels its columns: `"1 Mo"`, `"1.5 Month"`,
/// `"30 Yr"`.
///
/// A tenor is a length, held in tenths of a month with a year counted as 12 months. Two labels
/// for one length are therefore one tenor: `"12 Mo"` is [`Tenor::YEAR_1`], and `"1.5 Mo"` and
/// `"1.5 Month"` are both [`Tenor::MONTH_1_5`]. Tenors order by length. The lengths are nominal:
/// Treasury reads each yield off its par curve at these fixed points, not from a security of
/// exactly that maturity.
///
/// # Parsing
/// [`FromStr`] reads a label: a number, then a unit of months (`Mo`, `Month`, `Months`) or years
/// (`Yr`, `Year`, `Years`), in any case, usually separated by a space. The length must be a whole
/// number of tenths of a month greater than zero, so `"0.25 Mo"` is refused. Weeks and days are
/// refused too: they have no exact length in months.
///
/// # Display and serde
/// Displayed, and serialised, as a label of its own: whole years as `"N Yr"`, anything else as
/// `"N Mo"` or `"N.d Mo"`. That label parses back to the same tenor.
///
/// ```
/// use rustrade_data::exchange::us_treasury::Tenor;
///
/// let tenor: Tenor = "1.5 Month".parse().unwrap();
/// assert_eq!(tenor, Tenor::MONTH_1_5);
/// assert_eq!(tenor.to_string(), "1.5 Mo");
/// assert_eq!("12 Mo".parse::<Tenor>().unwrap(), Tenor::YEAR_1);
/// assert!(Tenor::MONTH_6 < Tenor::YEAR_1);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tenor(NonZeroU32);

/// Tenths of a month in one month and in one year.
const PER_MONTH: u32 = 10;
const PER_YEAR: u32 = 12 * PER_MONTH;

impl Tenor {
    /// One month.
    pub const MONTH_1: Self = Self::tenths(10);
    /// One and a half months (the six-week bill), labelled `"1.5 Month"` by Treasury.
    pub const MONTH_1_5: Self = Self::tenths(15);
    /// Two months.
    pub const MONTH_2: Self = Self::tenths(20);
    /// Three months.
    pub const MONTH_3: Self = Self::tenths(30);
    /// Four months.
    pub const MONTH_4: Self = Self::tenths(40);
    /// Six months.
    pub const MONTH_6: Self = Self::tenths(60);
    /// One year.
    pub const YEAR_1: Self = Self::tenths(PER_YEAR);
    /// Two years.
    pub const YEAR_2: Self = Self::tenths(2 * PER_YEAR);
    /// Three years.
    pub const YEAR_3: Self = Self::tenths(3 * PER_YEAR);
    /// Five years.
    pub const YEAR_5: Self = Self::tenths(5 * PER_YEAR);
    /// Seven years.
    pub const YEAR_7: Self = Self::tenths(7 * PER_YEAR);
    /// Ten years.
    pub const YEAR_10: Self = Self::tenths(10 * PER_YEAR);
    /// Twenty years.
    pub const YEAR_20: Self = Self::tenths(20 * PER_YEAR);
    /// Thirty years.
    pub const YEAR_30: Self = Self::tenths(30 * PER_YEAR);

    /// A tenor of `tenths` tenths of a month.
    pub const fn from_tenths_of_month(tenths: NonZeroU32) -> Self {
        Self(tenths)
    }

    /// The tenor's length in tenths of a month (a year is 120).
    pub const fn tenths_of_month(self) -> NonZeroU32 {
        self.0
    }

    /// The tenor's length in months (a year is 12): `1.5` for [`Tenor::MONTH_1_5`].
    pub fn months(self) -> Decimal {
        Decimal::new(i64::from(self.0.get()), 1).normalize()
    }

    const fn tenths(tenths: u32) -> Self {
        match NonZeroU32::new(tenths) {
            Some(tenths) => Self(tenths),
            None => panic!("a tenor is longer than zero"),
        }
    }
}

impl fmt::Display for Tenor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tenths = self.0.get();
        if tenths.is_multiple_of(PER_YEAR) {
            write!(f, "{} Yr", tenths / PER_YEAR)
        } else if tenths.is_multiple_of(PER_MONTH) {
            write!(f, "{} Mo", tenths / PER_MONTH)
        } else {
            write!(f, "{}.{} Mo", tenths / PER_MONTH, tenths % PER_MONTH)
        }
    }
}

impl fmt::Debug for Tenor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Tenor({self})")
    }
}

/// A label [`Tenor`] could not read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{label:?} is not a tenor: {reason}")]
pub struct ParseTenorError {
    label: String,
    reason: &'static str,
}

impl ParseTenorError {
    fn new(label: &str, reason: &'static str) -> Self {
        Self {
            label: label.to_owned(),
            reason,
        }
    }

    /// The label as given.
    pub fn label(&self) -> &str {
        &self.label
    }
}

impl FromStr for Tenor {
    type Err = ParseTenorError;

    fn from_str(label: &str) -> Result<Self, Self::Err> {
        let error = |reason| ParseTenorError::new(label, reason);
        let text = label.trim();
        let unit_start = text
            .find(|c: char| c.is_alphabetic())
            .ok_or_else(|| error("it names no unit"))?;
        let (amount, unit) = (text[..unit_start].trim(), text[unit_start..].trim());
        let is = |names: &[&str]| names.iter().any(|name| unit.eq_ignore_ascii_case(name));
        let per_unit = if is(&["mo", "month", "months"]) {
            PER_MONTH
        } else if is(&["yr", "year", "years"]) {
            PER_YEAR
        } else {
            return Err(error("its unit is neither months nor years"));
        };
        // `Decimal::from_str` takes more than a plain number (`_` separators, a sign, an
        // exponent), so the text is checked to be digits with at most one inner point first.
        let digits = amount
            .split_once('.')
            .map_or((amount, None), |(whole, fraction)| (whole, Some(fraction)));
        let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        if !all_digits(digits.0) || !digits.1.is_none_or(all_digits) {
            return Err(error("its amount is not a plain number"));
        }
        let tenths = Decimal::from_str(amount)
            .ok()
            .and_then(|amount| amount.checked_mul(Decimal::from(per_unit)))
            .ok_or_else(|| error("its amount is out of range"))?;
        if !tenths.fract().is_zero() {
            return Err(error("it is not a whole number of tenths of a month"));
        }
        tenths
            .to_u32()
            .and_then(NonZeroU32::new)
            .map(Self)
            .ok_or_else(|| error("its length is zero or out of range"))
    }
}

impl Serialize for Tenor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Tenor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let label = String::deserialize(deserializer)?;
        label.parse().map_err(de::Error::custom)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn tenor(label: &str) -> Tenor {
        label.parse().unwrap()
    }

    #[test]
    fn every_label_treasury_has_used_reads_as_its_constant() {
        let labels = [
            ("1 Mo", Tenor::MONTH_1),
            ("1.5 Month", Tenor::MONTH_1_5),
            ("1.5 Mo", Tenor::MONTH_1_5),
            ("2 Mo", Tenor::MONTH_2),
            ("3 Mo", Tenor::MONTH_3),
            ("4 mo", Tenor::MONTH_4),
            ("6 Mo", Tenor::MONTH_6),
            ("1 Yr", Tenor::YEAR_1),
            ("2 yr", Tenor::YEAR_2),
            ("3 Yr", Tenor::YEAR_3),
            ("5 Yr", Tenor::YEAR_5),
            ("7 Yr", Tenor::YEAR_7),
            ("10 Yr", Tenor::YEAR_10),
            ("20 YR", Tenor::YEAR_20),
            (" 30 Yr ", Tenor::YEAR_30),
        ];
        for (label, expected) in labels {
            assert_eq!(tenor(label), expected, "{label:?}");
        }
    }

    #[test]
    fn one_length_is_one_tenor_whatever_the_unit_it_is_written_in() {
        assert_eq!(tenor("12 Mo"), Tenor::YEAR_1);
        assert_eq!(tenor("18 months"), tenor("1.5 years"));
        assert_eq!(tenor("1Mo"), Tenor::MONTH_1);
        assert_eq!(tenor("0.1 Mo").tenths_of_month().get(), 1);
        assert_eq!(tenor("2.50 Mo"), tenor("2.5 Mo"));
    }

    #[test]
    fn labels_that_are_not_a_whole_number_of_tenths_of_a_month_are_refused() {
        for bad in [
            "",
            "Mo",
            "1",
            "1 Wk",
            "4 Weeks",
            "30 Day",
            "0 Mo",
            "0.0 Yr",
            "0.25 Mo",
            "-1 Mo",
            "+1 Mo",
            "1_0 Mo",
            "1e1 Mo",
            ".5 Mo",
            "1. Mo",
            "1.2.3 Mo",
            "1 Mo 2",
            "99999999999 Yr",
        ] {
            let error = bad.parse::<Tenor>().unwrap_err();
            assert_eq!(error.label(), bad);
        }
    }

    #[test]
    fn tenors_order_by_length() {
        let mut tenors = vec![
            Tenor::YEAR_1,
            Tenor::MONTH_1_5,
            Tenor::YEAR_30,
            Tenor::MONTH_1,
            Tenor::MONTH_6,
        ];
        tenors.sort();
        assert_eq!(
            tenors,
            [
                Tenor::MONTH_1,
                Tenor::MONTH_1_5,
                Tenor::MONTH_6,
                Tenor::YEAR_1,
                Tenor::YEAR_30
            ]
        );
    }

    #[test]
    fn display_writes_whole_years_in_years_and_parses_back() {
        let cases = [
            (Tenor::MONTH_1, "1 Mo"),
            (Tenor::MONTH_1_5, "1.5 Mo"),
            (tenor("18 Mo"), "18 Mo"),
            (tenor("0.3 Mo"), "0.3 Mo"),
            (Tenor::YEAR_1, "1 Yr"),
            (Tenor::YEAR_30, "30 Yr"),
        ];
        for (tenor, label) in cases {
            assert_eq!(tenor.to_string(), label);
            assert_eq!(label.parse::<Tenor>().unwrap(), tenor);
        }
        assert_eq!(format!("{:?}", Tenor::MONTH_1_5), "Tenor(1.5 Mo)");
    }

    #[test]
    fn months_and_tenths_report_the_length() {
        assert_eq!(Tenor::MONTH_1_5.months(), dec!(1.5));
        assert_eq!(Tenor::YEAR_1.months(), dec!(12));
        assert_eq!(Tenor::YEAR_30.tenths_of_month().get(), 3600);
        let tenths = NonZeroU32::new(45).unwrap();
        assert_eq!(Tenor::from_tenths_of_month(tenths).to_string(), "4.5 Mo");
    }

    #[test]
    fn serde_uses_the_label() {
        assert_eq!(
            serde_json::to_string(&Tenor::MONTH_1_5).unwrap(),
            "\"1.5 Mo\""
        );
        assert_eq!(
            serde_json::from_str::<Tenor>("\"1.5 Month\"").unwrap(),
            Tenor::MONTH_1_5
        );
        assert!(serde_json::from_str::<Tenor>("\"4 Weeks\"").is_err());
    }
}
