//! Packs a view's data small: each column as differences of whole numbers, then compressed.

use crate::ChartError;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rust_decimal::{Decimal, RoundingStrategy, prelude::ToPrimitive};
use serde::Serialize;

/// The digits a column keeps, counted from its largest value's first. JavaScript numbers hold 15
/// decimal digits exactly.
const DIGITS: u32 = 15;

/// Decimals as whole numbers of `10^-scale`, each given as its difference from the last one
/// present. Neighbouring values are close, so the differences are short and compress well.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Column {
    /// How many decimal places the whole numbers have.
    #[serde(rename = "s")]
    pub(crate) scale: u32,
    #[serde(rename = "v")]
    pub(crate) deltas: Vec<Option<i64>>,
}

/// A value with more than [`DIGITS`] digits before its decimal point.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TooLarge(pub(crate) Decimal);

impl TooLarge {
    /// The error for it in the `series` of `view`.
    pub(crate) fn within(self, view: &str, series: &'static str) -> ChartError {
        ChartError::ValueTooLarge {
            view: view.to_owned(),
            series,
            value: self.0,
        }
    }
}

impl Column {
    /// Rounds to [`DIGITS`] digits of the largest value.
    pub(crate) fn new(values: &[Option<Decimal>]) -> Result<Self, TooLarge> {
        let present = || values.iter().flatten();
        let places = present().map(|value| value.normalize().scale()).max();
        let largest = present().map(|value| value.abs()).max().unwrap_or_default();
        let whole_digits = integer_digits(largest);
        if whole_digits > DIGITS {
            return Err(TooLarge(largest));
        }
        let scale = places.unwrap_or(0).min(DIGITS - whole_digits);

        let mut last = 0;
        let deltas = values
            .iter()
            .map(|value| {
                let Some(value) = value else { return Ok(None) };
                let units = units(*value, scale).ok_or(TooLarge(*value))?;
                let delta = units - last;
                last = units;
                Ok(Some(delta))
            })
            .collect::<Result<_, TooLarge>>()?;
        Ok(Self { scale, deltas })
    }
}

/// `value` as a whole number of `10^-scale`. At most [`DIGITS`] digits, so differences of two
/// cannot overflow.
fn units(value: Decimal, scale: u32) -> Option<i64> {
    let mut value = value.round_dp_with_strategy(scale, RoundingStrategy::MidpointAwayFromZero);
    value.rescale(scale);
    value.mantissa().to_i64()
}

/// How many digits `value` has before its decimal point; 0 below one.
fn integer_digits(value: Decimal) -> u32 {
    // `trunc` leaves no decimal places, so its mantissa is the whole part.
    let whole = value.trunc().mantissa().unsigned_abs();
    whole.checked_ilog10().map_or(0, |log| log + 1)
}

/// Whole numbers as differences from the one before.
pub(crate) fn deltas(values: &[i64]) -> Vec<i64> {
    let mut last = 0;
    values
        .iter()
        .map(|value| {
            let delta = value - last;
            last = *value;
            delta
        })
        .collect()
}

/// `value` as JSON, compressed (zlib) and in base64, which needs no escaping in HTML.
pub(crate) fn pack<T: Serialize>(value: &T) -> Result<String, ChartError> {
    let json = serde_json::to_vec(value).map_err(|error| ChartError::Json(error.to_string()))?;
    Ok(STANDARD.encode(miniz_oxide::deflate::compress_to_vec_zlib(&json, 6)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// What the page does to read a column.
    fn read(column: &Column) -> Vec<Option<Decimal>> {
        let mut units = 0;
        let read = |delta: &Option<i64>| {
            delta.map(|delta| {
                units += delta;
                Decimal::new(units, column.scale)
            })
        };
        column.deltas.iter().map(read).collect()
    }

    #[test]
    fn a_column_reads_back_exactly_with_its_gaps() {
        let values = [
            Some(dec!(100.25)),
            None,
            Some(dec!(-3)),
            Some(dec!(99.5)),
            None,
        ];
        let column = Column::new(&values).unwrap();
        assert_eq!(column.scale, 2);
        assert_eq!(
            column.deltas,
            [Some(10025), None, Some(-10325), Some(10250), None]
        );
        assert_eq!(read(&column), values);
    }

    #[test]
    fn a_long_fraction_is_rounded_to_fifteen_digits_of_the_largest() {
        let values = [Some(Decimal::ONE / dec!(3)), Some(dec!(1234.5))];
        let column = Column::new(&values).unwrap();
        assert_eq!(column.scale, 11);
        assert_eq!(
            read(&column),
            [Some(dec!(0.33333333333)), Some(dec!(1234.5))]
        );
        // Below one, every digit kept is a decimal place.
        let small = Column::new(&[Some(Decimal::ONE / dec!(3))]).unwrap();
        assert_eq!(small.scale, 15);
        // Half a unit rounds away from zero, on both sides.
        let halves = Column::new(&[
            Some(dec!(1234567.123456785)),
            Some(dec!(-1234567.123456785)),
        ]);
        assert_eq!(
            read(&halves.unwrap()),
            [Some(dec!(1234567.12345679)), Some(dec!(-1234567.12345679))]
        );
    }

    #[test]
    fn a_value_past_fifteen_whole_digits_is_refused() {
        let fits = Column::new(&[Some(dec!(-999_999_999_999_999))]).unwrap();
        assert_eq!(fits.deltas, [Some(-999_999_999_999_999)]);
        let value = dec!(1_000_000_000_000_000);
        let refused = Column::new(&[Some(dec!(1)), Some(-value)]);
        assert_eq!(refused, Err(TooLarge(value)));
    }

    #[test]
    fn an_empty_column_has_no_scale() {
        assert_eq!(Column::new(&[]).unwrap(), Column::default());
        assert_eq!(Column::new(&[None]).unwrap().deltas, [None]);
    }

    #[test]
    fn whole_digits_are_counted() {
        for (value, digits) in [
            (dec!(0), 0),
            (dec!(0.99), 0),
            (dec!(1), 1),
            (dec!(9.99), 1),
            (dec!(10.0), 2),
            (dec!(1000.000), 4),
        ] {
            assert_eq!(integer_digits(value), digits, "{value}");
        }
    }

    #[test]
    fn times_are_differences() {
        assert_eq!(deltas(&[1000, 1060, 1180]), [1000, 60, 120]);
        assert_eq!(deltas(&[]), [0_i64; 0]);
    }

    #[test]
    fn a_packed_value_unpacks_to_its_json() {
        let packed = pack(&vec!["</script>", "b"]).unwrap();
        assert!(!packed.contains('<'));
        let zlib = STANDARD.decode(packed).unwrap();
        let json = miniz_oxide::inflate::decompress_to_vec_zlib(&zlib).unwrap();
        assert_eq!(json, br#"["</script>","b"]"#);
    }
}
