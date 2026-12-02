//! Reading the cells of a provider's CSV file strictly, for the integrations that parse whole
//! files: a number that does not read plainly is refused rather than guessed at.

use crate::exchange::http::truncate_str;
use rust_decimal::Decimal;
use std::str::FromStr;

/// Bytes of a cell quoted in an error, so the reason after it survives the error's own cap.
pub(crate) const QUOTED_CELL_BYTES: usize = 64;

/// `cell` quoted for an error, cut to [`QUOTED_CELL_BYTES`].
pub(crate) fn quote(cell: &str) -> String {
    format!("{:?}", truncate_str(cell, QUOTED_CELL_BYTES))
}

/// A plain decimal number: digits with at most one inner point, possibly negative.
///
/// `Decimal::from_str` takes more than that (`_` separators, a `+` sign, an exponent), and a
/// file's number written so is a change in its format, so the text is checked first.
pub(crate) fn plain_decimal(text: &str) -> Result<Decimal, &'static str> {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = unsigned
        .split_once('.')
        .map_or((unsigned, None), |(whole, fraction)| {
            (whole, Some(fraction))
        });
    let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !all_digits(whole) || !fraction.is_none_or(all_digits) {
        return Err("not a plain number");
    }
    Decimal::from_str(text).map_err(|_| "out of range")
}

/// The line a `csv` error is at, where it says.
pub(crate) fn line_of(error: &csv::Error) -> Option<u64> {
    error.position().map(csv::Position::line)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn only_plain_decimal_numbers_read() {
        for (text, value) in [
            ("4.30", dec!(4.30)),
            ("8", dec!(8)),
            ("0.0000", dec!(0)),
            ("-0.02", dec!(-0.02)),
        ] {
            assert_eq!(plain_decimal(text), Ok(value), "{text}");
        }
        for text in [
            "", "N/A", "4_30", "+4.3", "4.3e1", ".5", "12.", "4.3.1", "-", "4,3", " 4",
        ] {
            assert_eq!(plain_decimal(text), Err("not a plain number"), "{text:?}");
        }
        assert_eq!(
            plain_decimal("99999999999999999999999999999999"),
            Err("out of range")
        );
    }

    #[test]
    fn a_quoted_cell_is_cut_to_its_limit() {
        assert_eq!(quote("4.3x"), "\"4.3x\"");
        let long = "x".repeat(QUOTED_CELL_BYTES * 2);
        assert_eq!(
            quote(&long),
            format!("\"{}\"", "x".repeat(QUOTED_CELL_BYTES))
        );
    }
}
