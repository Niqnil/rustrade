//! Cell and header reading shared by the Cboe file readers. No I/O.

use super::error::CboeError;
use crate::exchange::{
    csv_cell::{line_of, plain_decimal, quote},
    new_york,
};
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;

/// A CSV reader over a whole file: cells trimmed, every row as wide as the header.
pub(super) fn reader(body: &[u8]) -> csv::Reader<&[u8]> {
    csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(body)
}

/// A file's header, its columns found by name in any case.
pub(super) struct Header<'a> {
    url: &'a str,
    names: csv::StringRecord,
}

impl<'a> Header<'a> {
    /// The header of the file `reader` reads.
    pub(super) fn read(url: &'a str, reader: &mut csv::Reader<&[u8]>) -> Result<Self, CboeError> {
        let names = reader
            .headers()
            .map_err(|e| CboeError::decode(url, line_of(&e), format!("header: {e}")))?
            .clone();
        Ok(Self { url, names })
    }

    /// The index of the column named `name`, if there is one.
    pub(super) fn find(&self, name: &str) -> Option<usize> {
        self.names
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))
    }

    /// The index of the column named `name`.
    ///
    /// # Errors
    /// [`CboeError::HeaderChanged`] if there is none.
    pub(super) fn require(&self, name: &str) -> Result<usize, CboeError> {
        self.find(name)
            .ok_or_else(|| CboeError::header_changed(self.url, name))
    }
}

/// The cell at `index`. A record is as wide as its header (the reader refuses any other), so
/// the cell is there.
pub(super) fn cell(record: &csv::StringRecord, index: usize) -> &str {
    record.get(index).unwrap_or_default()
}

/// The line a record starts on.
pub(super) fn line(record: &csv::StringRecord) -> Option<u64> {
    record.position().map(csv::Position::line)
}

/// A date written `YYYY-MM-DD`.
pub(super) fn iso_date(text: &str) -> Result<Date, String> {
    let fail = || format!("date {} is not year-month-day", quote(text));
    let bytes = text.as_bytes();
    let shaped = bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit());
    if !shaped {
        return Err(fail());
    }
    text.parse::<Date>().map_err(|_| fail())
}

/// A date written `MM/DD/YYYY` (the month and day may have one digit).
pub(super) fn us_date(text: &str) -> Result<Date, String> {
    let fail = || format!("date {} is not month/day/year", quote(text));
    let mut parts = text.split('/');
    let (Some(month), Some(day), Some(year), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(fail());
    };
    let number = |part: &str, widths: &[usize]| {
        (widths.contains(&part.len()) && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse::<i16>().ok())
            .flatten()
    };
    let (Some(month), Some(day), Some(year)) = (
        number(month, &[1, 2]),
        number(day, &[1, 2]),
        number(year, &[4]),
    ) else {
        return Err(fail());
    };
    // Month and day have at most two digits, so they fit `i8`.
    i8::try_from(month)
        .ok()
        .zip(i8::try_from(day).ok())
        .and_then(|(month, day)| Date::new(year, month, day).ok())
        .ok_or_else(fail)
}

/// A number cell that must hold a plain decimal number.
pub(super) fn number(name: &str, text: &str) -> Result<Decimal, String> {
    plain_decimal(text).map_err(|why| format!("{name} {}: {why}", quote(text)))
}

/// A price cell where Cboe writes "no value" as zero or leaves the cell empty: either is `None`.
pub(super) fn price(name: &str, text: &str) -> Result<Option<Decimal>, String> {
    if text.is_empty() {
        return Ok(None);
    }
    let value = number(name, text)?;
    Ok((!value.is_zero()).then_some(value))
}

/// An optional number cell, kept as written: empty is `None`, zero is zero.
pub(super) fn optional_number(name: &str, text: &str) -> Result<Option<Decimal>, String> {
    if text.is_empty() {
        return Ok(None);
    }
    number(name, text).map(Some)
}

/// A count cell: digits only.
pub(super) fn count(name: &str, text: &str) -> Result<u64, String> {
    let fail = || format!("{name} {} is not a whole count", quote(text));
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(fail());
    }
    text.parse().map_err(|_| fail())
}

/// When a row dated `date` is known: the end of `date` plus `days_after` days in New York, or
/// `observed_at` if that is earlier.
pub(super) fn known_at(
    date: Date,
    days_after: i8,
    observed_at: Timestamp,
) -> Result<Timestamp, String> {
    let end = date
        .checked_add(jiff::Span::new().days(days_after))
        .ok()
        .and_then(new_york::end_of_day)
        .ok_or_else(|| format!("{date} has no end in New York time"))?;
    Ok(end.min(observed_at))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::date;
    use rust_decimal_macros::dec;

    #[test]
    fn iso_dates_are_exactly_year_month_day() {
        assert_eq!(iso_date("2026-12-16"), Ok(date(2026, 12, 16)));
        for bad in [
            "2026-2-16",
            "20261216",
            "2026-12-16T00:00",
            "2026/12/16",
            "2026-13-01",
            "2026-02-30",
            "+002026-12-16",
            "",
        ] {
            assert!(iso_date(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn us_dates_are_month_day_four_digit_year() {
        assert_eq!(us_date("01/02/1990"), Ok(date(1990, 1, 2)));
        assert_eq!(us_date("1/2/1990"), Ok(date(1990, 1, 2)));
        for bad in [
            "1990-01-02",
            "01/02/90",
            "01/02",
            "01/02/1990/1",
            "13/01/2026",
            "02/30/2026",
            "001/02/1990",
            "1/x/1990",
            "",
        ] {
            assert!(us_date(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_zero_or_empty_price_is_no_value() {
        assert_eq!(price("Settle", "23.675"), Ok(Some(dec!(23.675))));
        assert_eq!(price("Open", "0.0000"), Ok(None));
        assert_eq!(price("Settle", "0"), Ok(None));
        assert_eq!(price("Open", ""), Ok(None));
        assert!(price("Open", "N/A").unwrap_err().contains("Open \"N/A\""));
        assert_eq!(optional_number("Open", "0"), Ok(Some(dec!(0))));
        assert_eq!(optional_number("Open", ""), Ok(None));
    }

    #[test]
    fn counts_are_digits_only() {
        assert_eq!(count("Total Volume", "21"), Ok(21));
        assert_eq!(count("EFP", "0"), Ok(0));
        for bad in ["", "-1", "1.0", "1e3", "+1", "99999999999999999999999"] {
            assert!(count("EFP", bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_row_is_known_at_the_end_of_its_day_or_later_days_but_never_after_it_was_read() {
        let late = "2030-01-01T00:00:00Z".parse().unwrap();
        // 2026-12-01 ends at 05:00 UTC on 12-02 (New York on standard time).
        assert_eq!(
            known_at(date(2026, 12, 1), 0, late),
            Ok("2026-12-02T05:00:00Z".parse().unwrap())
        );
        assert_eq!(
            known_at(date(2026, 12, 1), 1, late),
            Ok("2026-12-03T05:00:00Z".parse().unwrap())
        );
        let early: Timestamp = "2026-12-02T01:00:00Z".parse().unwrap();
        assert_eq!(known_at(date(2026, 12, 1), 1, early), Ok(early));
        assert!(known_at(Date::MAX, 0, late).is_err());
    }
}
