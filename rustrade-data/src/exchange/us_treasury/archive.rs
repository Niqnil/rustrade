//! Reading one par yield curve archive file into [`ParYieldCurve`]s. No I/O.

use super::{ParYieldCurve, Tenor, error::UsTreasuryError};
use crate::exchange::{http::truncate_str, new_york};
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use std::{collections::BTreeMap, ops::RangeInclusive, str::FromStr};
use tracing::debug;

/// The file being read: its name, for errors, and the years its name says it holds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Source<'a> {
    pub(crate) name: &'a str,
    pub(crate) first_year: i16,
    pub(crate) last_year: i16,
}

/// The curves in `body`, one archive file, for the dates in `dates` whose year is in `years`,
/// oldest first.
///
/// - **Header:** read by name, in any case, quoted or not. One column must be `Date`; every other
///   must read as a [`Tenor`], each tenor once.
/// - **Dates:** `MM/DD/YYYY`, or `M/D/YY` with the century that puts the year inside the file's
///   years. A date outside them is refused.
/// - **Cells:** an empty cell is an absent tenor; anything else must be a plain decimal number.
///   A row with no yield at all (Treasury lists a few closed days so) is skipped.
/// - **Order:** any; the result is sorted. A date given twice with the same yields is one curve;
///   with different yields it is refused.
/// - Each curve is known at the end of its date in New York, or at `observed_at` if earlier.
/// - **Every row is checked**, kept or not: a row outside `dates` or `years` that does not read
///   refuses the file, so a change in the file's format is seen whatever range is asked for.
///
/// # Errors
/// - [`UsTreasuryError::HeaderChanged`] for a column that is neither the date nor a tenor, a
///   tenor twice, or no date column.
/// - [`UsTreasuryError::Decode`] for anything else that does not read.
pub(crate) fn parse(
    source: Source<'_>,
    body: &[u8],
    dates: &RangeInclusive<Date>,
    years: &[i16],
    observed_at: Timestamp,
) -> Result<Vec<ParYieldCurve>, UsTreasuryError> {
    let file = source.name;
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(body);
    let columns = columns(
        file,
        reader
            .headers()
            .map_err(|e| UsTreasuryError::decode(file, line_of(&e), format!("header: {e}")))?,
    )?;
    let mut curves: BTreeMap<Date, (u64, ParYieldCurve)> = BTreeMap::new();
    for record in reader.records() {
        let record =
            record.map_err(|e| UsTreasuryError::decode(file, line_of(&e), e.to_string()))?;
        let line = record.position().map(csv::Position::line);
        let decode = |message: String| UsTreasuryError::decode(file, line, message);
        let mut date = None;
        let mut yields = Vec::with_capacity(columns.len());
        for (column, cell) in columns.iter().zip(record.iter()) {
            match column {
                Column::Date => date = Some(parse_date(cell, source).map_err(decode)?),
                Column::Tenor(tenor) => {
                    if let Some(value) = parse_yield(cell).map_err(|message| {
                        decode(format!("{tenor} yield {}: {message}", quote(cell)))
                    })? {
                        yields.push((*tenor, value));
                    }
                }
            }
        }
        let Some(date) = date else {
            return Err(decode("row has no date".to_owned()));
        };
        if !dates.contains(&date) || !years.contains(&date.year()) {
            continue;
        }
        if yields.is_empty() {
            debug!(file, %date, "Treasury lists a day with no yields; skipping it");
            continue;
        }
        let known_at = end_of_day(date).map_err(decode)?.min(observed_at);
        let curve = ParYieldCurve::new(date, yields, known_at, observed_at)
            .map_err(|e| decode(e.to_string()))?;
        match curves.get(&date) {
            Some((_, kept)) if kept == &curve => {}
            Some((first_line, _)) => {
                return Err(decode(format!(
                    "{date} is given again with different yields (first at line {first_line})"
                )));
            }
            None => {
                curves.insert(date, (line.unwrap_or_default(), curve));
            }
        }
    }
    Ok(curves.into_values().map(|(_, curve)| curve).collect())
}

/// Bytes of a cell quoted in an error, so the reason after it survives the error's own cap.
const QUOTED_CELL_BYTES: usize = 64;

/// `cell` quoted for an error, cut to [`QUOTED_CELL_BYTES`].
fn quote(cell: &str) -> String {
    format!("{:?}", truncate_str(cell, QUOTED_CELL_BYTES))
}

/// What a column holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Column {
    Date,
    Tenor(Tenor),
}

/// Each header's column: exactly one `Date`, every other a tenor, each tenor once.
fn columns(file: &str, headers: &csv::StringRecord) -> Result<Vec<Column>, UsTreasuryError> {
    let changed = |column: &str| UsTreasuryError::header_changed(file, column);
    let mut columns = Vec::with_capacity(headers.len());
    for header in headers {
        let column = if header.eq_ignore_ascii_case("date") {
            Column::Date
        } else {
            Column::Tenor(header.parse().map_err(|_| changed(header))?)
        };
        if columns.contains(&column) {
            return Err(changed(header));
        }
        columns.push(column);
    }
    if !columns.contains(&Column::Date) {
        return Err(changed("Date"));
    }
    Ok(columns)
}

/// A date as `MM/DD/YYYY` or `M/D/YY`, whose year must be within the file's years.
fn parse_date(text: &str, source: Source<'_>) -> Result<Date, String> {
    let fail = |why: &str| format!("date {} {why}", quote(text));
    let mut parts = text.split('/');
    let (Some(month), Some(day), Some(year), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(fail("is not month/day/year"));
    };
    let number = |part: &str, widths: &[usize]| {
        (widths.contains(&part.len()) && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse::<i16>().ok())
            .flatten()
    };
    let (Some(month), Some(day), Some(year_number)) = (
        number(month, &[1, 2]),
        number(day, &[1, 2]),
        number(year, &[2, 4]),
    ) else {
        return Err(fail("is not month/day/year"));
    };
    let years = source.first_year..=source.last_year;
    let year = if year.len() == 2 {
        // A file spans fewer than 100 years, so at most one century puts the year inside it.
        let century = source.first_year - source.first_year.rem_euclid(100);
        [century, century + 100]
            .into_iter()
            .map(|century| century + year_number)
            .find(|year| years.contains(year))
            .ok_or_else(|| fail("has a two-digit year outside the file's years"))?
    } else if years.contains(&year_number) {
        year_number
    } else {
        return Err(fail("is outside the file's years"));
    };
    // Month and day have at most two digits, so they fit `i8`.
    i8::try_from(month)
        .ok()
        .zip(i8::try_from(day).ok())
        .and_then(|(month, day)| Date::new(year, month, day).ok())
        .ok_or_else(|| fail("is not a calendar date"))
}

/// A yield cell: empty is no yield; else a plain decimal number, possibly negative.
fn parse_yield(text: &str) -> Result<Option<Decimal>, &'static str> {
    if text.is_empty() {
        return Ok(None);
    }
    // `Decimal::from_str` takes more than a plain number (`_` separators, a `+` sign, an
    // exponent), so the text is checked to be digits with at most one inner point first.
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
    Decimal::from_str(text)
        .map(Some)
        .map_err(|_| "out of range")
}

/// 00:00 New York on the day after `date`, the end of `date` there.
fn end_of_day(date: Date) -> Result<Timestamp, String> {
    date.tomorrow()
        .ok()
        .and_then(|next| new_york::to_utc(next.at(0, 0, 0, 0)))
        .ok_or_else(|| format!("{date} has no end in New York time"))
}

fn line_of(error: &csv::Error) -> Option<u64> {
    error.position().map(csv::Position::line)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::date;
    use rust_decimal_macros::dec;

    const NINETIES: Source<'static> = Source {
        name: "par-yield-curve-rates-1990-1999.csv",
        first_year: 1990,
        last_year: 1999,
    };
    const Y2026: Source<'static> = Source {
        name: "par-yield-curve-rates-2026.csv",
        first_year: 2026,
        last_year: 2026,
    };

    fn read_at() -> Timestamp {
        "2026-12-02T03:00:00Z".parse().unwrap()
    }

    fn all_dates() -> RangeInclusive<Date> {
        date(1900, 1, 1)..=date(2100, 1, 1)
    }

    fn read(source: Source<'_>, body: &str) -> Result<Vec<ParYieldCurve>, UsTreasuryError> {
        let years: Vec<i16> = (source.first_year..=source.last_year).collect();
        parse(source, body.as_bytes(), &all_dates(), &years, read_at())
    }

    fn ny_midnight(y: i16, m: i8, d: i8) -> Timestamp {
        new_york::to_utc(date(y, m, d).at(0, 0, 0, 0)).unwrap()
    }

    #[test]
    fn a_nineties_file_reads_two_digit_years_and_leaves_empty_cells_absent() {
        // As Treasury's 1990s file: unquoted header, M/D/YY, oldest first, 20 Yr empty, `8`.
        let body = "Date,3 Mo,6 Mo,1 Yr,20 Yr,30 Yr\n1/2/90,7.83,7.89,7.81,,8\n12/31/99,5.33,5.74,5.98,6.83,6.48";
        let curves = read(NINETIES, body).unwrap();
        assert_eq!(curves.len(), 2);
        let first = &curves[0];
        assert_eq!(first.date, date(1990, 1, 2));
        assert_eq!(first.get(Tenor::MONTH_3), Some(dec!(7.83)));
        assert_eq!(first.get(Tenor::YEAR_20), None);
        assert_eq!(first.get(Tenor::YEAR_30), Some(dec!(8)));
        assert_eq!(first.known_at, ny_midnight(1990, 1, 3));
        assert_eq!(first.observed_at, read_at());
        assert_eq!(curves[1].date, date(1999, 12, 31));
    }

    #[test]
    fn a_recent_file_reads_quoted_and_lower_case_headers_newest_first() {
        let quoted = "Date,\"1 Mo\",\"1.5 Month\",\"30 Yr\"\n12/01/2026,4.30,4.32,5.41\n01/02/2026,3.72,,4.86\n";
        let curves = read(Y2026, quoted).unwrap();
        assert_eq!(
            curves.iter().map(|c| c.date).collect::<Vec<_>>(),
            [date(2026, 1, 2), date(2026, 12, 1)]
        );
        assert_eq!(curves[1].get(Tenor::MONTH_1_5), Some(dec!(4.32)));
        assert_eq!(curves[0].get(Tenor::MONTH_1_5), None);
        let lower = Source {
            name: "par-yield-curve-rates-2020-2023.csv",
            first_year: 2020,
            last_year: 2023,
        };
        let curves = read(lower, "date,1 mo,4 mo\n01/02/2020,1.53,\n").unwrap();
        assert_eq!(curves[0].get(Tenor::MONTH_1), Some(dec!(1.53)));
        assert_eq!(curves[0].len(), 1);
    }

    #[test]
    fn a_day_with_no_yields_is_skipped() {
        let source = Source {
            name: "par-yield-curve-rates-2010-2019.csv",
            first_year: 2010,
            last_year: 2019,
        };
        let body = "Date,1 Mo,3 Mo\n10/8/10,0.13,0.14\n10/11/10,,\n10/12/10,0.12,0.13";
        let dates: Vec<_> = read(source, body).unwrap().iter().map(|c| c.date).collect();
        assert_eq!(dates, [date(2010, 10, 8), date(2010, 10, 12)]);
    }

    #[test]
    fn only_dates_in_range_and_in_the_kept_years_are_returned() {
        let body = "Date,1 Mo\n1/2/90,7.8\n6/1/90,7.9\n1/2/91,6.5\n";
        let in_range = date(1990, 3, 1)..=date(1991, 12, 31);
        let curves = parse(
            NINETIES,
            body.as_bytes(),
            &in_range,
            &[1990, 1991],
            read_at(),
        )
        .unwrap();
        assert_eq!(
            curves.iter().map(|c| c.date).collect::<Vec<_>>(),
            [date(1990, 6, 1), date(1991, 1, 2)]
        );
        let curves = parse(NINETIES, body.as_bytes(), &all_dates(), &[1991], read_at()).unwrap();
        assert_eq!(curves.len(), 1);
    }

    #[test]
    fn a_row_that_does_not_read_refuses_the_file_even_outside_the_range() {
        let in_range = date(1991, 1, 1)..=date(1991, 12, 31);
        for body in [
            "Date,1 Mo\n1/2/90,N/A\n1/2/91,6.5\n",
            "Date,1 Mo\n1/2/90,7.8,1\n1/2/91,6.5\n",
            "Date,1 Mo\n13/2/90,7.8\n1/2/91,6.5\n",
        ] {
            let result = parse(NINETIES, body.as_bytes(), &in_range, &[1991], read_at());
            assert!(
                matches!(result, Err(UsTreasuryError::Decode { line: Some(2), .. })),
                "{body:?}: {result:?}"
            );
        }
    }

    #[test]
    fn a_curve_is_known_at_the_end_of_its_new_york_day_or_when_read() {
        let body = "Date,1 Mo\n12/01/2026,4.30\n12/02/2026,4.31\n";
        let curves = read(Y2026, body).unwrap();
        // 1 Dec ends at 05:00 UTC on 2 Dec, after it was read at 03:00 UTC.
        assert_eq!(curves[0].known_at, read_at());
        // A row dated after the read is known when read.
        assert_eq!(curves[1].known_at, read_at());
        let earlier = parse(
            Y2026,
            b"Date,1 Mo\n07/01/2026,4.1\n",
            &all_dates(),
            &[2026],
            read_at(),
        )
        .unwrap();
        // Daylight time: the end of 1 July is 04:00 UTC on 2 July.
        assert_eq!(
            earlier[0].known_at,
            "2026-07-02T04:00:00Z".parse::<Timestamp>().unwrap()
        );
    }

    #[test]
    fn a_date_twice_is_one_curve_if_identical_and_refused_if_not() {
        let same = "Date,1 Mo\n12/01/2026,4.30\n12/01/2026,4.3\n";
        assert_eq!(read(Y2026, same).unwrap().len(), 1);
        let different = "Date,1 Mo\n12/01/2026,4.30\n12/01/2026,4.31\n";
        let error = read(Y2026, different).unwrap_err();
        assert!(
            matches!(&error, UsTreasuryError::Decode { line: Some(3), message, .. } if message.contains("line 2")),
            "{error:?}"
        );
    }

    #[test]
    fn an_unreadable_header_refuses_the_file() {
        for (body, column) in [
            ("Date,1 Mo,4 Weeks\n", "4 Weeks"),
            ("Date,1 Mo,1 Mo\n", "1 Mo"),
            ("Date,12 Mo,1 Yr\n", "1 Yr"),
            ("Date,Date,1 Mo\n", "Date"),
            ("Day,1 Mo\n", "Day"),
            ("1 Mo,3 Mo\n", "Date"),
        ] {
            let error = read(Y2026, body).unwrap_err();
            assert_eq!(
                error,
                UsTreasuryError::HeaderChanged {
                    file: Y2026.name.into(),
                    column: column.into()
                },
                "{body}"
            );
        }
    }

    #[test]
    fn dates_are_month_day_year_and_inside_the_files_years() {
        for bad in [
            "2026-12-01",
            "12/01",
            "12/01/2026/1",
            "13/01/2026",
            "02/30/2026",
            "1/2/026",
            "1/2/2",
            "001/2/2026",
            "1/x/2026",
            "12/01/2025",
            "12/01/27",
            "",
        ] {
            let body = format!("Date,1 Mo\n{bad},4.3\n");
            let error = read(Y2026, &body).unwrap_err();
            assert!(
                matches!(&error, UsTreasuryError::Decode { line: Some(2), .. }),
                "{bad:?}: {error:?}"
            );
        }
        // A two-digit year takes the century inside the file's years.
        let span = Source {
            name: "par-yield-curve-rates-1990-2023.csv",
            first_year: 1990,
            last_year: 2023,
        };
        let curves = read(span, "Date,1 Mo\n1/2/90,7.8\n1/2/23,4.1\n").unwrap();
        assert_eq!(
            curves.iter().map(|c| c.date).collect::<Vec<_>>(),
            [date(1990, 1, 2), date(2023, 1, 2)]
        );
        assert!(read(span, "Date,1 Mo\n1/2/50,7.8\n").is_err());
    }

    #[test]
    fn yields_are_plain_decimal_numbers() {
        for good in ["4.30", "8", "0.0", "-0.02"] {
            let body = format!("Date,1 Mo\n12/01/2026,{good}\n");
            assert_eq!(
                read(Y2026, &body).unwrap()[0].get(Tenor::MONTH_1),
                Some(Decimal::from_str(good).unwrap())
            );
        }
        for bad in [
            "N/A", "4_30", "+4.3", "4.3e1", ".5", "12.", "4.3.1", "-", "4,3",
        ] {
            let body = format!("Date,1 Mo\n12/01/2026,\"{bad}\"\n");
            let error = read(Y2026, &body).unwrap_err();
            assert!(
                matches!(&error, UsTreasuryError::Decode { line: Some(2), message, .. } if message.contains("1 Mo")),
                "{bad:?}: {error:?}"
            );
        }
    }

    #[test]
    fn a_long_cell_is_cut_in_the_error_so_the_reason_survives() {
        let cell = "x".repeat(4096);
        for body in [
            format!("Date,1 Mo\n12/01/2026,{cell}\n"),
            format!("Date,1 Mo\n{cell},4.30\n"),
        ] {
            let error = read(Y2026, &body).unwrap_err();
            let UsTreasuryError::Decode { message, .. } = &error else {
                panic!("{error:?}");
            };
            assert!(
                message.ends_with("not a plain number") || message.ends_with("month/day/year"),
                "{message}"
            );
            // The cell's first bytes are quoted, and nothing past the cut.
            let quoted = format!("\"{}\"", "x".repeat(QUOTED_CELL_BYTES));
            assert!(message.contains(&quoted), "{message}");
            assert!(
                !message.contains(&"x".repeat(QUOTED_CELL_BYTES + 1)),
                "{message}"
            );
        }
    }

    #[test]
    fn a_row_with_the_wrong_number_of_cells_is_refused_with_its_line() {
        let error = read(
            Y2026,
            "Date,1 Mo,2 Mo\n12/01/2026,4.3,4.4\n12/02/2026,4.3\n",
        )
        .unwrap_err();
        assert!(
            matches!(&error, UsTreasuryError::Decode { line: Some(3), .. }),
            "{error:?}"
        );
    }

    #[test]
    fn an_empty_file_or_one_with_a_header_only_has_no_curves() {
        assert_eq!(read(Y2026, "Date,1 Mo\n").unwrap(), []);
        assert!(matches!(
            read(Y2026, ""),
            Err(UsTreasuryError::HeaderChanged { .. })
        ));
    }
}
