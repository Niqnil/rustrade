//! Cboe index history: [`CboeIndex`] symbols and their [`IndexDay`] rows.

use super::{
    error::CboeError,
    parse::{self, Header},
};
use crate::exchange::{csv_cell::line_of, http::truncate_str};
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use std::{fmt, str::FromStr};

/// The most characters an index symbol may have.
const MAX_SYMBOL_LEN: usize = 16;
/// The most bytes of refused text a [`ParseCboeIndexError`] keeps.
const MAX_REFUSED_TEXT_BYTES: usize = 64;

/// A Cboe index symbol, such as `VIX`: ASCII letters and digits, at most 16, kept upper case.
///
/// The constants name the VIX term structure; any other symbol Cboe publishes a history for
/// (such as `VVIX` or `SKEW`) parses too.
///
/// ```
/// use rustrade_data::exchange::cboe::CboeIndex;
///
/// let vvix: CboeIndex = "vvix".parse().unwrap();
/// assert_eq!(vvix.as_str(), "VVIX");
/// assert_eq!(CboeIndex::VIX.as_str(), "VIX");
/// assert!("VIX/1".parse::<CboeIndex>().is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "SmolStr", into = "SmolStr")]
pub struct CboeIndex(SmolStr);

impl CboeIndex {
    /// The Cboe Volatility Index: 30-day implied volatility of the S&P 500.
    pub const VIX: Self = Self(SmolStr::new_inline("VIX"));
    /// The 9-day VIX.
    pub const VIX9D: Self = Self(SmolStr::new_inline("VIX9D"));
    /// The 3-month VIX.
    pub const VIX3M: Self = Self(SmolStr::new_inline("VIX3M"));
    /// The 6-month VIX.
    pub const VIX6M: Self = Self(SmolStr::new_inline("VIX6M"));
    /// The 1-year VIX.
    pub const VIX1Y: Self = Self(SmolStr::new_inline("VIX1Y"));

    /// The symbol, upper case.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CboeIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(&self.0)
    }
}

/// Text that is not a [`CboeIndex`] symbol.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{text:?} is not a Cboe index symbol (1 to 16 ASCII letters and digits)")]
#[non_exhaustive]
pub struct ParseCboeIndexError {
    /// The text, cut to 64 bytes.
    pub text: String,
}

impl FromStr for CboeIndex {
    type Err = ParseCboeIndexError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.is_empty()
            || text.len() > MAX_SYMBOL_LEN
            || !text.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return Err(ParseCboeIndexError {
                text: truncate_str(text, MAX_REFUSED_TEXT_BYTES),
            });
        }
        Ok(Self(SmolStr::new(text.to_ascii_uppercase())))
    }
}

impl TryFrom<&str> for CboeIndex {
    type Error = ParseCboeIndexError;

    fn try_from(text: &str) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl TryFrom<SmolStr> for CboeIndex {
    type Error = ParseCboeIndexError;

    fn try_from(text: SmolStr) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl From<CboeIndex> for SmolStr {
    fn from(index: CboeIndex) -> Self {
        index.0
    }
}

/// One day of a Cboe index, as its history file gives it.
///
/// Values are index points as published. Some histories give only a close (`DATE,VVIX`), and
/// the oldest rows of others repeat the close as open, high and low (Cboe recorded only the
/// close then); a close-only row has `open`, `high` and `low` `None`. Rows are not checked for
/// consistency: Cboe's own VIX history has days whose high or low does not bound the open and
/// close, and they are returned as given.
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`IndexDay::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct IndexDay {
    /// The trading day.
    pub date: Date,
    /// The open, where the file gives one.
    pub open: Option<Decimal>,
    /// The high, where the file gives one.
    pub high: Option<Decimal>,
    /// The low, where the file gives one.
    pub low: Option<Decimal>,
    /// The close.
    pub close: Decimal,
    /// The earliest instant this row is known to have been public: the end of its date in New
    /// York (00:00 New York the next day), or [`observed_at`](Self::observed_at) if earlier.
    pub known_at: Timestamp,
    /// When the client read the file.
    pub observed_at: Timestamp,
}

impl IndexDay {
    /// A close-only day: `open`, `high` and `low` `None`. Set them after, where known.
    ///
    /// The times are not checked against each other: `known_at` should be no later than
    /// `observed_at`, as the client's rows are, and that is the caller's to keep.
    pub fn new(date: Date, close: Decimal, known_at: Timestamp, observed_at: Timestamp) -> Self {
        Self {
            date,
            open: None,
            high: None,
            low: None,
            close,
            known_at,
            observed_at,
        }
    }
}

/// Where a history file keeps its values.
enum Shape {
    /// `OPEN`, `HIGH`, `LOW` and `CLOSE` columns.
    Ohlc {
        open: usize,
        high: usize,
        low: usize,
        close: usize,
    },
    /// One value column named after the index: its close.
    CloseOnly { close: usize },
}

/// The rows of `body`, the history file of `index` read from `url`, in file order (Cboe's files
/// are oldest first).
///
/// - **Header:** by name, in any case. `DATE`, then either `OPEN`, `HIGH`, `LOW` and `CLOSE`,
///   or one column named after the index (a close-only history). Other columns are ignored.
/// - **Dates:** `MM/DD/YYYY`.
/// - **Values:** plain decimal numbers. An empty open, high or low is `None`; the close must be
///   given. A zero is kept: unlike the futures files, an index file does not use it for "no
///   value".
///
/// # Errors
/// - [`CboeError::HeaderChanged`] if a column it reads is missing.
/// - [`CboeError::Decode`] for a row that does not read.
pub(crate) fn parse_history(
    url: &str,
    index: &CboeIndex,
    body: &[u8],
    observed_at: Timestamp,
) -> Result<Vec<IndexDay>, CboeError> {
    let mut reader = parse::reader(body);
    let header = Header::read(url, &mut reader)?;
    let date_column = header.require("DATE")?;
    let shape = match header.find("CLOSE") {
        Some(close) => Shape::Ohlc {
            open: header.require("OPEN")?,
            high: header.require("HIGH")?,
            low: header.require("LOW")?,
            close,
        },
        None => Shape::CloseOnly {
            close: header
                .find(index.as_str())
                .ok_or_else(|| CboeError::header_changed(url, "CLOSE"))?,
        },
    };
    let mut days = Vec::new();
    for record in reader.records() {
        let record = record.map_err(|e| CboeError::decode(url, line_of(&e), e.to_string()))?;
        let decode = |message: String| CboeError::decode(url, parse::line(&record), message);
        let date = parse::us_date(parse::cell(&record, date_column)).map_err(decode)?;
        let value = |name: &str, column: usize| {
            parse::optional_number(name, parse::cell(&record, column)).map_err(decode)
        };
        let (open, high, low, close) = match shape {
            Shape::Ohlc {
                open,
                high,
                low,
                close,
            } => (
                value("OPEN", open)?,
                value("HIGH", high)?,
                value("LOW", low)?,
                value("CLOSE", close)?,
            ),
            Shape::CloseOnly { close } => (None, None, None, value(index.as_str(), close)?),
        };
        let close = close.ok_or_else(|| decode(format!("no close on {date}")))?;
        let known_at = parse::known_at(date, 0, observed_at).map_err(decode)?;
        days.push(IndexDay {
            date,
            open,
            high,
            low,
            close,
            known_at,
            observed_at,
        });
    }
    Ok(days)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::date;
    use rust_decimal_macros::dec;

    const URL: &str = "https://cdn-api.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv";

    fn read_at() -> Timestamp {
        "2026-12-02T02:00:00Z".parse().unwrap()
    }

    fn read(index: &CboeIndex, body: &str) -> Result<Vec<IndexDay>, CboeError> {
        parse_history(URL, index, body.as_bytes(), read_at())
    }

    #[test]
    fn an_ohlc_history_reads_in_file_order() {
        let body = "DATE,OPEN,HIGH,LOW,CLOSE\n\
                    01/02/1990,17.240000,17.240000,17.240000,17.240000\n\
                    12/01/2026,17.1,18.0,16.5,17.5\n";
        let days = read(&CboeIndex::VIX, body).unwrap();
        assert_eq!(days.len(), 2);
        assert_eq!(days[0].date, date(1990, 1, 2));
        assert_eq!(days[0].open, Some(dec!(17.24)));
        let last = &days[1];
        assert_eq!(last.date, date(2026, 12, 1));
        assert_eq!(
            (last.open, last.high, last.low, last.close),
            (
                Some(dec!(17.1)),
                Some(dec!(18.0)),
                Some(dec!(16.5)),
                dec!(17.5)
            )
        );
        // 12-01 ends at 05:00 UTC on 12-02, after the file was read at 02:00.
        assert_eq!(last.known_at, read_at());
        assert_eq!(days[0].known_at, "1990-01-03T05:00:00Z".parse().unwrap());
        assert!(days.iter().all(|day| day.observed_at == read_at()));
    }

    #[test]
    fn a_high_below_the_close_is_returned_as_given() {
        let body = "DATE,OPEN,HIGH,LOW,CLOSE\n03/02/2004,18.5,18.0,19.0,18.7\n";
        let day = &read(&CboeIndex::VIX, body).unwrap()[0];
        assert_eq!((day.high, day.low), (Some(dec!(18.0)), Some(dec!(19.0))));
    }

    #[test]
    fn a_close_only_history_reads_its_column_named_after_the_index() {
        let vvix: CboeIndex = "VVIX".parse().unwrap();
        let days = read(&vvix, "DATE,vvix\n03/06/2006,71.73\n").unwrap();
        assert_eq!(days.len(), 1);
        assert_eq!(
            (days[0].open, days[0].high, days[0].low),
            (None, None, None)
        );
        assert_eq!(days[0].close, dec!(71.73));
    }

    #[test]
    fn a_header_without_the_columns_read_is_refused_by_name() {
        for (body, column) in [
            ("OPEN,HIGH,LOW,CLOSE\n", "DATE"),
            ("DATE,HIGH,LOW,CLOSE\n", "OPEN"),
            ("DATE,OPEN,LOW,CLOSE\n", "HIGH"),
            ("DATE,OPEN,HIGH,CLOSE\n", "LOW"),
            ("DATE,PRICE\n", "CLOSE"),
            ("DATE,VVIX\n", "CLOSE"),
        ] {
            let error = read(&CboeIndex::VIX, body).unwrap_err();
            assert!(
                matches!(&error, CboeError::HeaderChanged { column: c, .. } if c == column),
                "{body:?}: {error:?}"
            );
        }
        // Extra columns are ignored.
        let body = "DATE,OPEN,HIGH,LOW,CLOSE,VOLUME\n12/01/2026,1,2,0.5,1.5,9\n";
        assert_eq!(read(&CboeIndex::VIX, body).unwrap()[0].close, dec!(1.5));
    }

    #[test]
    fn a_row_that_does_not_read_is_refused_with_its_line() {
        for row in [
            "2026-12-01,1,2,0.5,1.5",
            "12/01/2026,1,2,0.5,",
            "12/01/2026,1,2,0.5,N/A",
            "12/01/2026,x,2,0.5,1.5",
            "12/01/2026,1,2,0.5",
        ] {
            let body = format!("DATE,OPEN,HIGH,LOW,CLOSE\n12/01/2026,1,2,0.5,1.5\n{row}\n");
            let error = read(&CboeIndex::VIX, &body).unwrap_err();
            assert!(
                matches!(&error, CboeError::Decode { line: Some(3), .. }),
                "{row:?}: {error:?}"
            );
        }
    }

    #[test]
    fn an_empty_open_high_or_low_is_absent_and_a_zero_is_kept() {
        let body = "DATE,OPEN,HIGH,LOW,CLOSE\n12/01/2026,,0,,1.5\n";
        let day = &read(&CboeIndex::VIX, body).unwrap()[0];
        assert_eq!((day.open, day.high, day.low), (None, Some(dec!(0)), None));
    }

    #[test]
    fn symbols_are_short_ascii_alphanumerics_kept_upper_case() {
        assert_eq!("vix9d".parse::<CboeIndex>().unwrap(), CboeIndex::VIX9D);
        assert!("A".repeat(16).parse::<CboeIndex>().is_ok());
        for bad in ["", "VIX 1", "VIX/1", "^VIX", "ÄVIX", &"A".repeat(17)] {
            assert!(bad.parse::<CboeIndex>().is_err(), "{bad:?}");
        }
        let long = "!".repeat(200);
        assert_eq!(
            long.parse::<CboeIndex>().unwrap_err().text.len(),
            MAX_REFUSED_TEXT_BYTES
        );
        assert_eq!(
            serde_json::to_string(&CboeIndex::VIX3M).unwrap(),
            "\"VIX3M\""
        );
        assert_eq!(
            serde_json::from_str::<CboeIndex>("\"skew\"")
                .unwrap()
                .as_str(),
            "SKEW"
        );
        assert!(serde_json::from_str::<CboeIndex>("\"S K\"").is_err());
        assert_eq!(CboeIndex::VIX1Y.to_string(), "VIX1Y");
        assert_eq!(format!("{:<6}|", CboeIndex::VIX), "VIX   |");
        assert_eq!(CboeIndex::try_from("vix6m").unwrap(), CboeIndex::VIX6M);
    }
}
