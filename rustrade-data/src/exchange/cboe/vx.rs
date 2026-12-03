//! VX futures: Cboe's lists of contracts and expiries, and each contract's daily settlement file.

use super::{
    error::CboeError,
    parse::{self, Header},
};
use crate::exchange::csv_cell::{line_of, quote};
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use std::collections::BTreeMap;

/// Whether a VX contract is a monthly or a weekly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[non_exhaustive]
pub enum VxKind {
    /// The standard monthly contract, expiring on the Wednesday 30 days before the next month's
    /// S&P 500 option expiry (earlier when that day is a holiday).
    Monthly,
    /// A weekly contract, symbol with the week number (`VX48/Z6`).
    Weekly,
}

/// Which of Cboe's lists a [`VxExpiration`] comes from, which says what its price is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[non_exhaustive]
pub enum VxStatus {
    /// Expired: from Cboe's final settlement prices. The price is the final settlement.
    Settled,
    /// Listed and not yet settled: from Cboe's list of listed contracts. The price is the latest
    /// daily settlement.
    Listed,
}

/// A VX contract and the day it expires, from Cboe's own lists: the expiry is read, never
/// derived from a rule.
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`VxExpiration::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct VxExpiration {
    /// Cboe's symbol: `VX/Z6` for a monthly, `VX48/Z6` for a weekly (the week number, then the
    /// month code and the year's last digit).
    pub symbol: SmolStr,
    /// Monthly or weekly.
    pub kind: VxKind,
    /// The final settlement date, the day [`CboeClient::vx_daily`](super::CboeClient::vx_daily)
    /// names the contract's file by.
    pub expiry: Date,
    /// Which list it comes from, and so what [`price`](Self::price) is.
    pub status: VxStatus,
    /// The final settlement price for a [`VxStatus::Settled`] contract, the latest daily
    /// settlement for a [`VxStatus::Listed`] one; `None` where Cboe gives none (an empty cell or
    /// zero).
    pub price: Option<Decimal>,
}

impl VxExpiration {
    /// A contract with no price. Set [`price`](Self::price) after, where known.
    pub fn new(symbol: impl Into<SmolStr>, kind: VxKind, expiry: Date, status: VxStatus) -> Self {
        Self {
            symbol: symbol.into(),
            kind,
            expiry,
            status,
            price: None,
        }
    }
}

/// One trading day of one VX contract, as the contract's daily file gives it.
///
/// Prices are VIX index points. **Cboe writes "no value" as zero:** a day with no trade has a
/// zero open, high, low and close beside a real settlement, and every row of 2013 has a zero
/// settlement. Those are `None` here, never zero. The counts and the change are kept as given.
/// Rows are not checked for consistency (Cboe's files have days whose low is above their high).
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`VxDay::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct VxDay {
    /// The contract's expiry: the date its file is named by.
    pub expiry: Date,
    /// The trading day.
    pub trade_date: Date,
    /// Cboe's label for the contract, its month code and month (`Z (Dec 2026)`). A weekly shares
    /// the label of the month it falls in, so [`expiry`](Self::expiry) tells contracts apart,
    /// not this.
    pub label: SmolStr,
    /// The open, if the contract traded.
    pub open: Option<Decimal>,
    /// The high, if the contract traded.
    pub high: Option<Decimal>,
    /// The low, if the contract traded.
    pub low: Option<Decimal>,
    /// The close, if the contract traded.
    pub close: Option<Decimal>,
    /// The daily settlement price, where Cboe gives one (none in 2013).
    pub settle: Option<Decimal>,
    /// The change in the settlement from the day before, as given (zero in 2013).
    pub change: Decimal,
    /// Contracts traded, all sessions.
    pub volume: u64,
    /// Contracts exchanged for physicals.
    pub efp: u64,
    /// Contracts open at the end of the day. Cboe revises it the next day.
    pub open_interest: u64,
    /// The earliest instant this row is known to have been public: the end of the day **after**
    /// its trade date in New York (Cboe revises open interest the next day, and its files trail
    /// the settlement by a session), or [`observed_at`](Self::observed_at) if earlier.
    pub known_at: Timestamp,
    /// When the client read the file.
    pub observed_at: Timestamp,
}

impl VxDay {
    /// A day with no prices, no change and no counts. Set them after, where known.
    ///
    /// The times are not checked against each other: `known_at` should be no later than
    /// `observed_at`, as the client's rows are, and that is the caller's to keep.
    pub fn new(
        expiry: Date,
        trade_date: Date,
        label: impl Into<SmolStr>,
        known_at: Timestamp,
        observed_at: Timestamp,
    ) -> Self {
        Self {
            expiry,
            trade_date,
            label: label.into(),
            open: None,
            high: None,
            low: None,
            close: None,
            settle: None,
            change: Decimal::ZERO,
            volume: 0,
            efp: 0,
            open_interest: 0,
            known_at,
            observed_at,
        }
    }
}

/// The product code of the VX future in Cboe's lists, which hold every CFE product.
const PRODUCT: &str = "VX";

/// The VX contracts in Cboe's final settlement prices file, `body`, read from `url`.
///
/// Columns `Product`, `Symbol`, `Duration Type` (`Monthly` or `Weekly`), `Expiration Date`
/// (`YYYY-MM-DD`) and `Price`, by name. Rows of other products are skipped.
pub(crate) fn parse_final_settlements(
    url: &str,
    body: &[u8],
) -> Result<Vec<VxExpiration>, CboeError> {
    let mut reader = parse::reader(body);
    let header = Header::read(url, &mut reader)?;
    let columns = [
        header.require("Product")?,
        header.require("Symbol")?,
        header.require("Duration Type")?,
        header.require("Expiration Date")?,
        header.require("Price")?,
    ];
    let mut contracts = Vec::new();
    for record in reader.records() {
        let record = record.map_err(|e| CboeError::decode(url, line_of(&e), e.to_string()))?;
        let [product, symbol, duration, expiry, price] = columns.map(|i| parse::cell(&record, i));
        if product != PRODUCT {
            continue;
        }
        let decode = |message: String| CboeError::decode(url, parse::line(&record), message);
        let kind = match duration {
            "Monthly" => VxKind::Monthly,
            "Weekly" => VxKind::Weekly,
            other => return Err(decode(format!("duration type {} is unknown", quote(other)))),
        };
        contracts.push(VxExpiration {
            symbol: symbol_of(symbol).map_err(decode)?,
            kind,
            expiry: parse::iso_date(expiry).map_err(decode)?,
            status: VxStatus::Settled,
            price: parse::price("Price", price).map_err(decode)?,
        });
    }
    Ok(contracts)
}

/// The VX contracts in Cboe's listed contracts file, `body`, read from `url`.
///
/// Columns `Product`, `Symbol`, `Expiration Date` (`YYYY-MM-DD`) and `Price`, by name. The file
/// has no kind column: a symbol with a week number before the `/` (`VX48/Z6`) is a weekly, one
/// without (`VX/Z6`) a monthly. Rows of other products are skipped.
pub(crate) fn parse_listed(url: &str, body: &[u8]) -> Result<Vec<VxExpiration>, CboeError> {
    let mut reader = parse::reader(body);
    let header = Header::read(url, &mut reader)?;
    let columns = [
        header.require("Product")?,
        header.require("Symbol")?,
        header.require("Expiration Date")?,
        header.require("Price")?,
    ];
    let mut contracts = Vec::new();
    for record in reader.records() {
        let record = record.map_err(|e| CboeError::decode(url, line_of(&e), e.to_string()))?;
        let [product, symbol, expiry, price] = columns.map(|i| parse::cell(&record, i));
        if product != PRODUCT {
            continue;
        }
        let decode = |message: String| CboeError::decode(url, parse::line(&record), message);
        let week = symbol
            .strip_prefix(PRODUCT)
            .and_then(|rest| rest.split_once('/'))
            .map(|(week, _)| week);
        let kind = match week {
            Some("") => VxKind::Monthly,
            Some(week) if week.len() <= 2 && week.bytes().all(|b| b.is_ascii_digit()) => {
                VxKind::Weekly
            }
            _ => {
                return Err(decode(format!(
                    "symbol {} is not a VX contract",
                    quote(symbol)
                )));
            }
        };
        contracts.push(VxExpiration {
            symbol: symbol_of(symbol).map_err(decode)?,
            kind,
            expiry: parse::iso_date(expiry).map_err(decode)?,
            status: VxStatus::Listed,
            price: parse::price("Price", price).map_err(decode)?,
        });
    }
    Ok(contracts)
}

/// A contract symbol: `VX`, an optional week number, `/`, a month code and a year digit.
fn symbol_of(text: &str) -> Result<SmolStr, String> {
    let shaped = text.starts_with(PRODUCT)
        && text.len() <= 16
        && text.contains('/')
        && text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'/');
    if shaped {
        Ok(SmolStr::new(text))
    } else {
        Err(format!("symbol {} is not a VX contract", quote(text)))
    }
}

/// Both lists as one, sorted by expiry then symbol. A contract in both (one that settled since
/// the listed file was made) is taken from the final settlements.
///
/// # Errors
/// [`CboeError::Decode`], naming the list's URL (`settled_url` or `listed_url`), if one list
/// gives a contract twice with different values.
pub(crate) fn merge(
    settled_url: &str,
    listed_url: &str,
    settled: Vec<VxExpiration>,
    listed: Vec<VxExpiration>,
) -> Result<Vec<VxExpiration>, CboeError> {
    let mut contracts: BTreeMap<(Date, SmolStr), VxExpiration> = BTreeMap::new();
    for contract in settled.into_iter().chain(listed) {
        let key = (contract.expiry, contract.symbol.clone());
        match contracts.get(&key) {
            None => {
                contracts.insert(key, contract);
            }
            Some(kept) if kept == &contract || kept.status != contract.status => {}
            Some(_) => {
                let url = match contract.status {
                    VxStatus::Settled => settled_url,
                    VxStatus::Listed => listed_url,
                };
                return Err(CboeError::decode(
                    url,
                    None,
                    format!(
                        "{} expiring {} is given twice with different values",
                        contract.symbol, contract.expiry
                    ),
                ));
            }
        }
    }
    Ok(contracts.into_values().collect())
}

/// The rows of `body`, the daily file of the contract expiring on `expiry`, read from `url`, in
/// file order (oldest first).
///
/// Columns `Trade Date` (`YYYY-MM-DD`), `Futures`, `Open`, `High`, `Low`, `Close`, `Settle`,
/// `Change`, `Total Volume`, `EFP` and `Open Interest`, by name; others are ignored. Rows are
/// kept as given: none is dropped or merged.
///
/// # Errors
/// - [`CboeError::HeaderChanged`] if a column it reads is missing.
/// - [`CboeError::Decode`] for a row that does not read.
pub(crate) fn parse_daily(
    url: &str,
    expiry: Date,
    body: &[u8],
    observed_at: Timestamp,
) -> Result<Vec<VxDay>, CboeError> {
    let mut reader = parse::reader(body);
    let header = Header::read(url, &mut reader)?;
    let names = [
        "Trade Date",
        "Futures",
        "Open",
        "High",
        "Low",
        "Close",
        "Settle",
        "Change",
        "Total Volume",
        "EFP",
        "Open Interest",
    ];
    let mut columns = [0; 11];
    for (column, name) in columns.iter_mut().zip(names) {
        *column = header.require(name)?;
    }
    let mut days = Vec::new();
    for record in reader.records() {
        let record = record.map_err(|e| CboeError::decode(url, line_of(&e), e.to_string()))?;
        let decode = |message: String| CboeError::decode(url, parse::line(&record), message);
        let [
            trade_date,
            label,
            open,
            high,
            low,
            close,
            settle,
            change,
            volume,
            efp,
            open_interest,
        ] = columns.map(|i| parse::cell(&record, i));
        let trade_date = parse::iso_date(trade_date).map_err(decode)?;
        if label.is_empty() {
            return Err(decode(format!("no contract label on {trade_date}")));
        }
        let price = |name: &str, text: &str| parse::price(name, text).map_err(decode);
        let count = |name: &str, text: &str| parse::count(name, text).map_err(decode);
        days.push(VxDay {
            expiry,
            trade_date,
            label: SmolStr::new(label),
            open: price("Open", open)?,
            high: price("High", high)?,
            low: price("Low", low)?,
            close: price("Close", close)?,
            settle: price("Settle", settle)?,
            change: parse::number("Change", change).map_err(decode)?,
            volume: count("Total Volume", volume)?,
            efp: count("EFP", efp)?,
            open_interest: count("Open Interest", open_interest)?,
            known_at: parse::known_at(trade_date, 1, observed_at).map_err(decode)?,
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

    const URL: &str = "https://example.test/file.csv";

    fn read_at() -> Timestamp {
        "2026-12-02T02:00:00Z".parse().unwrap()
    }

    const DAILY_HEADER: &str =
        "Trade Date,Futures,Open,High,Low,Close,Settle,Change,Total Volume,EFP,Open Interest";

    fn daily(rows: &str) -> Result<Vec<VxDay>, CboeError> {
        let body = format!("{DAILY_HEADER}\n{rows}");
        parse_daily(URL, date(2026, 12, 16), body.as_bytes(), read_at())
    }

    #[test]
    fn a_daily_file_reads_zero_prices_as_no_value_and_keeps_counts() {
        let days = daily(
            "2026-03-23,Z (Dec 2026),0.0000,17.5000,0.0000,0.0000,23.675,0,0,0,0\n\
             2026-03-25,Z (Dec 2026),23.5600,23.7000,23.5600,23.6700,23.9496,-0.0981,21,3,21\n",
        )
        .unwrap();
        assert_eq!(days.len(), 2);
        let quiet = &days[0];
        assert_eq!(quiet.expiry, date(2026, 12, 16));
        assert_eq!(quiet.trade_date, date(2026, 3, 23));
        assert_eq!(quiet.label, "Z (Dec 2026)");
        assert_eq!(
            (quiet.open, quiet.high, quiet.low, quiet.close),
            (None, Some(dec!(17.5)), None, None)
        );
        assert_eq!(quiet.settle, Some(dec!(23.675)));
        assert_eq!(
            (quiet.change, quiet.volume, quiet.efp, quiet.open_interest),
            (dec!(0), 0, 0, 0)
        );
        // Known at the end of the next day in New York: 03-24 ends at 04:00 UTC on 03-25.
        assert_eq!(quiet.known_at, "2026-03-25T04:00:00Z".parse().unwrap());
        let traded = &days[1];
        assert_eq!(traded.close, Some(dec!(23.67)));
        assert_eq!(traded.change, dec!(-0.0981));
        assert_eq!(
            (traded.volume, traded.efp, traded.open_interest),
            (21, 3, 21)
        );
        assert_eq!(traded.observed_at, read_at());
    }

    #[test]
    fn a_2013_row_has_no_settlement() {
        let days = daily("2013-01-02,F (Jan 2013),17.50,18.00,17.00,17.25,0,0,100,0,50\n").unwrap();
        assert_eq!(days[0].settle, None);
        assert_eq!(days[0].close, Some(dec!(17.25)));
    }

    #[test]
    fn a_row_is_known_no_later_than_the_file_was_read() {
        let days = daily("2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1,0,1\n").unwrap();
        assert_eq!(days[0].known_at, read_at());
    }

    #[test]
    fn rows_are_kept_as_given() {
        let row = "2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1,0,1\n";
        assert_eq!(daily(&format!("{row}{row}")).unwrap().len(), 2);
        // Extra columns are ignored.
        let body = format!("{DAILY_HEADER},Note\n2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1,0,1,x\n");
        assert_eq!(
            parse_daily(URL, date(2026, 12, 16), body.as_bytes(), read_at())
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn a_daily_header_missing_a_column_is_refused_by_name() {
        for name in DAILY_HEADER.split(',') {
            let header: Vec<_> = DAILY_HEADER.split(',').filter(|n| *n != name).collect();
            let body = format!("{}\n", header.join(","));
            let error =
                parse_daily(URL, date(2026, 12, 16), body.as_bytes(), read_at()).unwrap_err();
            assert!(
                matches!(&error, CboeError::HeaderChanged { column, .. } if column == name),
                "{name}: {error:?}"
            );
        }
    }

    #[test]
    fn a_daily_row_that_does_not_read_is_refused_with_its_line() {
        let good = "2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1,0,1";
        for bad in [
            "12/01/2026,Z (Dec 2026),1,2,1,2,2,0,1,0,1",
            "2026-12-01,,1,2,1,2,2,0,1,0,1",
            "2026-12-01,Z (Dec 2026),x,2,1,2,2,0,1,0,1",
            "2026-12-01,Z (Dec 2026),1,2,1,2,2,,1,0,1",
            "2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1.5,0,1",
            "2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1,-1,1",
            "2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1,0,",
            "2026-12-01,Z (Dec 2026),1,2,1,2,2,0,1,0",
        ] {
            let error = daily(&format!("{good}\n{bad}\n")).unwrap_err();
            assert!(
                matches!(&error, CboeError::Decode { line: Some(3), .. }),
                "{bad:?}: {error:?}"
            );
        }
    }

    const FINAL: &str = "Product,Symbol,Duration Type,Expiration Date,Price\n\
                         VX,VX/X6,Monthly,2026-11-18,24.25\n\
                         VXM,VXM/X6,Monthly,2026-11-18,24.25\n\
                         VX,VX48/Z6,Weekly,2026-12-01,20.78\n";

    const LISTED: &str = "Product,Symbol,Expiration Date,Price\n\
                          VX,VX48/Z6,2026-12-01,20.78\n\
                          VX,VX/Z6,2026-12-16,19.5987\n\
                          VA,VA/Z6,2026-12-16,5\n\
                          VX,VX01/F7,2027-01-06,\n";

    #[test]
    fn the_final_settlements_keep_vx_rows_with_their_kind() {
        let settled = parse_final_settlements(URL, FINAL.as_bytes()).unwrap();
        assert_eq!(settled.len(), 2);
        assert_eq!(settled[0].symbol, "VX/X6");
        assert_eq!(settled[0].kind, VxKind::Monthly);
        assert_eq!(settled[0].expiry, date(2026, 11, 18));
        assert_eq!(settled[0].status, VxStatus::Settled);
        assert_eq!(settled[0].price, Some(dec!(24.25)));
        assert_eq!(settled[1].kind, VxKind::Weekly);
    }

    #[test]
    fn the_listed_contracts_take_their_kind_from_the_symbol() {
        let listed = parse_listed(URL, LISTED.as_bytes()).unwrap();
        let kinds: Vec<_> = listed.iter().map(|c| (c.symbol.as_str(), c.kind)).collect();
        assert_eq!(
            kinds,
            [
                ("VX48/Z6", VxKind::Weekly),
                ("VX/Z6", VxKind::Monthly),
                ("VX01/F7", VxKind::Weekly)
            ]
        );
        assert!(listed.iter().all(|c| c.status == VxStatus::Listed));
        assert_eq!(listed[1].price, Some(dec!(19.5987)));
        assert_eq!(listed[2].price, None);
    }

    #[test]
    fn a_listing_row_that_does_not_read_is_refused_with_its_line() {
        for row in [
            "VX,VX/Z6,Quarterly,2026-12-16,1",
            "VX,VX/Z6,Monthly,12/16/2026,1",
            "VX,VX/Z6,Monthly,2026-12-16,x",
            "VX,XV/Z6,Monthly,2026-12-16,1",
            "VX,VX/Z6,Monthly,2026-12-16",
        ] {
            let body = format!("Product,Symbol,Duration Type,Expiration Date,Price\n{row}\n");
            let error = parse_final_settlements(URL, body.as_bytes()).unwrap_err();
            assert!(
                matches!(&error, CboeError::Decode { line: Some(2), .. }),
                "{row:?}: {error:?}"
            );
        }
        for row in [
            "VX,VXW/Z6,2026-12-16,1",
            "VX,VX123/Z6,2026-12-16,1",
            "VX,VXZ6,2026-12-16,1",
            "VX,VX/Z6 ,x,1",
        ] {
            let body = format!("Product,Symbol,Expiration Date,Price\n{row}\n");
            let error = parse_listed(URL, body.as_bytes()).unwrap_err();
            assert!(
                matches!(&error, CboeError::Decode { line: Some(2), .. }),
                "{row:?}: {error:?}"
            );
        }
    }

    #[test]
    fn a_listing_header_missing_a_column_is_refused_by_name() {
        let error =
            parse_final_settlements(URL, b"Product,Symbol,Expiration Date,Price\n").unwrap_err();
        assert!(
            matches!(&error, CboeError::HeaderChanged { column, .. } if column == "Duration Type"),
            "{error:?}"
        );
        let error = parse_listed(URL, b"Product,Symbol,Expiration Date\n").unwrap_err();
        assert!(
            matches!(&error, CboeError::HeaderChanged { column, .. } if column == "Price"),
            "{error:?}"
        );
    }

    #[test]
    fn the_lists_merge_sorted_with_a_settled_contract_taken_from_the_final_settlements() {
        let settled = parse_final_settlements(URL, FINAL.as_bytes()).unwrap();
        let listed = parse_listed(URL, LISTED.as_bytes()).unwrap();
        let merged = merge(URL, URL, settled, listed).unwrap();
        let rows: Vec<_> = merged
            .iter()
            .map(|c| (c.expiry, c.symbol.as_str(), c.status))
            .collect();
        assert_eq!(
            rows,
            [
                (date(2026, 11, 18), "VX/X6", VxStatus::Settled),
                (date(2026, 12, 1), "VX48/Z6", VxStatus::Settled),
                (date(2026, 12, 16), "VX/Z6", VxStatus::Listed),
                (date(2027, 1, 6), "VX01/F7", VxStatus::Listed),
            ]
        );
    }

    #[test]
    fn a_contract_twice_in_one_list_is_one_if_identical_and_refused_if_not() {
        let twice = "Product,Symbol,Expiration Date,Price\n\
                     VX,VX/Z6,2026-12-16,19.5\nVX,VX/Z6,2026-12-16,19.5\n";
        let listed = parse_listed(URL, twice.as_bytes()).unwrap();
        assert_eq!(merge(URL, URL, Vec::new(), listed).unwrap().len(), 1);
        let differ = "Product,Symbol,Expiration Date,Price\n\
                      VX,VX/Z6,2026-12-16,19.5\nVX,VX/Z6,2026-12-16,19.6\n";
        let listed = parse_listed(URL, differ.as_bytes()).unwrap();
        assert!(matches!(
            merge("final", "listed", Vec::new(), listed),
            Err(CboeError::Decode { line: None, url, .. }) if url == "listed"
        ));
    }
}
