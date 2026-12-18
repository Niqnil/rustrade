//! Live checks against Alpha Vantage.
//!
//! `#[ignore]`d: they reach alphavantage.co with the key in `ALPHA_VANTAGE_API_KEY`. Run with
//! `cargo test -p rustrade-data --features alpha-vantage --test alpha_vantage_live -- --ignored --test-threads=1`.
//!
//! Five requests in all, of a free key's 25 a day. The checks assert shapes only: Alpha Vantage's
//! data is for personal, non-commercial use (<https://www.alphavantage.co/terms_of_service/>), so
//! nothing here prints or keeps it.
//!
//! When `ALPHA_VANTAGE_ALLOWANCE_FILE` names a file, the requests are counted through a
//! [`RequestAllowance`] on it, with a 24-hour window and a limit of 25, so other programs counting
//! the same key's requests in that file see them. The test then checks that the five requests fit
//! the allowance before it sends the first, and fails without sending any if they do not. Unset or
//! empty, nothing is counted.

#![cfg(feature = "alpha-vantage")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::StreamExt;
use jiff::tz::Offset;
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use rustrade_data::{
    dividends::DividendProvider,
    earnings::{EarningsProvider, ReleaseStatus, ReleaseTiming, nearest_month_end},
    exchange::{
        allowance::RequestAllowance,
        alpha_vantage::{AlphaVantageClient, CalendarHorizon},
    },
};
use rustrade_instrument::corporate_action::SplitAdjustmentKind;
use rustrade_integration::corporate_action::{CorporateActionFilter, StockSplitSource};
use std::{num::NonZeroU32, time::Duration};

/// The requests [`every_endpoint_reads_live`] sends.
const REQUESTS: u32 = 5;

/// A client on the key in `ALPHA_VANTAGE_API_KEY`, counting its requests through the allowance
/// file `ALPHA_VANTAGE_ALLOWANCE_FILE` names, if it names one; see the module documentation.
async fn client() -> AlphaVantageClient {
    let key = std::env::var("ALPHA_VANTAGE_API_KEY")
        .expect("ALPHA_VANTAGE_API_KEY must hold an Alpha Vantage API key");
    let client = AlphaVantageClient::new(&key).unwrap();
    let Some(path) =
        std::env::var_os("ALPHA_VANTAGE_ALLOWANCE_FILE").filter(|path| !path.is_empty())
    else {
        return client;
    };

    let day = Duration::from_secs(24 * 60 * 60);
    let free_key = NonZeroU32::new(25).unwrap();
    // Opening reads the file under its lock: blocking I/O, kept off the runtime's threads.
    let allowance =
        tokio::task::spawn_blocking(move || RequestAllowance::open(path, free_key, day))
            .await
            .unwrap()
            .expect(
                "ALPHA_VANTAGE_ALLOWANCE_FILE must name an allowance file with a 24-hour window",
            );
    let remaining = allowance
        .remaining()
        .await
        .expect("ALPHA_VANTAGE_ALLOWANCE_FILE must stay readable");
    assert!(
        remaining >= REQUESTS,
        "the allowance has {remaining} of {free_key} requests left in its 24-hour window, and this \
         test sends {REQUESTS}"
    );
    client.with_allowance(allowance)
}

fn is_month_end(date: Date) -> bool {
    nearest_month_end(date) == date
}

/// One test, so one client and one pace cover every request: separate clients would send
/// back to back, and Alpha Vantage refuses a free key's second request within a second.
#[tokio::test]
#[ignore = "reaches alphavantage.co; needs ALPHA_VANTAGE_API_KEY"]
async fn every_endpoint_reads_live() {
    let client = client().await;

    // Apple's history: reported after the close for years, with month-end periods.
    let releases = client.earnings_history("AAPL").await.unwrap();
    assert!(releases.len() > 100, "{} releases", releases.len());
    assert!(releases.windows(2).all(|w| w[0].date <= w[1].date));
    assert!(releases.iter().all(|r| r.symbol == "AAPL"
        && r.status == ReleaseStatus::Reported
        && r.source.provider == EarningsProvider::AlphaVantage
        && is_month_end(r.fiscal_period_end)
        && r.fiscal_period_end < r.date
        && r.known_at <= r.source.observed_at));
    let recent: Vec<_> = releases.iter().filter(|r| r.date.year() >= 2020).collect();
    assert!(recent.len() >= 20, "{} since 2020", recent.len());
    assert!(recent.iter().all(|r| r.timing == ReleaseTiming::AfterClose));

    // The full calendar: unconfirmed dates from yesterday on, with month-end periods.
    let all = client
        .earnings_calendar(None, CalendarHorizon::ThreeMonths)
        .await
        .unwrap();
    assert!(all.len() > 100, "{} releases", all.len());
    let yesterday = Offset::UTC
        .to_datetime(Timestamp::now())
        .date()
        .yesterday()
        .unwrap();
    assert!(all.iter().all(|r| r.status == ReleaseStatus::Unknown
        && r.known_at == r.source.observed_at
        && is_month_end(r.fiscal_period_end)
        && r.date >= yesterday));
    assert!(all.windows(2).all(|w| w[0].date <= w[1].date));
    assert!(all.iter().any(|r| r.timing == ReleaseTiming::BeforeOpen));
    assert!(all.iter().any(|r| r.timing == ReleaseTiming::AfterClose));

    // The last company in the list, asked for alone, has the same release.
    let last = all.last().unwrap();
    let one = client
        .earnings_calendar(Some(last.symbol.as_str()), CalendarHorizon::ThreeMonths)
        .await
        .unwrap();
    assert!(
        one.iter()
            .any(|r| r.key() == last.key() && r.date == last.date),
        "{} releases for the symbol",
        one.len()
    );

    // Apple's dividends: quarterly since 2012, declared dates since 2016, none paying nothing.
    let dividends = client.dividends("AAPL").await.unwrap();
    assert!(dividends.len() > 40, "{} dividends", dividends.len());
    assert!(dividends.windows(2).all(|w| w[0].ex_date < w[1].ex_date));
    assert!(dividends.iter().all(|d| {
        d.symbol == "AAPL"
            && d.amount > Decimal::ZERO
            && d.source.provider == DividendProvider::AlphaVantage
            && d.known_at <= d.source.observed_at
            && d.declaration_date
                .is_none_or(|declared| declared <= d.ex_date)
    }));
    let recent: Vec<_> = dividends
        .iter()
        .filter(|d| d.ex_date.year() >= 2020)
        .collect();
    assert!(recent.len() >= 20, "{} since 2020", recent.len());
    assert!(recent.iter().all(|d| d.declaration_date.is_some()));

    // Apple's splits: several, oldest first, all whole-number forward splits.
    let filter = CorporateActionFilter::new(vec!["AAPL".into()], None, None);
    let splits: Vec<_> = client
        .fetch_splits(&filter)
        .map(Result::unwrap)
        .collect()
        .await;
    assert!(splits.len() >= 4, "{} splits", splits.len());
    assert!(
        splits
            .windows(2)
            .all(|w| w[0].effective_date < w[1].effective_date)
    );
    assert!(splits.iter().all(|s| s.instrument == "AAPL"
        && s.kind.split_kind() == Some(SplitAdjustmentKind::Standard)
        && s.effective_date.is_some()));
}
