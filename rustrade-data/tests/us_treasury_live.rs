//! Live checks against Treasury's server.
//!
//! `#[ignore]`d: they reach home.treasury.gov. No key is needed. Run with
//! `cargo test -p rustrade-data --features us-treasury --test us_treasury_live -- --ignored`.
//!
//! Eight requests in all (a manifest and the files for each of three ranges). The checks assert the shapes this client relies on, which the mocked
//! tests cannot: that Treasury serves the manifest and files to this client, and that their
//! formats still read.

#![cfg(feature = "us-treasury")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::civil::date;
use rustrade_data::exchange::us_treasury::{Tenor, UsTreasuryClient};

/// One test, so one client and one pace cover every request.
#[tokio::test]
#[ignore = "reaches home.treasury.gov"]
async fn the_series_reads_across_file_formats() {
    let client = UsTreasuryClient::new().unwrap();

    // The turn of the century: the 1990s and 2000s files, both with two-digit years.
    let turn = client
        .par_yield_curve(date(1999, 12, 28)..=date(2000, 1, 5))
        .await
        .unwrap();
    assert!(turn.iter().any(|curve| curve.date.year() == 1999));
    assert!(turn.iter().any(|curve| curve.date.year() == 2000));
    assert!(turn.windows(2).all(|pair| pair[0].date < pair[1].date));
    for curve in &turn {
        // No 1 Mo yet; the 30 Yr was still published.
        assert_eq!(curve.get(Tenor::MONTH_1), None, "{}", curve.date);
        assert!(curve.get(Tenor::YEAR_30).is_some(), "{}", curve.date);
    }

    // The 2023/2024 boundary: the lower-case 2020-2023 file and the quoted, newest-first 2024 one.
    let recent = client
        .par_yield_curve(date(2023, 12, 27)..=date(2024, 1, 4))
        .await
        .unwrap();
    assert!(recent.iter().any(|curve| curve.date.year() == 2023));
    assert!(recent.iter().any(|curve| curve.date.year() == 2024));
    assert!(recent.windows(2).all(|pair| pair[0].date < pair[1].date));
    for curve in &recent {
        assert!(curve.get(Tenor::MONTH_4).is_some(), "{}", curve.date);
        assert!(curve.known_at <= curve.observed_at);
    }

    // The year 2026 has the 1.5 Mo column.
    let this_year = client
        .par_yield_curve(date(2026, 3, 2)..=date(2026, 3, 6))
        .await
        .unwrap();
    assert_eq!(this_year.len(), 5);
    assert!(this_year.iter().all(|curve| curve.len() == 14));
    assert!(
        this_year
            .iter()
            .all(|curve| curve.get(Tenor::MONTH_1_5).is_some())
    );
}
