//! Live checks against Cboe's servers.
//!
//! `#[ignore]`d: they reach cboe.com. No key is needed. Run with
//! `cargo test -p rustrade-data --features cboe --test cboe_live -- --ignored`.
//!
//! Seven requests in all. The checks assert the shapes this client relies on, which the mocked
//! tests cannot: that Cboe serves each file to this client, that their formats still read, and
//! that a missing contract file is told apart from a refusal. Nothing read is kept: Cboe's terms
//! allow personal non-commercial use only.

#![cfg(feature = "cboe")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::civil::date;
use rustrade_data::exchange::cboe::{CboeClient, CboeError, CboeIndex, VxKind, VxStatus};

/// One test, so one client and one pace cover every request.
#[tokio::test]
#[ignore = "reaches cboe.com"]
async fn cboes_files_read() {
    let client = CboeClient::new().unwrap();

    // The VIX history: OHLC, from 1990, oldest first.
    let vix = client.index_history(&CboeIndex::VIX).await.unwrap();
    assert_eq!(vix[0].date, date(1990, 1, 2));
    assert!(vix.windows(2).all(|pair| pair[0].date < pair[1].date));
    assert!(
        vix.iter()
            .all(|day| day.open.is_some() && day.known_at <= day.observed_at)
    );

    // A close-only history.
    let vvix = client
        .index_history(&"VVIX".parse().unwrap())
        .await
        .unwrap();
    assert!(vvix.iter().all(|day| day.open.is_none()));

    // Both lists: settled and listed contracts, monthly and weekly.
    let contracts = client.vx_expirations().await.unwrap();
    for status in [VxStatus::Settled, VxStatus::Listed] {
        for kind in [VxKind::Monthly, VxKind::Weekly] {
            assert!(
                contracts
                    .iter()
                    .any(|c| c.status == status && c.kind == kind),
                "{status:?} {kind:?}"
            );
        }
    }
    assert!(
        contracts
            .windows(2)
            .all(|pair| pair[0].expiry <= pair[1].expiry)
    );
    // A holiday-moved expiry, read from the list: May 2026 settled on Tuesday the 19th.
    assert!(
        contracts
            .iter()
            .any(|c| c.symbol == "VX/K6" && c.expiry == date(2026, 5, 19))
    );

    // The latest settled monthly's daily file, ending on its expiry.
    let settled = contracts
        .iter()
        .rfind(|c| c.status == VxStatus::Settled && c.kind == VxKind::Monthly)
        .unwrap();
    let days = client.vx_daily(settled.expiry).await.unwrap();
    assert!(days.iter().all(|day| day.expiry == settled.expiry));
    assert!(days.iter().any(|day| day.settle.is_some()));

    // A 2013 file: no settlements.
    let early = client.vx_daily(date(2013, 1, 16)).await.unwrap();
    assert!(!early.is_empty());
    assert!(early.iter().all(|day| day.settle.is_none()));

    // A day that is no contract's expiry: not found, not blocked.
    let error = client.vx_daily(date(2026, 11, 25)).await.unwrap_err();
    assert!(matches!(error, CboeError::NotFound { .. }), "{error:?}");
}
