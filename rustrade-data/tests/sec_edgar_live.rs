//! Live checks against SEC EDGAR.
//!
//! `#[ignore]`d: they reach sec.gov, and SEC requires a declared User-Agent, read here from
//! `SEC_EDGAR_USER_AGENT` (a name and a contact email). Run with
//! `cargo test -p rustrade-data --features sec-edgar --test sec_edgar_live -- --ignored`.
//!
//! About 20 requests in all, paced under SEC's limit.

#![cfg(feature = "sec-edgar")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::civil::{Date, Weekday};
use jiff::tz::Offset;
use rustrade_data::{
    earnings::{EarningsProvider, ReleaseStatus, ReleaseTiming},
    exchange::sec_edgar::{Cik, SecEdgarClient, SecEdgarError},
};

fn client() -> SecEdgarClient {
    let user_agent = std::env::var("SEC_EDGAR_USER_AGENT")
        .expect("SEC_EDGAR_USER_AGENT must hold a name and a contact email");
    SecEdgarClient::new(&user_agent).unwrap()
}

fn date(y: i16, m: i8, d: i8) -> Date {
    jiff::civil::date(y, m, d)
}

#[tokio::test]
#[ignore = "reaches sec.gov; needs SEC_EDGAR_USER_AGENT"]
async fn the_ticker_list_maps_large_issuers_to_their_ciks() {
    let tickers = client().company_tickers().await.unwrap();
    assert!(tickers.len() > 5_000, "{} tickers", tickers.len());
    let cik = |symbol: &str| tickers.iter().find(|t| t.ticker == symbol).map(|t| t.cik);
    assert_eq!(cik("AAPL"), Some(Cik::new(320_193)));
    assert_eq!(cik("MSFT"), Some(Cik::new(789_019)));
}

#[tokio::test]
#[ignore = "reaches sec.gov; needs SEC_EDGAR_USER_AGENT"]
async fn two_years_of_a_large_issuer_are_eight_releases_one_per_quarter() {
    // Apple: fiscal year ends late September, 52/53-week quarters, releases after the close.
    let releases = client()
        .earnings_releases(
            &[Cik::new(320_193)],
            "AAPL",
            date(2024, 1, 1),
            date(2025, 12, 31),
        )
        .await
        .unwrap();
    assert_eq!(releases.len(), 8, "{releases:#?}");
    for pair in releases.windows(2) {
        let gap = pair[1].fiscal_period_end - pair[0].fiscal_period_end;
        assert!((80..=100).contains(&gap.get_days()), "{pair:#?}");
    }
    for release in &releases {
        assert_eq!(release.symbol, "AAPL");
        assert_eq!(release.status, ReleaseStatus::Reported);
        assert_eq!(release.timing, ReleaseTiming::AfterClose, "{release:#?}");
        assert_eq!(release.source.provider, EarningsProvider::SecEdgar);
        assert!(release.source.record_id.is_some());
        // Apple's periods end on a Saturday; the release follows within about five weeks.
        assert_eq!(
            release.fiscal_period_end.weekday(),
            Weekday::Saturday,
            "{release:#?}"
        );
        let lead = release.date - release.fiscal_period_end;
        assert!((20..=45).contains(&lead.get_days()), "{release:#?}");
        assert_eq!(
            Offset::UTC.to_datetime(release.known_at).date(),
            release.date
        );
        assert!(release.known_at <= release.source.observed_at);
    }
}

#[tokio::test]
#[ignore = "reaches sec.gov; needs SEC_EDGAR_USER_AGENT"]
async fn releases_whose_header_page_is_gone_are_dated_from_the_index() {
    // SEC answers 404 for the header page of filings before about June 2014. Apple's 2013
    // releases, with the acceptance times their full submissions' SEC headers give (New York),
    // as UTC instants.
    let releases = client()
        .earnings_releases(
            &[Cik::new(320_193)],
            "AAPL",
            date(2013, 1, 1),
            date(2013, 12, 31),
        )
        .await
        .unwrap();
    let summary: Vec<_> = releases
        .iter()
        .map(|r| (r.fiscal_period_end, r.known_at.to_string()))
        .collect();
    assert_eq!(
        summary,
        vec![
            (date(2012, 12, 29), "2013-01-23T21:31:00Z".to_owned()),
            (date(2013, 3, 30), "2013-04-23T20:31:10Z".to_owned()),
            (date(2013, 6, 29), "2013-07-23T20:30:58Z".to_owned()),
            (date(2013, 9, 28), "2013-10-28T20:31:08Z".to_owned()),
        ],
        "{releases:#?}"
    );
    for release in &releases {
        assert_eq!(release.timing, ReleaseTiming::AfterClose, "{release:#?}");
    }
}

#[tokio::test]
#[ignore = "reaches sec.gov; needs SEC_EDGAR_USER_AGENT"]
async fn an_issuer_furnishing_quarterly_figures_under_item_2_02_gets_its_results_release() {
    // Tesla furnishes its quarterly production and deliveries figures under Item 2.02 early in
    // each quarter, before its results: only the results, after the close, may come back.
    let releases = client()
        .earnings_releases(
            &[Cik::new(1_318_605)],
            "TSLA",
            date(2025, 1, 1),
            date(2025, 12, 31),
        )
        .await
        .unwrap();
    assert_eq!(releases.len(), 4, "{releases:#?}");
    for release in &releases {
        assert_eq!(release.timing, ReleaseTiming::AfterClose, "{release:#?}");
        assert!(release.date.day() > 10, "{release:#?}");
    }
}

#[tokio::test]
#[ignore = "reaches sec.gov; needs SEC_EDGAR_USER_AGENT"]
async fn a_foreign_private_issuer_is_refused() {
    // Taiwan Semiconductor files 20-F and 6-K reports.
    let tickers = client().company_tickers().await.unwrap();
    let tsm = tickers.iter().find(|t| t.ticker == "TSM").unwrap().cik;
    let error = client()
        .earnings_releases(&[tsm], "TSM", date(2025, 1, 1), date(2025, 12, 31))
        .await
        .unwrap_err();
    assert_eq!(error, SecEdgarError::ForeignPrivateIssuer { cik: tsm });
}

#[tokio::test]
#[ignore = "reaches sec.gov; needs SEC_EDGAR_USER_AGENT"]
async fn a_reorganised_issuer_reads_across_its_two_ciks_and_reports_the_gap_with_one() {
    // ExxonMobil reorganised under a new holding company on 2026-07-01: SEC maps XOM to the
    // holding company's new CIK, and every earlier release is under the old one.
    let (old, new) = (Cik::new(34_088), Cik::new(2_115_436));
    let client = client();

    let error = client
        .earnings_releases(&[new], "XOM", date(2026, 1, 1), date(2026, 9, 30))
        .await
        .unwrap_err();
    let SecEdgarError::SuccessionGap {
        cik,
        notice_filed_on,
        ..
    } = error
    else {
        panic!("expected a succession gap, got {error:?}");
    };
    assert_eq!((cik, notice_filed_on), (new, date(2026, 7, 1)));

    let since = client
        .earnings_releases(&[new], "XOM", notice_filed_on, date(2026, 9, 30))
        .await
        .unwrap();
    let both = client
        .earnings_releases(&[new, old], "XOM", date(2026, 1, 1), date(2026, 9, 30))
        .await
        .unwrap();
    let periods = |releases: &[rustrade_data::earnings::EarningsRelease]| {
        releases
            .iter()
            .map(|r| r.fiscal_period_end)
            .collect::<Vec<_>>()
    };
    assert_eq!(periods(&since), [date(2026, 6, 30)], "{since:#?}");
    assert_eq!(
        periods(&both),
        [date(2025, 12, 31), date(2026, 3, 31), date(2026, 6, 30)],
        "{both:#?}"
    );
}
