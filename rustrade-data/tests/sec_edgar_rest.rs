//! SEC EDGAR client against a mocked SEC (`wiremock`, no network). Every filing here is synthetic.
//!
//! The tests pin what the client requests (paths, the declared User-Agent, which index pages it
//! reads, and that it reads no filing itself) and how it turns a filing index into earnings
//! releases.

#![cfg(feature = "sec-edgar")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::{Timestamp, civil::Date};
use rustrade_data::{
    earnings::{EarningsProvider, ReleaseStatus, ReleaseTiming},
    exchange::sec_edgar::{Cik, CompanyTicker, SecEdgarClient, SecEdgarError},
};
use rustrade_instrument::{
    calendar::{CalendarError, DailySession, Session, SessionCalendar, SessionDates},
    zone,
};
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path, path_regex},
};

const USER_AGENT: &str = "Test Suite tests@example.com";
const CIK: Cik = Cik::new(1234);

fn date(y: i16, m: i8, d: i8) -> Date {
    jiff::civil::date(y, m, d)
}

async fn client(server: &MockServer) -> SecEdgarClient {
    SecEdgarClient::new(USER_AGENT)
        .unwrap()
        .with_base_urls(&server.uri(), &server.uri())
        .unwrap()
}

/// One filing of a synthetic index: (accession, form, filing date, report date, items).
type Row<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str);

/// The acceptance times the index gives some filings, by accession (UTC, as SEC writes them).
/// Every other filing is accepted at 12:00 UTC on its filing date.
type Accepted<'a> = &'a [(&'a str, &'a str)];

fn columns(rows: &[Row<'_>], accepted: Accepted<'_>) -> Value {
    let acceptance = |row: &Row<'_>| {
        accepted
            .iter()
            .find(|(accession, _)| *accession == row.0)
            .map_or_else(
                || format!("{}T12:00:00.000Z", row.2),
                |(_, at)| (*at).to_owned(),
            )
    };
    json!({
        "accessionNumber": rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        "form": rows.iter().map(|r| r.1).collect::<Vec<_>>(),
        "filingDate": rows.iter().map(|r| r.2).collect::<Vec<_>>(),
        "reportDate": rows.iter().map(|r| r.3).collect::<Vec<_>>(),
        "items": rows.iter().map(|r| r.4).collect::<Vec<_>>(),
        "acceptanceDateTime": rows.iter().map(acceptance).collect::<Vec<_>>(),
        "primaryDocument": rows.iter().map(|_| "doc.htm").collect::<Vec<_>>(),
    })
}

fn submissions(recent: &[Row<'_>], pages: Value, accepted: Accepted<'_>) -> Value {
    json!({
        "cik": CIK.get().to_string(),
        "name": "Synthetic Corp",
        "tickers": ["XYZ"],
        "fiscalYearEnd": "1231",
        "filings": { "recent": columns(recent, accepted), "files": pages },
    })
}

async fn mount_submissions(server: &MockServer, body: Value) {
    mount_submissions_of(server, CIK, body).await;
}

async fn mount_submissions_of(server: &MockServer, cik: Cik, body: Value) {
    Mock::given(method("GET"))
        .and(path(format!("/submissions/CIK{cik}.json")))
        .and(header("user-agent", USER_AGENT))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(1)
        .mount(server)
        .await;
}

/// Fails the test if the client requests anything from the filing archive: a release's dates
/// come from the index alone.
async fn refuse_archive(server: &MockServer) {
    Mock::given(path_regex("^/Archives/"))
        .respond_with(ResponseTemplate::new(404))
        .expect(0)
        .mount(server)
        .await;
}

/// A year of a synthetic issuer: quarterly figures furnished under Item 2.02 early in each
/// quarter, then the results release, then the report.
const YEAR: [Row<'static>; 9] = [
    (
        "0000001234-26-000009",
        "10-Q",
        "2026-07-24",
        "2026-06-30",
        "",
    ),
    (
        "0000001234-26-000008",
        "8-K",
        "2026-07-14",
        "2026-07-14",
        "2.02,9.01",
    ),
    (
        "0000001234-26-000007",
        "8-K",
        "2026-07-02",
        "2026-07-02",
        "2.02,9.01",
    ),
    (
        "0000001234-26-000006",
        "8-K",
        "2026-05-20",
        "2026-05-20",
        "5.07",
    ),
    (
        "0000001234-26-000005",
        "10-Q",
        "2026-04-24",
        "2026-03-31",
        "",
    ),
    (
        "0000001234-26-000004",
        "8-K",
        "2026-04-22",
        "2026-04-22",
        "2.02,9.01",
    ),
    (
        "0000001234-26-000003",
        "10-K",
        "2026-02-10",
        "2025-12-31",
        "",
    ),
    (
        "0000001234-26-000002",
        "8-K",
        "2026-01-28",
        "2026-01-28",
        "2.02,9.01",
    ),
    (
        "0000001234-26-000001",
        "8-K",
        "2026-01-05",
        "2026-01-02",
        "2.02,9.01",
    ),
];

/// When the index says `YEAR`'s results releases were accepted: after the close in winter
/// (16:30:05 New York, UTC-5), during the session (12:00, UTC-4), before the open in summer
/// (06:30:38, UTC-4).
const YEAR_ACCEPTED: Accepted<'static> = &[
    ("0000001234-26-000002", "2026-01-28T21:30:05.000Z"),
    ("0000001234-26-000004", "2026-04-22T16:00:00.000Z"),
    ("0000001234-26-000008", "2026-07-14T10:30:38.000Z"),
];

#[tokio::test]
async fn each_period_gets_its_latest_results_8k_dated_by_its_acceptance() {
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, json!([]), YEAR_ACCEPTED)).await;
    refuse_archive(&server).await;

    let before = Timestamp::now();
    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 1, 1), date(2026, 12, 31))
        .await
        .unwrap();
    let after = Timestamp::now();

    let summary: Vec<_> = releases
        .iter()
        .map(|r| (r.fiscal_period_end, r.date, r.timing, r.known_at))
        .collect();
    assert_eq!(
        summary,
        vec![
            (
                date(2025, 12, 31),
                date(2026, 1, 28),
                ReleaseTiming::AfterClose,
                "2026-01-28T21:30:05Z".parse::<jiff::Timestamp>().unwrap(),
            ),
            (
                date(2026, 3, 31),
                date(2026, 4, 22),
                ReleaseTiming::DuringSession,
                "2026-04-22T16:00:00Z".parse::<jiff::Timestamp>().unwrap(),
            ),
            (
                date(2026, 6, 30),
                date(2026, 7, 14),
                ReleaseTiming::BeforeOpen,
                "2026-07-14T10:30:38Z".parse::<jiff::Timestamp>().unwrap(),
            ),
        ]
    );
    for release in &releases {
        assert_eq!(release.symbol, "XYZ");
        assert_eq!(release.status, ReleaseStatus::Reported);
        assert_eq!(release.source.provider, EarningsProvider::SecEdgar);
        assert_eq!(release.source.updated_at, None);
        assert!(release.source.observed_at >= before && release.source.observed_at <= after);
    }
    assert_eq!(
        releases[2].source.record_id.as_deref(),
        Some("0000001234-26-000008")
    );
}

/// The US regular session in `zone`, closing at 11:00 on 2026-04-22 (a synthetic early close).
fn calendar(zone: jiff::tz::TimeZone) -> DailySession {
    let time = |h, m| jiff::civil::time(h, m, 0, 0);
    DailySession::new(time(9, 30), time(16, 0), zone)
        .unwrap()
        .with_dates(
            SessionDates::new([], [date(2026, 4, 22)]).unwrap(),
            Some(time(11, 0)),
        )
        .unwrap()
}

/// April's release, at 12:00 New York time, comes after that day's early close.
#[tokio::test]
async fn a_session_calendar_times_each_release_against_its_own_day() {
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, json!([]), YEAR_ACCEPTED)).await;

    let releases = client(&server)
        .await
        .with_session_calendar(Arc::new(calendar(zone::new_york().clone())))
        .unwrap()
        .earnings_releases(&[CIK], "XYZ", date(2026, 1, 1), date(2026, 12, 31))
        .await
        .unwrap();

    let timings: Vec<_> = releases.iter().map(|r| (r.date, r.timing)).collect();
    assert_eq!(
        timings,
        vec![
            (date(2026, 1, 28), ReleaseTiming::AfterClose),
            (date(2026, 4, 22), ReleaseTiming::AfterClose),
            (date(2026, 7, 14), ReleaseTiming::BeforeOpen),
        ]
    );
}

/// A calendar that knows no date after June 2026.
#[derive(Debug)]
struct UntilJune(DailySession);

impl SessionCalendar for UntilJune {
    fn zone(&self) -> &jiff::tz::TimeZone {
        self.0.zone()
    }

    fn session_on(&self, day: Date) -> Result<Option<Session>, CalendarError> {
        if day > date(2026, 6, 30) {
            return Err(CalendarError::out_of_range(day));
        }
        self.0.session_on(day)
    }
}

/// A release the calendar cannot time fails the read rather than being timed by another rule; one
/// outside the range does not.
#[tokio::test]
async fn a_release_the_calendar_cannot_time_fails_the_read() {
    for (to, fails) in [(date(2026, 7, 14), true), (date(2026, 7, 13), false)] {
        let server = MockServer::start().await;
        mount_submissions(&server, submissions(&YEAR, json!([]), YEAR_ACCEPTED)).await;
        let result = client(&server)
            .await
            .with_session_calendar(Arc::new(UntilJune(calendar(zone::new_york().clone()))))
            .unwrap()
            .earnings_releases(&[CIK], "XYZ", date(2026, 1, 1), to)
            .await;
        if !fails {
            assert_eq!(result.unwrap().len(), 2);
            continue;
        }
        let error = result.unwrap_err();
        assert_eq!(
            error,
            SecEdgarError::SessionCalendar {
                accession_number: "0000001234-26-000008".to_owned(),
                released_at: "2026-07-14T10:30:38Z".parse().unwrap(),
                source: CalendarError::out_of_range(date(2026, 7, 14)),
            }
        );
        assert!(!error.is_transient());
    }
}

/// Releases are dated in New York, so a calendar in another zone is refused, one that agrees with
/// it for half the year included. Another name for the same time is not.
#[test]
fn a_calendar_off_new_york_time_is_refused() {
    let with_zone = |zone| {
        SecEdgarClient::new(USER_AGENT)
            .unwrap()
            .with_session_calendar(Arc::new(calendar(zone)))
    };
    let named = |name| jiff::tz::TimeZone::get(name).unwrap();
    let fixed = |hours| jiff::tz::TimeZone::fixed(jiff::tz::offset(hours));
    for zone in [named("Europe/London"), fixed(-5), fixed(-4)] {
        let refused = with_zone(zone.clone());
        assert!(
            matches!(refused, Err(SecEdgarError::InvalidInput { .. })),
            "{zone:?}: {refused:?}"
        );
    }
    for zone in [named("America/New_York"), named("US/Eastern")] {
        assert!(with_zone(zone.clone()).is_ok(), "{zone:?}");
    }
}

#[tokio::test]
async fn releases_outside_the_range_are_dropped_by_their_date() {
    // Range: 2026-04-01 to 2026-07-13. January's release was filed before it; April's is in it;
    // July's 8-K is dated 2026-07-14, the day after it.
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, json!([]), YEAR_ACCEPTED)).await;
    refuse_archive(&server).await;

    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 4, 1), date(2026, 7, 13))
        .await
        .unwrap();
    let dates: Vec<_> = releases.iter().map(|r| r.date).collect();
    assert_eq!(dates, vec![date(2026, 4, 22)]);
}

#[tokio::test]
async fn an_evening_filing_dated_the_next_business_day_keeps_its_release_date() {
    // Accepted at 20:30 New York on a Friday, so EDGAR dates the filing Monday. That is 00:30 UTC
    // on Saturday: the release date is the New York day, not the UTC one.
    let rows: [Row<'_>; 2] = [
        (
            "0000001234-26-000020",
            "10-Q",
            "2026-08-10",
            "2026-06-30",
            "",
        ),
        (
            "0000001234-26-000019",
            "8-K",
            "2026-07-20",
            "2026-07-17",
            "2.02,9.01",
        ),
    ];
    let accepted: Accepted<'_> = &[("0000001234-26-000019", "2026-07-18T00:30:00.000Z")];
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&rows, json!([]), accepted)).await;

    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 7, 17), date(2026, 7, 17))
        .await
        .unwrap();
    assert_eq!(releases.len(), 1);
    assert_eq!(releases[0].date, date(2026, 7, 17));
    assert_eq!(releases[0].timing, ReleaseTiming::AfterClose);
    assert_eq!(
        releases[0].known_at,
        "2026-07-18T00:30:00Z".parse::<Timestamp>().unwrap()
    );
    drop(server);

    // A range starting on the Monday the filing is dated: the release, dated Friday, is dropped.
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&rows, json!([]), accepted)).await;
    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 7, 20), date(2026, 7, 24))
        .await
        .unwrap();
    assert_eq!(releases, vec![]);
}

#[tokio::test]
async fn older_pages_are_read_only_when_the_range_reaches_them() {
    let page_name = format!("CIK{CIK}-submissions-001.json");
    let page_rows: [Row<'_>; 2] = [
        (
            "0000001234-20-000002",
            "10-Q",
            "2020-08-05",
            "2020-06-30",
            "",
        ),
        (
            "0000001234-20-000001",
            "8-K",
            "2020-07-21",
            "2020-07-21",
            "2.02,9.01",
        ),
    ];
    let pages = json!([{
        "name": page_name,
        "filingCount": 2,
        "filingFrom": "2020-07-21",
        "filingTo": "2020-08-05",
    }]);

    // A range after the page's last filing date: the page is not requested.
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, pages.clone(), YEAR_ACCEPTED)).await;
    Mock::given(method("GET"))
        .and(path(format!("/submissions/{page_name}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(columns(&page_rows, &[])))
        .expect(0)
        .mount(&server)
        .await;
    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 7, 1), date(2026, 7, 31))
        .await
        .unwrap();
    assert_eq!(releases.len(), 1);
    drop(server);

    // A range reaching back into the page: it is read, and its release paired.
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, pages.clone(), YEAR_ACCEPTED)).await;
    let page_accepted: Accepted<'_> = &[("0000001234-20-000001", "2020-07-21T20:10:00.000Z")];
    Mock::given(method("GET"))
        .and(path(format!("/submissions/{page_name}")))
        .and(header("user-agent", USER_AGENT))
        .respond_with(ResponseTemplate::new(200).set_body_json(columns(&page_rows, page_accepted)))
        .expect(1)
        .mount(&server)
        .await;
    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2020, 7, 1), date(2020, 7, 31))
        .await
        .unwrap();
    let pairs: Vec<_> = releases
        .iter()
        .map(|r| (r.fiscal_period_end, r.date))
        .collect();
    assert_eq!(pairs, vec![(date(2020, 6, 30), date(2020, 7, 21))]);
    drop(server);

    // A range starting on the page's last filing date: the page is read.
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, pages, YEAR_ACCEPTED)).await;
    Mock::given(method("GET"))
        .and(path(format!("/submissions/{page_name}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(columns(&page_rows, &[])))
        .expect(1)
        .mount(&server)
        .await;
    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2020, 8, 5), date(2020, 8, 31))
        .await
        .unwrap();
    assert_eq!(releases, vec![]);
}

#[tokio::test]
async fn a_foreign_private_issuer_is_refused() {
    let rows: [Row<'_>; 2] = [
        ("0000001234-26-000002", "6-K", "2026-05-01", "", ""),
        (
            "0000001234-26-000001",
            "20-F",
            "2026-04-01",
            "2025-12-31",
            "",
        ),
    ];
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&rows, json!([]), &[])).await;
    let error = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 1, 1), date(2026, 12, 31))
        .await
        .unwrap_err();
    assert_eq!(error, SecEdgarError::ForeignPrivateIssuer { cik: CIK });
}

/// A company that moved to the holding company `NEW` on 2026-04-23, as the notice `NOTICE`
/// there says. Its year-end and first-quarter releases are under `CIK`, the first-quarter report
/// under `NEW`, the second quarter's release under `NEW`, and its report filed jointly by both.
const NEW: Cik = Cik::new(5678);
const NOTICE: &str = "0000005678-26-000001";
const OLD_ROWS: [Row<'static>; 5] = [
    (
        "0000001234-26-000009",
        "10-Q",
        "2026-07-24",
        "2026-06-30",
        "",
    ),
    (
        "0000001234-26-000004",
        "8-K",
        "2026-04-22",
        "2026-04-22",
        "2.02,9.01",
    ),
    (
        "0000001234-26-000003",
        "10-K",
        "2026-02-10",
        "2025-12-31",
        "",
    ),
    (
        "0000001234-26-000002",
        "8-K",
        "2026-01-28",
        "2026-01-28",
        "2.02,9.01",
    ),
    (
        "0000001234-25-000009",
        "10-Q",
        "2025-10-24",
        "2025-09-30",
        "",
    ),
];
const NEW_ROWS: [Row<'static>; 4] = [
    (
        "0000001234-26-000009",
        "10-Q",
        "2026-07-24",
        "2026-06-30",
        "",
    ),
    (
        "0000005678-26-000003",
        "8-K",
        "2026-07-14",
        "2026-07-14",
        "2.02,9.01",
    ),
    (
        "0000005678-26-000002",
        "10-Q",
        "2026-04-24",
        "2026-03-31",
        "",
    ),
    (NOTICE, "8-K12B", "2026-04-23", "2026-04-23", "3.03,9.01"),
];

fn record_ids(releases: &[rustrade_data::earnings::EarningsRelease]) -> Vec<(Date, &str)> {
    releases
        .iter()
        .map(|r| (r.fiscal_period_end, r.source.record_id.as_deref().unwrap()))
        .collect()
}

#[tokio::test]
async fn a_reorganised_company_reads_across_both_ciks_pairing_across_them() {
    let server = MockServer::start().await;
    mount_submissions_of(&server, CIK, submissions(&OLD_ROWS, json!([]), &[])).await;
    mount_submissions_of(&server, NEW, submissions(&NEW_ROWS, json!([]), &[])).await;
    refuse_archive(&server).await;

    // `CIK` passed twice is read once (each index mock expects one request).
    let releases = client(&server)
        .await
        .earnings_releases(
            &[NEW, CIK, CIK],
            "XYZ",
            date(2026, 1, 1),
            date(2026, 12, 31),
        )
        .await
        .unwrap();
    // The first quarter's release, under the old CIK, pairs with its report under the new one.
    assert_eq!(
        record_ids(&releases),
        vec![
            (date(2025, 12, 31), "0000001234-26-000002"),
            (date(2026, 3, 31), "0000001234-26-000004"),
            (date(2026, 6, 30), "0000005678-26-000003"),
        ]
    );
}

#[tokio::test]
async fn a_range_before_the_succession_is_refused_with_the_new_cik_alone() {
    let server = MockServer::start().await;
    mount_submissions_of(&server, NEW, submissions(&NEW_ROWS, json!([]), &[])).await;
    let error = client(&server)
        .await
        .earnings_releases(&[NEW], "XYZ", date(2026, 1, 1), date(2026, 12, 31))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        SecEdgarError::SuccessionGap {
            cik: NEW,
            notice_filed_on: date(2026, 4, 23),
            notice: NOTICE.to_owned(),
        }
    );
    assert!(!error.is_transient());
    drop(server);

    // From the notice's filing date on, the new CIK holds the history.
    let server = MockServer::start().await;
    mount_submissions_of(&server, NEW, submissions(&NEW_ROWS, json!([]), &[])).await;
    let releases = client(&server)
        .await
        .earnings_releases(&[NEW], "XYZ", date(2026, 4, 23), date(2026, 12, 31))
        .await
        .unwrap();
    assert_eq!(
        record_ids(&releases),
        vec![(date(2026, 6, 30), "0000005678-26-000003")]
    );
}

#[tokio::test]
async fn a_notice_after_earlier_reports_on_an_unread_page_is_no_gap() {
    // A company that kept its CIK through a reorganisation: its notice is in the recent filings,
    // its earlier reports on an older page the range does not reach.
    let recent: [Row<'_>; 3] = [
        (
            "0000001234-26-000009",
            "10-Q",
            "2026-07-24",
            "2026-06-30",
            "",
        ),
        (
            "0000001234-26-000008",
            "8-K",
            "2026-07-14",
            "2026-07-14",
            "2.02,9.01",
        ),
        (
            "0000001234-26-000005",
            "8-K12B",
            "2026-04-23",
            "2026-04-23",
            "3.03,9.01",
        ),
    ];
    let page_name = format!("CIK{CIK}-submissions-001.json");
    let pages = json!([{
        "name": page_name,
        "filingCount": 2,
        "filingFrom": "2026-01-28",
        "filingTo": "2026-02-10",
    }]);
    let with_report: [Row<'_>; 2] = [
        (
            "0000001234-26-000003",
            "10-K",
            "2026-02-10",
            "2025-12-31",
            "",
        ),
        (
            "0000001234-26-000002",
            "8-K",
            "2026-01-28",
            "2026-01-28",
            "2.02,9.01",
        ),
    ];
    let without_report = &with_report[1..];

    for (page_rows, gap) in [(&with_report[..], false), (without_report, true)] {
        let server = MockServer::start().await;
        mount_submissions(&server, submissions(&recent, pages.clone(), &[])).await;
        Mock::given(method("GET"))
            .and(path(format!("/submissions/{page_name}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(columns(page_rows, &[])))
            .expect(1)
            .mount(&server)
            .await;
        let result = client(&server)
            .await
            .earnings_releases(&[CIK], "XYZ", date(2026, 3, 1), date(2026, 12, 31))
            .await;
        if gap {
            assert!(
                matches!(result, Err(SecEdgarError::SuccessionGap { cik: CIK, .. })),
                "{result:?}"
            );
        } else {
            assert_eq!(
                record_ids(&result.unwrap()),
                vec![(date(2026, 6, 30), "0000001234-26-000008")]
            );
        }
    }
}

#[tokio::test]
async fn older_pages_are_read_newest_first_across_ciks_until_a_report_covers_the_notice() {
    // The new CIK, passed first, has an older page from before the succession; the old CIK's
    // older page is newer and holds the report that covers the notice, so the new CIK's page is
    // never read.
    let old_recent: [Row<'_>; 2] = [OLD_ROWS[0], OLD_ROWS[1]];
    let new_page = format!("CIK{NEW}-submissions-001.json");
    let old_page = format!("CIK{CIK}-submissions-001.json");
    let new_pages = json!([
        {
            "name": new_page,
            "filingCount": 1,
            "filingFrom": "2025-10-24",
            "filingTo": "2025-10-24",
        },
    ]);
    let old_pages = json!([
        {
            "name": old_page,
            "filingCount": 2,
            "filingFrom": "2026-01-28",
            "filingTo": "2026-02-10",
        },
    ]);
    let new_page_rows: [Row<'_>; 1] = [("0000005678-25-000001", "S-4", "2025-10-24", "", "")];
    let server = MockServer::start().await;
    mount_submissions_of(&server, NEW, submissions(&NEW_ROWS, new_pages, &[])).await;
    mount_submissions_of(&server, CIK, submissions(&old_recent, old_pages, &[])).await;
    Mock::given(method("GET"))
        .and(path(format!("/submissions/{old_page}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(columns(&OLD_ROWS[2..4], &[])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/submissions/{new_page}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(columns(&new_page_rows, &[])))
        .expect(0)
        .mount(&server)
        .await;

    let releases = client(&server)
        .await
        .earnings_releases(&[NEW, CIK], "XYZ", date(2026, 3, 1), date(2026, 12, 31))
        .await
        .unwrap();
    assert_eq!(
        record_ids(&releases),
        vec![
            (date(2026, 3, 31), "0000001234-26-000004"),
            (date(2026, 6, 30), "0000005678-26-000003"),
        ]
    );
}

#[tokio::test]
async fn the_earliest_uncovered_notice_is_named_whatever_the_cik_order() {
    // `NEW`'s notice is filed 2026-04-23; `EARLIER`, another successor passed with it, filed its
    // own on 2026-02-02, and no report precedes either.
    const EARLIER: Cik = Cik::new(9012);
    let earlier: [Row<'_>; 1] = [(
        "0000009012-26-000001",
        "8-K12G3",
        "2026-02-02",
        "2026-02-02",
        "3.03",
    )];
    for ciks in [[NEW, EARLIER], [EARLIER, NEW]] {
        let server = MockServer::start().await;
        mount_submissions_of(&server, NEW, submissions(&NEW_ROWS, json!([]), &[])).await;
        mount_submissions_of(&server, EARLIER, submissions(&earlier, json!([]), &[])).await;
        let error = client(&server)
            .await
            .earnings_releases(&ciks, "XYZ", date(2026, 1, 1), date(2026, 12, 31))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            SecEdgarError::SuccessionGap {
                cik: EARLIER,
                notice_filed_on: date(2026, 2, 2),
                notice: "0000009012-26-000001".to_owned(),
            },
            "{ciks:?}"
        );
    }
}

#[tokio::test]
async fn a_foreign_private_issuer_among_several_ciks_is_named() {
    let foreign: [Row<'_>; 1] = [(
        "0000001234-26-000001",
        "20-F",
        "2026-04-01",
        "2025-12-31",
        "",
    )];
    let none: [Row<'_>; 1] = [("0000005678-26-000001", "S-8", "2026-03-01", "", "")];
    let server = MockServer::start().await;
    mount_submissions_of(&server, NEW, submissions(&none, json!([]), &[])).await;
    mount_submissions_of(&server, CIK, submissions(&foreign, json!([]), &[])).await;
    let error = client(&server)
        .await
        .earnings_releases(&[NEW, CIK], "XYZ", date(2026, 1, 1), date(2026, 12, 31))
        .await
        .unwrap_err();
    assert_eq!(error, SecEdgarError::ForeignPrivateIssuer { cik: CIK });
}

#[tokio::test]
async fn no_cik_is_refused_before_any_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let error = client(&server)
        .await
        .earnings_releases(&[], "XYZ", date(2026, 1, 1), date(2026, 1, 31))
        .await
        .unwrap_err();
    assert!(
        matches!(error, SecEdgarError::InvalidInput { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn an_inverted_range_is_refused_before_any_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let error = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 2, 1), date(2026, 1, 31))
        .await
        .unwrap_err();
    assert!(
        matches!(error, SecEdgarError::InvalidInput { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn error_statuses_and_bad_bodies_keep_their_meaning() {
    let refusal_page = "<html><title>SEC.gov | Request Rate Threshold Exceeded</title></html>";
    type IsExpected = fn(&SecEdgarError) -> bool;
    let cases: [(ResponseTemplate, IsExpected); 5] = [
        (
            ResponseTemplate::new(403).set_body_string(refusal_page),
            |e| matches!(e, SecEdgarError::Refused { message } if message.contains("Threshold")),
        ),
        (ResponseTemplate::new(429), |e| {
            matches!(e, SecEdgarError::Throttled { .. }) && e.is_transient()
        }),
        (
            ResponseTemplate::new(404),
            |e| matches!(e, SecEdgarError::NotFound { url } if url.ends_with("CIK0000001234.json")),
        ),
        (ResponseTemplate::new(503), |e| {
            matches!(e, SecEdgarError::Api { status: 503, .. }) && e.is_transient()
        }),
        (
            ResponseTemplate::new(200).set_body_string("{\"filings\": 1}"),
            |e| matches!(e, SecEdgarError::Decode { .. }),
        ),
    ];
    for (response, expected) in cases {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/submissions/CIK{CIK}.json")))
            .respond_with(response)
            .mount(&server)
            .await;
        let error = client(&server)
            .await
            .earnings_releases(&[CIK], "XYZ", date(2026, 1, 1), date(2026, 12, 31))
            .await
            .unwrap_err();
        assert!(expected(&error), "{error:?}");
    }
}

#[tokio::test]
async fn an_unreadable_acceptance_time_fails_only_a_request_that_returns_its_release() {
    // July's release has a time with no offset, which names no instant.
    let accepted: Accepted<'_> = &[
        ("0000001234-26-000004", "2026-04-22T16:00:00.000Z"),
        ("0000001234-26-000008", "2026-07-14T06:30:38"),
    ];

    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, json!([]), accepted)).await;
    let error = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 7, 1), date(2026, 7, 31))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, SecEdgarError::Decode { message }
            if message.contains("0000001234-26-000008")),
        "{error:?}"
    );
    drop(server);

    // A range July's release is filed long after: its time is never read.
    let server = MockServer::start().await;
    mount_submissions(&server, submissions(&YEAR, json!([]), accepted)).await;
    let releases = client(&server)
        .await
        .earnings_releases(&[CIK], "XYZ", date(2026, 4, 1), date(2026, 4, 30))
        .await
        .unwrap();
    let dates: Vec<_> = releases.iter().map(|r| r.date).collect();
    assert_eq!(dates, vec![date(2026, 4, 22)]);
}

#[tokio::test]
async fn company_tickers_come_back_in_secs_order() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/files/company_tickers.json"))
        .and(header("user-agent", USER_AGENT))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "10": {"cik_str": 3, "ticker": "CCC", "title": "Third Co"},
            "0": {"cik_str": 1, "ticker": "AAA", "title": "First Co"},
            "2": {"cik_str": 1, "ticker": "AAB", "title": "First Co"},
        })))
        .expect(1)
        .mount(&server)
        .await;
    let tickers = client(&server).await.company_tickers().await.unwrap();
    let ticker = |cik, ticker: &str, title: &str| CompanyTicker {
        cik: Cik::new(cik),
        ticker: ticker.into(),
        title: title.into(),
    };
    assert_eq!(
        tickers,
        vec![
            ticker(1, "AAA", "First Co"),
            ticker(1, "AAB", "First Co"),
            ticker(3, "CCC", "Third Co"),
        ]
    );
}
