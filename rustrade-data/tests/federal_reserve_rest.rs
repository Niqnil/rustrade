//! Federal Reserve client against a mocked server (`wiremock`, no network), serving the Board's
//! own pages, trimmed (`tests/fixtures/federal_reserve/`, public domain; see its README).
//!
//! The tests pin what the client requests (the calendar, then only the pages of past years a
//! range needs, always with its User-Agent) and how it classifies answers that are not the page.

#![cfg(feature = "federal-reserve")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::civil::date;
use rustrade_data::exchange::federal_reserve::{
    FederalReserveClient, FederalReserveError, FomcMeetingKind, StatementLink, USER_AGENT,
};
use std::num::NonZeroU32;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};

const CALENDAR_PATH: &str = "/monetarypolicy/fomccalendars.htm";
const CALENDAR: &str = include_str!("fixtures/federal_reserve/fomccalendars.htm");
const HISTORICAL_2010: &str = include_str!("fixtures/federal_reserve/fomchistorical2010.htm");
const HISTORICAL_2020: &str = include_str!("fixtures/federal_reserve/fomchistorical2020.htm");
const STATEMENT_PATH: &str = "/newsevents/pressreleases/monetary20261209a.htm";
const STATEMENT: &str = include_str!("fixtures/federal_reserve/monetary20261209a.htm");

fn historical_path(year: i16) -> String {
    format!("/monetarypolicy/fomchistorical{year}.htm")
}

fn client(server: &MockServer) -> FederalReserveClient {
    FederalReserveClient::new()
        .unwrap()
        .with_base_url(&server.uri())
        .unwrap()
        .with_max_requests_per_second(NonZeroU32::new(1000).unwrap())
}

/// Serve `body` as a page at `at`, `expected` times, only to a request carrying the User-Agent.
async fn mount_page(server: &MockServer, at: &str, body: &str, expected: u64) {
    Mock::given(method("GET"))
        .and(path(at))
        .and(header("user-agent", USER_AGENT))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body.to_owned(), "text/html"))
        .expect(expected)
        .mount(server)
        .await;
}

#[tokio::test]
async fn the_calendar_alone_serves_its_own_years_and_those_after() {
    let server = MockServer::start().await;
    mount_page(&server, CALENDAR_PATH, CALENDAR, 1).await;

    let meetings = client(&server).fomc_meetings(2026..=2030).await.unwrap();
    // 2026 and 2027, eight each; nothing is scheduled yet after 2027.
    assert_eq!(meetings.len(), 16);
    assert!(meetings.windows(2).all(|w| w[0].first_day < w[1].first_day));
    assert_eq!(meetings[0].first_day, date(2026, 1, 27));
    assert_eq!(meetings[15].last_day, date(2027, 11, 17));
    assert!(
        meetings[8..]
            .iter()
            .all(|meeting| meeting.statement.is_none())
    );
    assert_eq!(
        meetings.iter().filter(|meeting| meeting.tentative).count(),
        7
    );
}

#[tokio::test]
async fn a_year_before_the_calendar_is_read_from_its_own_page() {
    let server = MockServer::start().await;
    mount_page(&server, CALENDAR_PATH, CALENDAR, 1).await;
    mount_page(&server, &historical_path(2020), HISTORICAL_2020, 1).await;

    let meetings = client(&server).fomc_meetings(2020..=2021).await.unwrap();
    let (twenty, twenty_one): (Vec<_>, Vec<_>) = meetings
        .iter()
        .partition(|meeting| meeting.first_day.year() == 2020);
    assert_eq!(twenty.len(), 14);
    assert_eq!(twenty_one.len(), 8);
    assert!(
        twenty
            .iter()
            .any(|meeting| meeting.kind == FomcMeetingKind::Cancelled)
    );
    assert!(
        meetings
            .windows(2)
            .all(|w| w[0].first_day <= w[1].first_day)
    );
    assert!(meetings.iter().all(|meeting| !meeting.tentative));
}

#[tokio::test]
async fn a_year_with_no_page_of_past_meetings_is_not_found() {
    let server = MockServer::start().await;
    mount_page(&server, CALENDAR_PATH, CALENDAR, 1).await;
    mount_page(&server, &historical_path(2010), HISTORICAL_2010, 1).await;
    Mock::given(method("GET"))
        .and(path(historical_path(2011)))
        .respond_with(ResponseTemplate::new(404).set_body_string("Page not found"))
        .expect(1)
        .mount(&server)
        .await;

    let error = client(&server)
        .fomc_meetings(2010..=2011)
        .await
        .unwrap_err();
    assert_eq!(
        error,
        FederalReserveError::NotFound {
            url: format!("{}{}", server.uri(), historical_path(2011))
        }
    );
    assert!(!error.is_transient());
}

#[tokio::test]
async fn years_that_start_after_they_end_send_nothing() {
    let server = MockServer::start().await;
    let (first, last) = (2026, 2025);
    let error = client(&server)
        .fomc_meetings(first..=last)
        .await
        .unwrap_err();
    assert!(
        matches!(error, FederalReserveError::InvalidInput { .. }),
        "{error:?}"
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_calendar_missing_a_year_between_its_first_and_last_is_refused() {
    let server = MockServer::start().await;
    let year = |year: i16| {
        format!(
            "<h4>{year} FOMC Meetings</h4><div class=\"fomc-meeting__month\"><strong>March\
             </strong></div><div class=\"fomc-meeting__date\">17-18</div>"
        )
    };
    let calendar = year(2021) + &year(2023);
    mount_page(&server, CALENDAR_PATH, &calendar, 1).await;

    let error = client(&server)
        .fomc_meetings(2021..=2023)
        .await
        .unwrap_err();
    let FederalReserveError::PageChanged { url, message } = error else {
        panic!("{error:?}");
    };
    assert_eq!(url, format!("{}{CALENDAR_PATH}", server.uri()));
    assert!(message.contains("2022"), "{message}");
}

#[tokio::test]
async fn a_page_that_is_not_the_calendar_is_a_changed_page_naming_its_url() {
    let server = MockServer::start().await;
    mount_page(&server, CALENDAR_PATH, "<html><p>Maintenance</p></html>", 1).await;

    let error = client(&server)
        .fomc_meetings(2026..=2026)
        .await
        .unwrap_err();
    let FederalReserveError::PageChanged { url, .. } = &error else {
        panic!("{error:?}");
    };
    assert!(url.ends_with(CALENDAR_PATH), "{url}");
}

#[tokio::test]
async fn a_statement_release_is_read_from_its_page() {
    let server = MockServer::start().await;
    mount_page(&server, STATEMENT_PATH, STATEMENT, 1).await;
    let statement = StatementLink::new(STATEMENT_PATH).unwrap();

    let release = client(&server).statement_release(&statement).await.unwrap();
    assert_eq!(release.date, date(2026, 12, 9));
    assert_eq!(
        release.released_at,
        Some("2026-12-09T19:00:00Z".parse().unwrap())
    );
}

#[tokio::test]
async fn a_redirect_or_an_error_status_is_an_api_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(STATEMENT_PATH))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("location", "http://www.federalreserve.gov/elsewhere.htm"),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(CALENDAR_PATH))
        .respond_with(ResponseTemplate::new(503).set_body_string("busy"))
        .mount(&server)
        .await;
    let client = client(&server);

    let moved = client
        .statement_release(&StatementLink::new(STATEMENT_PATH).unwrap())
        .await
        .unwrap_err();
    let FederalReserveError::Api { status, message } = &moved else {
        panic!("{moved:?}");
    };
    assert_eq!(*status, 302);
    assert!(message.contains("elsewhere.htm"), "{message}");
    assert!(!moved.is_transient());

    let busy = client.fomc_meetings(2026..=2026).await.unwrap_err();
    assert_eq!(
        busy,
        FederalReserveError::Api {
            status: 503,
            message: "busy".to_owned()
        }
    );
    assert!(busy.is_transient());
}

#[tokio::test]
async fn a_page_over_8_mib_is_too_large_and_not_transient() {
    const LIMIT: usize = 8 * 1024 * 1024;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(STATEMENT_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(vec![b' '; LIMIT + 1], "text/html"))
        .mount(&server)
        .await;
    // Just under the limit is read, and fails only as a page.
    Mock::given(method("GET"))
        .and(path(CALENDAR_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(vec![b' '; LIMIT], "text/html"))
        .mount(&server)
        .await;
    let client = client(&server);

    let error = client
        .statement_release(&StatementLink::new(STATEMENT_PATH).unwrap())
        .await
        .unwrap_err();
    assert_eq!(
        error,
        FederalReserveError::TooLarge {
            url: format!("{}{STATEMENT_PATH}", server.uri()),
            limit: LIMIT,
        }
    );
    assert!(!error.is_transient());

    let blank = client.fomc_meetings(2026..=2026).await.unwrap_err();
    assert!(
        matches!(blank, FederalReserveError::PageChanged { .. }),
        "{blank:?}"
    );
}

#[tokio::test]
async fn debug_names_the_server() {
    let server = MockServer::start().await;
    let debug = format!("{:?}", client(&server));
    assert!(debug.starts_with("FederalReserveClient"), "{debug}");
    assert!(debug.contains(&server.uri()), "{debug}");
}

#[test]
fn a_base_url_must_be_http() {
    let client = FederalReserveClient::new().unwrap();
    assert!(matches!(
        client.with_base_url("ftp://example.com"),
        Err(FederalReserveError::InvalidInput { .. })
    ));
}
