//! Cboe client against a mocked Cboe server (`wiremock`, no network). Every file here is
//! synthetic, shaped like Cboe's own; no Cboe data is committed (its terms forbid redistributing
//! it).
//!
//! The tests pin what the client requests (each file at Cboe's path, always with its User-Agent)
//! and how it classifies answers that are not the file: Cboe's file servers answer a missing file
//! with 403 and an XML `AccessDenied` body, and its website a refused client with a 403 page.

#![cfg(feature = "cboe")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::civil::date;
use rust_decimal_macros::dec;
use rustrade_data::exchange::cboe::{CboeClient, CboeError, CboeIndex, VxKind, VxStatus};
use std::num::NonZeroU32;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};

const USER_AGENT: &str = concat!("rustrade-data/", env!("CARGO_PKG_VERSION"));
const VIX_PATH: &str = "/api/global/us_indices/daily_prices/VIX_History.csv";
const VX_DEC: &str = "/data/us/futures/market_statistics/historical_data/VX/VX_2026-12-16.csv";
const FINAL: &str = "/us/futures/market_statistics/final_settlement_prices/csv/";
const LISTED: &str = "/us/futures/market_statistics/settlement/csv";

const ACCESS_DENIED: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
    <Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";

fn client(server: &MockServer) -> CboeClient {
    CboeClient::new()
        .unwrap()
        .with_base_url(&server.uri())
        .unwrap()
        .with_max_requests_per_second(NonZeroU32::new(1000).unwrap())
}

/// Serve `body` at `at` once, only to a request carrying the client's User-Agent.
async fn mount_csv(server: &MockServer, at: &str, body: &str) {
    Mock::given(method("GET"))
        .and(path(at))
        .and(header("user-agent", USER_AGENT))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body.to_owned(), "text/csv"))
        .expect(1)
        .mount(server)
        .await;
}

async fn mount(server: &MockServer, at: &str, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(at))
        .respond_with(response)
        .mount(server)
        .await;
}

#[tokio::test]
async fn an_index_history_is_read_from_its_file() {
    let server = MockServer::start().await;
    mount_csv(
        &server,
        VIX_PATH,
        "DATE,OPEN,HIGH,LOW,CLOSE\n01/02/1990,17.24,17.24,17.24,17.24\n12/01/2026,17.1,18,16.5,17.5\n",
    )
    .await;
    let days = client(&server)
        .index_history(&CboeIndex::VIX)
        .await
        .unwrap();
    assert_eq!(days.len(), 2);
    assert_eq!(days[1].date, date(2026, 12, 1));
    assert_eq!(days[1].close, dec!(17.5));
    assert!(days.iter().all(|day| day.known_at <= day.observed_at));
}

#[tokio::test]
async fn a_close_only_index_is_read_by_its_symbol() {
    let server = MockServer::start().await;
    mount_csv(
        &server,
        "/api/global/us_indices/daily_prices/VVIX_History.csv",
        "DATE,VVIX\n03/06/2006,71.73\n",
    )
    .await;
    let days = client(&server)
        .index_history(&"vvix".parse().unwrap())
        .await
        .unwrap();
    assert_eq!((days[0].open, days[0].close), (None, dec!(71.73)));
}

#[tokio::test]
async fn a_contracts_daily_file_is_named_by_its_expiry() {
    let server = MockServer::start().await;
    mount_csv(
        &server,
        VX_DEC,
        "Trade Date,Futures,Open,High,Low,Close,Settle,Change,Total Volume,EFP,Open Interest\n\
         2026-03-23,Z (Dec 2026),0.0000,17.5000,0.0000,0.0000,23.675,0,0,0,0\n",
    )
    .await;
    let days = client(&server).vx_daily(date(2026, 12, 16)).await.unwrap();
    assert_eq!(days.len(), 1);
    assert_eq!(days[0].expiry, date(2026, 12, 16));
    assert_eq!((days[0].open, days[0].settle), (None, Some(dec!(23.675))));
}

#[tokio::test]
async fn the_expirations_merge_both_lists() {
    let server = MockServer::start().await;
    mount_csv(
        &server,
        FINAL,
        "Product,Symbol,Duration Type,Expiration Date,Price\n\
         VX,VX/X6,Monthly,2026-11-18,24.25\nVX,VX48/Z6,Weekly,2026-12-01,20.78\n\
         VXM,VXM/X6,Monthly,2026-11-18,24.25\n",
    )
    .await;
    mount_csv(
        &server,
        LISTED,
        "Product,Symbol,Expiration Date,Price\n\
         VX,VX48/Z6,2026-12-01,20.78\nVX,VX/Z6,2026-12-16,19.5987\n",
    )
    .await;
    let contracts = client(&server).vx_expirations().await.unwrap();
    let rows: Vec<_> = contracts
        .iter()
        .map(|c| (c.symbol.as_str(), c.kind, c.status, c.price))
        .collect();
    assert_eq!(
        rows,
        [
            (
                "VX/X6",
                VxKind::Monthly,
                VxStatus::Settled,
                Some(dec!(24.25))
            ),
            (
                "VX48/Z6",
                VxKind::Weekly,
                VxStatus::Settled,
                Some(dec!(20.78))
            ),
            (
                "VX/Z6",
                VxKind::Monthly,
                VxStatus::Listed,
                Some(dec!(19.5987))
            ),
        ]
    );
}

#[tokio::test]
async fn a_missing_file_is_not_found_whether_403_access_denied_or_404() {
    let server = MockServer::start().await;
    mount(
        &server,
        VX_DEC,
        ResponseTemplate::new(403).set_body_raw(ACCESS_DENIED, "application/xml"),
    )
    .await;
    mount(
        &server,
        VIX_PATH,
        ResponseTemplate::new(404).set_body_raw("Not Found", "text/plain"),
    )
    .await;
    let missing = client(&server);
    let error = missing.vx_daily(date(2026, 12, 16)).await.unwrap_err();
    assert_eq!(
        error,
        CboeError::NotFound {
            url: format!("{}{VX_DEC}", server.uri())
        }
    );
    assert!(!error.is_transient());
    let error = missing.index_history(&CboeIndex::VIX).await.unwrap_err();
    assert!(matches!(error, CboeError::NotFound { .. }), "{error:?}");

    // The index server answers a symbol it has no history for the same way as the futures one.
    let server = MockServer::start().await;
    mount(
        &server,
        VIX_PATH,
        ResponseTemplate::new(403).set_body_raw(ACCESS_DENIED, "application/xml"),
    )
    .await;
    let error = client(&server)
        .index_history(&CboeIndex::VIX)
        .await
        .unwrap_err();
    assert_eq!(
        error,
        CboeError::NotFound {
            url: format!("{}{VIX_PATH}", server.uri())
        }
    );
}

#[tokio::test]
async fn a_403_page_is_blocked_and_any_other_403_is_an_api_error() {
    let server = MockServer::start().await;
    mount(
        &server,
        LISTED,
        ResponseTemplate::new(403).set_body_raw("<html>denied</html>", "text/html; charset=utf-8"),
    )
    .await;
    mount(
        &server,
        FINAL,
        ResponseTemplate::new(403)
            .set_body_raw("<Error><Code>Other</Code></Error>", "application/xml"),
    )
    .await;
    mount(
        &server,
        VIX_PATH,
        ResponseTemplate::new(403).set_body_raw("forbidden", "text/plain"),
    )
    .await;
    let refused = client(&server);
    let error = refused.index_history(&CboeIndex::VIX).await.unwrap_err();
    assert_eq!(
        error,
        CboeError::Api {
            status: 403,
            message: "forbidden".to_owned()
        }
    );
    // The final settlements come first: an XML 403 that is not AccessDenied.
    let error = refused.vx_expirations().await.unwrap_err();
    assert!(
        matches!(error, CboeError::Api { status: 403, .. }),
        "{error:?}"
    );

    let server = MockServer::start().await;
    mount_csv(
        &server,
        FINAL,
        "Product,Symbol,Duration Type,Expiration Date,Price\n",
    )
    .await;
    mount(
        &server,
        LISTED,
        ResponseTemplate::new(403).set_body_raw("<html>denied</html>", "text/html; charset=utf-8"),
    )
    .await;
    let error = client(&server).vx_expirations().await.unwrap_err();
    assert_eq!(
        error,
        CboeError::Blocked {
            url: format!("{}{LISTED}", server.uri())
        }
    );
    assert!(!error.is_transient());
}

#[tokio::test]
async fn a_page_where_a_file_should_be_is_unexpected_content() {
    for (body, content_type, reported) in [
        ("<html></html>", "text/html", "text/html"),
        ("\u{feff}  <!doctype html>", "text/csv", "text/html"),
    ] {
        let server = MockServer::start().await;
        mount(
            &server,
            VIX_PATH,
            ResponseTemplate::new(200).set_body_raw(body, content_type),
        )
        .await;
        let error = client(&server)
            .index_history(&CboeIndex::VIX)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            CboeError::UnexpectedContent {
                url: format!("{}{VIX_PATH}", server.uri()),
                content_type: reported.to_owned()
            }
        );
    }
}

#[tokio::test]
async fn a_redirect_is_not_followed_and_names_its_target() {
    let server = MockServer::start().await;
    mount(
        &server,
        VIX_PATH,
        ResponseTemplate::new(307).insert_header("location", "https://elsewhere.example/v.csv"),
    )
    .await;
    let error = client(&server)
        .index_history(&CboeIndex::VIX)
        .await
        .unwrap_err();
    let CboeError::Api { status, message } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(*status, 307);
    assert!(
        message.ends_with("redirects to https://elsewhere.example/v.csv"),
        "{message}"
    );
    assert!(!error.is_transient());
}

#[tokio::test]
async fn a_server_error_is_transient_and_carries_its_body() {
    // Only a 403 is read for a block page or a missing object: a server error stays one whatever
    // its body looks like.
    for (status, body, content_type) in [
        (503, "try later", "text/plain"),
        (503, "<html>maintenance</html>", "text/html; charset=utf-8"),
        (500, ACCESS_DENIED, "application/xml"),
    ] {
        let server = MockServer::start().await;
        mount(
            &server,
            VX_DEC,
            ResponseTemplate::new(status).set_body_raw(body, content_type),
        )
        .await;
        let error = client(&server)
            .vx_daily(date(2026, 12, 16))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            CboeError::Api {
                status,
                message: body.to_owned()
            }
        );
        assert!(error.is_transient());
    }
}

#[tokio::test]
async fn a_file_with_a_column_missing_is_refused_naming_it() {
    let server = MockServer::start().await;
    mount_csv(&server, VX_DEC, "Trade Date,Futures,Open,High,Low,Close\n").await;
    let error = client(&server)
        .vx_daily(date(2026, 12, 16))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        CboeError::HeaderChanged {
            url: format!("{}{VX_DEC}", server.uri()),
            column: "Settle".to_owned()
        }
    );
}

#[tokio::test]
async fn a_file_over_32_mib_is_too_large_and_not_transient() {
    const LIMIT: usize = 32 * 1024 * 1024;
    let server = MockServer::start().await;
    mount(
        &server,
        VIX_PATH,
        ResponseTemplate::new(200).set_body_raw(vec![b'9'; LIMIT + 1], "text/csv"),
    )
    .await;
    let error = client(&server)
        .index_history(&CboeIndex::VIX)
        .await
        .unwrap_err();
    assert_eq!(
        error,
        CboeError::TooLarge {
            url: format!("{}{VIX_PATH}", server.uri()),
            limit: LIMIT
        }
    );
    assert!(!error.is_transient());
}

#[tokio::test]
async fn debug_names_the_servers() {
    let server = MockServer::start().await;
    let debug = format!("{:?}", client(&server));
    assert!(debug.contains(&server.uri()), "{debug}");
}
