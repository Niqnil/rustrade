//! US Treasury client against a mocked Treasury server (`wiremock`, no network). Every file here
//! is synthetic, shaped like Treasury's own.
//!
//! The tests pin what the client requests (the manifest, then only the archive files a range
//! needs, always with its User-Agent) and how it classifies answers that are not the file.

#![cfg(feature = "us-treasury")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::civil::{Date, date};
use rust_decimal_macros::dec;
use rustrade_data::exchange::us_treasury::{Tenor, USER_AGENT, UsTreasuryClient, UsTreasuryError};
use std::num::NonZeroU32;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};

const MANIFEST: &str = "/api/rates/manifest.json";
const DIR: &str = "/resource-center/data-chart-center/interest-rates/daily-treasury-rate-archives";

fn archive_path(name: &str) -> String {
    format!("{DIR}/{name}")
}

fn client(server: &MockServer) -> UsTreasuryClient {
    UsTreasuryClient::new()
        .unwrap()
        .with_base_url(&server.uri())
        .unwrap()
        .with_max_requests_per_second(NonZeroU32::new(1000).unwrap())
}

fn manifest(effective: &str, names: &[&str]) -> String {
    let artifacts: Vec<_> = names
        .iter()
        .map(|name| serde_json::json!({ "path": archive_path(name), "bytes": 1 }))
        .collect();
    serde_json::json!({
        "schema_version": 1,
        "complete": true,
        "effective_date": effective,
        "artifacts": artifacts,
    })
    .to_string()
}

/// Serve the manifest, only to a request carrying the client's User-Agent.
async fn mount_manifest(server: &MockServer, effective: &str, names: &[&str]) {
    Mock::given(method("GET"))
        .and(path(MANIFEST))
        .and(header("user-agent", USER_AGENT))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(manifest(effective, names), "application/json"),
        )
        .mount(server)
        .await;
}

/// Serve an archive file `expected` times, only to a request carrying the User-Agent.
async fn mount_archive(server: &MockServer, name: &str, body: &str, expected: u64) {
    Mock::given(method("GET"))
        .and(path(archive_path(name)))
        .and(header("user-agent", USER_AGENT))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body.to_owned(), "text/csv"))
        .expect(expected)
        .mount(server)
        .await;
}

const LISTED: &[&str] = &[
    "par-yield-curve-rates-2010-2019.csv",
    "par-yield-curve-rates-1990-2023.csv",
    "par-yield-curve-rates-2020-2023.csv",
    "par-yield-curve-rates-2024.csv",
    "par-yield-curve-rates-2025.csv",
    "par-yield-curve-rates-2026.csv",
];

fn dates(curves: &[rustrade_data::exchange::us_treasury::ParYieldCurve]) -> Vec<Date> {
    curves.iter().map(|curve| curve.date).collect()
}

#[tokio::test]
async fn a_range_reads_only_the_narrowest_files_and_merges_them_oldest_first() {
    let server = MockServer::start().await;
    mount_manifest(&server, "2026-12-01", LISTED).await;
    // Formats as Treasury's: lower-case and oldest first for 2020-2023; quoted, newest first and
    // with `1.5 Month` from 2025.
    mount_archive(
        &server,
        "par-yield-curve-rates-2020-2023.csv",
        "date,1 mo,4 mo\n12/28/2023,5.6,5.41\n12/29/2023,5.6,5.41\n",
        1,
    )
    .await;
    mount_archive(
        &server,
        "par-yield-curve-rates-2024.csv",
        "Date,\"1 Mo\",\"4 Mo\"\n01/03/2024,5.54,5.42\n01/02/2024,5.55,5.41\n",
        1,
    )
    .await;
    mount_archive(&server, "par-yield-curve-rates-1990-2023.csv", "", 0).await;
    mount_archive(&server, "par-yield-curve-rates-2025.csv", "", 0).await;

    let curves = client(&server)
        .par_yield_curve(date(2023, 12, 29)..=date(2024, 1, 2))
        .await
        .unwrap();
    assert_eq!(dates(&curves), [date(2023, 12, 29), date(2024, 1, 2)]);
    assert_eq!(curves[0].get(Tenor::MONTH_4), Some(dec!(5.41)));
    assert_eq!(curves[1].get(Tenor::MONTH_1), Some(dec!(5.55)));
    assert!(
        curves
            .iter()
            .all(|curve| curve.known_at <= curve.observed_at)
    );
}

#[tokio::test]
async fn a_range_past_the_latest_published_day_stops_there() {
    let server = MockServer::start().await;
    mount_manifest(&server, "2026-12-01", LISTED).await;
    mount_archive(
        &server,
        "par-yield-curve-rates-2026.csv",
        "Date,\"1 Mo\",\"1.5 Month\"\n12/01/2026,4.30,4.32\n11/30/2026,4.29,\n",
        1,
    )
    .await;
    let curves = client(&server)
        .par_yield_curve(date(2026, 11, 30)..=date(2027, 6, 30))
        .await
        .unwrap();
    assert_eq!(dates(&curves), [date(2026, 11, 30), date(2026, 12, 1)]);
    assert_eq!(curves[0].get(Tenor::MONTH_1_5), None);
    assert_eq!(curves[1].get(Tenor::MONTH_1_5), Some(dec!(4.32)));
}

#[tokio::test]
async fn a_range_that_starts_after_it_ends_sends_nothing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let error = client(&server)
        .par_yield_curve(date(2026, 2, 1)..=date(2026, 1, 1))
        .await
        .unwrap_err();
    assert!(
        matches!(error, UsTreasuryError::InvalidInput { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_missing_manifest_or_a_missing_year_is_a_changed_manifest() {
    // No manifest: Treasury's 404 is an HTML page.
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(MANIFEST))
        .respond_with(
            ResponseTemplate::new(404).set_body_raw("<!doctype html>", "text/html; charset=utf-8"),
        )
        .mount(&server)
        .await;
    let error = client(&server)
        .par_yield_curve(date(2026, 1, 1)..=date(2026, 1, 31))
        .await
        .unwrap_err();
    assert!(
        matches!(error, UsTreasuryError::ManifestChanged { .. }),
        "{error:?}"
    );
    assert!(!error.is_transient());

    // A manifest without the 2025 file, for a range in 2025.
    let server = MockServer::start().await;
    mount_manifest(&server, "2026-12-01", &["par-yield-curve-rates-2026.csv"]).await;
    let error = client(&server)
        .par_yield_curve(date(2025, 6, 1)..=date(2025, 6, 30))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, UsTreasuryError::ManifestChanged { message } if message.contains("2025")),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_listed_file_that_is_not_found_is_not_found() {
    let server = MockServer::start().await;
    mount_manifest(&server, "2026-12-01", LISTED).await;
    Mock::given(method("GET"))
        .and(path(archive_path("par-yield-curve-rates-2026.csv")))
        .respond_with(ResponseTemplate::new(404).set_body_raw("<html>", "text/html"))
        .mount(&server)
        .await;
    let error = client(&server)
        .par_yield_curve(date(2026, 1, 1)..=date(2026, 1, 31))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, UsTreasuryError::NotFound { url } if url.ends_with("par-yield-curve-rates-2026.csv")),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_page_where_a_file_should_be_is_unexpected_content() {
    for (content_type, body) in [
        ("text/html; charset=utf-8", "Date,1 Mo\n01/02/2026,4.3\n"),
        (
            "text/csv",
            "\n  <!doctype html><title>Checking your browser</title>",
        ),
    ] {
        let server = MockServer::start().await;
        mount_manifest(&server, "2026-12-01", LISTED).await;
        Mock::given(method("GET"))
            .and(path(archive_path("par-yield-curve-rates-2026.csv")))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, content_type))
            .mount(&server)
            .await;
        let error = client(&server)
            .par_yield_curve(date(2026, 1, 1)..=date(2026, 1, 31))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, UsTreasuryError::UnexpectedContent { url, .. } if url.ends_with("2026.csv")),
            "{content_type}: {error:?}"
        );
    }
}

#[tokio::test]
async fn a_redirect_is_not_followed_and_names_its_target() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(MANIFEST))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", "https://elsewhere.example/m.json"),
        )
        .mount(&server)
        .await;
    let error = client(&server)
        .par_yield_curve(date(2026, 1, 1)..=date(2026, 1, 31))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, UsTreasuryError::Api { status: 307, message } if message.contains("https://elsewhere.example/m.json")),
        "{error:?}"
    );
    assert!(!error.is_transient());
}

#[tokio::test]
async fn a_server_error_is_transient_and_carries_its_body() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(MANIFEST))
        .respond_with(ResponseTemplate::new(503).set_body_string("try later"))
        .mount(&server)
        .await;
    let error = client(&server)
        .par_yield_curve(date(2026, 1, 1)..=date(2026, 1, 31))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        UsTreasuryError::Api {
            status: 503,
            message: "try later".into()
        }
    );
    assert!(error.is_transient());
}

#[tokio::test]
async fn a_file_with_a_column_that_is_not_a_tenor_is_refused() {
    let server = MockServer::start().await;
    mount_manifest(&server, "2026-12-01", LISTED).await;
    mount_archive(
        &server,
        "par-yield-curve-rates-2026.csv",
        "Date,\"1 Mo\",\"8 Weeks\"\n01/02/2026,3.72,3.70\n",
        1,
    )
    .await;
    let error = client(&server)
        .par_yield_curve(date(2026, 1, 1)..=date(2026, 1, 31))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        UsTreasuryError::HeaderChanged {
            file: "par-yield-curve-rates-2026.csv".into(),
            column: "8 Weeks".into()
        }
    );
}

#[tokio::test]
async fn a_range_of_one_day_returns_that_day() {
    let server = MockServer::start().await;
    mount_manifest(&server, "2026-12-01", LISTED).await;
    mount_archive(
        &server,
        "par-yield-curve-rates-2026.csv",
        "Date,\"1 Mo\"\n12/01/2026,4.30\n11/30/2026,4.29\n",
        1,
    )
    .await;
    let curves = client(&server)
        .par_yield_curve(date(2026, 11, 30)..=date(2026, 11, 30))
        .await
        .unwrap();
    assert_eq!(dates(&curves), [date(2026, 11, 30)]);
}

/// The largest file Treasury serves is about 0.6 MB; the client must read files several times
/// that, so growth in a file never fails a read.
#[tokio::test]
async fn a_file_of_a_few_megabytes_is_read() {
    let server = MockServer::start().await;
    // JSON allows any amount of whitespace, so padding keeps the manifest valid.
    let padded = format!(
        "{}{}",
        manifest("2026-12-01", LISTED),
        " ".repeat(4 * 1024 * 1024)
    );
    Mock::given(method("GET"))
        .and(path(MANIFEST))
        .respond_with(ResponseTemplate::new(200).set_body_raw(padded, "application/json"))
        .mount(&server)
        .await;
    mount_archive(
        &server,
        "par-yield-curve-rates-2026.csv",
        "Date,\"1 Mo\"\n12/01/2026,4.30\n",
        1,
    )
    .await;
    let curves = client(&server)
        .par_yield_curve(date(2026, 12, 1)..=date(2026, 12, 1))
        .await
        .unwrap();
    assert_eq!(dates(&curves), [date(2026, 12, 1)]);
}

#[tokio::test]
async fn debug_names_the_server() {
    let server = MockServer::start().await;
    let debug = format!("{:?}", client(&server));
    assert!(debug.starts_with("UsTreasuryClient"), "{debug}");
    assert!(debug.contains(&server.uri()), "{debug}");
}

/// One file serving years on both sides of a narrower one is read first, so its rows come
/// before the narrower file's: the result is still oldest first.
#[tokio::test]
async fn rows_from_overlapping_files_come_back_oldest_first() {
    let server = MockServer::start().await;
    mount_manifest(
        &server,
        "2026-12-01",
        &[
            "par-yield-curve-rates-2020-2023.csv",
            "par-yield-curve-rates-2021.csv",
        ],
    )
    .await;
    mount_archive(
        &server,
        "par-yield-curve-rates-2020-2023.csv",
        "date,1 mo\n12/31/2020,0.08\n06/01/2021,9.99\n01/03/2022,0.05\n",
        1,
    )
    .await;
    mount_archive(
        &server,
        "par-yield-curve-rates-2021.csv",
        "Date,1 Mo\n06/01/2021,0.01\n",
        1,
    )
    .await;
    let curves = client(&server)
        .par_yield_curve(date(2020, 12, 31)..=date(2022, 1, 3))
        .await
        .unwrap();
    assert_eq!(
        dates(&curves),
        [date(2020, 12, 31), date(2021, 6, 1), date(2022, 1, 3)]
    );
    // 2021 comes from the narrower file only.
    assert_eq!(curves[1].get(Tenor::MONTH_1), Some(dec!(0.01)));
}

#[tokio::test]
async fn a_file_over_32_mib_is_too_large_and_not_transient() {
    const LIMIT: usize = 32 * 1024 * 1024;
    let server = MockServer::start().await;
    mount_manifest(&server, "2026-12-01", LISTED).await;
    Mock::given(method("GET"))
        .and(path(archive_path("par-yield-curve-rates-2026.csv")))
        .respond_with(ResponseTemplate::new(200).set_body_raw(vec![b'9'; LIMIT + 1], "text/csv"))
        .mount(&server)
        .await;
    let error = client(&server)
        .par_yield_curve(date(2026, 12, 1)..=date(2026, 12, 1))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        UsTreasuryError::TooLarge {
            url: format!(
                "{}{}",
                server.uri(),
                archive_path("par-yield-curve-rates-2026.csv")
            ),
            limit: LIMIT,
        }
    );
    assert!(!error.is_transient());
}
