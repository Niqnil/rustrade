//! Live, read-only check of `BinanceMargin`'s interest and forced-liquidation reads, and of what
//! Binance's two history endpoints return, where its documentation is silent.
//!
//! Binance margin has no testnet, so this runs against production. It places no orders and moves
//! nothing. It prints only counts and field names, never an amount, so its output can be shared:
//!
//! - which `asset` and `rawAsset` an interest record of each `type` names, to confirm what Binance
//!   says: a record converted into BNB holds BNB in `asset`, and an isolated record has no
//!   `rawAsset`;
//! - whether a cross forced-liquidation query returns records marked isolated;
//! - whether the forced-liquidation endpoint refuses a span of two years;
//! - whether a margin trades read accepts an `endTime` past Binance's clock, as a fill-recovery
//!   read placed on the venue's clock sends one.
//!
//! The record checks mean something only on an account that has borrowed or been liquidated. On
//! one with no such history they pass over no records, and only the checks that need none tell
//! anything: that the reads succeed and report a retention limit, the `endTime` read and the
//! two-year span.
//!
//! The reads cost about 20 of Binance's per-IP request weight, of the 12000 a minute allows, plus
//! one per page of records.
//!
//! The key is named apart from `BINANCE_API_KEY`, which the other Binance tests read as a testnet
//! key:
//!
//! - `BINANCE_SUBACCOUNT_READONLY_API_KEY`, `BINANCE_SUBACCOUNT_READONLY_API_SECRET`: the
//!   read-only production key `.env.template` describes. It needs no trading permission, and its
//!   account must have cross margin activated.
//!
//! ```bash
//! cargo test -p rustrade-execution --features binance --test binance_margin_records -- --ignored --nocapture
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used)] // Live check: a panic is the report.

use binance_sdk::{
    common::config::ConfigurationRestApi,
    margin_trading::{
        MarginTradingRestApi,
        rest_api::{GetForceLiquidationRecordParams, GetInterestHistoryParams},
    },
};
use jiff::{SignedDuration, Timestamp};
use rustrade_execution::{
    cash_flow::CashFlowKind,
    client::{
        ExecutionClient,
        binance::{BinanceMargin, BinanceMarginConfig},
    },
};
use rustrade_instrument::instrument::name::InstrumentNameExchange;
use std::collections::BTreeMap;

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} env var required"))
}

fn credentials() -> (String, String) {
    (
        env("BINANCE_SUBACCOUNT_READONLY_API_KEY"),
        env("BINANCE_SUBACCOUNT_READONLY_API_SECRET"),
    )
}

#[tokio::test]
#[ignore]
async fn margin_interest_and_forced_liquidations_read_back() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("rustrade_execution=info")
        .try_init();
    let (api_key, secret_key) = credentials();
    let client = BinanceMargin::new(BinanceMarginConfig::cross_margin(api_key, secret_key));
    let now = Timestamp::now();

    let read = client
        .fetch_margin_interest(now - SignedDuration::from_hours(2160), now)
        .await
        .expect("fetch_margin_interest");
    assert!(
        read.held_since.is_some(),
        "90 days back is a minute past what the read covers"
    );
    let interest = read.flows;
    let mut by_asset = BTreeMap::<String, usize>::new();
    for flow in &interest {
        *by_asset.entry(flow.asset.to_string()).or_default() += 1;
        assert!(flow.amount.is_sign_negative(), "a charge is paid");
        assert!(flow.id.is_some(), "Binance gives each charge an id");
        assert!(matches!(flow.kind, CashFlowKind::MarginInterest { .. }));
    }
    println!(
        "fetch_margin_interest, 90 days: {} charges, by asset {by_asset:?}",
        interest.len()
    );
    assert!(
        interest
            .windows(2)
            .all(|pair| pair[0].time_exchange <= pair[1].time_exchange),
        "oldest first"
    );

    let liquidations = client
        .fetch_forced_liquidations(now - SignedDuration::from_hours(2160), now)
        .await
        .expect("fetch_forced_liquidations");
    println!(
        "fetch_forced_liquidations, 90 days: {} records",
        liquidations.len()
    );
}

/// What Binance's raw records say, where its documentation does not.
#[tokio::test]
#[ignore]
async fn margin_history_endpoints_answer_what_the_docs_do_not() {
    let (api_key, secret_key) = credentials();
    let rest = MarginTradingRestApi::production(
        ConfigurationRestApi::builder()
            .api_key(api_key)
            .api_secret(secret_key)
            .build()
            .unwrap(),
    );
    let now = Timestamp::now();

    // Interest: which `asset` and `rawAsset` each `type` of record names, over the 90 days served,
    // in windows of 29 days. Field names and counts only.
    let mut kinds = BTreeMap::<(String, String, String), usize>::new();
    let mut end = now;
    for _ in 0..3 {
        let start = (end - SignedDuration::from_hours(696))
            .max(now - SignedDuration::from_hours(2160) + SignedDuration::from_hours(1));
        for current in 1..=50 {
            let params = GetInterestHistoryParams::builder()
                .start_time(start.as_millisecond())
                .end_time(end.as_millisecond())
                .current(current)
                .size(100)
                .build()
                .unwrap();
            let page = rest
                .get_interest_history(params)
                .await
                .expect("interestHistory")
                .data()
                .await
                .unwrap();
            let rows = page.rows.unwrap_or_default();
            for row in &rows {
                let key = (
                    row.r#type.clone().unwrap_or_else(|| "-".into()),
                    row.asset.clone().unwrap_or_else(|| "-".into()),
                    row.raw_asset.clone().unwrap_or_else(|| "-".into()),
                );
                *kinds.entry(key).or_default() += 1;
            }
            if rows.len() < 100 {
                break;
            }
        }
        end = start;
    }
    println!("interestHistory records by (type, asset, rawAsset): {kinds:?}");

    // Forced liquidations, cross: does a query naming no pair return records marked isolated?
    let params = GetForceLiquidationRecordParams::builder()
        .start_time((now - SignedDuration::from_hours(2160)).as_millisecond())
        .end_time(now.as_millisecond())
        .size(100)
        .build()
        .unwrap();
    let page = rest
        .get_force_liquidation_record(params)
        .await
        .expect("forceLiquidationRec")
        .data()
        .await
        .unwrap();
    let mut marked = BTreeMap::<String, usize>::new();
    for row in page.rows.unwrap_or_default() {
        *marked.entry(format!("{:?}", row.is_isolated)).or_default() += 1;
    }
    println!(
        "forceLiquidationRec, cross, 90 days: total {:?}, by isIsolated {marked:?}",
        page.total
    );

    // Forced liquidations: is a span of two years refused?
    let params = GetForceLiquidationRecordParams::builder()
        .start_time((now - SignedDuration::from_hours(17520)).as_millisecond())
        .end_time(now.as_millisecond())
        .size(100)
        .build()
        .unwrap();
    match rest.get_force_liquidation_record(params).await {
        Ok(response) => println!(
            "forceLiquidationRec, 730 days: accepted, total {:?}",
            response.data().await.unwrap().total
        ),
        Err(error) => println!("forceLiquidationRec, 730 days: refused: {error}"),
    }
}

/// A margin trades read whose span ends an hour past the present: its last window sends an
/// `endTime` past Binance's clock, which the read must accept rather than refuse.
#[tokio::test]
#[ignore]
async fn margin_trades_read_to_an_end_past_the_venues_clock() {
    let (api_key, secret_key) = credentials();
    let client = BinanceMargin::new(BinanceMarginConfig::cross_margin(api_key, secret_key));
    let now = Timestamp::now();
    let symbol = std::env::var("BINANCE_MARGIN_TRADES_SYMBOL").unwrap_or_else(|_| "BTCUSDT".into());

    let read = client
        .fetch_trades(
            now - SignedDuration::from_hours(1),
            now + SignedDuration::from_hours(1),
            &[InstrumentNameExchange::new(symbol.as_str())],
        )
        .await
        .expect("a read to an end past the venue's clock");
    println!(
        "fetch_trades to an hour ahead, {symbol}: accepted, {} trades",
        read.trades.len()
    );
}
