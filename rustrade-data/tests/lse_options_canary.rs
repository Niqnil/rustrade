//! London Strategic Edge options shape canary (network + credential gated).
//!
//! # Why this exists
//!
//! Every in-repo test for the option print tape, chain, candles and Greeks runs against synthetic
//! `wiremock` fixtures, because the provider's licence forbids passing its data on
//! (<https://londonstrategicedge.com/licence>, <https://londonstrategicedge.com/terms>), so no
//! recorded response may be committed. Fixtures check the decoder against *our own assumptions*
//! about the wire format. This canary checks those assumptions against the **real API**.
//!
//! # ⚠️ It must not be green on an empty answer
//!
//! The print tape answers `200` with no rows for a closed market and for a window the provider has
//! not ingested, so a shape assertion over whatever came back passes on nothing at all. Every
//! assertion here therefore first requires rows to exist:
//!
//! - **The tape is live**: one minute inside the US session, on the most recent weekday that has
//!   one, must hold prints. The search reaches back a week and no further, so a feed that has
//!   **frozen** fails here rather than passing on old data forever.
//! - **Paging by time agrees with one page**: the same window read in small pages, each starting
//!   at the last page's latest instant with that instant's prints held back, must return exactly
//!   the prints one page returns, and so must the fetch. The provider returns prints sharing an
//!   instant in a different order from one request to the next, so the comparison ignores order;
//!   what it checks is that `from` is inclusive and `to` exclusive to the nanosecond, which the
//!   fetch's paging rests on.
//! - **Greeks arrive with prints**: at least one print carries one, and the Greeks selection holds
//!   rows for a contract that printed. A tape that silently stopped carrying them would otherwise
//!   decode cleanly to all-`None`.
//! - **Candles exist for a contract that printed**, carrying a trade count.
//! - **The chain decodes** and lists contracts of the underlying asked for.
//!
//! The window is read days after it closed, well outside the ingestion lag the fetch's settle
//! margin guards against, so an incomplete read is not a plausible cause of failure here.
//!
//! # Skip vs. fail contract
//!
//! - `LSE_API_KEY` **unset** → **SKIP** (logged, test passes), so CI without secrets stays green.
//! - `LSE_API_KEY` set but unusable → **FAIL**, so a mistyped key cannot report green forever.
//! - Key present but an assertion fails → **FAIL** (the real signal).
//!
//! Every test is `#[serial]`: the provider allows one download per key at a time, and clients
//! built separately do not share a request gate.
//!
//! The canaries run back to back on one key and share its per-minute call allowance, and a run that
//! starts late finds the latest session not yet published and looks a day further back. A call
//! answered with the per-minute allowance spent therefore waits for the provider's `Retry-After`
//! (at most 90 s) and tries again, a few times, before the test fails. Any other limit fails at
//! once.
//!
//! # Running
//!
//! ```bash
//! set -a && . ./.env && set +a
//! cargo test --test lse_options_canary --features lse -- --ignored --nocapture
//! ```
//!
//! Marked `#[ignore]` so a default test run never spends the key's allowance.

#![cfg(feature = "lse")]
#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable

use futures::TryStreamExt;
use jiff::tz::Offset;
use jiff::{
    SignedDuration, Timestamp,
    civil::{DateTime, Time, Weekday},
};
use rust_decimal::Decimal;
use rustrade_data::exchange::lse::client::LseClient;
use rustrade_data::exchange::lse::error::LseError;
use rustrade_data::exchange::lse::options::LseOptionPrint;
use rustrade_data::subscription::candle::CandleInterval;
use serde_json::Value;
use serial_test::serial;
use std::collections::HashMap;
use std::time::Duration;

const KEY_ENV: &str = "LSE_API_KEY";

/// The print tape, for the raw reads the paging test compares the fetch against.
const FLOW_URL: &str = "https://download.londonstrategicedge.com/v3/options/flow";

/// The most rows one page of the tape may hold.
const MAX_PAGE_ROWS: usize = 5000;

/// The busiest underlying the provider carries, so one minute of it is never legitimately empty
/// on a trading day.
const UNDERLYING: &str = "SPY";

/// 15:00 UTC is inside the US options session on both sides of the DST change (13:30–20:00 UTC in
/// summer, 14:30–21:00 in winter), so the probe window never lands on a closed market by season.
const PROBE_TIME: Time = jiff::civil::time(15, 0, 0, 0);

/// How far back to look for a session. A week always spans at least five weekdays, which absorbs a
/// holiday; a feed with nothing in it has stopped.
const LOOKBACK_DAYS: i64 = 7;

/// How many times one call waits out the spent call allowance before its test fails. The
/// allowance is counted per minute, so a call still refused after this many waits has met
/// something else.
const ALLOWANCE_WAITS: u32 = 3;

/// The wait when the provider names none: its call allowance is counted per minute.
const DEFAULT_ALLOWANCE_WAIT: Duration = Duration::from_secs(60);

/// The longest single wait, whatever the provider asks, so the job's time limit is not spent
/// asleep.
const MAX_ALLOWANCE_WAIT: Duration = Duration::from_secs(90);

/// The provider's code for the per-minute call allowance. Its other `429` codes (rows per day,
/// bytes per week, one download at a time) do not recover within a test, so they fail at once.
const CALLS_EXHAUSTED: &str = "calls-exhausted";

/// The wait before calling again: the provider's `Retry-After`, else a minute, at most
/// [`MAX_ALLOWANCE_WAIT`].
fn allowance_wait(retry_after: Option<Duration>) -> Duration {
    retry_after
        .unwrap_or(DEFAULT_ALLOWANCE_WAIT)
        .min(MAX_ALLOWANCE_WAIT)
}

/// What `call` returns, called again after the provider's wait while it answers that the key's
/// per-minute call allowance is spent (or names no limit), at most [`ALLOWANCE_WAITS`] times.
///
/// # Panics
/// On any other error, any other limit, and the allowance still spent after the last wait,
/// naming `what`.
async fn waiting_out_the_allowance<T, Fut>(what: &str, mut call: impl FnMut() -> Fut) -> T
where
    Fut: Future<Output = Result<T, LseError>>,
{
    let mut waits = 0;
    loop {
        match call().await {
            Ok(value) => return value,
            Err(LseError::RateLimited {
                retry_after, code, ..
            }) if waits < ALLOWANCE_WAITS
                && code.as_deref().is_none_or(|code| code == CALLS_EXHAUSTED) =>
            {
                waits += 1;
                let wait = allowance_wait(retry_after);
                println!("{what}: call allowance spent ({code:?}), waiting {wait:?}");
                tokio::time::sleep(wait).await;
            }
            Err(error) => panic!("{what}: {error}"),
        }
    }
}

fn client() -> Option<LseClient> {
    if std::env::var_os(KEY_ENV).is_none() {
        println!("CANARY_SKIP: {KEY_ENV} is not set - skipping");
        return None;
    }

    Some(
        LseClient::from_env()
            .unwrap_or_else(|error| panic!("{KEY_ENV} is set but unusable: {error}")),
    )
}

/// The one-minute probe window on the most recent weekday that holds prints, and those prints.
async fn recent_session(client: &LseClient) -> (Timestamp, Vec<LseOptionPrint>) {
    let today = Offset::UTC.to_datetime(Timestamp::now()).date();

    for days_back in 1..=LOOKBACK_DAYS {
        let day = today - SignedDuration::from_hours(24 * days_back);
        if matches!(day.weekday(), Weekday::Saturday | Weekday::Sunday) {
            continue;
        }

        let start = Offset::UTC
            .to_timestamp(day.to_datetime(PROBE_TIME))
            .unwrap();
        let prints = waiting_out_the_allowance("option flow fetch", || {
            client.collect_option_flow(
                Some(UNDERLYING),
                start,
                start + SignedDuration::from_mins(1),
            )
        })
        .await;

        if !prints.is_empty() {
            println!("probe window {start}: {} prints", prints.len());
            return (start, prints);
        }
        println!("probe window {start}: empty (holiday?), looking further back");
    }

    panic!(
        "no {UNDERLYING} option prints at {PROBE_TIME} UTC on any weekday in the last \
         {LOOKBACK_DAYS} days: the print tape appears to have stopped"
    );
}

/// The contract that printed most in the window.
fn busiest_ticker(prints: &[LseOptionPrint]) -> String {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for print in prints {
        *counts.entry(print.contract.ticker.as_str()).or_default() += 1;
    }
    let (ticker, _) = counts
        .into_iter()
        .max_by_key(|(_, count)| *count)
        .expect("at least one print");
    ticker.to_owned()
}

/// One raw page of the tape in `[start, end)`, oldest first, as JSON rows.
///
/// Waits out a spent per-minute call allowance (a `429` naming [`CALLS_EXHAUSTED`], or with an
/// empty body) as [`waiting_out_the_allowance`] does, for the `Retry-After` seconds the provider
/// sends, at most [`MAX_ALLOWANCE_WAIT`].
async fn raw_page(start: Timestamp, end: Timestamp, limit: usize) -> Vec<Value> {
    let key = std::env::var(KEY_ENV).expect("key checked above");
    // Nine fraction digits whatever the instant: the provider accepts the bound to the nanosecond.
    let format = "%Y-%m-%d %H:%M:%S%.9f";
    let mut waits = 0;
    let response = loop {
        let response = reqwest::Client::new()
            .get(FLOW_URL)
            .header("x-api-key", &key)
            .header("user-agent", "rustrade-data-canary")
            .query(&[
                ("underlying", UNDERLYING.to_owned()),
                ("from", start.strftime(format).to_string()),
                ("to", end.strftime(format).to_string()),
                ("order", "asc".to_owned()),
                ("limit", limit.to_string()),
            ])
            .send()
            .await
            .expect("raw flow request");
        if response.status() != reqwest::StatusCode::TOO_MANY_REQUESTS || waits == ALLOWANCE_WAITS {
            break response;
        }
        let wait = allowance_wait(
            response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()?.trim().parse().ok())
                .map(Duration::from_secs),
        );
        // The code sits in a JSON body, sometimes nested in another's message: a substring
        // test finds it at any depth. A body naming nothing is waited out, as the client path
        // waits out a `429` without a code.
        let body = response.text().await.unwrap_or_default();
        assert!(
            body.trim().is_empty() || body.contains(CALLS_EXHAUSTED),
            "raw flow page: refused with 429, not for the per-minute call allowance: {body}"
        );
        waits += 1;
        println!("raw flow page: call allowance spent, waiting {wait:?}");
        tokio::time::sleep(wait).await;
    };
    let page: Value = response
        .error_for_status()
        .expect("raw flow status")
        .json()
        .await
        .expect("raw flow body");
    page["rows"].as_array().expect("a rows array").clone()
}

/// A raw row's `ts`, to the nanosecond.
fn row_time(row: &Value) -> Timestamp {
    let ts = row["ts"].as_str().expect("a string ts");
    Offset::UTC
        .to_timestamp(
            DateTime::strptime("%Y-%m-%d %H:%M:%S%.f", ts)
                .unwrap_or_else(|error| panic!("ts {ts:?}: {error}")),
        )
        .unwrap()
}

/// Rows in a canonical order, so two reads compare whatever order ties came back in.
fn canonical(rows: &[Value]) -> Vec<String> {
    let mut rows: Vec<String> = rows.iter().map(Value::to_string).collect();
    rows.sort_unstable();
    rows
}

#[tokio::test]
#[ignore = "spends the key's allowance; run on demand"]
#[serial]
async fn the_print_tape_is_live_and_decodes() {
    let Some(client) = client() else { return };
    let (start, prints) = recent_session(&client).await;
    let end = start + SignedDuration::from_mins(1);

    assert!(
        prints.windows(2).all(|pair| pair[0].time <= pair[1].time),
        "prints are not in time order"
    );
    for print in &prints {
        let ticker = &print.contract.ticker;
        assert!(
            print.time >= start && print.time < end,
            "print of {ticker} at {} is outside the window",
            print.time
        );
        assert!(
            print.contract.underlying.eq_ignore_ascii_case(UNDERLYING),
            "print of {ticker} is for {}",
            print.contract.underlying
        );
        assert!(
            ticker.starts_with(UNDERLYING),
            "ticker {ticker} does not name its underlying"
        );
        assert!(
            print.price > Decimal::ZERO,
            "print of {ticker} has no price"
        );
        assert!(print.size > 0, "print of {ticker} has no size");
        assert!(print.pair_id > 0, "print of {ticker} has no pair id");
        assert!(!print.venue.is_empty(), "print of {ticker} has no venue");
        assert!(
            print.contract.strike > Decimal::ZERO,
            "print of {ticker} has no strike"
        );
        assert!(
            print.contract.expiry >= Offset::UTC.to_datetime(print.time).date(),
            "print of {ticker} is for a contract that had already expired"
        );
    }

    let with_greeks = prints
        .iter()
        .filter(|print| print.greeks.has_any_greek())
        .count();
    println!("{with_greeks}/{} prints carry greeks", prints.len());
    assert!(
        with_greeks > 0,
        "no print carries any greek: the tape has stopped publishing them, or they were renamed"
    );
}

#[tokio::test]
#[ignore = "spends the key's allowance; run on demand"]
#[serial]
async fn paging_by_time_returns_exactly_what_one_page_returns() {
    let Some(client) = client() else { return };
    let (start, _) = recent_session(&client).await;
    // SPY prints some 350 times a second mid-session (21,095 in one minute, measured 2026-11-25),
    // so two seconds fit one page with room to spare.
    let end = start + SignedDuration::from_secs(2);

    let whole = raw_page(start, end, MAX_PAGE_ROWS).await;
    assert!(!whole.is_empty(), "the probe window emptied between reads");
    assert!(
        whole.len() < MAX_PAGE_ROWS,
        "{} rows fill a page, so one page cannot be the reference; shorten the window",
        whole.len()
    );

    // Pages far smaller than the window, walked as the fetch walks: hold back the latest instant's
    // prints and start the next page at it.
    let limit = (whole.len() / 4).max(2);
    let mut walked = Vec::new();
    let mut cursor = start;
    let mut requests = 0;
    loop {
        let page = raw_page(cursor, end, limit).await;
        requests += 1;
        let Some(latest) = page.last().map(row_time) else {
            break;
        };
        if latest == cursor {
            assert!(
                page.len() < limit,
                "a full page at one instant; raise the limit"
            );
            walked.extend(page);
            cursor = latest + SignedDuration::from_nanos(1);
        } else {
            walked.extend(page.into_iter().filter(|row| row_time(row) < latest));
            cursor = latest;
        }
    }
    println!(
        "{} rows in one page, {} walked in {requests} pages of {limit}",
        whole.len(),
        walked.len()
    );
    assert_eq!(
        canonical(&walked),
        canonical(&whole),
        "paging by time did not reproduce the single page"
    );

    let fetched = waiting_out_the_allowance("fetched read", || {
        client.collect_option_flow(Some(UNDERLYING), start, end)
    })
    .await;
    let mut fetched_keys: Vec<_> = fetched
        .iter()
        .map(|print| (print.time, print.pair_id, print.size))
        .collect();
    fetched_keys.sort_unstable();
    let mut whole_keys: Vec<_> = whole
        .iter()
        .map(|row| {
            (
                row_time(row),
                row["pair_id"].as_u64().expect("a numeric pair_id"),
                row["size"].as_u64().expect("a numeric size"),
            )
        })
        .collect();
    whole_keys.sort_unstable();
    assert_eq!(
        fetched_keys, whole_keys,
        "the fetch returned different prints from the single page"
    );
}

#[tokio::test]
#[ignore = "spends the key's allowance; run on demand"]
#[serial]
async fn candles_and_greeks_exist_for_a_contract_that_printed() {
    let Some(client) = client() else { return };
    let (start, prints) = recent_session(&client).await;
    let ticker = busiest_ticker(&prints);
    let (from, to) = (
        start - SignedDuration::from_hours(1),
        start + SignedDuration::from_hours(1),
    );

    let candles: Vec<_> = waiting_out_the_allowance("option candle fetch", || {
        client
            .fetch_option_candles(&ticker, CandleInterval::Min1, from, to)
            .try_collect()
    })
    .await;
    println!("{ticker}: {} candles", candles.len());
    assert!(
        !candles.is_empty(),
        "no candles for {ticker}, which printed in the window"
    );
    for candle in &candles {
        assert!(
            candle.trade_count.is_some_and(|count| count > 0),
            "a candle for {ticker} reports no trades"
        );
        assert!(candle.low <= candle.high, "inverted OHLC for {ticker}");
    }

    let greeks: Vec<_> = waiting_out_the_allowance("option greeks fetch", || {
        client.fetch_option_greeks(&ticker, from, to).try_collect()
    })
    .await;
    println!("{ticker}: {} minutes of greeks", greeks.len());
    assert!(
        !greeks.is_empty(),
        "no greeks for {ticker}, which printed in the window"
    );
    assert!(
        greeks.iter().any(|minute| minute.greeks.has_any_greek()),
        "no minute for {ticker} carries any greek"
    );
}

#[tokio::test]
#[ignore = "spends the key's allowance; run on demand"]
#[serial]
async fn the_chain_decodes() {
    let Some(client) = client() else { return };

    let chain = waiting_out_the_allowance("option chain", || {
        client.fetch_option_chain(UNDERLYING, 100, 0)
    })
    .await;

    assert!(
        chain.underlying.eq_ignore_ascii_case(UNDERLYING),
        "the chain echoes {}",
        chain.underlying
    );
    assert!(!chain.entries.is_empty(), "the {UNDERLYING} chain is empty");
    assert!(
        chain.contracts >= chain.entries.len() as u64,
        "{} contracts reported, fewer than the page's {}",
        chain.contracts,
        chain.entries.len()
    );
    for entry in &chain.entries {
        assert!(
            entry.contract.underlying.eq_ignore_ascii_case(UNDERLYING),
            "{} is not a {UNDERLYING} contract",
            entry.contract.ticker
        );
        assert!(
            entry.pair_id > 0,
            "{} has no pair id",
            entry.contract.ticker
        );
    }
    println!(
        "CANARY_OK: {} of {} {UNDERLYING} contracts",
        chain.entries.len(),
        chain.contracts
    );
}
