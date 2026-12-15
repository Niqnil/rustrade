//! Alpaca options and time-in-force checks against a paper account.
//!
//! Kept apart from `alpaca_integration.rs`, which CI runs with `--ignored` on every push: these
//! place option orders that fill, so they need US regular trading hours (9:30 AM - 4:00 PM ET),
//! and a paper account approved for options trading, with crypto trading enabled for the crypto
//! check. Each test that needs the market open checks Alpaca's clock first, and fails with a
//! message saying so when the market is closed or closes within ten minutes.
//!
//! The tests that trade an option refuse to start while the account holds a position in the
//! contract. A check that fails after an order is placed first cancels the open orders on the
//! contract and closes the position in it, through Alpaca's paper API directly. If that cleanup
//! reports an error, check the paper account by hand.
//!
//! # What they check
//! - A market `day` buy to open and a market `day` sell to close of one option contract fill, and
//!   the fills are read back, both through `fetch_trades` and on the account stream.
//! - A `day` limit option order rests and cancels.
//! - A do-not-exercise on a long expiring today is accepted, and a repeat is reported as Alpaca
//!   answers it; the long then sells normally, and once it is closed a do-not-exercise is refused
//!   for want of a position. Alpaca takes the instruction only on the contract's expiration day,
//!   so this test trades a SPY call expiring today, chosen as below but for today's expiry.
//! - Alpaca itself rejects the time in force `AlpacaClient` refuses unsent: `ioc` on an option
//!   and `day` on crypto. These send the request directly rather than through the client, since
//!   the client never sends them.
//!
//! # Fill latency
//! The market `day` test also reports how long each order took to fill and for the fill to reach
//! the client, as a table printed to stdout (shown with `--nocapture`) and, when
//! `GITHUB_STEP_SUMMARY` is set, appended to the GitHub Actions job summary. These are readings,
//! not checks: they help pick a timeout such as `RequestOpen::cancel_after` on a venue without
//! `ioc`. Paper fills are Alpaca's simulation, so live routing may differ.
//!
//! The contract is chosen at run time: a tradable SPY call with the nearest expiry from tomorrow
//! on, a last close between $0.50 and $3.00, and the most open interest. Set `ALPACA_TEST_OPTION`
//! to an OCC symbol to use another one.
//!
//! # Running
//! CI runs them in the weekly Alpaca workflow (`alpaca-weekly.yml`), whose wait jobs start its
//! test job in the US regular session. To run them by hand:
//! ```bash
//! (set -a; . ./.env; set +a; cargo test -p rustrade-execution --features alpaca \
//!     --test alpaca_options_paper -- --ignored --test-threads=1)
//! ```

#![cfg(feature = "alpaca")]
// Test code: unwrap/expect panics are the correct failure mode for test assertions
#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::{FutureExt, StreamExt};
use jiff::{SignedDuration, Timestamp, ToSpan, civil::Date, tz::Offset};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade_execution::{
    AccountEventKind, UnindexedAccountEvent,
    client::{
        ExecutionClient, OptionExerciseClient,
        alpaca::{AlpacaClient, AlpacaConfig},
    },
    error::{ApiError, ClientError, ExerciseRefusal, OrderError},
    exercise::{ExerciseAck, ExerciseInstruction, ExerciseQuantity},
    order::{
        OrderEvent, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId},
        request::{ReduceOnly, RequestCancel, RequestOpen},
        state::{ActiveOrderState, InactiveOrderState, OrderState},
    },
    trade::Trade,
};
use rustrade_instrument::{
    Side, asset::name::AssetNameExchange, exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use serde_json::Value;
use serial_test::serial;
use std::{
    fmt::Write as _, future::Future, io::Write as _, panic::AssertUnwindSafe, time::Duration,
};
use tokio::{sync::mpsc, time::Instant};

const PAPER_REST: &str = "https://paper-api.alpaca.markets";

fn credentials() -> (String, String) {
    (
        std::env::var("ALPACA_API_KEY").expect("ALPACA_API_KEY env var required"),
        std::env::var("ALPACA_SECRET_KEY").expect("ALPACA_SECRET_KEY env var required"),
    )
}

fn client() -> AlpacaClient {
    let (key, secret) = credentials();
    AlpacaClient::new(AlpacaConfig::paper(key, secret))
}

/// A request to Alpaca's paper trading API, authenticated, without going through the client.
fn paper_request(method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
    let (key, secret) = credentials();
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("HTTP client")
        .request(method, format!("{PAPER_REST}{path}"))
        .header("APCA-API-KEY-ID", key)
        .header("APCA-API-SECRET-KEY", secret)
}

async fn get_json(path: &str) -> Value {
    let response = paper_request(reqwest::Method::GET, path)
        .send()
        .await
        .expect("send");
    let status = response.status();
    let body = response.text().await.expect("body");
    assert!(status.is_success(), "GET {path}: {status} {body}");
    serde_json::from_str(&body).expect("JSON")
}

/// The RFC 3339 time in `value[field]`, panicking if it is missing or malformed.
fn json_time(value: &Value, field: &str) -> Timestamp {
    let text = value[field]
        .as_str()
        .unwrap_or_else(|| panic!("{field} missing: {value}"));
    text.parse()
        .unwrap_or_else(|error| panic!("{field} {text}: {error}"))
}

/// Panics unless the US market is open and stays open for ten more minutes, since an option order
/// fills only then, and a position bought just before the close could not be sold until the next
/// day. Returns Alpaca's own time, so that the fills are read back free of any local clock skew.
async fn require_market_open() -> Timestamp {
    let clock = get_json("/v2/clock").await;
    assert_eq!(
        clock["is_open"],
        Value::Bool(true),
        "the US market is closed (next open {}): run these during regular trading hours",
        clock["next_open"]
    );
    let now = json_time(&clock, "timestamp");
    assert!(
        json_time(&clock, "next_close") - now >= SignedDuration::from_mins(10),
        "the US market closes at {}: too soon to open and close a position before it",
        clock["next_close"]
    );
    now
}

/// Panics if the account holds a position in `instrument`: a test that trades it would otherwise
/// read another position's fills, and its cleanup would close a position it did not open.
async fn require_no_position(instrument: &InstrumentNameExchange) {
    assert_eq!(
        holds_position(instrument).await,
        Ok(false),
        "the account already holds {instrument}, so close it first"
    );
}

/// The ids of the open orders on `instrument`, read from Alpaca's paper API directly.
async fn open_order_ids(instrument: &InstrumentNameExchange) -> Result<Vec<String>, String> {
    let symbol = instrument.name().as_str();
    let response = paper_request(
        reqwest::Method::GET,
        &format!("/v2/orders?status=open&symbols={symbol}"),
    )
    .send()
    .await
    .map_err(|error| error.to_string())?;
    let orders: Value = response.json().await.map_err(|error| error.to_string())?;
    let orders = orders
        .as_array()
        .ok_or_else(|| format!("not a list: {orders}"))?;
    Ok(orders
        .iter()
        .filter_map(|order| order["id"].as_str().map(str::to_owned))
        .collect())
}

/// Whether the account holds a position in `instrument`, read from Alpaca's paper API directly.
async fn holds_position(instrument: &InstrumentNameExchange) -> Result<bool, String> {
    let path = format!("/v2/positions/{}", instrument.name());
    let response = paper_request(reqwest::Method::GET, &path)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    match response.status() {
        reqwest::StatusCode::NOT_FOUND => Ok(false),
        status if status.is_success() => Ok(true),
        status => Err(format!("GET {path}: {status}")),
    }
}

/// Polls `done` every half second for up to ten seconds, returning whether it held.
async fn within_ten_seconds<F: Future<Output = bool>>(mut done: impl FnMut() -> F) -> bool {
    let started = tokio::time::Instant::now();
    loop {
        if done().await {
            return true;
        }
        if started.elapsed() >= Duration::from_secs(10) {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Panics unless the account's position in `instrument` is gone within ten seconds, since Alpaca
/// may update the position a moment after the order that closed it reports filled.
async fn await_no_position(instrument: &InstrumentNameExchange) {
    let gone =
        within_ten_seconds(|| async { matches!(holds_position(instrument).await, Ok(false)) })
            .await;
    assert!(gone, "the account still holds {instrument} after the test");
}

/// Cancels every open order on `instrument` and closes any position in it, through Alpaca's paper
/// API directly: the cleanup a failed check runs. It waits for the cancels to land before closing
/// the position, since an open sell holds the position's quantity. Reports what it could not do
/// rather than panicking, since it runs while a panic is already on its way.
async fn flatten(instrument: &InstrumentNameExchange) {
    let symbol = instrument.name().as_str();
    match open_order_ids(instrument).await {
        Ok(ids) => {
            for id in ids {
                let cancelled = paper_request(reqwest::Method::DELETE, &format!("/v2/orders/{id}"))
                    .send()
                    .await;
                if !cancelled
                    .as_ref()
                    .is_ok_and(|response| response.status().is_success())
                {
                    eprintln!("CLEANUP: could not cancel order {id} on {symbol}: {cancelled:?}");
                }
            }
        }
        Err(error) => eprintln!("CLEANUP: could not list the open orders on {symbol}: {error}"),
    }
    if !within_ten_seconds(|| async {
        open_order_ids(instrument)
            .await
            .is_ok_and(|ids| ids.is_empty())
    })
    .await
    {
        eprintln!("CLEANUP: {symbol} still lists open orders after cancelling them");
    }

    let closed = within_ten_seconds(|| async {
        if matches!(holds_position(instrument).await, Ok(false)) {
            return true;
        }
        let response = paper_request(reqwest::Method::DELETE, &format!("/v2/positions/{symbol}"))
            .send()
            .await;
        if let Ok(response) = &response
            && response.status().is_success()
        {
            // The close is a market order: the next poll sees the position gone once it fills.
            return false;
        }
        eprintln!("CLEANUP: closing the position in {symbol}: {response:?}");
        false
    })
    .await;
    if !closed {
        eprintln!("CLEANUP: the account may still hold {symbol}: check the paper account by hand");
    }
}

/// Runs `checks` and returns what they return. If any of them panics, [`flatten`]s `instrument`
/// before passing the panic on.
async fn flattened_on_failure<T>(
    instrument: &InstrumentNameExchange,
    checks: impl Future<Output = T>,
) -> T {
    match AssertUnwindSafe(checks).catch_unwind().await {
        Ok(output) => output,
        Err(panic) => {
            flatten(instrument).await;
            std::panic::resume_unwind(panic)
        }
    }
}

/// The option contract to trade: `ALPACA_TEST_OPTION` if set, else one chosen as the module
/// documentation says. Also returns its last close, if Alpaca reports one.
async fn option_contract() -> (InstrumentNameExchange, Option<Decimal>) {
    if let Ok(symbol) = std::env::var("ALPACA_TEST_OPTION") {
        return (symbol.as_str().into(), None);
    }
    let today = Offset::UTC.to_datetime(Timestamp::now()).date();
    spy_call(today + 1.day(), today + 10.days()).await
}

/// A tradable SPY call with the nearest expiry from `from` to `to`, a last close between $0.50
/// and $3.00, and the most open interest of those, with its last close.
async fn spy_call(from: Date, to: Date) -> (InstrumentNameExchange, Option<Decimal>) {
    let listed = get_json(&format!(
        "/v2/options/contracts?underlying_symbols=SPY&status=active&type=call\
         &expiration_date_gte={from}&expiration_date_lte={to}&limit=10000"
    ))
    .await;

    let decimal = |value: &Value| value.as_str().and_then(|text| text.parse::<Decimal>().ok());
    let candidates: Vec<(&str, &str, Decimal, Decimal)> = listed["option_contracts"]
        .as_array()
        .expect("option_contracts")
        .iter()
        .filter(|contract| contract["tradable"] == Value::Bool(true))
        .filter_map(|contract| {
            let close = decimal(&contract["close_price"])?;
            (dec!(0.50)..=dec!(3.00)).contains(&close).then_some((
                contract["symbol"].as_str()?,
                contract["expiration_date"].as_str()?,
                close,
                decimal(&contract["open_interest"]).unwrap_or_default(),
            ))
        })
        .collect();

    let nearest = candidates
        .iter()
        .map(|(_, expiry, _, _)| *expiry)
        .min()
        .unwrap_or_else(|| {
            panic!(
                "no SPY call between $0.50 and $3.00 expiring from {from} to {to}: set \
                 ALPACA_TEST_OPTION to an OCC symbol to trade"
            )
        });
    let (symbol, _, close, _) = candidates
        .iter()
        .filter(|(_, expiry, _, _)| *expiry == nearest)
        .max_by_key(|(_, _, _, open_interest)| *open_interest)
        .unwrap();

    println!("Option contract: {symbol} (expires {nearest}, last close {close})");
    ((*symbol).into(), Some(*close))
}

fn cid(prefix: &str) -> ClientOrderId {
    ClientOrderId::new(format!("{prefix}-{}", Timestamp::now().as_millisecond()))
}

async fn open(
    client: &AlpacaClient,
    instrument: &InstrumentNameExchange,
    cid: ClientOrderId,
    request: RequestOpen,
) -> rustrade_execution::order::Order<
    ExchangeId,
    InstrumentNameExchange,
    rustrade_execution::order::state::UnindexedOrderState,
> {
    client
        .open_order(OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::AlpacaBroker,
                instrument,
                strategy: StrategyId::new("options-paper"),
                cid,
            },
            state: request,
        })
        .await
}

/// Wait until `instrument` lists no open orders, as a cancel Alpaca has finished leaves it,
/// panicking after 30 seconds.
async fn await_no_open_orders(client: &AlpacaClient, instrument: &InstrumentNameExchange) {
    let instruments = [instrument.clone()];
    let started = tokio::time::Instant::now();
    loop {
        let listed = client.fetch_open_orders(&instruments).await;
        if matches!(&listed, Ok(orders) if orders.is_empty()) {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{instrument} still lists open orders: {listed:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The id Alpaca gave the order `placed` reports, which a market order reports either resting or
/// already filled.
fn placed_id(placed: &rustrade_execution::order::state::UnindexedOrderState) -> OrderId {
    match placed {
        OrderState::Active(ActiveOrderState::Open(open)) => open
            .id
            .assigned()
            .cloned()
            .unwrap_or_else(|| panic!("Alpaca assigned no order id: {placed:?}")),
        OrderState::Inactive(InactiveOrderState::FullyFilled(filled)) => filled.id.clone(),
        other => panic!("not placed: {other:?}"),
    }
}

/// Waits until Alpaca reports order `id` filled, and returns the order as Alpaca reports it.
/// Panics at once if it ends any other way, or after 60 seconds.
async fn await_filled(id: &OrderId) -> Value {
    let started = tokio::time::Instant::now();
    loop {
        let order = get_json(&format!("/v2/orders/{id}")).await;
        match order["status"].as_str() {
            Some("filled") => return order,
            Some(ended @ ("canceled" | "expired" | "rejected" | "done_for_day")) => {
                panic!("order {id} ended {ended} without filling: {order}")
            }
            _ => {}
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "order {id} not filled after 60 seconds: {order}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The fills of order `id` on `instrument` since `since`, read through the client every 500 ms
/// until at least one is listed, and when that read returned. Panics after 60 seconds.
async fn await_fills(
    client: &AlpacaClient,
    instrument: &InstrumentNameExchange,
    id: &OrderId,
    since: Timestamp,
) -> (
    Vec<Trade<AssetNameExchange, InstrumentNameExchange>>,
    Instant,
) {
    let started = tokio::time::Instant::now();
    loop {
        let read = client
            // Alpaca stamps the fills by its own clock, so the end is generous to absorb skew.
            .fetch_trades(
                since,
                Timestamp::now() + SignedDuration::from_mins(5),
                std::slice::from_ref(instrument),
            )
            .await
            .expect("fetch_trades");
        let fills: Vec<_> = read
            .trades
            .into_iter()
            .filter(|trade| trade.order_id == *id)
            .collect();
        if !fills.is_empty() {
            return (fills, Instant::now());
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "no fill of order {id} on {instrument} read back after 60 seconds"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Account stream events, each stamped by the local clock as it arrived. A task reads the stream
/// as events come, so a test busy polling elsewhere still learns when each one arrived.
struct StampedAccountStream {
    events: mpsc::UnboundedReceiver<(Instant, UnindexedAccountEvent)>,
    reader: tokio::task::JoinHandle<()>,
}

impl StampedAccountStream {
    async fn open(client: &AlpacaClient, instrument: &InstrumentNameExchange) -> Self {
        let mut stream = client
            .account_stream(&[], std::slice::from_ref(instrument))
            .await
            .expect("account_stream");
        let (sender, events) = mpsc::unbounded_channel();
        let reader = tokio::spawn(async move {
            while let Some(event) = stream.next().await {
                if sender.send((Instant::now(), event)).is_err() {
                    return;
                }
            }
        });
        Self { events, reader }
    }

    /// When the first fill of order `id` arrived, panicking if none arrives within 60 seconds.
    async fn fill_arrival(&mut self, id: &OrderId) -> Instant {
        let first_fill = async {
            while let Some((arrived, event)) = self.events.recv().await {
                if matches!(&event.kind, AccountEventKind::Trade(trade) if trade.order_id == *id) {
                    return arrived;
                }
            }
            panic!("the account stream ended before a fill of order {id}")
        };
        tokio::time::timeout(Duration::from_secs(60), first_fill)
            .await
            .unwrap_or_else(|_| panic!("no fill of order {id} on the account stream in 60 seconds"))
    }
}

impl Drop for StampedAccountStream {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// How long one order took to fill, and for its fill to reach the client. Alpaca's column ends at
/// the order's last fill, the others at its first: the same fill for a contract filled at once.
struct FillLatency {
    order: &'static str,
    /// From sending the order to the response placing it.
    placed: Duration,
    /// Alpaca's own time from accepting the order to filling it (`submitted_at` to `filled_at`),
    /// read from one clock.
    venue: SignedDuration,
    /// From sending the order to the return of the first `fetch_trades` call listing its fill. An
    /// upper bound: the fill may have been listed up to one poll interval and one request sooner.
    fetch_trades: Duration,
    /// From sending the order to its fill arriving on the account stream.
    stream: Duration,
}

/// Places `request` for one contract of `contract` as a market `day` order, waits until it fills,
/// and returns its fills (read through `fetch_trades` since `since`) and how long each step took.
async fn place_and_time(
    client: &AlpacaClient,
    stream: &mut StampedAccountStream,
    contract: &InstrumentNameExchange,
    order: &'static str,
    cid: ClientOrderId,
    request: RequestOpen,
    since: Timestamp,
) -> (
    Vec<Trade<AssetNameExchange, InstrumentNameExchange>>,
    FillLatency,
) {
    let sent = Instant::now();
    let placed = open(client, contract, cid, request).await;
    let placed_after = sent.elapsed();
    let id = placed_id(&placed.state);
    let (reported, (fills, listed)) =
        tokio::join!(await_filled(&id), await_fills(client, contract, &id, since));
    let arrived = stream.fill_arrival(&id).await;
    let latency = FillLatency {
        order,
        placed: placed_after,
        venue: json_time(&reported, "filled_at") - json_time(&reported, "submitted_at"),
        fetch_trades: listed.duration_since(sent),
        stream: arrived.duration_since(sent),
    };
    (fills, latency)
}

/// Prints the fill latency readings as a Markdown table, and appends it to the GitHub Actions job
/// summary when `GITHUB_STEP_SUMMARY` names one.
fn report_fill_latency(contract: &InstrumentNameExchange, readings: &[FillLatency]) {
    let mut table = format!(
        "### Alpaca option fill latency\n\n{contract}, {}\n\n\
         | Market `day` order | Order placed | Alpaca: submitted to filled | Fill listed by \
         `fetch_trades` | Fill on the account stream |\n|---|---:|---:|---:|---:|\n",
        Timestamp::now().strftime("%Y-%m-%d %H:%M UTC")
    );
    for reading in readings {
        writeln!(
            table,
            "| {} | {} ms | {} ms | {} ms | {} ms |",
            reading.order,
            reading.placed.as_millis(),
            reading.venue.as_millis(),
            reading.fetch_trades.as_millis(),
            reading.stream.as_millis(),
        )
        .expect("write to a String");
    }
    table.push_str(
        "\nTimed from sending the order, by the runner's clock, except Alpaca's column, which is \
         its own `submitted_at` to `filled_at`. `fetch_trades` is polled every 500 ms, so its \
         reading can overstate by up to that interval plus one request. Paper fills are Alpaca's \
         simulation, so live routing may differ.\n\n",
    );
    println!("{table}");
    if let Some(path) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&path)
            .and_then(|mut summary| summary.write_all(table.as_bytes()))
            .unwrap_or_else(|error| panic!("append to the job summary {path:?}: {error}"));
    }
}

#[tokio::test]
#[ignore]
#[serial]
async fn option_market_day_buy_to_open_then_sell_to_close() {
    let now = require_market_open().await;
    let client = client();
    let (contract, _) = option_contract().await;
    require_no_position(&contract).await;
    let since = now - SignedDuration::from_mins(1);
    let mut stream = StampedAccountStream::open(&client, &contract).await;

    let latency = flattened_on_failure(&contract, async {
        let (buys, buy_latency) = place_and_time(
            &client,
            &mut stream,
            &contract,
            "Buy to open",
            cid("opt-bto"),
            RequestOpen::new(
                Side::Buy,
                None,
                dec!(1),
                OrderKind::Market,
                TimeInForce::GoodUntilEndOfDay,
            ),
            since,
        )
        .await;
        println!(
            "Buy to open filled: {:?}",
            buys.iter()
                .map(|fill| (fill.quantity, fill.price, &fill.fees))
                .collect::<Vec<_>>()
        );
        assert!(buys.iter().all(|fill| fill.side == Side::Buy));
        assert_eq!(
            buys.iter().map(|fill| fill.quantity).sum::<Decimal>(),
            dec!(1)
        );

        let (sells, sell_latency) = place_and_time(
            &client,
            &mut stream,
            &contract,
            "Sell to close",
            cid("opt-stc"),
            RequestOpen::new(
                Side::Sell,
                None,
                dec!(1),
                OrderKind::Market,
                TimeInForce::GoodUntilEndOfDay,
            )
            .with_reduce_only(ReduceOnly::Position),
            since,
        )
        .await;
        println!(
            "Sell to close filled: {:?}",
            sells
                .iter()
                .map(|fill| (fill.quantity, fill.price, &fill.fees))
                .collect::<Vec<_>>()
        );
        assert!(sells.iter().all(|fill| fill.side == Side::Sell));
        assert_eq!(
            sells.iter().map(|fill| fill.quantity).sum::<Decimal>(),
            dec!(1)
        );
        assert!(
            buys.iter()
                .chain(&sells)
                .all(|fill| fill.price > Decimal::ZERO)
        );
        await_no_position(&contract).await;
        [buy_latency, sell_latency]
    })
    .await;
    // Reported once the position is closed, so a failure to write the summary fails the test
    // without setting off the cleanup.
    report_fill_latency(&contract, &latency);
}

#[tokio::test]
#[ignore]
#[serial]
async fn option_day_limit_rests_then_cancels() {
    require_market_open().await;
    let client = client();
    let (contract, close) = option_contract().await;
    require_no_position(&contract).await;
    // Far below the market, so it rests: a fifth of the last close, never under a cent, and a cent
    // when the close is not known.
    let price = close
        .map(|close| (close / dec!(5)).round_dp(2))
        .unwrap_or(dec!(0.01))
        .max(dec!(0.01));

    flattened_on_failure(&contract, async {
        let placed = open(
            &client,
            &contract,
            cid("opt-day-limit"),
            RequestOpen::new(
                Side::Buy,
                Some(price),
                dec!(1),
                OrderKind::Limit,
                TimeInForce::GoodUntilEndOfDay,
            ),
        )
        .await;
        let OrderState::Active(ActiveOrderState::Open(open_state)) = &placed.state else {
            panic!("day limit at {price}: {:?}", placed.state);
        };
        assert_eq!(open_state.filled_quantity, Decimal::ZERO);
        println!("Day limit resting at {price}: {:?}", open_state.id);

        tokio::time::sleep(Duration::from_millis(500)).await;
        let cancelled = client
            .cancel_order(OrderEvent {
                key: OrderKey {
                    exchange: ExchangeId::AlpacaBroker,
                    instrument: &contract,
                    strategy: placed.key.strategy.clone(),
                    cid: placed.key.cid.clone(),
                },
                state: RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            })
            .await;
        assert!(cancelled.state.is_ok(), "cancel: {:?}", cancelled.state);
        await_no_open_orders(&client, &contract).await;
        await_no_position(&contract).await;
    })
    .await;
}

#[tokio::test]
#[ignore]
#[serial]
async fn option_lapse_instruction_on_a_long_expiring_today() {
    require_market_open().await;
    let client = client();
    let today = rustrade_instrument::zone::new_york()
        .to_datetime(Timestamp::now())
        .date();
    let (contract, _) = spy_call(today, today).await;
    require_no_position(&contract).await;
    let lapse = ExerciseInstruction::Lapse {
        contracts: ExerciseQuantity::WholePosition,
    };
    let market = |side| {
        RequestOpen::new(
            side,
            None,
            dec!(1),
            OrderKind::Market,
            TimeInForce::GoodUntilEndOfDay,
        )
    };

    flattened_on_failure(&contract, async {
        let bought = open(&client, &contract, cid("opt-dne-bto"), market(Side::Buy)).await;
        await_filled(&placed_id(&bought.state)).await;
        assert!(
            within_ten_seconds(|| async { holds_position(&contract).await == Ok(true) }).await,
            "the account holds no position in {contract} after buying it"
        );

        let accepted = client.instruct_exercise(&contract, lapse).await;
        println!("Do-not-exercise on a long expiring today: {accepted:?}");
        assert_eq!(accepted, Ok(ExerciseAck::new(lapse)));

        let repeat = client.instruct_exercise(&contract, lapse).await;
        println!("The same instruction again: {repeat:?}");
        assert!(
            matches!(
                repeat,
                Ok(_) | Err(ClientError::Api(ApiError::ExerciseRefused(_)))
            ),
            "{repeat:?}"
        );

        // Whether the position shows the instruction: its field names only, and any field that
        // speaks of exercise.
        let position = get_json(&format!("/v2/positions/{contract}")).await;
        let fields = position.as_object().expect("a position object");
        println!(
            "Position fields after it: {:?}",
            fields.keys().collect::<Vec<_>>()
        );
        for (name, value) in fields {
            if name.contains("exerc") || name.contains("dne") {
                println!("  {name}: {value}");
            }
        }

        let sold = open(
            &client,
            &contract,
            cid("opt-dne-stc"),
            market(Side::Sell).with_reduce_only(ReduceOnly::Position),
        )
        .await;
        await_filled(&placed_id(&sold.state)).await;
        await_no_position(&contract).await;

        let flat = client.instruct_exercise(&contract, lapse).await;
        println!("Do-not-exercise once flat: {flat:?}");
        assert!(
            matches!(
                flat,
                Err(ClientError::Api(ApiError::ExerciseRefused(
                    ExerciseRefusal::NoPosition
                )))
            ),
            "{flat:?}"
        );
    })
    .await;
}

/// POSTs `order` to Alpaca's paper `/v2/orders` and returns the HTTP status and body. An order
/// Alpaca unexpectedly takes is cancelled before this returns, so a failing check leaves nothing
/// working.
async fn post_order_directly(order: Value) -> (reqwest::StatusCode, Value) {
    let response = paper_request(reqwest::Method::POST, "/v2/orders")
        .header("Content-Type", "application/json")
        .body(order.to_string())
        .send()
        .await
        .expect("send");
    let status = response.status();
    let text = response.text().await.expect("body");
    // A body that is not JSON, such as a proxy's error page, is kept as text for the message.
    let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
    if status.is_success()
        && let Some(id) = body["id"].as_str()
    {
        // 404 or 422: the order already ended, an IOC most likely, so nothing is left working.
        let cancelled = paper_request(reqwest::Method::DELETE, &format!("/v2/orders/{id}"))
            .send()
            .await;
        assert!(
            cancelled.as_ref().is_ok_and(|response| {
                response.status().is_success()
                    || matches!(
                        response.status(),
                        reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::UNPROCESSABLE_ENTITY
                    )
            }),
            "Alpaca took order {id} ({status} {body}), and cancelling it failed: {cancelled:?}. \
             Cancel it by hand"
        );
    }
    (status, body)
}

/// Asserts Alpaca's 422 `body` refused the order for its time in force, not some other field.
/// The code `42210000` covers every validation failure, so the message is what names the field.
fn assert_time_in_force_refusal(body: &Value) {
    assert_eq!(body["code"], serde_json::json!(42210000), "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains("time_in_force")),
        "{body}"
    );
}

/// Alpaca refuses an option order with `ioc`, which is why `AlpacaClient` refuses it unsent.
#[tokio::test]
#[ignore]
#[serial]
async fn alpaca_rejects_an_option_ioc_that_the_client_refuses_unsent() {
    let (contract, _) = option_contract().await;

    let refused = open(
        &client(),
        &contract,
        cid("opt-ioc"),
        RequestOpen::new(
            Side::Buy,
            Some(dec!(0.01)),
            dec!(1),
            OrderKind::Limit,
            TimeInForce::ImmediateOrCancel,
        ),
    )
    .await;
    assert!(
        matches!(
            refused.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(
                OrderError::UnsupportedTimeInForce { .. }
            ))
        ),
        "{:?}",
        refused.state
    );

    let (status, body) = post_order_directly(serde_json::json!({
        "symbol": contract.name().as_str(),
        "qty": "1",
        "side": "buy",
        "type": "limit",
        "limit_price": "0.01",
        "time_in_force": "ioc",
    }))
    .await;
    println!("Alpaca on an option ioc: {status} {body}");
    assert_eq!(status, reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    assert_time_in_force_refusal(&body);
}

/// Alpaca refuses a crypto order with `day`, which is why `AlpacaClient` refuses it unsent.
#[tokio::test]
#[ignore]
#[serial]
async fn alpaca_rejects_a_crypto_day_that_the_client_refuses_unsent() {
    let instrument: InstrumentNameExchange = "BTC/USD".into();

    let refused = open(
        &client(),
        &instrument,
        cid("btc-day"),
        RequestOpen::new(
            Side::Buy,
            Some(dec!(1000)),
            dec!(0.001),
            OrderKind::Limit,
            TimeInForce::GoodUntilEndOfDay,
        ),
    )
    .await;
    assert!(
        matches!(
            refused.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(
                OrderError::UnsupportedTimeInForce { .. }
            ))
        ),
        "{:?}",
        refused.state
    );

    let (status, body) = post_order_directly(serde_json::json!({
        "symbol": "BTC/USD",
        "qty": "0.001",
        "side": "buy",
        "type": "limit",
        "limit_price": "1000",
        "time_in_force": "day",
    }))
    .await;
    println!("Alpaca on a crypto day: {status} {body}");
    assert_eq!(status, reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    assert_time_in_force_refusal(&body);
}
