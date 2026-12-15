//! Binance Spot amends made by this client against testnet: `BinanceSpot::amend_order` lowers a
//! resting order's quantity in place, refuses unsent what Binance would refuse, and answers an
//! amend that a fill overtook with the order ended.
//!
//! # Prerequisites
//!
//! A Binance Spot testnet account (https://testnet.binance.vision/) with some USDT, and
//! `BINANCE_API_KEY` / `BINANCE_SECRET_KEY` set (see `.env.template`). The overtaken amend also
//! needs some WBTC: it fills an order of its own against one of its own.
//!
//! # Running
//!
//! ```bash
//! (set -a; . ./.env; set +a; cargo test -p rustrade-execution --features binance \
//!     --test binance_spot_amend -- --ignored --test-threads=1)
//! ```
//!
//! Every test is hardcoded to testnet, and cancels what it placed, even when it fails. They are
//! `#[ignore]`d, so CI, which has no testnet credentials, does not run them.

#![cfg(feature = "binance")]
// Integration tests: unwrap/expect produce clear panic messages identifying the
// failed assertion, which is the desired behavior in test code.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use binance_sdk::{
    common::config::ConfigurationRestApi,
    spot::{
        SpotRestApi,
        rest_api::{
            NewOrderParams, NewOrderSelfTradePreventionModeEnum, NewOrderSideEnum,
            NewOrderTimeInForceEnum, NewOrderTypeEnum,
        },
    },
};
use futures::{FutureExt, StreamExt};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade_execution::{
    AccountEventKind,
    client::{
        ExecutionClient,
        binance::{BinanceSpot, BinanceSpotConfig},
    },
    error::{AmendField, AmendRefusal, OrderError},
    order::{
        OrderEvent, OrderKey, OrderKind, TimeInForce,
        amend::{AmendPatch, AmendTarget, RequestAmend},
        id::{ClientOrderId, StrategyId, VenueOrderId},
        request::{RequestCancel, RequestOpen},
        state::{ActiveOrderState, OrderState},
    },
};
use rustrade_instrument::{Side, exchange::ExchangeId, instrument::name::InstrumentNameExchange};
use std::time::Duration;

fn credentials() -> (String, String) {
    (
        std::env::var("BINANCE_API_KEY").expect("BINANCE_API_KEY env var required"),
        std::env::var("BINANCE_SECRET_KEY").expect("BINANCE_SECRET_KEY env var required"),
    )
}

fn client() -> BinanceSpot {
    let (api_key, secret_key) = credentials();
    // These tests place orders, so they are hardcoded to testnet whatever BINANCE_TESTNET says.
    let config = BinanceSpotConfig::testnet(api_key, secret_key);
    assert!(config.testnet, "these tests must run on testnet");
    BinanceSpot::new(config)
}

fn key<'a>(
    instrument: &'a InstrumentNameExchange,
    cid: &ClientOrderId,
) -> OrderKey<ExchangeId, &'a InstrumentNameExchange> {
    OrderKey {
        exchange: ExchangeId::BinanceSpot,
        instrument,
        strategy: StrategyId::new("test-amend"),
        cid: cid.clone(),
    }
}

/// The JSON body of a public testnet endpoint, `path_and_query` under `/api/v3/`.
async fn public_get(path_and_query: &str) -> serde_json::Value {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("reqwest client")
        .get(format!(
            "https://testnet.binance.vision/api/v3/{path_and_query}"
        ))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{path_and_query} request failed: {e}"))
        .error_for_status()
        .unwrap_or_else(|e| panic!("{path_and_query} returned an error status: {e}"))
        .json::<serde_json::Value>()
        .await
        .unwrap_or_else(|e| panic!("{path_and_query} body is not JSON: {e}"))
}

/// The decimal a JSON string field holds.
fn decimal(value: &serde_json::Value, field: &str) -> Decimal {
    value[field]
        .as_str()
        .unwrap_or_else(|| panic!("no {field} in {value}"))
        .parse()
        .unwrap_or_else(|e| panic!("{field} is not a decimal: {e}"))
}

/// The resting BUY LIMIT GTC an amend applies to.
fn target(price: Decimal, quantity: Decimal) -> AmendTarget {
    AmendTarget {
        side: Side::Buy,
        price: Some(price),
        quantity,
        kind: OrderKind::Limit,
        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
        reduce_only: None,
    }
}

/// An amend setting `patch` on the order `cid`, addressed by `id`, as `current` with `filled`
/// filled.
fn amend<'a>(
    instrument: &'a InstrumentNameExchange,
    cid: &ClientOrderId,
    id: VenueOrderId,
    patch: AmendPatch,
    current: AmendTarget,
    filled: Decimal,
) -> OrderEvent<RequestAmend, ExchangeId, &'a InstrumentNameExchange> {
    OrderEvent {
        key: key(instrument, cid),
        state: RequestAmend::new(id, patch, current, filled),
    }
}

/// Run `body`, then cancel each of `cids` whatever the outcome, a failed assertion included,
/// then report the outcome.
async fn cancelling_after(
    client: &BinanceSpot,
    instrument: &InstrumentNameExchange,
    cids: &[&ClientOrderId],
    body: impl std::future::Future<Output = ()>,
) {
    let outcome = std::panic::AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(60), body))
        .catch_unwind()
        .await;
    for cid in cids {
        let _ = client
            .cancel_order(OrderEvent {
                key: key(instrument, cid),
                state: RequestCancel::new(None),
            })
            .await;
    }
    match outcome {
        Ok(finished) => finished.expect("the test finishes within a minute"),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// The client lowers a resting order in place: the answer is the order at its new quantity under
/// the same order id, the stream reports it so under the same client order id, and the order is
/// still cancelled by that id. Before that, a raise, a price change and a quantity off the lot
/// step are refused without reaching Binance, and leave the order as it was.
#[tokio::test]
#[ignore]
async fn an_amend_lowers_a_resting_order_in_place() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("rustrade_execution=info")
        .try_init();
    let client = client();
    let instrument = InstrumentNameExchange::new("BTCUSDT");
    let cid = ClientOrderId::new(format!("amend-{}", Timestamp::now().as_millisecond()));
    // Below the market, inside PERCENT_PRICE_BY_SIDE's bid floor, so it rests.
    let average = decimal(
        &public_get(&format!("avgPrice?symbol={instrument}")).await,
        "price",
    );
    let price = (average * dec!(0.7)).round_dp(2);
    let mut stream = client
        .account_stream(&[], std::slice::from_ref(&instrument))
        .await
        .expect("account_stream");

    let placed = client
        .open_order(OrderEvent {
            key: key(&instrument, &cid),
            state: RequestOpen::new(
                Side::Buy,
                Some(price),
                dec!(0.003),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
        })
        .await;
    let body = async {
        let OrderState::Active(ActiveOrderState::Open(open)) = &placed.state else {
            panic!("the order should rest: {:?}", placed.state);
        };
        let id = open.id.clone();
        let current = target(price, dec!(0.003));

        for (patch, refusal) in [
            (
                AmendPatch::default().with_quantity(dec!(0.004)),
                OrderError::AmendRefused(AmendRefusal::Increase {
                    field: AmendField::Quantity,
                }),
            ),
            (
                AmendPatch::default().with_price(price - dec!(1)),
                OrderError::AmendRefused(AmendRefusal::Unsupported {
                    field: AmendField::Price,
                }),
            ),
        ] {
            let response = client
                .amend_order(amend(
                    &instrument,
                    &cid,
                    id.clone(),
                    patch,
                    current.clone(),
                    Decimal::ZERO,
                ))
                .await;
            assert_eq!(response.state, Err(refusal));
        }
        let off_step = client
            .amend_order(amend(
                &instrument,
                &cid,
                id.clone(),
                AmendPatch::default().with_quantity(dec!(0.0025005)),
                current.clone(),
                Decimal::ZERO,
            ))
            .await;
        assert!(
            matches!(off_step.state, Err(OrderError::InvalidPrecision(_))),
            "{:?}",
            off_step.state
        );

        let amended = client
            .amend_order(amend(
                &instrument,
                &cid,
                id.clone(),
                AmendPatch::default().with_quantity(dec!(0.002)),
                current.clone(),
                Decimal::ZERO,
            ))
            .await
            .state
            .expect("the amend is made");
        assert_eq!(amended.quantity, dec!(0.002));
        assert_eq!(amended.open.id, id);
        assert_eq!(amended.previous_id, None);
        assert_eq!(amended.price, Some(price));

        // The stream's report of the amend: the same client order id, on the new quantity.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut reported = None;
        while let Ok(Some(event)) = tokio::time::timeout_at(deadline, stream.next()).await {
            if let AccountEventKind::OrderSnapshot(snapshot) = event.kind
                && snapshot.0.order.quantity == dec!(0.002)
            {
                reported = Some(snapshot.0);
                break;
            }
        }
        let reported = reported.expect("the stream reports the amended order");
        assert_eq!(reported.order.key.cid, cid, "the client order id is kept");
        assert_eq!(reported.replaces, None, "nothing renamed");
        assert!(
            matches!(
                reported.order.state,
                OrderState::Active(ActiveOrderState::Open(_))
            ),
            "{:?}",
            reported.order.state
        );

        let cancelled = client
            .cancel_order(OrderEvent {
                key: key(&instrument, &cid),
                state: RequestCancel::new(None),
            })
            .await;
        assert!(cancelled.state.is_ok(), "{:?}", cancelled.state);
    };
    cancelling_after(&client, &instrument, &[&cid], body).await;
}

/// A limit order placed outside this client with self-trade prevention off, so it can trade
/// against another order of this account.
async fn place_self_trading(
    instrument: &InstrumentNameExchange,
    cid: &ClientOrderId,
    side: NewOrderSideEnum,
    quantity: Decimal,
    price: Decimal,
) -> i64 {
    let (api_key, secret_key) = credentials();
    let rest = SpotRestApi::testnet(
        ConfigurationRestApi::builder()
            .api_key(api_key)
            .api_secret(secret_key)
            .build()
            .expect("REST configuration"),
    );
    let placed = rest
        .new_order(
            NewOrderParams::builder(instrument.to_string(), side, NewOrderTypeEnum::Limit)
                .time_in_force(Some(NewOrderTimeInForceEnum::Gtc))
                .quantity(Some(quantity))
                .price(Some(price))
                .new_client_order_id(Some(cid.0.to_string()))
                .self_trade_prevention_mode(Some(NewOrderSelfTradePreventionModeEnum::None))
                .build()
                .expect("order parameters"),
        )
        .await
        .unwrap_or_else(|e| panic!("placing {cid} failed: {e}"));
    placed
        .data()
        .await
        .expect("order answer")
        .order_id
        .expect("the answer names the order id")
}

/// An amend sent as if nothing had filled, to a buy a fill has since taken down to the new
/// quantity: Binance makes it and expires the order, and the client answers with the order and
/// nothing left to fill, which ends it. The fill is against a sell of this account's own, on a
/// pair whose testnet spread leaves room for both inside it.
#[tokio::test]
#[ignore]
async fn an_amend_a_fill_overtook_ends_the_order() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("rustrade_execution=info")
        .try_init();
    let client = client();
    let instrument = InstrumentNameExchange::new("WBTCUSDT");
    let info = public_get(&format!("exchangeInfo?symbol={instrument}")).await;
    let filter = |kind: &str| {
        info["symbols"][0]["filters"]
            .as_array()
            .expect("exchangeInfo filters")
            .iter()
            .find(|filter| filter["filterType"] == kind)
            .unwrap_or_else(|| panic!("no {kind} filter"))
            .clone()
    };
    let tick = decimal(&filter("PRICE_FILTER"), "tickSize").normalize();
    let unit = decimal(&filter("LOT_SIZE"), "stepSize")
        .normalize()
        .max(dec!(0.001));
    let book = public_get(&format!("ticker/bookTicker?symbol={instrument}")).await;
    let (bid, ask) = (decimal(&book, "bidPrice"), decimal(&book, "askPrice"));
    let price = ((bid + ask) / dec!(2) / tick).floor() * tick;
    assert!(
        bid < price && price < ask,
        "no room inside the spread ({bid}, {ask}) for this test's own orders"
    );
    let stamp = Timestamp::now().as_millisecond();
    let sell = ClientOrderId::new(format!("overtake-s-{stamp}"));
    let buy = ClientOrderId::new(format!("overtake-b-{stamp}"));

    let body = async {
        place_self_trading(&instrument, &sell, NewOrderSideEnum::Sell, unit, price).await;
        // Fills one unit against the sell above and rests the other two.
        let order_id = place_self_trading(
            &instrument,
            &buy,
            NewOrderSideEnum::Buy,
            unit * dec!(3),
            price,
        )
        .await;

        let amended = client
            .amend_order(amend(
                &instrument,
                &buy,
                VenueOrderId::Assigned(rustrade_execution::order::id::OrderId::new(
                    order_id.to_string(),
                )),
                AmendPatch::default().with_quantity(unit),
                target(price, unit * dec!(3)),
                Decimal::ZERO,
            ))
            .await
            .state
            .expect("Binance makes the amend");
        assert_eq!(amended.quantity, unit);
        assert_eq!(amended.open.filled_quantity, unit);
        assert_eq!(
            amended.open.quantity_remaining(amended.quantity),
            Decimal::ZERO,
            "nothing is left to fill"
        );
    };
    // The buy has usually ended by now (amended to its fill), and the sell filled; the cancels
    // matter only when the test stopped early.
    cancelling_after(&client, &instrument, &[&buy, &sell], body).await;
}
